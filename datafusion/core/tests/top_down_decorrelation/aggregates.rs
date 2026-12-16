// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use arrow::array::{ArrayRef, RecordBatch};
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::logical_expr::{
    Accumulator, Aggregate, GroupingSet, LogicalPlanBuilder, Subquery, create_udaf,
};
use datafusion::prelude::lit;
use std::sync::atomic::{AtomicUsize, Ordering};

fn enabled_config() -> SessionConfig {
    SessionConfig::new()
        .with_target_partitions(2)
        .set_bool(DECORRELATION_OPTION, true)
}

fn enabled() -> SessionContext {
    SessionContext::new_with_config(enabled_config())
}

async fn run(ctx: &SessionContext, sql: &str) -> DFResult<Vec<RecordBatch>> {
    ctx.sql(sql).await?.collect().await
}

async fn original_and_optimized_sql(query: &str) -> DFResult<[String; 2]> {
    let plan = enabled().sql(query).await?.into_optimized_plan()?;
    let sql = datafusion::sql::unparser::plan_to_sql(&plan)?.to_string();
    Ok([query.to_owned(), sql])
}

async fn run_with_postgres_dialect(sql: &str) -> DFResult<Vec<RecordBatch>> {
    let ctx = SessionContext::new_with_config(
        enabled_config().set_str("datafusion.sql_parser.dialect", "PostgreSQL"),
    );
    run(&ctx, sql).await
}

#[tokio::test]
async fn reconstructed_slice_filters_the_projected_key() -> DFResult<()> {
    for key in ["k", "key_value"] {
        let query = format!(
            "SELECT o.k, (SELECT SUM(i.v) FROM (
                 SELECT NULLIF(v % 4, 0) AS {key}, v FROM generate_series(0, 9) r(v)
                 ORDER BY v DESC LIMIT 5 OFFSET 1
             ) i WHERE i.{key} IS NOT DISTINCT FROM o.k) AS n
             FROM (VALUES (NULL::BIGINT), (1), (3), (4)) o(k)"
        );
        for sql in original_and_optimized_sql(&query).await? {
            datafusion::assert_batches_sorted_eq!(
                [
                    "+---+----+",
                    "| k | n  |",
                    "+---+----+",
                    "|   | 12 |",
                    "| 1 | 5  |",
                    "| 3 | 7  |",
                    "| 4 |    |",
                    "+---+----+",
                ],
                &run_with_postgres_dialect(&sql).await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_slice_orders_by_a_hidden_expression() -> DFResult<()> {
    for (value, rows) in [
        ("a.k", ["| 2 |", "| 7 |", "| 4 |"]),
        ("8 - a.k", ["| 6 |", "| 1 |", "| 4 |"]),
    ] {
        let query = format!(
            "SELECT {value} AS p FROM (
                 SELECT value AS k, value FROM generate_series(1, 7)
             ) a INNER JOIN (VALUES (1, 6), (2, 3), (3, 5), (4, 1),
                                    (5, 7), (6, 4), (7, 2)) b(value, k)
             ON a.value = b.value
             ORDER BY (a.k + b.k) % 4, b.k DESC LIMIT 3 OFFSET 2"
        );
        let frame = enabled().sql(&query).await?;
        let plan = frame.logical_plan().clone();
        let optimized = frame.into_optimized_plan()?;
        for plan in [&plan, &optimized] {
            let sql = datafusion::sql::unparser::plan_to_sql(plan)?.to_string();
            datafusion::assert_batches_eq!(
                [
                    "+---+", "| p |", "+---+", rows[0], rows[1], rows[2], "+---+"
                ],
                &run_with_postgres_dialect(&sql).await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_slice_limits_the_sorted_input() -> DFResult<()> {
    for query in [
        "SELECT v FROM generate_series(0, 9) r(v) ORDER BY v LIMIT 2 OFFSET 2",
        "SELECT k + 1 AS v FROM (
             SELECT a AS k, b AS j FROM (VALUES (1, 5), (2, 4), (3, 3), (4, 6), (5, 8)) t(a, b)
             ORDER BY k LIMIT 4
         ) ORDER BY j DESC LIMIT 2 OFFSET 1",
    ] {
        for sql in original_and_optimized_sql(query).await? {
            datafusion::assert_batches_eq!(
                ["+---+", "| v |", "+---+", "| 2 |", "| 3 |", "+---+"],
                &run_with_postgres_dialect(&sql).await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_aggregate_keeps_intervening_rows() -> DFResult<()> {
    let values = "(VALUES (1, 1), (1, 1), (1, NULL), (2, 3), (2, 2), (3, NULL)) o(g, x)";
    let query = format!(
        "SELECT o.g, (SELECT COUNT(o.x) FROM (VALUES (19), (21)) r(x)) AS n
         FROM {values} GROUP BY o.g"
    );
    for sql in original_and_optimized_sql(&query).await? {
        let error = run_with_postgres_dialect(&sql).await.unwrap_err();
        assert_eq!(
            NativeOutcome::error(&error, "collection"),
            NativeOutcome::SqlError(SqlError::ScalarCardinality),
            "{sql}"
        );
    }
    let query = format!(
        "SELECT (SELECT DISTINCT COUNT(o.x) FROM (VALUES (19), (21)) r(x)) AS n
         FROM {values}"
    );
    for sql in original_and_optimized_sql(&query).await? {
        datafusion::assert_batches_eq!(
            ["+---+", "| n |", "+---+", "| 4 |", "+---+"],
            &run_with_postgres_dialect(&sql).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_aggregate_forwards_an_outer_reference() -> DFResult<()> {
    for argument in ["(SELECT m.x + o.x)", "m.x + (SELECT o.x)"] {
        let query = format!(
            "SELECT o.x, (SELECT SUM({argument}) FROM (VALUES (1), (2), (2), (NULL)) m(x)
                          WHERE m.x <= o.x) AS n
             FROM (VALUES (1), (1), (4), (NULL)) o(x)"
        );
        for sql in original_and_optimized_sql(&query).await? {
            datafusion::assert_batches_sorted_eq!(
                [
                    "+---+----+",
                    "| x | n  |",
                    "+---+----+",
                    "|   |    |",
                    "| 1 | 2  |",
                    "| 1 | 2  |",
                    "| 4 | 17 |",
                    "+---+----+",
                ],
                &run_with_postgres_dialect(&sql).await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_aggregate_binds_the_local_probe() -> DFResult<()> {
    let query = "SELECT o.x, (SELECT SUM(CASE WHEN r.x IN (
                     SELECT d.x FROM (VALUES (1), (2), (NULL)) d(x)
                     WHERE d.x IS NOT DISTINCT FROM o.x
                 ) THEN 1 ELSE 0 END) FROM (VALUES (1)) r(x)) AS n
                 FROM (VALUES (1), (2), (NULL)) o(x)";
    for sql in original_and_optimized_sql(query).await? {
        datafusion::assert_batches_sorted_eq!(
            [
                "+---+---+",
                "| x | n |",
                "+---+---+",
                "|   | 0 |",
                "| 1 | 1 |",
                "| 2 | 0 |",
                "+---+---+",
            ],
            &run_with_postgres_dialect(&sql).await?
        );
    }
    Ok(())
}

#[test]
fn reconstructed_unbound_capture_has_no_caller() -> DFResult<()> {
    let plan = datafusion::logical_expr::dependent_scalar::ScalarCapture::plan(
        0,
        Arc::new(arrow::datatypes::Field::new("x", DataType::Int64, true)),
    )?;
    let error = datafusion::sql::unparser::plan_to_sql(&plan).unwrap_err();
    datafusion_common::assert_contains!(
        error.to_string(),
        "SQL cannot render a captured scalar as a relation"
    );
    Ok(())
}

#[tokio::test]
async fn reconstructed_comparison_binds_the_projected_scalar() -> DFResult<()> {
    use datafusion::sql::unparser::plan_to_sql;
    let ctx = SessionContext::new_with_config(
        enabled_config().set_str("datafusion.sql_parser.dialect", "PostgreSQL"),
    );
    for (guard, op, throws) in [
        ("o.k <> 2", "IN", false),
        ("o.k <> 2", ">= ALL", false),
        ("o.k = 2", "> ALL", true),
    ] {
        let query = format!(
            "SELECT o.k, o.__datafusion_mark_probe AS x,
                    CASE WHEN {guard} THEN o.__datafusion_mark_probe {op} (
                        SELECT (SELECT count(*) FROM (
                            SELECT i.k FROM (VALUES (3,3), (2,0)) i(k,d)
                            WHERE i.k = o.k GROUP BY i.k, 10 / i.d
                        ) g) + 2 AS __datafusion_mark_probe
                    ) ELSE false END AS flag
             FROM (VALUES (3,3), (3,3), (4,0), (3,NULL), (2,2)) o(k,__datafusion_mark_probe)"
        );
        let plan = ctx.state().create_logical_plan(&query).await?;
        let optimized = ctx.state().optimize(&plan)?;
        for sql in [
            query,
            plan_to_sql(&plan)?.to_string(),
            plan_to_sql(&optimized)?.to_string(),
        ] {
            let frame = ctx.sql(&sql).await?;
            assert_eq!(frame.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
            let result = frame.collect().await;
            if throws {
                datafusion_common::assert_contains!(
                    result.unwrap_err().to_string(),
                    "Divide by zero"
                );
            } else {
                datafusion::assert_batches_sorted_eq!(
                    [
                        "+---+---+-------+",
                        "| k | x | flag  |",
                        "+---+---+-------+",
                        "| 2 | 2 | false |",
                        "| 3 |   |       |",
                        "| 3 | 3 | true  |",
                        "| 3 | 3 | true  |",
                        "| 4 | 0 | false |",
                        "+---+---+-------+",
                    ],
                    &result?
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_comparison_filters_a_computed_key() -> DFResult<()> {
    let query = "SELECT o.k FROM (SELECT z % 10 AS k FROM (VALUES (11), (13), (9), (NULL)) q(z)) o
                 WHERE abs(o.k) >= ANY (SELECT count(*) FROM (VALUES (1), (1), (3)) i(k)
                                         WHERE i.k = o.k HAVING count(*) > 0)";
    for sql in original_and_optimized_sql(query).await? {
        datafusion::assert_batches_eq!(
            ["+---+", "| k |", "+---+", "| 3 |", "+---+"],
            &run_with_postgres_dialect(&sql).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_exists_filters_a_zero_column_row() -> DFResult<()> {
    use datafusion::sql::unparser::{Unparser, dialect::PostgreSqlDialect};
    let query = "SELECT o.k, EXISTS (SELECT 1 WHERE (
                     SELECT count(*) FROM (VALUES (1), (2)) i(k) WHERE i.k = o.k
                 ) > 0) AS flag FROM (VALUES (1), (3)) o(k)";
    let plan = enabled().sql(query).await?.into_optimized_plan()?;
    for unparser in [Unparser::default(), Unparser::new(&PostgreSqlDialect {})] {
        let sql = unparser.plan_to_sql(&plan)?.to_string();
        datafusion::assert_batches_sorted_eq!(
            [
                "+---+-------+",
                "| k | flag  |",
                "+---+-------+",
                "| 1 | true  |",
                "| 3 | false |",
                "+---+-------+",
            ],
            &run_with_postgres_dialect(&sql).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn aggregate_owner_keeps_intervening_rows() -> DFResult<()> {
    let ctx = enabled();
    let query = |predicate| {
        format!(
            "SELECT (SELECT COUNT((SELECT o.x)) FROM (VALUES (1), (2)) m(x)
                     WHERE {predicate}) AS n FROM (VALUES (7), (7), (NULL)) o(x)"
        )
    };
    for (predicate, expected) in [("false", "|   |"), ("m.x = 2", "| 2 |")] {
        datafusion::assert_batches_eq!(
            ["+---+", "| n |", "+---+", expected, "+---+"],
            &run(&ctx, &query(predicate)).await?
        );
    }
    let error = run(&ctx, &query("true")).await.unwrap_err();
    assert_eq!(
        NativeOutcome::error(&error, "collection"),
        NativeOutcome::SqlError(SqlError::ScalarCardinality)
    );
    Ok(())
}

#[tokio::test]
async fn aggregate_owner_is_the_nearest_referenced_query() -> DFResult<()> {
    let ctx = enabled();
    for argument in ["m.x + o.x", "(SELECT m.x + o.x)", "m.x + (SELECT o.x)"] {
        let query = format!(
            "SELECT o.x, (SELECT (SELECT SUM({argument}))
                          FROM (VALUES (1), (2), (2), (NULL)) m(x)) AS n
             FROM (VALUES (1), (4), (NULL)) o(x)"
        );
        datafusion::assert_batches_sorted_eq!(
            [
                "+---+----+",
                "| x | n  |",
                "+---+----+",
                "|   |    |",
                "| 1 | 8  |",
                "| 4 | 17 |",
                "+---+----+",
            ],
            &run(&ctx, &query).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn aggregate_owner_separates_equal_typed_results() -> DFResult<()> {
    for expr in [
        "10 * COUNT(*) FILTER (WHERE EXISTS (SELECT 1 WHERE o.x IS NOT NULL))
            + COUNT(*) FILTER (WHERE EXISTS (SELECT 1 WHERE m.x IS NOT NULL))",
        "(SELECT DISTINCT 10 * COUNT(o.x) + COUNT(m.x) FROM (VALUES (4), (4)) r(x))",
        "(SELECT 10 * COUNT(o.x) + COUNT(m.x))",
        "10 * (SELECT COUNT(o.x)) + (SELECT COUNT(m.x))",
        "(SELECT 10 * COUNT(*) FILTER (WHERE EXISTS (SELECT 1 WHERE o.x IS NOT NULL))
                   + COUNT(*) FILTER (WHERE EXISTS (SELECT 1 WHERE m.x IS NOT NULL)))",
    ] {
        let query = format!(
            "SELECT o.g, (SELECT {expr} FROM (VALUES (7), (7), (7)) m(x)) AS n
             FROM (VALUES (1, 1), (1, 1), (2, 2), (3, NULL)) o(g, x) GROUP BY o.g"
        );
        for sql in original_and_optimized_sql(&query).await? {
            datafusion::assert_batches_sorted_eq!(
                [
                    "+---+----+",
                    "| g | n  |",
                    "+---+----+",
                    "| 1 | 23 |",
                    "| 2 | 13 |",
                    "| 3 | 3  |",
                    "+---+----+",
                ],
                &run_with_postgres_dialect(&sql).await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn aggregate_owner_avoids_an_intervening_alias() -> DFResult<()> {
    let rows = run(
        &enabled(),
        "SELECT o.g, (SELECT (SELECT COUNT(o.x)) + __datafusion_outer_aggregate.aggregate_0
                      FROM (VALUES (71, 72, 73))
                        __datafusion_outer_aggregate(aggregate_0, aggregate_0_0, aggregate_0_1)) AS n
         FROM (VALUES (1, 1), (2, NULL)) o(g, x) GROUP BY o.g",
    )
    .await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+----+",
            "| g | n  |",
            "+---+----+",
            "| 1 | 72 |",
            "| 2 | 71 |",
            "+---+----+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn aggregate_owner_preserves_shadowed_references() -> DFResult<()> {
    let rows = run(
        &enabled(),
        "SELECT (SELECT COUNT((SELECT o.x FROM (VALUES (77)) j(x)
             WHERE EXISTS (SELECT 1 FROM (VALUES (77)) o(x) WHERE o.x = j.x))))
             AS n FROM (VALUES (1), (NULL), (2)) o(x)",
    )
    .await?;
    datafusion::assert_batches_eq!(["+---+", "| n |", "+---+", "| 2 |", "+---+"], &rows);
    Ok(())
}

#[tokio::test]
async fn aggregate_owner_forwards_a_grandparent_capture() -> DFResult<()> {
    let ctx = enabled();
    for predicate in ["d.x = o.x", "d.x = o.x AND d.x = r.x"] {
        let query = format!(
            "SELECT o.x, (SELECT SUM(CASE WHEN r.x IN (
                SELECT d.x FROM (VALUES (1), (2), (NULL)) d(x) WHERE {predicate}
             ) THEN 1 ELSE 0 END) FROM (VALUES (1), (1), (2)) r(x)) AS n
             FROM (VALUES (1), (2), (NULL)) o(x)"
        );
        datafusion::assert_batches_sorted_eq!(
            [
                "+---+---+",
                "| x | n |",
                "+---+---+",
                "|   | 0 |",
                "| 1 | 2 |",
                "| 2 | 1 |",
                "+---+---+",
            ],
            &run(&ctx, &query).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn group_input_filters_before_computing_keys() -> DFResult<()> {
    let ctx = enabled();
    let source = "generate_series(1, 3) t(k)";
    let select = format!("SELECT k, 10 / (k - 2) AS p FROM {source}");
    for body in [
        format!("SELECT k FROM ({select}) z WHERE k < o.x GROUP BY k, p"),
        format!("SELECT k FROM ({select} WHERE k < o.x) z GROUP BY k, p"),
        format!("SELECT k FROM {source} WHERE k < o.x GROUP BY k, 10 / (k - 2)"),
    ] {
        for consumer in [
            format!("WHERE EXISTS ({body})"),
            format!("CROSS JOIN LATERAL ({body}) s"),
        ] {
            let query = |x| format!("SELECT x FROM (VALUES ({x})) o(x) {consumer}");
            datafusion::assert_batches_eq!(
                ["+---+", "| x |", "+---+", "| 2 |", "+---+"],
                &run(&ctx, &query(2)).await?
            );
            let error = run(&ctx, &query(3)).await.unwrap_err();
            datafusion::common::assert_contains!(error.to_string(), "Divide by zero");
        }
    }
    Ok(())
}

#[tokio::test]
async fn group_input_runs_before_the_membership_test() -> DFResult<()> {
    let ctx = enabled();
    let query = |keys| {
        format!(
            "SELECT 1 IN (SELECT k FROM (SELECT k, 12 / v AS p
              FROM (VALUES (1, 3), (2, 0)) t(k, v)) z
              WHERE k <= o.x GROUP BY {keys}) AS found
             FROM (VALUES (2)) o(x)"
        )
    };
    datafusion::assert_batches_eq!(
        [
            "+-------+",
            "| found |",
            "+-------+",
            "| true  |",
            "+-------+"
        ],
        &run(&ctx, &query("k")).await?
    );
    let error = run(&ctx, &query("k, p")).await.unwrap_err();
    datafusion::common::assert_contains!(error.to_string(), "Divide by zero");
    Ok(())
}

#[tokio::test]
async fn group_input_rebinds_reordered_columns() -> DFResult<()> {
    let ctx = enabled();
    let rows = run(
        &ctx,
        "SELECT o.k, s.k, s.p, s.n FROM (VALUES (0), (1), (1)) o(k)
         LEFT JOIN LATERAL (
           SELECT z.k, z.p, count(*) AS n
           FROM (SELECT b AS p, a AS k FROM (
             SELECT k AS a, 12 / v AS b FROM (
               SELECT k, v, row_number() OVER (ORDER BY i) AS rn
               FROM (VALUES (0,1,6),(1,1,3),(2,1,3),(3,1,-6),(4,2,0)) t(i,k,v)
             ) w WHERE rn BETWEEN 2 AND 5
           ) d) z WHERE z.k <= o.k GROUP BY z.k, z.p
         ) s ON true",
    )
    .await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+---+----+---+",
            "| k | k | p  | n |",
            "+---+---+----+---+",
            "| 0 |   |    |   |",
            "| 1 | 1 | -2 | 1 |",
            "| 1 | 1 | -2 | 1 |",
            "| 1 | 1 | 4  | 2 |",
            "| 1 | 1 | 4  | 2 |",
            "+---+---+----+---+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn group_input_keeps_a_computed_filter_key() -> DFResult<()> {
    let ctx = enabled();
    let base = "(VALUES (1, 3), (2, 0)) t(i, v)";
    for (input, key, predicate) in [
        (
            format!(
                "SELECT k, 12/v p FROM (SELECT a+a k, v FROM (SELECT i+i a, v FROM {base}) u) b"
            ),
            "p",
            "k <= o.x AND k > o.y",
        ),
        (
            format!("SELECT a+a k, p FROM (SELECT i+i a, 12/v p FROM {base}) u"),
            "p",
            "k <= o.x AND k > o.y",
        ),
        (
            format!("SELECT i+i k, v FROM {base}"),
            "12/v",
            "k BETWEEN o.y + 1 AND o.x - 1",
        ),
        (
            format!("SELECT i*2 k, v FROM {base}"),
            "12/v",
            "k BETWEEN o.y + 1 AND o.x - 1",
        ),
    ] {
        let query = format!(
            "SELECT x FROM (VALUES (4, 1)) o(x, y) WHERE EXISTS (
               SELECT k FROM ({input}) z WHERE {predicate} GROUP BY k, {key}
             )"
        );
        datafusion::assert_batches_eq!(
            ["+---+", "| x |", "+---+", "| 4 |", "+---+"],
            &run(&ctx, &query).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn group_input_skips_unread_inferred_columns() -> DFResult<()> {
    let ctx = enabled();
    let rows = run(
        &ctx,
        "SELECT x, s.k FROM (VALUES (2)) o(x)
         CROSS JOIN LATERAL (
           SELECT k FROM (
             SELECT k, 10 / (k - 2) AS p, 10 / (k - 1) AS q
             FROM generate_series(1, 3) t(k)
           ) z WHERE k < o.x GROUP BY k, p
         ) s",
    )
    .await?;
    datafusion::assert_batches_eq!(
        [
            "+---+---+",
            "| x | k |",
            "+---+---+",
            "| 2 | 1 |",
            "+---+---+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn group_input_retains_read_inferred_columns() -> DFResult<()> {
    let ctx = SessionContext::new_with_config(
        enabled_config().set_str("datafusion.sql_parser.dialect", "PostgreSQL"),
    );
    let query = "SELECT x, s.p FROM (VALUES (2)) o(x)
         CROSS JOIN LATERAL (
           SELECT k, p FROM (
             SELECT k, 12 / (k - 2) AS p, 12 / (k - 1) AS q
             FROM generate_series(1, 3) t(k)
           ) z WHERE k < o.x GROUP BY k
         ) s";
    let plan = ctx.sql(query).await?.into_optimized_plan()?;
    let sql = datafusion::sql::unparser::plan_to_sql(&plan)?.to_string();
    for query in [query, &sql] {
        datafusion::assert_batches_eq!(
            [
                "+---+-----+",
                "| x | p   |",
                "+---+-----+",
                "| 2 | -12 |",
                "+---+-----+"
            ],
            &run(&ctx, query).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn group_input_keeps_having_after_the_match() -> DFResult<()> {
    let ctx = enabled();
    let exists = "EXISTS (SELECT k FROM (SELECT k, 12 / (k - 2) AS p
                  FROM (VALUES (1), (2)) t(k)) z
                  WHERE k < o.x GROUP BY k, p HAVING p <> 0)";
    for query in [
        format!("SELECT x FROM (VALUES (1), (2)) o(x) WHERE {exists}"),
        format!(
            "SELECT x FROM (VALUES (1), (2), (3)) o(x)
                 WHERE CASE WHEN x < 3 THEN {exists} END"
        ),
    ] {
        datafusion::assert_batches_eq!(
            ["+---+", "| x |", "+---+", "| 2 |", "+---+"],
            &run(&ctx, &query).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn group_input_preserves_a_guarded_materialized_cte() -> DFResult<()> {
    let ctx = SessionContext::new_with_config(
        enabled_config().set_str("datafusion.sql_parser.dialect", "PostgreSQL"),
    );
    let query = |active| {
        format!(
            "SELECT x, CASE WHEN active THEN (
               WITH r AS MATERIALIZED (
                 SELECT i AS k, 12 / (i - 2) AS p
                 FROM (VALUES (1), (1), (2)) t(i) WHERE i = o.x
               )
               SELECT count(*) FROM r WHERE p <> 0
             ) END AS n FROM (VALUES (1, true), (2, {active}), (3, true)) o(x, active)"
        )
    };
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+---+",
            "| x | n |",
            "+---+---+",
            "| 1 | 2 |",
            "| 2 |   |",
            "| 3 | 0 |",
            "+---+---+"
        ],
        &run(&ctx, &query(false)).await?
    );
    let error = run(&ctx, &query(true)).await.unwrap_err();
    datafusion::common::assert_contains!(error.to_string(), "Divide by zero");
    Ok(())
}

#[tokio::test]
async fn grouping_budget_matches_physical_ids() -> DFResult<()> {
    let ctx = enabled();
    for (width, expected) in [
        (8, [0_u16, 127, 255, 511].map(ScalarValue::from).to_vec()),
        (
            64,
            [0_u64, u64::MAX >> 1, u64::MAX]
                .map(ScalarValue::from)
                .to_vec(),
        ),
    ] {
        let keys = (0..width).map(|i| format!("c{i}")).collect::<Vec<_>>();
        let values = vec!["CAST(NULL AS BIGINT)"; width].join(",");
        let input = ctx
            .sql(&format!(
                "SELECT * FROM (VALUES (1,{values})) i(k,{})",
                keys.join(",")
            ))
            .await?
            .into_unoptimized_plan();
        let mut sets = vec![keys.iter().map(col).collect(), vec![col("c0")], vec![]];
        if width == 8 {
            sets.push(vec![]);
        }
        let grouping = LogicalExpr::GroupingSet(GroupingSet::GroupingSets(sets));
        for k in [1_i64, 2] {
            let outer = ctx
                .sql(&format!("SELECT * FROM (VALUES ({k})) o(k)"))
                .await?
                .into_unoptimized_plan();
            let field = Arc::clone(outer.schema().qualified_field(0).1);
            let capture =
                LogicalExpr::OuterReferenceColumn(field, Column::new(Some("o"), "k"));
            // Only the empty sets emit an ID when the filter has no matches.
            let expected = if k == 1 {
                &expected[..]
            } else {
                &expected[2..]
            };
            for (correlated, key) in [(false, lit(k)), (true, capture.clone())] {
                let inner = LogicalPlanBuilder::from(input.clone())
                    .filter(col("i.k").eq(key))?
                    .aggregate(vec![grouping.clone()], Vec::<LogicalExpr>::new())?
                    .project(vec![col(Aggregate::INTERNAL_GROUPING_ID)])?
                    .build()?;
                let plan = if correlated {
                    LogicalPlanBuilder::from(outer.clone())
                        .cross_join(LogicalPlan::Subquery(Subquery {
                            subquery: Arc::new(inner),
                            outer_ref_columns: vec![capture.clone()],
                            spans: Default::default(),
                        }))?
                        .project(vec![col(Aggregate::INTERNAL_GROUPING_ID)])?
                        .build()?
                } else {
                    inner
                };
                let rows = ctx.execute_logical_plan(plan).await?.collect().await?;
                let mut actual = vec![];
                for batch in rows {
                    for row in 0..batch.num_rows() {
                        actual.push(ScalarValue::try_from_array(batch.column(0), row)?);
                    }
                }
                actual.sort_by(|a, b| a.partial_cmp(b).unwrap());
                assert_eq!(
                    actual, expected,
                    "{width} columns, k={k}, correlated={correlated}"
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn grouping_budget_counts_reordered_sets() -> DFResult<()> {
    let ctx = enabled();
    for correlated in [false, true] {
        let filter = if correlated { "WHERE i.b = o.k" } else { "" };
        let mut sql = format!(
            "SELECT GROUPING(a,h) AS g, COUNT(*) AS n
             FROM (VALUES (CAST(NULL AS BIGINT),2,3,4,5,6,7,8)) i(a,b,c,d,e,f,g,h)
             {filter} GROUP BY GROUPING SETS ((a,b,c,d,e,f,g,h), (a,b), (b,a))"
        );
        if correlated {
            sql =
                format!("SELECT s.* FROM (VALUES (2)) o(k) CROSS JOIN LATERAL ({sql}) s");
        }
        let rows = run(&ctx, &sql).await?;
        datafusion::assert_batches_sorted_eq!(
            [
                "+---+---+",
                "| g | n |",
                "+---+---+",
                "| 0 | 1 |",
                "| 1 | 1 |",
                "| 1 | 1 |",
                "+---+---+"
            ],
            &rows
        );
    }
    Ok(())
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
