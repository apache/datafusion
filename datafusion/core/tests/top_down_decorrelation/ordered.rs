// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;

fn enabled() -> SessionContext {
    let mut config = SessionConfig::new()
        .with_batch_size(2)
        .with_target_partitions(4);
    config.options_mut().optimizer.enable_top_down_decorrelation = true;
    SessionContext::new_with_config(config)
}

async fn rows(ctx: &SessionContext, sql: &str) -> DFResult<Vec<Vec<String>>> {
    let mut result = Vec::new();
    for batch in ctx.sql(sql).await?.collect().await? {
        for row in 0..batch.num_rows() {
            result.push(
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
    Ok(result)
}

#[tokio::test]
async fn independent_projection_items_keep_their_own_bindings() -> DFResult<()> {
    let ctx = enabled();
    let input = "(VALUES (1, 2), (1, 2), (2, 1), (NULL, 1)) o(x, y)";
    let top = "(SELECT v FROM (VALUES (1, 10), (1, 11), (2, 20)) i(k, v)
                WHERE i.k = o.x ORDER BY v DESC LIMIT 1)";
    for projection in [
        format!("{top} AS n, 7 AS m"),
        format!("{top} AS n, (SELECT 7) AS m"),
        format!("(SELECT 7) AS m, {top} AS n"),
    ] {
        let sql = format!(
            "SELECT x, n, m FROM (SELECT x, {projection} FROM {input}) p ORDER BY x"
        );
        assert_eq!(
            rows(&ctx, &sql).await?,
            [
                ["1", "11", "7"],
                ["1", "11", "7"],
                ["2", "20", "7"],
                ["NULL", "NULL", "7"]
            ],
            "{projection}"
        );
    }

    let guarded = "CASE WHEN o.y = 1 THEN -1 ELSE
        (SELECT v FROM (VALUES (1, 4), (1, 5), (2, 6)) i(k, v) WHERE i.k = o.y) END";
    let sql = format!(
        "SELECT o.x, {top} + (SELECT 7) AS n, o.m FROM
            (SELECT y, {guarded} AS m, x FROM {input}) o ORDER BY o.x"
    );
    assert_eq!(
        rows(&ctx, &sql).await?,
        [
            ["1", "18", "6"],
            ["1", "18", "6"],
            ["2", "27", "-1"],
            ["NULL", "NULL", "-1"]
        ]
    );
    let error = rows(&ctx, &sql.replace("o.y = 1", "o.y = 2"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("more than one row"), "{error}");
    Ok(())
}

#[tokio::test]
async fn independent_projection_preserves_non_nullable_results() -> DFResult<()> {
    let ctx = enabled();
    ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
        .await?;
    let sql = "WITH s AS MATERIALIZED (SELECT * FROM (VALUES (1), (1), (2)) t(k))
        SELECT o.x, EXISTS (SELECT 1 FROM s WHERE k = o.x OFFSET 1) AS found,
               (SELECT count(*) FROM s WHERE k = o.x) AS n,
               CASE WHEN o.x = 1 THEN 0 ELSE (SELECT k FROM s WHERE k = o.x) END AS v
        FROM (VALUES (1), (2), (3)) o(x) ORDER BY x";
    assert_eq!(
        rows(&ctx, sql).await?,
        [
            ["1", "true", "2", "0"],
            ["2", "false", "1", "2"],
            ["3", "false", "0", "NULL"]
        ]
    );
    Ok(())
}

#[tokio::test]
async fn independent_projection_keeps_the_filter_input() -> DFResult<()> {
    let ctx = enabled();
    let sql = "SELECT o.x,
               (SELECT x FROM (VALUES (1), (2)) o(x) WHERE o.x = 1) AS shadowed,
               (SELECT x FROM (VALUES (1), (2), (3)) i(x)
                WHERE i.x <= o.x ORDER BY x DESC LIMIT 1) AS top
        FROM (VALUES (1), (2), (3), (NULL)) o(x)
        WHERE EXISTS (SELECT 1 FROM (VALUES (1), (3)) k(x) WHERE k.x = o.x)
        ORDER BY o.x";
    assert_eq!(rows(&ctx, sql).await?, [["1", "1", "1"], ["3", "1", "3"]]);
    Ok(())
}

#[tokio::test]
async fn scalar_bodies_use_only_selected_bindings() -> DFResult<()> {
    let ctx = enabled();
    let source = "(VALUES (1, 9), (2, 7), (2, 8), (NULL, 4)) i(k, v)";
    let scalar = format!("(SELECT v FROM {source} WHERE i.k IS NOT DISTINCT FROM o.x)");
    let sql = format!(
        "SELECT o.x, {scalar} AS v,
            CASE WHEN o.y > 0 THEN
                (SELECT v FROM {source} WHERE i.k = o.y ORDER BY v + o.y OFFSET 1)
            END AS second
         FROM (VALUES (1,2), (1,2), (2,1), (3,1), (NULL,2)) o(x,y)
         WHERE o.x IS DISTINCT FROM 2 ORDER BY o.x"
    );
    assert_eq!(
        rows(&ctx, &sql).await?,
        [
            ["1", "9", "8"],
            ["1", "9", "8"],
            ["3", "NULL", "NULL"],
            ["NULL", "4", "8"]
        ]
    );
    let err = rows(&ctx, &sql.replace("DISTINCT FROM 2", "DISTINCT FROM 3"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("more than one row"), "{err}");
    Ok(())
}

#[tokio::test]
async fn scalar_bodies_run_before_aggregation() -> DFResult<()> {
    let ctx = enabled();
    let scalar = "(SELECT v FROM (VALUES (1, 10), (1, 20), (2, 4)) i(k,v)
                   WHERE i.k = o.x QUALIFY row_number() OVER (ORDER BY v DESC) = 1)";
    let sql = format!(
        "SELECT sum({scalar}) AS s, count(*) FILTER (WHERE {scalar} > 5) AS n
         FROM (VALUES (1), (1), (2), (NULL)) o(x)"
    );
    assert_eq!(rows(&ctx, &sql).await?, [["44", "2"]]);
    Ok(())
}

#[tokio::test]
async fn ordered_bodies_after_an_independent_filter() -> DFResult<()> {
    let ctx = enabled();
    let values = "(VALUES (1, 10), (1, 11), (2, 20)) i(k,v)";
    let sql = format!(
        "SELECT o.x,
               (SELECT v FROM {values} WHERE i.k = o.x ORDER BY v DESC LIMIT 1) AS v,
               EXISTS (SELECT v FROM {values} WHERE i.k = o.x OFFSET 1) AS more,
               11 IN (SELECT v FROM {values} WHERE i.k = o.x ORDER BY v LIMIT 1) AS first
         FROM (VALUES (1), (2), (3)) o(x) WHERE o.x IN (1, 3) ORDER BY o.x"
    );
    assert_eq!(
        rows(&ctx, &sql).await?,
        [
            ["1", "11", "true", "false"],
            ["3", "NULL", "false", "false"]
        ]
    );
    Ok(())
}

#[tokio::test]
async fn scalar_join_binds_its_condition_before_null_extension() -> DFResult<()> {
    let ctx = enabled();
    let sql = "SELECT o.x, (
                  SELECT coalesce(j.v, -1) FROM (VALUES (1)) i(id)
                  LEFT JOIN (VALUES (1,1,7), (1,2,8), (1,2,9)) j(id,k,v)
                    ON i.id = j.id AND j.k = o.x
               ) AS matched
               FROM (VALUES (1), (3), (NULL)) o(x) ORDER BY o.x";
    assert_eq!(
        rows(&ctx, sql).await?,
        [["1", "7"], ["3", "-1"], ["NULL", "-1"]]
    );
    assert_eq!(
        rows(&ctx, &sql.replace("LEFT JOIN", "JOIN")).await?,
        [["1", "7"], ["3", "NULL"], ["NULL", "NULL"]]
    );
    let error = rows(&ctx, &sql.replace("(3)", "(2)")).await.unwrap_err();
    assert!(error.to_string().contains("more than one row"), "{error}");
    Ok(())
}

#[tokio::test]
async fn local_scalar_stays_with_the_exists_filter() -> DFResult<()> {
    let ctx = enabled();
    let lookup = "(SELECT j.k FROM (VALUES (1)) j(k) WHERE j.k = i.k) IS NOT NULL";
    for filter in [
        format!("i.k = o.x AND {lookup}"),
        format!("CASE WHEN {lookup} THEN i.k = o.x ELSE false END"),
    ] {
        let sql = format!(
            "SELECT CASE WHEN ask THEN EXISTS (
                 SELECT 1 FROM (VALUES (1), (2)) i(k) WHERE {filter}
             ) ELSE false END AS answer
             FROM (VALUES (1, true), (2, true), (3, false)) o(x,ask) ORDER BY o.x"
        );
        assert_eq!(rows(&ctx, &sql).await?, [["true"], ["false"], ["false"]]);
    }
    Ok(())
}

#[tokio::test]
async fn ordered_bodies_with_nested_subqueries() -> DFResult<()> {
    let ctx = enabled();
    let inner = "SELECT i.k FROM generate_series(1, 3) i(k) WHERE i.k <= o.x
                 AND EXISTS (SELECT 1 FROM (VALUES (1), (3)) j(k) WHERE j.k=i.k)
                 ORDER BY i.k DESC LIMIT 1";
    let sql = format!(
        "SELECT o.x, CASE WHEN o.x > 0 THEN ({inner}) END AS v
         FROM (VALUES (1), (2), (3)) o(x) ORDER BY o.x"
    );
    assert_eq!(
        rows(&ctx, &sql).await?,
        [["1", "1"], ["2", "1"], ["3", "3"]]
    );
    Ok(())
}

#[tokio::test]
async fn independent_scalar_probe_over_an_ordered_body() -> DFResult<()> {
    let ctx = enabled();
    let sql = "SELECT o.x, (SELECT 11) IN (
                  SELECT v FROM (VALUES (1, 10), (1, 11), (2, NULL)) i(k,v)
                  WHERE i.k = o.x ORDER BY v DESC LIMIT 1
               ) AS flag FROM (VALUES (1), (2), (3)) o(x) ORDER BY o.x";
    assert_eq!(
        rows(&ctx, sql).await?,
        [["1", "true"], ["2", "NULL"], ["3", "false"]]
    );
    Ok(())
}

#[tokio::test]
async fn comparison_probe_needs_a_candidate() -> DFResult<()> {
    let ctx = enabled();
    for (op, empty, hit) in [
        ("IN", "false", "true"),
        ("NOT IN", "true", "false"),
        ("< ANY", "false", "true"),
        ("> ALL", "true", "false"),
    ] {
        let sql = format!(
            "SELECT CASE WHEN ask THEN (10 / o.d) {op} (
                 SELECT i.v FROM (VALUES (1, 5), (1, 6), (2, NULL), (3, 5)) i(k, v)
                 WHERE i.k = o.k
             ) ELSE false END AS flag
             FROM (VALUES (0, 0, true), (1, 2, true), (1, 2, true),
                          (2, 1, true), (3, 0, false)) o(k, d, ask)
             ORDER BY o.k"
        );
        assert_eq!(
            rows(&ctx, &sql).await?,
            [[empty], [hit], [hit], ["NULL"], ["false"]],
            "{sql}"
        );
        let count = sql.replace("SELECT i.v", "SELECT count(*)");
        let error = rows(&ctx, &count).await.unwrap_err();
        assert!(error.to_string().contains("Divide by zero"), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn scalar_bodies_in_membership_probes_keep_their_guards() -> DFResult<()> {
    let ctx = enabled();
    let query = "(SELECT v FROM (VALUES (1, 10), (1, 11), (2, 20), (3, NULL)) d(k,v)
                  WHERE k = o.y)";
    let probe = "(SELECT v FROM (VALUES (1, 11), (2, 20), (2, 21)) p(k,v)
                  WHERE k = o.x ORDER BY v)";
    for op in ["IN", "= ANY"] {
        let sql = format!(
            "SELECT CASE WHEN o.y = 2 THEN false ELSE {probe} {op} {query} END AS flag
             FROM (VALUES (1,1), (2,2), (1,3), (NULL,4), (2,5)) o(x,y) ORDER BY o.y"
        );
        assert_eq!(
            rows(&ctx, &sql).await?,
            [["true"], ["false"], ["NULL"], ["false"], ["false"]]
        );
        let err = rows(&ctx, &sql.replace("o.y = 2", "o.y = 1"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("more than one row"), "{err}");
    }
    Ok(())
}

#[tokio::test]
async fn window_membership_stays_in_its_binding() -> DFResult<()> {
    let ctx = enabled();
    for sql in [
        "CREATE TABLE o (k INT)",
        "INSERT INTO o VALUES (1), (2), (5)",
        "CREATE TABLE i (id INT, y INT)",
        "INSERT INTO i VALUES (1, 1), (2, 2)",
    ] {
        ctx.sql(sql).await?.collect().await?;
    }
    for (sql, expected) in [
        (
            "SELECT o.k FROM o WHERE o.k IN (SELECT i.y FROM i WHERE i.y = o.k QUALIFY row_number() OVER (ORDER BY i.id) = 1) ORDER BY o.k",
            &[["1"], ["2"]][..],
        ),
        (
            "SELECT o.k FROM o WHERE o.k NOT IN (SELECT i.y FROM i WHERE i.y = o.k QUALIFY row_number() OVER (ORDER BY i.id) = 1) ORDER BY o.k",
            &[["5"]][..],
        ),
        (
            "SELECT o.k FROM o WHERE o.k IN (SELECT i.y FROM i WHERE i.y = o.k QUALIFY count(*) OVER () = 1) ORDER BY o.k",
            &[["1"], ["2"]][..],
        ),
        (
            "SELECT o.k FROM o WHERE o.k IN (SELECT i.y FROM (SELECT i.y, row_number() OVER (ORDER BY i.id) AS rn FROM i WHERE i.y = o.k) AS i WHERE i.rn = 1) ORDER BY o.k",
            &[["1"], ["2"]][..],
        ),
    ] {
        let mut actual = rows(&ctx, sql).await?;
        actual.sort();
        assert_eq!(actual, expected, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn offset_consumers_test_per_binding_emptiness() -> DFResult<()> {
    let ctx = enabled();
    for sql in [
        "CREATE TABLE t1 (k INT)",
        "INSERT INTO t1 VALUES (1), (2), (3)",
        "CREATE TABLE t2 (v INT)",
        "INSERT INTO t2 VALUES (1), (1), (3)",
    ] {
        ctx.sql(sql).await?.collect().await?;
    }
    for (sql, expected) in [
        (
            "SELECT k FROM t1 WHERE EXISTS (SELECT * FROM t2 WHERE t2.v = t1.k OFFSET 1)",
            &[["1"]][..],
        ),
        (
            "SELECT k FROM t1 WHERE NOT EXISTS (SELECT * FROM t2 WHERE t2.v = t1.k OFFSET 1)",
            &[["2"], ["3"]][..],
        ),
    ] {
        let mut actual = rows(&ctx, sql).await?;
        actual.sort();
        assert_eq!(actual, expected, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn ordered_slice_uses_both_lexical_scopes() -> DFResult<()> {
    let ctx = enabled();
    for sql in [
        "CREATE TABLE o (k INT)",
        "INSERT INTO o VALUES (1), (2)",
        "CREATE TABLE l (id INT, ts INT)",
        "INSERT INTO l VALUES (1, 10)",
        "CREATE TABLE r (ts INT, val INT)",
        "INSERT INTO r VALUES (5, 1), (8, 2)",
    ] {
        ctx.sql(sql).await?.collect().await?;
    }
    let sql = "SELECT o.k, s.rts FROM o, LATERAL (
  SELECT m.ts AS rts FROM l LEFT JOIN LATERAL (
    SELECT r2.ts FROM (SELECT * FROM r WHERE r.val = o.k) r2
    WHERE l.ts >= r2.ts ORDER BY r2.ts DESC LIMIT 1) m ON true) s
ORDER BY o.k";
    assert_eq!(rows(&ctx, sql).await?, [["1", "5"], ["2", "8"]]);
    Ok(())
}

#[tokio::test]
async fn display_expressions_keep_the_ordered_membership_result() -> DFResult<()> {
    let ctx = enabled();
    for sql in [
        "CREATE TABLE o AS SELECT * FROM (VALUES (1::INT), (2), (5)) t(k)",
        "CREATE TABLE i AS SELECT * FROM (VALUES (1::INT, 1::INT), (2, 2)) t(id, y)",
    ] {
        ctx.sql(sql).await?.collect().await?;
    }
    let filter = "FROM o WHERE o.k IN (
        SELECT i.y FROM i WHERE i.y = o.k
        QUALIFY row_number() OVER (ORDER BY i.id) = 1
    )";
    assert_eq!(
        rows(&ctx, &format!("SELECT o.k, ABS(o.k) {filter} ORDER BY o.k")).await?,
        [["1", "1"], ["2", "2"]],
    );
    let mut actual =
        rows(&ctx, &format!("SELECT o.k {filter} ORDER BY random()")).await?;
    actual.sort();
    assert_eq!(actual, [["1"], ["2"]]);
    Ok(())
}

#[tokio::test]
async fn raw_sort_fetch_selects_each_bindings_first_row() -> DFResult<()> {
    use datafusion::logical_expr::{LogicalPlanBuilder, in_subquery};

    let ctx = enabled();
    let outer = ctx
        .sql("SELECT * FROM (VALUES (1, 10), (1, 11), (2, 20), (2, 21)) o(k, v)")
        .await?;
    let inner = ctx.sql("SELECT * FROM (VALUES (10, 1, NULL), (11, 1, 5), (20, 2, 8), (21, 2, 3)) i(v, k, sk)").await?;
    let capture = LogicalExpr::OuterReferenceColumn(
        Arc::clone(outer.schema().field(0)),
        Column::from_qualified_name("o.k"),
    );
    let candidate = inner
        .filter(col("i.k").eq(capture))?
        .select(vec![col("i.v")])?;
    let candidate = LogicalPlanBuilder::from(candidate.into_unoptimized_plan())
        .sort_with_limit([col("i.sk").sort(false, true)], Some(1))?
        .build()?;
    let dataframe = outer
        .filter(in_subquery(col("o.v"), Arc::new(candidate)))?
        .sort(vec![col("o.k").sort(true, false)])?;

    let state = ctx.state();
    let analyzed = state.analyzer().execute_and_check(
        dataframe.logical_plan().clone(),
        state.config_options(),
        |_, _| {},
    )?;
    assert!(
        analyzed.exists(|node| Ok(matches!(node, LogicalPlan::Window(window)
        if window.window_expr[0].to_string().contains("PARTITION BY"))))?,
        "{}",
        analyzed.display_indent()
    );
    datafusion::assert_batches_eq!(
        [
            "+---+----+",
            "| k | v  |",
            "+---+----+",
            "| 1 | 10 |",
            "| 2 | 20 |",
            "+---+----+",
        ],
        &dataframe.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn zero_raw_sort_fetch_does_not_demand_a_join_operand() -> DFResult<()> {
    use datafusion::logical_expr::LogicalPlanBuilder;
    use datafusion::prelude::DataFrame;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let ctx = enabled();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    ctx.register_udf(create_udf(
        "record_operand",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(move |args| {
            let values = ColumnarValue::values_to_arrays(args)?;
            observed.fetch_add(values[0].len(), Ordering::Relaxed);
            Ok(args[0].clone())
        }),
    ));
    let original = ctx
        .sql(
            "SELECT o.k, j.lt FROM (VALUES (0), (0), (1)) o(k)
         CROSS JOIN LATERAL (
             SELECT l.ts AS lt, r.ts AS rt
             FROM (SELECT record_operand(x) AS ts FROM (VALUES (8), (10)) v(x)) l
             LEFT JOIN (SELECT ts FROM (VALUES (7, 0), (9, 1)) r(ts,k) WHERE r.k = o.k) r
             ON l.ts >= r.ts
         ) j",
        )
        .await?
        .into_unoptimized_plan();
    let plan = LogicalPlanBuilder::from(original)
        .sort_with_limit([col("lt").sort(true, false)], Some(0))?
        .build()?;
    let rows = DataFrame::new(ctx.state(), plan)
        .collect()
        .await?
        .iter()
        .map(|batch| batch.num_rows())
        .sum::<usize>();
    assert_eq!((rows, calls.load(Ordering::Relaxed)), (0, 0));
    Ok(())
}

#[tokio::test]
async fn slice_bounds_follow_the_limit_scope() -> DFResult<()> {
    let ctx = enabled();
    let sql = "SELECT o.k, (
        SELECT i.v FROM (VALUES (1, 8), (1, 9), (2, 5)) i(k, v)
        WHERE i.k = o.k
        ORDER BY i.v DESC LIMIT $1 OFFSET 2 - 1
    ) AS v FROM (VALUES (1), (2)) o(k) ORDER BY o.k";
    let frame = ctx
        .sql(sql)
        .await?
        .with_param_values(vec![ScalarValue::Int64(Some(1))])?;
    datafusion::assert_batches_eq!(
        [
            "+---+---+",
            "| k | v |",
            "+---+---+",
            "| 1 | 8 |",
            "| 2 |   |",
            "+---+---+",
        ],
        &frame.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn zero_fetch_removes_a_lateral_input_and_preserves_left_padding() -> DFResult<()> {
    let ctx = enabled();
    let subquery = "LATERAL (
        SELECT i.v FROM (VALUES (1, 7), (1, 7), (2, 9)) AS i(k, v)
        WHERE i.k = o.k
        LIMIT 2 - 2
    ) AS s";
    let prefix = "SELECT o.k, s.v FROM (VALUES (1), (2)) o(k)";
    assert!(
        rows(&ctx, &format!("{prefix} CROSS JOIN {subquery}"))
            .await?
            .is_empty()
    );
    assert_eq!(
        rows(
            &ctx,
            &format!("{prefix} LEFT JOIN {subquery} ON TRUE ORDER BY o.k"),
        )
        .await?,
        [["1", "NULL"], ["2", "NULL"]],
    );
    Ok(())
}

#[tokio::test]
async fn zero_fetch_checks_offset() -> DFResult<()> {
    let sql = "SELECT o.k FROM (VALUES (1)) o(k)
        WHERE EXISTS (SELECT 1 WHERE o.k = 1)
        LIMIT 0 OFFSET CAST('bad' AS BIGINT)";
    let error = rows(&enabled(), sql).await.unwrap_err().to_string();
    assert!(error.contains("Cannot cast string 'bad'"), "{error}");
    Ok(())
}

#[tokio::test]
async fn immutable_window_evaluator_is_not_moved_into_partial_demand() -> DFResult<()> {
    use arrow::array::ArrayRef;
    use datafusion::logical_expr::{PartitionEvaluator, create_udwf};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct CheckedWindow(Arc<AtomicUsize>);

    impl PartitionEvaluator for CheckedWindow {
        fn evaluate_all(&mut self, _: &[ArrayRef], _: usize) -> DFResult<ArrayRef> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Err(DataFusionError::Execution(
                "checked window evaluated".to_string(),
            ))
        }
    }

    let ctx = enabled();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    let window = create_udwf(
        "checked_window",
        DataType::Int64,
        Arc::new(DataType::Int64),
        Volatility::Immutable,
        Arc::new(move || Ok(Box::new(CheckedWindow(Arc::clone(&observed))))),
    );
    ctx.register_udwf(window.clone());
    let sql = "SELECT o.k, s.v FROM (VALUES (1), (2)) o(k)
        CROSS JOIN LATERAL (
            SELECT checked_window(i.v) OVER (ORDER BY i.v) AS v
            FROM (VALUES (1, 7), (1, 8), (2, 9)) i(k, v)
            WHERE i.k = o.k
        ) s
        LIMIT 1";
    let state = ctx.state();
    let analyzed = state.analyzer().execute_and_check(
        state.create_logical_plan(sql).await?,
        state.config_options(),
        |_, _| {},
    )?;
    assert!(
        analyzed.exists(|plan| Ok(matches!(plan, LogicalPlan::Subquery(_))))?,
        "{}",
        analyzed.display_indent()
    );
    assert!(
        rows(&ctx, &sql.replace("LIMIT 1", "LIMIT 0"))
            .await?
            .is_empty()
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let mut config = SessionConfig::new()
        .with_batch_size(2)
        .with_target_partitions(4);
    config.options_mut().optimizer.enable_top_down_decorrelation = false;
    let released = SessionContext::new_with_config(config);
    released.register_udwf(window);
    let enabled_error = rows(&ctx, sql).await.unwrap_err().to_string();
    let enabled_calls = calls.swap(0, Ordering::Relaxed);
    let released_error = rows(&released, sql).await.unwrap_err().to_string();
    assert!(
        released_error.contains("checked window evaluated"),
        "{released_error}"
    );
    assert_eq!(
        (enabled_error, enabled_calls),
        (released_error, calls.load(Ordering::Relaxed))
    );
    Ok(())
}
