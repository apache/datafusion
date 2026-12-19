// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::catalog::{
    MemTable, TableFunctionArgs, TableFunctionImpl, TableProvider,
};
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::displayable;

use super::{DECORRELATION_OPTION, DFResult, SessionConfig, SessionContext};

fn enabled() -> DFResult<SessionContext> {
    let mut config = SessionConfig::new()
        .with_batch_size(2)
        .with_target_partitions(1);
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    Ok(SessionContext::new_with_config(config))
}

#[tokio::test]
async fn integer_series_per_row() -> DFResult<()> {
    let ctx = enabled()?;
    let frame = ctx
        .sql(
            "SELECT o.id, g.value, g.ordinal
        FROM (VALUES (1, 0, 6, 3), (2, 6, 0, -3), (3, 1, 0, 1), (4, NULL, 5, 1))
          o(id, start_value, stop_value, delta)
        LEFT JOIN LATERAL generate_series(o.start_value, o.stop_value, o.delta)
          WITH ORDINALITY g(value, ordinal) ON TRUE
        ORDER BY o.id, g.ordinal",
        )
        .await?;
    let batches = frame.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+----+-------+---------+",
            "| id | value | ordinal |",
            "+----+-------+---------+",
            "| 1  | 0     | 1       |",
            "| 1  | 3     | 2       |",
            "| 1  | 6     | 3       |",
            "| 2  | 6     | 1       |",
            "| 2  | 3     | 2       |",
            "| 2  | 0     | 3       |",
            "| 3  |       |         |",
            "| 4  |       |         |",
            "+----+-------+---------+",
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn unnest_per_row() -> DFResult<()> {
    let ctx = enabled()?;
    let batches = ctx.sql("SELECT o.id, u.value, u.ordinal
        FROM (VALUES (1, ARRAY[5, NULL, 5]), (2, ARRAY[]::INTEGER[]), (3, NULL::INTEGER[]))
          o(id, elements)
        LEFT JOIN LATERAL unnest(o.elements) WITH ORDINALITY u(value, ordinal) ON TRUE
        ORDER BY o.id, u.ordinal").await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+----+-------+---------+",
            "| id | value | ordinal |",
            "+----+-------+---------+",
            "| 1  | 5     | 1       |",
            "| 1  |       | 2       |",
            "| 1  | 5     | 3       |",
            "| 2  |       |         |",
            "| 3  |       |         |",
            "+----+-------+---------+",
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn skipped_series_instance() -> DFResult<()> {
    let ctx = enabled()?;
    let frame = ctx
        .sql(
            "SELECT o.id, CASE WHEN o.requested THEN (
            SELECT count(*) FROM generate_series(0, o.stop, o.stride)
        ) END AS n
        FROM (VALUES (1, true, 2, 1), (2, false, 2, 0), (3, true, 2, -1))
          o(id, requested, stop, stride) ORDER BY o.id",
        )
        .await?;
    let sql = datafusion::sql::unparser::plan_to_sql(frame.logical_plan())?.to_string();
    for query in [frame, ctx.sql(&sql).await?] {
        let batches = query.collect().await?;
        datafusion::assert_batches_eq!(
            [
                "+----+---+",
                "| id | n |",
                "+----+---+",
                "| 1  | 3 |",
                "| 2  |   |",
                "| 3  | 0 |",
                "+----+---+",
            ],
            &batches
        );
    }
    Ok(())
}

#[tokio::test]
async fn enormous_series_only_opens_demanded_instances() -> DFResult<()> {
    let ctx = enabled()?;
    let frame = ctx.sql("SELECT g.v
        FROM (VALUES (9223372036854775807::BIGINT, 1::BIGINT), (8, 0)) o(stop_value, stride)
        CROSS JOIN LATERAL generate_series(1::BIGINT, stop_value, stride) g(v)
        LIMIT 2").await?;
    let plan = frame.clone().create_physical_plan().await?;
    assert!(
        displayable(plan.as_ref())
            .indent(false)
            .to_string()
            .contains("TableFunctionExpansionExec: GenerateSeries")
    );
    let optimized = ctx.state().optimize(frame.logical_plan())?;
    let unparse = datafusion::sql::unparser::plan_to_sql;
    let original_sql = unparse(frame.logical_plan())?.to_string();
    let optimized_sql = unparse(&optimized)?.to_string();
    for query in [
        frame,
        ctx.sql(&original_sql).await?,
        ctx.sql(&optimized_sql).await?,
    ] {
        let batches = tokio::time::timeout(Duration::from_secs(5), query.collect())
            .await
            .expect("the caller only requests a prefix")?;
        assert_eq!(first_column(&batches)?, [1, 2]);
    }
    Ok(())
}

#[tokio::test]
async fn left_expansion_filters_before_padding_and_after_ordinality() -> DFResult<()> {
    let ctx = enabled()?;
    let batches = ctx
        .sql(
            "SELECT o.id, u.v, u.n
        FROM (VALUES (1, ARRAY[5, 7]), (2, ARRAY[4, 8])) o(id, items)
        LEFT JOIN UNNEST(items) WITH ORDINALITY u(v, n) ON u.v = 7
        ORDER BY o.id",
        )
        .await?
        .collect()
        .await?;
    datafusion::assert_batches_eq!(
        [
            "+----+---+---+",
            "| id | v | n |",
            "+----+---+---+",
            "| 1  | 7 | 2 |",
            "| 2  |   |   |",
            "+----+---+---+",
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn filtered_limit_does_not_evaluate_past_the_match() -> DFResult<()> {
    let ctx = enabled()?;
    let batches = ctx
        .sql(
            "SELECT g.v
        FROM (VALUES (8)) o(stop_value)
        JOIN LATERAL generate_series(0, o.stop_value) g(v)
          ON CASE WHEN g.v = 0 THEN FALSE WHEN g.v = 1 THEN TRUE
                  ELSE CAST(concat('skip ', g.v) AS BIGINT) = 0 END
        LIMIT 1",
        )
        .await?
        .collect()
        .await?;
    assert_eq!(first_column(&batches)?, [1]);
    Ok(())
}

#[tokio::test]
async fn native_series_types_and_bounds() -> DFResult<()> {
    let ctx = enabled()?;
    let batches = ctx
        .sql(
            "SELECT g.v
        FROM (VALUES (9223372036854775805::BIGINT, 9223372036854775807::BIGINT, 2),
                     ('-9223372036854775806'::BIGINT, '-9223372036854775808'::BIGINT, -2))
          o(start_value, stop_value, stride)
        CROSS JOIN LATERAL generate_series(o.start_value, o.stop_value, o.stride) g(v)
        ORDER BY g.v",
        )
        .await?
        .collect()
        .await?;
    assert_eq!(
        first_column(&batches)?,
        [i64::MIN, i64::MIN + 2, i64::MAX - 2, i64::MAX]
    );

    let batches = ctx.sql("SELECT CAST(g.ts AS DATE) AS day, g.n
        FROM (VALUES (DATE '2026-01-03', DATE '2026-01-01', INTERVAL '-1 day')) o(start_day, stop_day, stride)
        CROSS JOIN LATERAL generate_series(o.start_day, o.stop_day, o.stride) WITH ORDINALITY g(ts, n)
        ORDER BY g.n").await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+------------+---+",
            "| day        | n |",
            "+------------+---+",
            "| 2026-01-03 | 1 |",
            "| 2026-01-02 | 2 |",
            "| 2026-01-01 | 3 |",
            "+------------+---+",
        ],
        &batches
    );
    Ok(())
}

fn first_column(batches: &[RecordBatch]) -> DFResult<Vec<i64>> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|i| {
                match ScalarValue::try_from_array(batch.column(0), i)? {
                    ScalarValue::Int64(Some(value)) => Ok(value),
                    value => datafusion::common::internal_err!(
                        "expected an integer, got {value}"
                    ),
                }
            })
        })
        .collect()
}

#[derive(Debug)]
struct CustomSeries {
    calls: Arc<Mutex<Vec<Vec<Expr>>>>,
    provider: Arc<MemTable>,
}

impl TableFunctionImpl for CustomSeries {
    fn call_with_args(
        &self,
        args: TableFunctionArgs<'_, '_>,
    ) -> DFResult<Arc<dyn TableProvider>> {
        self.calls.lock().unwrap().push(args.exprs().to_vec());
        Ok(Arc::clone(&self.provider) as Arc<dyn TableProvider>)
    }
}

#[tokio::test]
async fn resolved_function_registration() -> DFResult<()> {
    let ctx = enabled()?;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let batch = RecordBatch::try_from_iter([(
        "value",
        Arc::new(Int64Array::from(vec![9])) as _,
    )])?;
    let function = Arc::new(CustomSeries {
        calls: Arc::clone(&calls),
        provider: Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?),
    });
    ctx.register_udtf("Range", function.clone());
    ctx.register_udtf("MyRange", function);
    for (name, expected) in [
        ("Range", 9),
        ("MyRange", 9),
        (r#""MyRange""#, 9),
        ("LATERAL \"Range\"", 9),
        ("LATERAL Range", 1),
        ("RANGE", 1),
    ] {
        let sql = format!(
            "SELECT o.k FROM (VALUES (1), (9)) o(k) WHERE EXISTS
            (SELECT 1 FROM {name}(2) r WHERE r.value = o.k)"
        );
        let query = ctx.sql(&sql).await?;
        let rendered =
            datafusion::sql::unparser::plan_to_sql(query.logical_plan())?.to_string();
        for frame in [query, ctx.sql(&rendered).await?] {
            assert_eq!(
                first_column(&frame.collect().await?)?,
                [expected],
                "{sql} as {rendered}"
            );
        }
        assert_eq!(
            calls.lock().unwrap().len(),
            if expected == 9 { 2 } else { 0 }
        );
        calls.lock().unwrap().clear();
    }
    let quoted = ctx
        .sql(
            r#"SELECT o.k FROM (VALUES (1), (9)) o(k)
        WHERE EXISTS (SELECT 1 FROM LATERAL "Range"(2) WHERE "Range".value = o.k)"#,
        )
        .await?;
    assert_eq!(first_column(&quoted.collect().await?)?, [9]);
    calls.lock().unwrap().clear();
    ctx.sql("SET datafusion.sql_parser.enable_ident_normalization = false")
        .await?;
    for name in ["Range", "LATERAL Range"] {
        let batches = ctx
            .sql(&format!("SELECT * FROM {name}(2)"))
            .await?
            .collect()
            .await?;
        assert_eq!(first_column(&batches)?, [9]);
    }
    assert_eq!(calls.lock().unwrap().len(), 2);
    assert!(ctx.sql("SELECT * FROM RANGE(2)").await.is_err());
    Ok(())
}

#[tokio::test]
async fn resolved_function_error_is_final() -> DFResult<()> {
    #[derive(Debug)]
    struct Refuses;
    impl TableFunctionImpl for Refuses {
        fn call_with_args(
            &self,
            _: TableFunctionArgs<'_, '_>,
        ) -> DFResult<Arc<dyn TableProvider>> {
            datafusion::common::plan_err!("no readings")
        }
    }
    let ctx = enabled()?;
    ctx.register_udtf("Range", Arc::new(Refuses));
    let error = ctx.sql("SELECT * FROM Range(1)").await.unwrap_err();
    assert!(error.to_string().contains("no readings"), "{error}");
    let native = ctx.sql("SELECT * FROM range(1)").await?.collect().await?;
    assert_eq!(first_column(&native)?, [0]);
    Ok(())
}

#[tokio::test]
async fn overridden_native_name_retains_provider_and_dml_contracts() -> DFResult<()> {
    for enabled_flag in ["false", "true"] {
        let mut config = SessionConfig::new().with_target_partitions(1);
        config
            .options_mut()
            .set(DECORRELATION_OPTION, enabled_flag)?;
        let ctx = SessionContext::new_with_config(config);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![9]))],
        )?;
        let provider = Arc::new(MemTable::try_new(schema, vec![vec![batch]])?);
        ctx.register_table("owned", Arc::clone(&provider) as Arc<dyn TableProvider>)?;
        ctx.register_udtf(
            "generate_series",
            Arc::new(CustomSeries {
                calls: Arc::clone(&calls),
                provider,
            }),
        );

        let batches = ctx
            .sql("SELECT * FROM generate_series(3)")
            .await?
            .collect()
            .await?;
        assert_eq!(first_column(&batches)?, [9]);
        ctx.sql("INSERT INTO owned VALUES (10)")
            .await?
            .collect()
            .await?;
        let batches = ctx
            .sql(
                "SELECT g.value FROM (VALUES (2)) o(stop_value)
             CROSS JOIN LATERAL generate_series(o.stop_value) g ORDER BY g.value",
            )
            .await?
            .collect()
            .await?;
        assert_eq!(first_column(&batches)?, [9, 10]);
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(matches!(
            &calls[0][..],
            [Expr::Literal(ScalarValue::Int64(Some(3)), _)]
        ));
        assert!(
            matches!(&calls[1][..], [Expr::Column(column)] if column.name == "stop_value")
        );
    }
    Ok(())
}

#[tokio::test]
async fn list_expansion_omits_unused_outer_list() -> DFResult<()> {
    let ctx = enabled()?;
    let frame = ctx
        .sql(
            "SELECT u.value FROM (VALUES (ARRAY[4, 6, 8])) o(items)
        CROSS JOIN UNNEST(o.items) u(value)",
        )
        .await?;
    let plan = frame.clone().create_physical_plan().await?;
    let mut width = None;
    plan.apply(|node| {
        if node.name() == "TableFunctionExpansionExec" {
            width = Some(node.schema().fields().len());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(width, Some(1));
    assert_eq!(first_column(&frame.collect().await?)?, [4, 6, 8]);
    Ok(())
}

#[tokio::test]
async fn guarded_integer_keys_share_a_presence_lookup() -> DFResult<()> {
    use datafusion::physical_plan::collect;

    let ctx = enabled()?;
    ctx.sql("CREATE TABLE snapshot AS VALUES (-1), (-1), (1), (1), (NULL)")
        .await?
        .collect()
        .await?;
    for (key, null_hit) in [
        ("o.k % 3", false),
        ("o.k / -3", false),
        ("o.k % CAST(-3 AS BIGINT)", false),
        ("CASE WHEN o.k IS NULL THEN 1 ELSE o.k % 3 END", true),
    ] {
        let lookup = format!("SELECT true FROM snapshot WHERE column1 = {key}");
        let sql = format!(
            "SELECT o.k, CASE WHEN o.active THEN EXISTS ({lookup}) END AS hit
             FROM (VALUES (-4, true), (8, true), (4, false), (-4, true), (NULL, true)) o(k, active)"
        );
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let rows = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        datafusion::assert_batches_sorted_eq!(
            [
                "+----+-------+",
                "| k  | hit   |",
                "+----+-------+",
                &format!("|    | {null_hit:<5} |"),
                "| -4 | true  |",
                "| -4 | true  |",
                "| 4  |       |",
                "| 8  | false |",
                "+----+-------+",
            ],
            &rows
        );
        assert_eq!(
            scalar_lookup_metrics(&plan)?,
            (1, 4),
            "{sql}\n{}",
            displayable(plan.as_ref()).indent(false)
        );
        let scalar = sql.replace("EXISTS ", "");
        let plan = ctx.sql(&scalar).await?.create_physical_plan().await?;
        let error = collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .unwrap_err();
        datafusion::common::assert_contains!(error.to_string(), "more than one row");
        assert_eq!(scalar_lookup_metrics(&plan)?.0, 1);
    }
    Ok(())
}

#[tokio::test]
async fn lookup_probe_cannot_read_an_inner_column() -> DFResult<()> {
    let ctx = enabled()?;
    let rows = ctx
        .sql(
            "SELECT o.k, CASE WHEN o.k > 0 THEN NOT EXISTS (
                SELECT 1 FROM (VALUES (1), (2)) i(k) WHERE i.k = i.k + o.k % 3
             ) END AS hit FROM (VALUES (1), (3)) o(k)",
        )
        .await?
        .collect()
        .await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+-------+",
            "| k | hit   |",
            "+---+-------+",
            "| 1 | true  |",
            "| 3 | false |",
            "+---+-------+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn guarded_integer_keys_preserve_selected_errors() -> DFResult<()> {
    let ctx = enabled()?;
    for (key, message) in [
        ("o.k / -1", "Arithmetic overflow"),
        ("o.k % 0", "Divide by zero"),
        ("(o.k / 0) % 3", "Divide by zero"),
        ("1 % (o.k - o.k)", "Divide by zero"),
    ] {
        let sql = format!(
            "SELECT CASE WHEN o.active THEN EXISTS (
                SELECT 1 FROM (VALUES (1)) i(k) WHERE i.k = {key}
             ) END AS hit
             FROM (VALUES (CAST('-9223372036854775808' AS BIGINT), false),
                          (NULL, true)) o(k, active)"
        );
        let rows = ctx.sql(&sql).await?.collect().await?;
        datafusion::assert_batches_sorted_eq!(
            [
                "+-------+",
                "| hit   |",
                "+-------+",
                "|       |",
                "| false |",
                "+-------+"
            ],
            &rows
        );
        let selected = sql.replace("o.active", "NOT o.active");
        let error = ctx.sql(&selected).await?.collect().await.unwrap_err();
        datafusion::common::assert_contains!(error.to_string(), message);
    }
    Ok(())
}

#[tokio::test]
async fn guarded_snapshot_checks_cardinality_at_the_probe() -> DFResult<()> {
    let ctx = enabled()?;
    ctx.sql("CREATE TABLE snapshot AS VALUES (1, 11), (2, 21), (2, 22)")
        .await?
        .collect()
        .await?;
    let sql = |demand_duplicate| {
        format!(
        "SELECT CASE WHEN o.requested THEN (SELECT column2 FROM snapshot WHERE column1 = o.k)
        ELSE -1 END AS v FROM (VALUES (1, 1, true), (2, 1, true), (3, 2, {demand_duplicate}))
        o(id, k, requested) ORDER BY o.id")
    };
    let skipped = ctx.sql(&sql(false)).await?.collect().await?;
    assert_eq!(first_column(&skipped)?, [11, 11, -1]);
    let error = ctx.sql(&sql(true)).await?.collect().await.unwrap_err();
    datafusion::common::assert_contains!(
        error.to_string(),
        "Scalar subquery returned more than one row"
    );
    Ok(())
}

fn scalar_lookup_metrics(
    plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> DFResult<(usize, usize)> {
    let mut counts = (0, 0);
    plan.apply(|node| {
        if let Some(metrics) = node.metrics() {
            counts.0 += metrics
                .sum_by_name("scalar_lookup_builds")
                .map_or(0, |m| m.as_usize());
            counts.1 += metrics
                .sum_by_name("scalar_lookup_probes")
                .map_or(0, |m| m.as_usize());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(counts)
}

#[tokio::test]
async fn guarded_scalar_lookup_keeps_payload_null_and_cardinality_separate()
-> DFResult<()> {
    use datafusion::physical_plan::collect;

    let ctx = enabled()?;
    for inner in [
        "(VALUES (1::INT, NULL::BIGINT), (2::INT, 21), (7::INT, NULL), (7::INT, NULL),
            (NULL::INT, 70)) i(k, v)",
        "lookup_rows i",
    ] {
        if inner == "lookup_rows i" {
            ctx.sql(
                "CREATE TABLE lookup_rows AS SELECT * FROM (VALUES
                (1::INT, NULL::BIGINT), (2::INT, 21), (7::INT, NULL), (7::INT, NULL),
                (NULL::INT, 70)) t(k, v)",
            )
            .await?
            .collect()
            .await?;
        }
        let run = |active| {
            format!(
                "SELECT o.k, CASE WHEN o.active THEN (SELECT i.v FROM {inner} WHERE i.k = o.k)
                   ELSE -1 END AS v
                 FROM (VALUES (1::BIGINT, true), (2, true), (7, {active}), (8, true),
                    (NULL, true)) o(k, active)"
            )
        };
        let plan = ctx.sql(&run(false)).await?.create_physical_plan().await?;
        let rows = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        let plan_text = displayable(plan.as_ref()).indent(false).to_string();
        assert!(plan_text.contains("ScalarLookupExec"), "{plan_text}");
        assert_eq!(scalar_lookup_metrics(&plan)?, (1, 4), "{plan_text}");
        datafusion::assert_batches_sorted_eq!(
            [
                "+---+----+",
                "| k | v  |",
                "+---+----+",
                "|   |    |",
                "| 1 |    |",
                "| 2 | 21 |",
                "| 7 | -1 |",
                "| 8 |    |",
                "+---+----+",
            ],
            &rows
        );

        let plan = ctx.sql(&run(true)).await?.create_physical_plan().await?;
        let err = collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .unwrap_err();
        datafusion::common::assert_contains!(
            err.to_string(),
            "Scalar subquery returned more than one row"
        );
        assert_eq!(scalar_lookup_metrics(&plan)?.0, 1);
    }
    Ok(())
}

#[tokio::test]
async fn guarded_scalar_lookup_releases_partial_build_on_memory_limit() -> DFResult<()> {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::collect;

    let pool = Arc::new(GreedyMemoryPool::new(2048));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool.clone())
        .build_arc()?;
    let mut config = SessionConfig::new().with_target_partitions(1);
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    let payload = "value".repeat(512);
    ctx.sql(&format!(
        "CREATE TABLE lookup_rows AS VALUES (1, 'small'), (2, '{payload}')"
    ))
    .await?
    .collect()
    .await?;

    let plan = ctx.sql(
        "SELECT CASE WHEN o.active THEN (SELECT i.column2 FROM lookup_rows i WHERE i.column1 = o.k)
          ELSE '' END AS v FROM (VALUES (1, true), (2, true)) o(k, active)"
    ).await?.create_physical_plan().await?;
    let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    let actual = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                ScalarValue::try_from_array(batch.column(0), row)
                    .unwrap()
                    .to_string()
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, ["small", &payload]);
    assert_eq!(scalar_lookup_metrics(&plan)?, (1, 0));
    assert_eq!(pool.reserved(), 0);

    ctx.sql("CREATE TABLE snapshot AS SELECT * FROM generate_series(1, 64)")
        .await?
        .collect()
        .await?;
    let plan = ctx
        .sql(
            "SELECT CASE WHEN o.active THEN EXISTS (
                SELECT 1 FROM snapshot i WHERE i.value = o.k % 7
             ) END AS hit FROM (VALUES (1, true), (7, true), (8, false)) o(k, active)",
        )
        .await?
        .create_physical_plan()
        .await?;
    let rows = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+-------+",
            "| hit   |",
            "+-------+",
            "| false |",
            "| true  |",
            "|       |",
            "+-------+"
        ],
        &rows
    );
    assert_eq!(scalar_lookup_metrics(&plan)?, (1, 0));
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

#[tokio::test]
async fn guarded_scalar_lookup_promotes_late_and_shares_until_reset() -> DFResult<()> {
    use datafusion::physical_plan::ExecutionPlanProperties;
    use datafusion::physical_plan::execution_plan::reset_plan_states;
    use futures::TryStreamExt;

    let mut config = SessionConfig::new().with_target_partitions(2);
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    let ctx = SessionContext::new_with_config(config);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = |keys| {
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(keys))])
    };
    let outer = MemTable::try_new(
        Arc::clone(&schema),
        vec![
            vec![batch(vec![1])?, batch(vec![-1])?, batch(vec![2, 3])?],
            vec![batch(vec![3, 4])?],
        ],
    )?;
    ctx.register_table("probe_rows", Arc::new(outer))?;
    let plan = ctx
        .sql(
            "SELECT CASE WHEN o.k > 0 THEN
        (SELECT v FROM (VALUES (1::BIGINT, 10::BIGINT), (2, 20), (3, 30), (4, 40)) i(k, v)
         WHERE i.k = o.k)
        ELSE -1 END AS v FROM probe_rows o",
        )
        .await?
        .create_physical_plan()
        .await?;
    assert_eq!(plan.output_partitioning().partition_count(), 2);
    let mut first = plan.execute(0, ctx.task_ctx())?;
    assert_eq!(first_column(&[first.try_next().await?.unwrap()])?, [10]);
    assert_eq!(first_column(&[first.try_next().await?.unwrap()])?, [-1]);
    assert_eq!(scalar_lookup_metrics(&plan)?, (0, 0));
    let mut second = plan.execute(1, ctx.task_ctx())?;
    let (first_batch, second_batch) =
        futures::try_join!(first.try_next(), second.try_next())?;
    assert_eq!(first_column(&[first_batch.unwrap()])?, [20, 30]);
    assert_eq!(first_column(&[second_batch.unwrap()])?, [30, 40]);
    assert_eq!(scalar_lookup_metrics(&plan)?, (1, 4));
    drop((first, second));

    let plan = reset_plan_states(plan)?;
    let batches =
        datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    let mut values = first_column(&batches)?;
    values.sort_unstable();
    assert_eq!(values, [-1, 10, 20, 30, 30, 40]);
    assert_eq!(scalar_lookup_metrics(&plan)?.0, 1);
    Ok(())
}

#[tokio::test]
async fn guarded_scalar_lookup_excludes_unobserved_fallible_payloads() -> DFResult<()> {
    use datafusion::physical_plan::collect;

    let ctx = enabled()?;
    ctx.sql("CREATE TABLE lookup_rows AS VALUES (1, '10'), (2, '20'), (3, 'invalid')")
        .await?
        .collect()
        .await?;
    let sql = "SELECT CASE WHEN o.active THEN
        (SELECT CAST(i.column2 AS BIGINT) FROM lookup_rows i WHERE i.column1 = o.k)
        ELSE -1 END AS v FROM (VALUES (1, true), (2, true), (3, false)) o(k, active)";
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let plan_text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(!plan_text.contains("ScalarLookupExec"), "{plan_text}");
    assert_eq!(
        first_column(&collect(plan, ctx.task_ctx()).await?)?,
        [10, 20, -1]
    );
    Ok(())
}

#[tokio::test]
async fn guarded_scalar_lookup_uses_the_coerced_key_type() -> DFResult<()> {
    use datafusion::physical_plan::collect;

    let ctx = enabled()?;
    for (inner, outer) in [
        (
            "(1::BIGINT, 10::BIGINT), (2, 20), (4294967297, 40)",
            "(1::INT, true), (2::INT, true)",
        ),
        (
            "('042', 10::BIGINT), ('42', 20)",
            "('042', true), ('42', true)",
        ),
    ] {
        let plan = ctx
            .sql(&format!(
                "SELECT CASE WHEN o.active THEN
             (SELECT i.v FROM (VALUES {inner}) i(k, v) WHERE i.k = o.k)
             ELSE -1 END AS v FROM (VALUES {outer}) o(k, active)"
            ))
            .await?
            .create_physical_plan()
            .await?;
        assert_eq!(
            first_column(&collect(Arc::clone(&plan), ctx.task_ctx()).await?)?,
            [10, 20]
        );
        assert_eq!(scalar_lookup_metrics(&plan)?, (1, 2), "{inner}");
    }
    Ok(())
}

#[tokio::test]
async fn guarded_aggregate_ignores_unrequested_fallible_groups() -> DFResult<()> {
    let ctx = enabled()?;
    ctx.sql("CREATE TABLE lookup_rows AS VALUES (1, '10'), (1, '15'), (2, '20'), (3, 'invalid')")
        .await?.collect().await?;
    let rows = ctx
        .sql(
            "SELECT CASE WHEN o.active THEN
        (SELECT SUM(CAST(i.column2 AS BIGINT)) FROM lookup_rows i WHERE i.column1 = o.k)
        ELSE -1 END AS v FROM (VALUES (1, true), (2, true), (3, false)) o(k, active)",
        )
        .await?
        .collect()
        .await?;
    assert_eq!(first_column(&rows)?, [25, 20, -1]);
    Ok(())
}

#[tokio::test]
async fn file_scans_supply_distinct_bindings_and_per_binding_limits() -> DFResult<()> {
    use datafusion::logical_expr::LogicalPlan;

    let dir = tempfile::tempdir()?;
    for format in [
        "arrow",
        "csv",
        "json",
        #[cfg(feature = "parquet")]
        "parquet",
    ] {
        let ctx = enabled()?;
        let path = dir.path().join(format!("readings.{format}"));
        ctx.sql(&format!(
            "COPY (SELECT * FROM (VALUES (7,1),(9,3),(10,3),(11,4)) i(ts,v))
             TO '{}' STORED AS {format}",
            path.display()
        ))
        .await?
        .collect()
        .await?;
        ctx.sql(&format!(
            "CREATE EXTERNAL TABLE readings STORED AS {format} LOCATION '{}'",
            path.display()
        ))
        .await?;
        let frame = ctx
            .sql(
                "SELECT l.ts, r.ts AS chosen FROM readings l
             ASOF JOIN LATERAL (
                 SELECT i.ts FROM readings i WHERE i.v < l.v
                 ORDER BY i.ts DESC LIMIT 1
             ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY l.ts",
            )
            .await?;
        let plan = frame.clone().into_optimized_plan()?;
        let mut scans = 0;
        let mut shared = false;
        plan.apply(|node| {
            scans += usize::from(matches!(node, LogicalPlan::TableScan(_)));
            shared |= matches!(node, LogicalPlan::MaterializedCte(_));
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(shared && scans == 2, "{format}: {}", plan.display_indent());
        let expected = [
            "+----+--------+",
            "| ts | chosen |",
            "+----+--------+",
            "| 7  |        |",
            "| 9  | 7      |",
            "| 10 | 7      |",
            "| 11 | 10     |",
            "+----+--------+",
        ];
        datafusion::assert_batches_eq!(expected, &frame.collect().await?);
        let sql = datafusion::sql::unparser::plan_to_sql(&plan)?.to_string();
        ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
            .await?;
        datafusion::assert_batches_eq!(expected, &ctx.sql(&sql).await?.collect().await?);
    }
    Ok(())
}

#[tokio::test]
async fn finite_arrow_stream_file_supplies_a_grouping_set() -> DFResult<()> {
    let ctx = enabled()?;
    ctx.register_arrow(
        "input",
        "../datasource-arrow/tests/data/example_stream.arrow",
        Default::default(),
    )
    .await?;
    let batches = ctx
        .sql(
            "SELECT o.k FROM (VALUES (-1), (1), (1)) o(k)
         WHERE EXISTS (SELECT 1 FROM input i WHERE i.f0 = o.k GROUP BY ROLLUP(i.f0))
         ORDER BY o.k",
        )
        .await?
        .collect()
        .await?;
    assert_eq!(first_column(&batches)?, [-1, 1, 1]);
    Ok(())
}

#[cfg(feature = "avro")]
#[tokio::test]
async fn avro_reads_one_group_per_requested_key() -> DFResult<()> {
    let ctx = enabled()?;
    let testdata = datafusion::test_util::arrow_test_data();
    ctx.register_avro(
        "input",
        format!("{testdata}/avro/alltypes_plain.avro"),
        Default::default(),
    )
    .await?;
    let frame = ctx
        .sql(
            "SELECT (SELECT count(*) FROM input i WHERE i.id < o.k) AS n
         FROM (VALUES (0), (3), (3), (9)) o(k) ORDER BY n",
        )
        .await?;
    assert_eq!(first_column(&frame.collect().await?)?, [0, 3, 3, 8]);
    Ok(())
}

#[tokio::test]
async fn an_empty_domain_skips_the_failing_file_read() -> DFResult<()> {
    use datafusion::prelude::CsvReadOptions;

    let dir = tempfile::tempdir()?;
    let path = dir.path().join("bad.csv");
    std::fs::write(&path, "v\nbad_integer\n")?;
    let mut config = SessionConfig::new().with_collect_statistics(false);
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    config
        .options_mut()
        .set("datafusion.sql_parser.dialect", "PostgreSQL")?;
    let ctx = SessionContext::new_with_config(config);
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
    ctx.register_csv(
        "readings",
        path.to_str().unwrap(),
        CsvReadOptions::new().schema(&schema).has_header(true),
    )
    .await?;
    ctx.sql("CREATE TABLE requests AS VALUES (1), (2)").await?;
    let sql =
        "SELECT (SELECT count(*) FROM readings i WHERE i.v < o.column1) FROM requests o";
    let idle = ctx.sql(&format!("{sql} WHERE o.column1 > 10")).await?;
    let plan = idle.clone().into_optimized_plan()?;
    let reconstructed = datafusion::sql::unparser::plan_to_sql(&plan)?.to_string();
    for query in [idle, ctx.sql(&reconstructed).await?] {
        let rows = query.collect().await?;
        assert!(rows.iter().all(|batch| batch.num_rows() == 0));
    }
    let error = ctx.sql(sql).await?.collect().await.unwrap_err();
    assert!(error.to_string().contains("bad_integer"), "{error}");
    Ok(())
}

#[cfg(feature = "parquet")]
#[tokio::test]
async fn lateral_asof_reads_parquet_on_either_side() -> DFResult<()> {
    use datafusion::logical_expr::LogicalPlan;
    use datafusion::prelude::ParquetReadOptions;

    let dir = tempfile::tempdir()?;
    let files = [
        (
            "requests",
            "(VALUES (1,10,2),(2,10,4),(3,10,NULL)) l(id,ts,hi)",
        ),
        ("observations", "(VALUES (7,1),(9,3)) i(ts,v)"),
    ];
    for (table, rows) in files {
        let path = dir.path().join(format!("{table}.parquet"));
        enabled()?
            .sql(&format!(
                "COPY (SELECT * FROM {rows}) TO '{}' STORED AS PARQUET",
                path.display()
            ))
            .await?
            .collect()
            .await?;
    }
    for (partitions, batch_size) in [(4, 8192), (1, 1), (4, 2), (8, 128)] {
        let mut config = SessionConfig::new()
            .with_target_partitions(partitions)
            .with_batch_size(batch_size);
        config.options_mut().set(DECORRELATION_OPTION, "true")?;
        let ctx = SessionContext::new_with_config(config);
        for (table, rows) in files {
            let path = dir.path().join(format!("{table}.parquet"));
            ctx.register_parquet(
                table,
                path.to_str().unwrap(),
                ParquetReadOptions::default(),
            )
            .await?;
            ctx.sql(&format!("CREATE TABLE mem_{table} AS SELECT * FROM {rows}"))
                .await?
                .collect()
                .await?;
        }
        for (left, right) in [
            ("requests", "mem_observations"),
            ("mem_requests", "observations"),
            ("requests", "observations"),
        ] {
            let sql = format!(
                "SELECT l.id, r.ts FROM {left} l
                ASOF JOIN LATERAL (SELECT i.ts FROM {right} i WHERE i.v < l.hi) r
                MATCH_CONDITION (l.ts >= r.ts) ORDER BY l.id"
            );
            let frame = ctx.sql(&sql).await?;
            let plan = frame.clone().into_optimized_plan()?;
            assert_eq!(plan.schema(), frame.logical_plan().schema());
            let mut scans = vec![];
            let mut direct = 0;
            plan.apply(|node| {
                match node {
                    LogicalPlan::TableScan(scan) => {
                        scans.push(scan.table_name.to_string())
                    }
                    LogicalPlan::AsOfJoin(join) if !join.bounds.is_empty() => direct += 1,
                    LogicalPlan::MaterializedCte(_) => {
                        panic!("{}", plan.display_indent())
                    }
                    _ => {}
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            assert_eq!(scans, [left, right]);
            assert_eq!(direct, 1);
            datafusion::assert_batches_eq!(
                [
                    "+----+----+",
                    "| id | ts |",
                    "+----+----+",
                    "| 1  | 7  |",
                    "| 2  | 9  |",
                    "| 3  |    |",
                    "+----+----+",
                ],
                &frame.collect().await?
            );
        }
    }
    Ok(())
}

#[cfg(feature = "parquet")]
#[tokio::test]
async fn lateral_asof_compares_parquet_views_and_booleans() -> DFResult<()> {
    use datafusion::logical_expr::LogicalPlan;

    let ctx = enabled()?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("readings.parquet");
    ctx.sql(&format!(
        "COPY (SELECT ts, tag, code, active FROM (VALUES
           (7, 'shared prefix a', X'00FF', false),
           (9, 'shared prefix b', X'FF00', true)
         ) i(ts, tag, code, active)) TO '{}' STORED AS PARQUET",
        path.display()
    ))
    .await?
    .collect()
    .await?;
    ctx.register_parquet("readings", path.to_str().unwrap(), Default::default())
        .await?;
    let table = ctx.table("readings").await?;
    for (name, ty) in [
        ("tag", DataType::Utf8View),
        ("code", DataType::BinaryView),
        ("active", DataType::Boolean),
    ] {
        assert_eq!(
            table
                .schema()
                .field_with_unqualified_name(name)?
                .data_type(),
            &ty
        );
        let frame = ctx
            .sql(&format!(
                "SELECT r.ts FROM readings l
             ASOF JOIN LATERAL (SELECT i.ts FROM readings i WHERE l.{name} > i.{name}) r
             MATCH_CONDITION (l.ts >= r.ts) WHERE l.ts = 9"
            ))
            .await?;
        let plan = frame.clone().into_optimized_plan()?;
        assert!(
            plan.exists(|node| Ok(
                matches!(node, LogicalPlan::AsOfJoin(join) if !join.bounds.is_empty())
            ))?,
            "{name}: {}",
            plan.display_indent()
        );
        assert_eq!(first_column(&frame.collect().await?)?, [7]);
    }
    Ok(())
}

#[cfg(feature = "parquet")]
#[tokio::test]
async fn lateral_asof_validates_a_decimal_parquet_bound() -> DFResult<()> {
    use datafusion::common::tree_node::Transformed;
    use datafusion::logical_expr::{LogicalPlan, col, lit};

    let ctx = enabled()?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("readings.parquet");
    ctx.sql(&format!(
        "COPY (SELECT ts, CAST(v AS DECIMAL(20,2)) AS v FROM (VALUES (7,1),(9,3)) i(ts,v))
         TO '{}' STORED AS PARQUET", path.display()
    ))
    .await?
    .collect()
    .await?;
    ctx.register_parquet("readings", path.to_str().unwrap(), Default::default())
        .await?;
    ctx.sql(
        "CREATE TABLE requests AS SELECT 10 AS ts, CAST(2 AS DECIMAL(20,2)) AS hi,
             CAST(2 AS DECIMAL(20,3)) AS other_scale",
    )
    .await?;
    let sql = "SELECT r.ts FROM requests l
        ASOF JOIN LATERAL (SELECT i.ts FROM readings i WHERE l.hi > i.v) r
        MATCH_CONDITION (l.ts >= r.ts)";
    assert_eq!(first_column(&ctx.sql(sql).await?.collect().await?)?, [7]);
    let filtered = ctx
        .sql(sql)
        .await?
        .into_unoptimized_plan()
        .transform_up_with_subqueries(|plan| match plan {
            LogicalPlan::TableScan(mut scan) if scan.table_name.table() == "readings" => {
                scan.filters.push(col("ts").lt(lit(9i64)));
                Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
            }
            plan => Ok(Transformed::no(plan)),
        })?;
    assert!(filtered.transformed);
    for rejected in [
        filtered.data,
        ctx.sql(&sql.replace("l.hi", "l.other_scale"))
            .await?
            .into_unoptimized_plan(),
        ctx.sql(&sql.replace("l.hi > i.v", "l.hi > i.v AND random() < 0.5"))
            .await?
            .into_unoptimized_plan(),
    ] {
        let error = ctx.state().optimize(&rejected).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("requires a bounded, decorrelatable plan"),
            "{error}"
        );
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct Observations {
    schema: arrow::datatypes::SchemaRef,
    infinite: bool,
    calls: Arc<Mutex<Vec<&'static str>>>,
}

#[async_trait::async_trait]
impl TableProvider for Observations {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::Base
    }

    async fn scan(
        &self,
        _: &dyn datafusion::catalog::Session,
        projection: Option<&[usize]>,
        _: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        self.calls.lock().unwrap().push("scan");
        Ok(Arc::new(
            datafusion::physical_plan::streaming::StreamingTableExec::try_new(
                self.schema(),
                vec![Arc::new(self.clone())],
                projection,
                [],
                self.infinite,
                limit,
            )?,
        ))
    }
}

impl TableFunctionImpl for Observations {
    fn call_with_args(
        &self,
        args: TableFunctionArgs<'_, '_>,
    ) -> DFResult<Arc<dyn TableProvider>> {
        assert_eq!(args.exprs(), &[datafusion::logical_expr::lit(42_i64)]);
        self.calls.lock().unwrap().push("resolve");
        Ok(Arc::new(self.clone()))
    }
}

impl datafusion::physical_plan::streaming::PartitionStream for Observations {
    fn schema(&self) -> &arrow::datatypes::SchemaRef {
        &self.schema
    }

    fn execute(
        &self,
        _: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::execution::SendableRecordBatchStream {
        self.calls.lock().unwrap().push("execute");
        let calls = Arc::clone(&self.calls);
        let schema = Arc::clone(&self.schema);
        Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::once(async move {
                    calls.lock().unwrap().push("read");
                    Ok(RecordBatch::try_new(
                        schema,
                        vec![
                            Arc::new(Int64Array::from(vec![7, 9])),
                            Arc::new(Int64Array::from(vec![1, 3])),
                        ],
                    )?)
                }),
            ),
        )
    }
}

fn register_observations(
    ctx: &SessionContext,
) -> DFResult<Arc<Mutex<Vec<&'static str>>>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let calls = Arc::new(Mutex::new(vec![]));
    for (table, infinite) in [("obs", false), ("live_obs", true)] {
        let provider = Arc::new(Observations {
            schema: Arc::clone(&schema),
            infinite,
            calls: Arc::clone(&calls),
        });
        ctx.register_udtf(table, provider.clone());
        ctx.register_table(table, provider)?;
    }
    Ok(calls)
}

#[tokio::test]
async fn ordinary_equality_keeps_the_grouped_join() -> DFResult<()> {
    use datafusion::logical_expr::LogicalPlan;

    let ctx = enabled()?;
    for sql in [
        "SELECT (SELECT count(*) FROM (
             SELECT abs(k) AS k FROM generate_series(-63, 63) t(k)
         ) i WHERE i.k = o.x) AS n FROM generate_series(0, 63) o(x)",
        "SELECT (SELECT count(*) FROM generate_series(-63, 63) i(k)
             WHERE i.k = o.x) AS n FROM generate_series(0, 63) o(x)",
        "SELECT x FROM generate_series(0, 63) o(x) WHERE x > 1 AND x > (
             SELECT 0.2 * sum(k) FROM generate_series(0, 63) i(k) WHERE k = o.x
         )",
    ] {
        let plan = ctx.sql(sql).await?.into_optimized_plan()?;
        let mut joins = 0;
        plan.apply(|node| {
            if let LogicalPlan::Join(join) = node
                && !join.on.is_empty()
            {
                joins += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(joins, 1, "{}", plan.display_indent());
    }
    Ok(())
}

#[tokio::test]
async fn grouped_join_on_nullable_provider_keys() -> DFResult<()> {
    use datafusion::logical_expr::LogicalPlan;

    let ctx = enabled()?;
    for (predicate, expected) in [
        ("i.k = o.k", [0, 0, 2, 2, 0, 0]),
        ("i.k IS NOT DISTINCT FROM o.k", [2, 2, 2, 2, 0, 2]),
        ("o.k IS NOT DISTINCT FROM i.k", [2, 2, 2, 2, 0, 2]),
        (
            "o.k IS NOT DISTINCT FROM i.k AND i.b = o.b",
            [1, 1, 0, 1, 0, 0],
        ),
    ] {
        let sql = format!(
            "SELECT (SELECT count(*) FROM (
                 SELECT NULLIF(v % 3, 0) AS k, CAST(NULLIF(v % 2, 0) AS INT) AS b
                 FROM generate_series(1, 6) r(v)
             ) i WHERE {predicate}) AS n
             FROM (VALUES (1, NULL, 1), (2, NULL, 1), (3, 1, NULL),
                          (4, 2, 1), (5, 4, 1), (6, NULL, NULL)) o(id, k, b)
             ORDER BY o.id"
        );
        let frame = ctx.sql(&sql).await?;
        let plan = frame.clone().into_optimized_plan()?;
        assert_eq!(
            first_column(&frame.collect().await?)?,
            expected,
            "{predicate}"
        );
        assert!(
            plan.exists(|node| Ok(matches!(node, LogicalPlan::Join(_))))?
                && !plan
                    .exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?,
            "{}",
            plan.display_indent()
        );
    }
    Ok(())
}

#[tokio::test]
async fn grouped_count_preserves_non_nullable_output() -> DFResult<()> {
    let ctx = enabled()?;
    for source in ["generate_series(1, 2)", "(VALUES (1), (2))"] {
        let sql = format!(
            "SELECT (SELECT count(*) FROM {source} i(k) WHERE i.k = o.k) AS c
             FROM (VALUES (1), (1), (3)) o(k) ORDER BY c"
        );
        let rows = ctx.sql(&sql).await?.collect().await?;
        assert_eq!(first_column(&rows)?, [0, 1, 1]);
        assert!(!rows[0].schema().field(0).is_nullable(), "{source}");
    }
    Ok(())
}

#[tokio::test]
async fn grouped_scan_names() -> DFResult<()> {
    let ctx = enabled()?;
    for (value, op, expected) in [
        ("count(*)", "IS NOT DISTINCT FROM", [2, 0, 2]),
        ("count(*) + 1", "=", [1, 1, 3]),
    ] {
        let sql = format!(
            "SELECT (SELECT {value} AS __always_true FROM (
                 SELECT NULLIF(v % 3, 0) AS __always_true FROM generate_series(1, 6) r(v)
             ) i WHERE i.__always_true {op} __scalar_sq_1.k) AS n
             FROM (VALUES (1, NULL), (2, 3), (3, 1)) __scalar_sq_1(id, k)
             ORDER BY id"
        );
        assert_eq!(
            first_column(&ctx.sql(&sql).await?.collect().await?)?,
            expected
        );
    }
    Ok(())
}

#[tokio::test]
async fn fallible_scan_predicates_stay_on_demand() -> DFResult<()> {
    use datafusion::logical_expr::LogicalPlan;

    let ctx = enabled()?;
    for predicate in ["10 / (i.v - 2) > 0", "i.d > 0"] {
        let sql = format!(
            "SELECT (SELECT count(*) FROM (
                 SELECT v, NULLIF(v % 3, 0) AS k, 10 / (v - 2) AS d
                 FROM generate_series(3, 6) r(v)
             ) i WHERE i.k IS NOT DISTINCT FROM o.k AND {predicate}) AS n
             FROM (VALUES (1), (NULL)) o(k) ORDER BY n"
        );
        let frame = ctx.sql(&sql).await?;
        let plan = frame.clone().into_optimized_plan()?;
        assert_eq!(first_column(&frame.collect().await?)?, [1, 2]);
        assert!(
            !plan.exists(|node| Ok(matches!(node, LogicalPlan::Join(_))))?,
            "{}",
            plan.display_indent()
        );
    }
    Ok(())
}

#[tokio::test]
async fn discarded_scalar_does_not_open_the_provider() -> DFResult<()> {
    use datafusion::execution::SessionStateBuilder;

    // The analyzer cannot rely on a later rule proving the join redundant.
    let state = enabled()?.state();
    let mut rules = state.optimizer().rules.clone();
    rules.retain(|rule| rule.name() != "eliminate_join");
    let ctx = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(state)
            .with_optimizer_rules(rules)
            .build(),
    );
    let calls = register_observations(&ctx)?;
    let computed = "(SELECT NULLIF(v % 3, 0) AS v FROM obs)";
    for (source, operator, prefix) in [
        (computed, "IS NOT DISTINCT FROM", ""),
        ("obs", "IS NOT DISTINCT FROM", ""),
        ("obs", "<", ""),
        ("obs", "=", "2 + "),
        (computed, "=", "2 + "),
    ] {
        let sql = format!(
            "SELECT count(*) FROM (
                 SELECT {prefix}(SELECT count(*) FROM {source} i WHERE i.v {operator} o.k) AS n
                 FROM (VALUES (NULL), (1), (1)) o(k)
             ) t"
        );
        assert_eq!(first_column(&ctx.sql(&sql).await?.collect().await?)?, [3]);
        assert!(calls.lock().unwrap().is_empty(), "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn dependent_max_skips_unmatched_computed_values() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT (SELECT max(i.j) FROM (
                   SELECT k, 10 / (k - 2) AS j FROM generate_series(1, 3) t(k)
               ) i WHERE i.k = o.x) AS n FROM (VALUES (1)) o(x)";
    assert_eq!(first_column(&ctx.sql(sql).await?.collect().await?)?, [-10]);
    Ok(())
}

#[tokio::test]
async fn grouped_scalar_projects_only_selected_groups() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT (SELECT 10 / (count(*) - 2) FROM (
                   SELECT k FROM generate_series(1, 2) t(k) UNION ALL SELECT 2
               ) i WHERE k = o.x) AS n FROM (VALUES (1), (3)) o(x) ORDER BY x";
    assert_eq!(
        first_column(&ctx.sql(sql).await?.collect().await?)?,
        [-10, -5]
    );
    Ok(())
}

#[tokio::test]
async fn dependent_count_reads_a_demanded_scan_once_per_execution() -> DFResult<()> {
    use datafusion::physical_plan::{collect, execution_plan::reset_plan_states};

    let mut config = SessionConfig::new()
        .with_target_partitions(4)
        .with_batch_size(1);
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    let ctx = SessionContext::new_with_config(config);
    let calls = register_observations(&ctx)?;
    for (keys, expected, reads) in [
        (vec![], vec![], vec![]),
        (vec![0, -1], vec![-1, -1], vec![]),
        (
            vec![0, 1, 1, 3, 4],
            vec![-1, 1, 1, 1, 0],
            vec!["execute", "read"],
        ),
    ] {
        ctx.register_batch(
            "requests",
            RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(keys)) as _)])?,
        )?;
        let frame = ctx
            .sql(
                "SELECT CASE WHEN o.k > 0 THEN (
                SELECT count(*) FROM obs i WHERE abs(i.v) IS NOT DISTINCT FROM o.k
             ) ELSE -1 END AS n FROM requests o ORDER BY o.k",
            )
            .await?;
        let mut plan = frame.create_physical_plan().await?;
        assert_eq!(std::mem::take(&mut *calls.lock().unwrap()), ["scan"]);
        for _ in 0..2 {
            let rows = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
            assert_eq!(first_column(&rows)?, expected);
            assert_eq!(std::mem::take(&mut *calls.lock().unwrap()), reads);
            plan = reset_plan_states(plan)?;
        }
        ctx.deregister_table("requests")?;
    }
    Ok(())
}

#[tokio::test]
async fn conditional_exists_keeps_a_live_sibling_of_an_aggregate() -> DFResult<()> {
    let ctx = enabled()?;
    let calls = register_observations(&ctx)?;
    let rows = ctx
        .sql(
            "SELECT CASE WHEN o.k > 0 THEN EXISTS (
            SELECT v FROM live_obs
            JOIN (SELECT max(a) AS key FROM (VALUES (1)) t(a)) b ON v = b.key
            WHERE v = o.k
         ) END AS found FROM (VALUES (1)) o(k)",
        )
        .await?
        .collect()
        .await?;
    datafusion::assert_batches_eq!(
        [
            "+-------+",
            "| found |",
            "+-------+",
            "| true  |",
            "+-------+"
        ],
        &rows
    );
    assert_eq!(*calls.lock().unwrap(), ["scan", "execute", "read"]);
    Ok(())
}

#[tokio::test]
async fn dependent_count_filters_before_grouping() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = |bound| {
        format!(
            "SELECT (SELECT count(*) FROM (
                SELECT k FROM (
                    SELECT k, 10 / (k - 2) AS p FROM generate_series(1, 3) t(k)
                ) z WHERE k < o.x GROUP BY k, p
            ) s) AS n FROM (VALUES ({bound})) o(x)"
        )
    };
    assert_eq!(
        first_column(&ctx.sql(&sql(2)).await?.collect().await?)?,
        [1]
    );
    let err = ctx.sql(&sql(3)).await?.collect().await.unwrap_err();
    assert!(err.to_string().contains("Divide by zero"), "{err}");
    Ok(())
}

#[tokio::test]
async fn lateral_filter_reads_the_provider_only_for_requested_rows() -> DFResult<()> {
    let ctx = enabled()?;
    let calls = register_observations(&ctx)?;
    let requests = RecordBatch::try_from_iter([(
        "k",
        Arc::new(Int64Array::from(vec![1, 1, 3, 5])) as _,
    )])?;
    ctx.register_batch("requests", requests)?;
    for (condition, predicate, expected) in [
        ("o.k = 2", "i.v = o.k", 0),
        ("o.k = 2", "i.v < o.k", 0),
        ("o.k > 0", "i.v = o.k", 3),
        ("o.k > 0", "i.v < o.k", 3),
    ] {
        let sql = format!(
            "SELECT count(r.ts)
             FROM (SELECT * FROM requests o WHERE {condition}) o
             LEFT JOIN LATERAL (
                 SELECT x.ts FROM (SELECT * FROM obs i WHERE {predicate}) x
             ) r ON true"
        );
        let batches = ctx.sql(&sql).await?.collect().await?;
        assert_eq!(first_column(&batches)?, [expected]);
        let observations = std::mem::take(&mut *calls.lock().unwrap());
        assert_eq!(
            observations.iter().filter(|&&op| op == "read").count(),
            usize::from(expected != 0),
            "{observations:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn grouped_scalar_reads_the_provider_only_when_needed() -> DFResult<()> {
    use datafusion::logical_expr::LogicalPlan;

    let mut config = SessionConfig::new()
        .with_target_partitions(4)
        .with_batch_size(1);
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    config
        .options_mut()
        .set("datafusion.sql_parser.dialect", "PostgreSQL")?;
    let ctx = SessionContext::new_with_config(config);
    let calls = register_observations(&ctx)?;
    let ids = RecordBatch::try_from_iter([(
        "k",
        Arc::new(Int64Array::from(vec![Some(2), Some(2), None, Some(4)])) as _,
    )])?;
    ctx.register_batch("requests", ids.clone())?;
    ctx.register_batch("idle", RecordBatch::new_empty(ids.schema()))?;
    for (source, predicate, expected) in [
        ("obs", "i.v < o.k", [0, 1, 1, 2]),
        ("obs", "i.v IS NOT DISTINCT FROM o.k", [0, 0, 0, 0]),
        (
            "(SELECT NULLIF(v % 3, 0) AS v FROM obs)",
            "i.v IS NOT DISTINCT FROM o.k",
            [0, 0, 0, 1],
        ),
    ] {
        for table in ["idle", "requests"] {
            let frame = ctx
                .sql(&format!(
                    "SELECT (SELECT count(*) FROM {source} i WHERE {predicate}) AS n
             FROM {table} o ORDER BY n"
                ))
                .await?;
            let plan = frame.clone().into_optimized_plan()?;
            assert!(
                plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?,
                "{}",
                plan.display_indent()
            );
            let sql = datafusion::sql::unparser::plan_to_sql(&plan)?.to_string();
            for query in [frame, ctx.sql(&sql).await?] {
                let batches = query.collect().await?;
                let actual = first_column(&batches)?;
                if table == "idle" {
                    assert!(actual.is_empty());
                    assert_eq!(*calls.lock().unwrap(), ["scan"]);
                } else {
                    assert_eq!(actual, expected);
                    assert_eq!(*calls.lock().unwrap(), ["scan", "execute", "read"]);
                }
                calls.lock().unwrap().clear();
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn finite_streaming_table_can_supply_a_binding_domain() -> DFResult<()> {
    use datafusion::catalog::streaming::StreamingTable;
    let ctx = enabled()?;
    let calls = register_observations(&ctx)?;
    let provider = ctx.table_provider("obs").await?;
    let partition = Arc::new(provider.downcast_ref::<Observations>().unwrap().clone());
    for (name, infinite) in [("finite", false), ("live", true)] {
        let table = StreamingTable::try_new(provider.schema(), vec![partition.clone()])?
            .with_infinite_table(infinite);
        ctx.register_table(name, Arc::new(table))?;
    }
    let sql = "SELECT r.ts FROM (VALUES (10,2), (10,4), (10,4)) l(ts,hi)
        ASOF JOIN LATERAL (
            SELECT i.ts FROM finite i WHERE i.v < l.hi ORDER BY i.ts DESC LIMIT 1
        ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY r.ts";
    let error = ctx
        .sql(&sql.replace("finite", "live"))
        .await?
        .create_physical_plan()
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("requires a bounded, decorrelatable plan"),
        "{error}"
    );
    assert!(calls.lock().unwrap().is_empty());
    assert_eq!(
        first_column(&ctx.sql(sql).await?.collect().await?)?,
        [7, 9, 9]
    );
    assert_eq!(*calls.lock().unwrap(), ["execute", "read"]);
    Ok(())
}

#[tokio::test]
async fn unbounded_scan_cannot_feed_a_blocking_rewrite() -> DFResult<()> {
    let ctx = enabled()?;
    let calls = register_observations(&ctx)?;
    for sql in [
        "SELECT (SELECT count(*) FROM live_obs i WHERE i.v < o.k) FROM (VALUES (2)) o(k)",
        "SELECT (SELECT count(*) FROM (VALUES (1)) i(k) WHERE i.k < o.v) FROM live_obs o",
    ] {
        let error = ctx
            .sql(sql)
            .await?
            .create_physical_plan()
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("unbounded source")
                || error.to_string().contains("pipeline breaking"),
            "{sql}: {error}"
        );
        assert_eq!(*calls.lock().unwrap(), ["scan"]);
        calls.lock().unwrap().clear();
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_shares_one_demanded_provider_read() -> DFResult<()> {
    let mut config = SessionConfig::new().with_target_partitions(4);
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    let ctx = SessionContext::new_with_config(config);
    let calls = register_observations(&ctx)?;
    let sql = "SELECT r.ts FROM (VALUES (10,2), (10,4)) l(ts,hi)
        ASOF JOIN LATERAL (SELECT i.ts FROM obs i WHERE i.v < l.hi) r
        MATCH_CONDITION (l.ts >= r.ts) ORDER BY r.ts";
    let err = ctx
        .sql(&sql.replace("obs i", "live_obs i"))
        .await?
        .collect()
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("AsOfJoinExec requires bounded inputs"),
        "{err}"
    );
    assert_eq!(*calls.lock().unwrap(), ["scan"]);
    calls.lock().unwrap().clear();
    let empty = ctx.sql(&format!("{sql} LIMIT 0")).await?.collect().await?;
    assert!(empty.is_empty());
    assert!(calls.lock().unwrap().is_empty());
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("hi", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 10])),
            Arc::new(Int64Array::from(vec![2, 4])),
        ],
    )?;
    let empty = RecordBatch::new_empty(Arc::clone(&schema));
    for (name, partitions) in [
        ("idle", vec![vec![empty.clone()]]),
        (
            "requests",
            vec![
                vec![empty],
                vec![batch.slice(0, 1)],
                vec![batch.slice(1, 1)],
            ],
        ),
    ] {
        ctx.register_table(
            name,
            Arc::new(MemTable::try_new(Arc::clone(&schema), partitions)?),
        )?;
    }
    let from = "(VALUES (10,2), (10,4)) l(ts,hi)";
    let plan = ctx
        .sql(&sql.replace(from, "idle l"))
        .await?
        .create_physical_plan()
        .await?;
    assert_eq!(*calls.lock().unwrap(), ["scan"]);
    let empty = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
    assert!(empty.is_empty());
    assert_eq!(*calls.lock().unwrap(), ["scan"]);
    calls.lock().unwrap().clear();
    let sql = format!("{} LIMIT 2", sql.replace(from, "requests l"));
    assert_eq!(
        first_column(&ctx.sql(&sql).await?.collect().await?)?,
        [7, 9]
    );
    assert_eq!(*calls.lock().unwrap(), ["scan", "execute", "read"]);
    calls.lock().unwrap().clear();
    let interval = "SELECT r.ts FROM (VALUES (10,1,4), (11,1,3)) l(ts,lo,hi)
        ASOF JOIN LATERAL (
            SELECT i.ts FROM obs i WHERE l.lo <= i.v AND i.v < l.hi
        ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY l.ts";
    assert_eq!(
        first_column(&ctx.sql(interval).await?.collect().await?)?,
        [9, 7]
    );
    assert_eq!(*calls.lock().unwrap(), ["scan", "execute", "read"]);
    Ok(())
}

#[tokio::test]
async fn resolved_function_asof_scan() -> DFResult<()> {
    let ctx = enabled()?;
    let calls = register_observations(&ctx)?;
    let sql = "SELECT r.ts FROM (VALUES (10,2), (10,4)) l(ts,hi)
        ASOF JOIN LATERAL (SELECT i.ts FROM obs(40 + 2) i WHERE i.v < l.hi) r
        MATCH_CONDITION (l.ts >= r.ts) ORDER BY r.ts";
    for rejected in [
        sql.replace("obs(", "live_obs("),
        sql.replace("obs(", "live_obs(")
            .replace("l.hi)", "l.hi LIMIT 1)"),
    ] {
        let err = ctx.sql(&rejected).await?.collect().await.unwrap_err();
        assert!(
            err.to_string()
                .contains("AsOfJoinExec requires bounded inputs"),
            "{err}"
        );
        assert_eq!(*calls.lock().unwrap(), ["resolve", "scan"]);
        calls.lock().unwrap().clear();
    }
    let batch = RecordBatch::try_from_iter([
        ("ts", Arc::new(Int64Array::from(Vec::<i64>::new())) as _),
        ("hi", Arc::new(Int64Array::from(Vec::<i64>::new())) as _),
    ])?;
    ctx.register_batch("idle", batch)?;
    let empty = sql.replace("(VALUES (10,2), (10,4)) l(ts,hi)", "idle l");
    assert!(ctx.sql(&empty).await?.collect().await?.is_empty());
    assert_eq!(*calls.lock().unwrap(), ["resolve", "scan"]);
    calls.lock().unwrap().clear();
    assert_eq!(first_column(&ctx.sql(sql).await?.collect().await?)?, [7, 9]);
    assert_eq!(
        *calls.lock().unwrap(),
        ["resolve", "scan", "execute", "read"]
    );
    calls.lock().unwrap().clear();
    let limited = sql.replace("l.hi)", "l.hi ORDER BY i.ts LIMIT 1)");
    assert_eq!(
        first_column(&ctx.sql(&limited).await?.collect().await?)?,
        [7, 7]
    );
    assert_eq!(
        *calls.lock().unwrap(),
        ["resolve", "scan", "execute", "read"]
    );
    Ok(())
}

#[tokio::test]
async fn lateral_asof_checks_each_provider_in_a_union() -> DFResult<()> {
    use datafusion::common::tree_node::{Transformed, TransformedResult};
    use datafusion::logical_expr::{AsOfMatch, LogicalPlan, Operator, col};

    let ctx = enabled()?;
    let calls = register_observations(&ctx)?;
    let direct = "SELECT r.ts FROM (VALUES (10,4,2), (10,3,4)) l(ts,v,cap)
        ASOF JOIN LATERAL (SELECT i.ts,i.v FROM obs i WHERE i.v < l.v) r
        MATCH_CONDITION (l.ts >= r.ts)";
    let inherited = "SELECT j.ts FROM (VALUES (2)) o(v) CROSS JOIN LATERAL (
        SELECT r.ts FROM (SELECT * FROM (VALUES (10,2)) a(ts,v) WHERE a.v = o.v) l
        ASOF JOIN LATERAL (SELECT i.ts FROM obs i WHERE i.v < l.v) r
        MATCH_CONDITION (l.ts >= r.ts)) j";
    let using = "SELECT r.ts FROM (VALUES (10,2,1)) l(ts,v,k)
        ASOF JOIN LATERAL (SELECT i.ts,i.v AS k FROM obs i WHERE i.v = l.v) r
        MATCH_CONDITION (l.ts >= r.ts) USING (k)";
    let left_only = "SELECT r.ts FROM obs l
        ASOF JOIN LATERAL (SELECT i.ts FROM (VALUES (7,1)) i(ts,v) WHERE i.v < l.v LIMIT 1) r
        MATCH_CONDITION (l.ts >= r.ts)";
    let inequality = "SELECT r.ts FROM (VALUES (10,2)) l(ts,v)
            ASOF JOIN LATERAL (SELECT i.ts FROM obs i WHERE i.v <> l.v) r
            MATCH_CONDITION (l.ts >= r.ts)";
    let supported = [
        (inherited, vec![Some(7)]),
        (using, vec![None]),
        (left_only, vec![None, Some(7)]),
        (inequality, vec![Some(9)]),
    ];
    for (sql, expected) in &supported {
        let rows = ctx.sql(sql).await?.collect().await?;
        let mut actual = rows
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
            })
            .collect::<Vec<_>>();
        actual.sort_unstable();
        assert_eq!(&actual, expected, "{sql}");
        assert_eq!(*calls.lock().unwrap(), ["scan", "execute", "read"]);
        calls.lock().unwrap().clear();
    }
    // An unbounded sibling does not feed either ASOF operand.
    for sql in [
        format!("{direct} UNION ALL SELECT ts FROM live_obs"),
        format!("SELECT ts FROM live_obs UNION ALL {direct}"),
    ] {
        use datafusion::physical_plan::ExecutionPlanProperties;
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        assert!(plan.boundedness().is_unbounded());
        assert_eq!(*calls.lock().unwrap(), ["scan", "scan"]);
        calls.lock().unwrap().clear();
    }
    let rejected = [
        "SELECT r.ts FROM (VALUES (10,4)) l(ts,v)
            ASOF JOIN LATERAL (
                SELECT s.ts FROM (
                    SELECT i.ts, i.ts AS v FROM obs i WHERE i.v * 2 < l.v
                ) s WHERE s.v * 2 <= l.v
            ) r MATCH_CONDITION (l.ts >= r.ts)",
        "SELECT r.ts FROM (VALUES (10,4)) l(ts,v)
            ASOF JOIN LATERAL (
                SELECT i.ts FROM live_obs i WHERE i.v * 2 > 0 AND l.v - 1 > 0
            ) r MATCH_CONDITION (l.ts >= r.ts)",
    ];
    for rejected in supported
        .into_iter()
        .map(|(sql, _)| sql.replace("FROM obs", "FROM live_obs"))
        .chain(rejected.map(str::to_owned))
    {
        for sql in [
            format!("{direct} UNION ALL {rejected}"),
            format!("{rejected} UNION ALL {direct}"),
        ] {
            let err = ctx
                .sql(&sql)
                .await?
                .create_physical_plan()
                .await
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("requires a bounded, decorrelatable plan")
                    || err
                        .to_string()
                        .contains("AsOfJoinExec requires bounded inputs")
                    || err
                        .to_string()
                        .contains("unbounded source, which cannot be materialized"),
                "{sql}: {err}"
            );
            assert!(calls.lock().unwrap().iter().all(|call| *call == "scan"));
            calls.lock().unwrap().clear();
        }
    }
    let original = Arc::new(ctx.sql(direct).await?.into_unoptimized_plan());
    let repeated = LogicalPlan::Union(datafusion::logical_expr::Union::try_new(vec![
        Arc::clone(&original),
        Arc::clone(&original),
    ])?);
    let optimized = ctx.state().optimize(&repeated)?;
    assert!(
        !optimized.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?
    );
    let add_bound = |op| {
        original
            .as_ref()
            .clone()
            .transform_up(|node| match node {
                LogicalPlan::AsOfJoin(join) => {
                    let bound = AsOfMatch::new(col("l.cap"), op, col("r.v"));
                    let join = join.with_bounds(Arc::from([bound]))?;
                    Ok(Transformed::yes(LogicalPlan::AsOfJoin(join)))
                }
                node => Ok(Transformed::no(node)),
            })
            .data()
    };
    for (op, expected) in [
        (Operator::GtEq, vec![Some(7), Some(7)]),
        (Operator::LtEq, vec![None, Some(9)]),
    ] {
        let combined = ctx.state().optimize(&add_bound(op)?)?;
        assert!(combined.exists(|node| Ok(
            matches!(node, LogicalPlan::AsOfJoin(join) if join.bounds.len() == 2)
        ))?);
        assert!(calls.lock().unwrap().is_empty());
        let plan = ctx.state().create_physical_plan(&combined).await?;
        let rows = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
        let mut actual = rows
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
            })
            .collect::<Vec<_>>();
        actual.sort_unstable();
        assert_eq!(actual, expected);
        assert_eq!(*calls.lock().unwrap(), ["scan", "execute", "read"]);
        calls.lock().unwrap().clear();
    }
    Ok(())
}
