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

#[tokio::test]
async fn pair_predicate_rematches_actual_full_join_occurrences() -> DFResult<()> {
    let ctx = enabled();
    let sql = "SELECT o.id, j.lv, j.rv
        FROM (VALUES (1, 0), (2, 0), (3, NULL), (4, 1)) o(id,k)
        CROSS JOIN LATERAL (
          SELECT l.v AS lv, r.v AS rv
          FROM (SELECT v FROM (VALUES (0, 2), (0, 2), (0, 4), (0, 4), (NULL, NULL)) l(k,v)
                WHERE l.k IS NOT DISTINCT FROM o.k) l
          FULL JOIN (SELECT v FROM (VALUES (0, 3), (0, 3), (0, 5), (0, 5), (NULL, NULL), (1, 7)) r(k,v)
                WHERE r.k IS NOT DISTINCT FROM o.k) r
            ON EXISTS (SELECT 1 FROM (VALUES (2, 3)) p(lv,rv)
                       WHERE p.lv = l.v AND p.rv = r.v)
        ) j";
    let frame = ctx.sql(sql).await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+----+----+----+",
            "| id | lv | rv |",
            "+----+----+----+",
            "| 1  |    | 5  |",
            "| 1  |    | 5  |",
            "| 1  | 2  | 3  |",
            "| 1  | 2  | 3  |",
            "| 1  | 2  | 3  |",
            "| 1  | 2  | 3  |",
            "| 1  | 4  |    |",
            "| 1  | 4  |    |",
            "| 2  |    | 5  |",
            "| 2  |    | 5  |",
            "| 2  | 2  | 3  |",
            "| 2  | 2  | 3  |",
            "| 2  | 2  | 3  |",
            "| 2  | 2  | 3  |",
            "| 2  | 4  |    |",
            "| 2  | 4  |    |",
            "| 3  |    |    |",
            "| 3  |    |    |",
            "| 4  |    | 7  |",
            "+----+----+----+",
        ],
        &frame.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn asof_partitions_by_nullable_bindings_before_choosing_a_match() -> DFResult<()> {
    let ctx = enabled();
    let frame = ctx
        .sql(
            "SELECT o.id, j.lt, j.rt
        FROM (VALUES (1, 0), (2, NULL), (3, 1), (4, 0), (5, 2)) o(id,k)
        CROSS JOIN LATERAL (
          SELECT l.ts AS lt, r.ts AS rt
          FROM (VALUES (10), (9)) l(ts)
          ASOF JOIN (SELECT ts FROM (VALUES (7, 0), (9, NULL), (8, 1), (11, 0)) r(ts,k)
                     WHERE r.k IS NOT DISTINCT FROM o.k) r
          MATCH_CONDITION (l.ts >= r.ts)
        ) j
        ORDER BY o.id, j.lt",
        )
        .await?;
    let state = ctx.state();
    let analyzed = state.analyzer().execute_and_check(
        frame.logical_plan().clone(),
        state.config_options(),
        |_, _| {},
    )?;
    assert!(
        analyzed.exists(|plan| Ok(
            matches!(plan, LogicalPlan::AsOfJoin(join) if !join.on.is_empty())
        ))?,
        "{}",
        analyzed.display_indent()
    );
    datafusion::assert_batches_eq!(
        [
            "+----+----+----+",
            "| id | lt | rt |",
            "+----+----+----+",
            "| 1  | 9  | 7  |",
            "| 1  | 10 | 7  |",
            "| 2  | 9  | 9  |",
            "| 2  | 10 | 9  |",
            "| 3  | 9  | 8  |",
            "| 3  | 10 | 8  |",
            "| 4  | 9  | 7  |",
            "| 4  | 10 | 7  |",
            "| 5  | 9  |    |",
            "| 5  | 10 |    |",
            "+----+----+----+",
        ],
        &frame.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn volatile_join_operands_use_outer_occurrences() -> DFResult<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let ctx = enabled();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    ctx.register_udf(create_udf(
        "record_join_operand",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(move |args| {
            let values = ColumnarValue::values_to_arrays(args)?;
            observed.fetch_add(values[0].len(), Ordering::Relaxed);
            Ok(args[0].clone())
        }),
    ));
    for join in [
        "LEFT JOIN (SELECT ts FROM (VALUES (7, 0), (9, 1)) r(ts,k) WHERE r.k = o.k) r ON l.ts >= r.ts",
        "ASOF JOIN (SELECT ts FROM (VALUES (7, 0), (9, 1)) r(ts,k) WHERE r.k = o.k) r MATCH_CONDITION (l.ts >= r.ts)",
    ] {
        for (outer, expected_calls) in
            [("(VALUES (0), (0), (1))", 6), ("(SELECT 0 WHERE FALSE)", 0)]
        {
            let sql = format!("SELECT o.k, j.lt, j.rt
                FROM {outer} o(k)
                CROSS JOIN LATERAL (
                    SELECT l.ts AS lt, r.ts AS rt
                    FROM (SELECT record_join_operand(x) AS ts FROM (VALUES (8), (10)) v(x)) l
                    {join}
                ) j");
            let batches = ctx.sql(&sql).await?.collect().await?;
            assert_eq!(
                batches.iter().map(|b| b.num_rows()).sum::<usize>(),
                expected_calls,
                "{sql}"
            );
            assert_eq!(calls.swap(0, Ordering::Relaxed), expected_calls, "{sql}");
        }
    }
    let sql = "SELECT o.k, j.lt
        FROM (VALUES (0), (0)) o(k)
        CROSS JOIN LATERAL (
          SELECT l.ts AS lt FROM
            (SELECT record_join_operand(x) + 1 AS ts FROM (VALUES (8), (10)) v(x)) l
          ASOF JOIN (SELECT ts FROM (VALUES (7, 0)) r(ts,k) WHERE r.k = o.k) r
            MATCH_CONDITION (l.ts >= r.ts)
        ) j";
    let error = ctx.sql(sql).await?.collect().await.unwrap_err();
    assert!(
        error.to_string().contains(
            "No occurrence-preserving plan for this observable join evaluation"
        ),
        "{error}"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    Ok(())
}

#[tokio::test]
async fn volatile_on_runs_once_on_each_eligible_candidate() -> DFResult<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let ctx = enabled();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    ctx.register_udf(create_udf(
        "record_join_pair",
        vec![DataType::Int64, DataType::Int64],
        DataType::Boolean,
        Volatility::Volatile,
        Arc::new(move |args| {
            let values = ColumnarValue::values_to_arrays(args)?;
            let left = values[0].as_any().downcast_ref::<Int64Array>().unwrap();
            let right = values[1].as_any().downcast_ref::<Int64Array>().unwrap();
            observed.fetch_add(left.len(), Ordering::Relaxed);
            Ok(ColumnarValue::Array(Arc::new(BooleanArray::from_iter(
                left.iter()
                    .zip(right.iter())
                    .map(|(l, r)| l.zip(r).map(|(l, r)| l < r)),
            ))))
        }),
    ));
    let sql = "SELECT o.k, j.lv, j.rv FROM (VALUES (1), (1)) o(k)
        CROSS JOIN LATERAL (
          SELECT l.v AS lv, r.v AS rv
          FROM (SELECT v, k FROM (VALUES (1, 2), (1, 5), (2, 6)) l(k,v) WHERE l.k = o.k) l
          FULL JOIN (VALUES (1, 3), (1, 4), (2, 7)) r(k,v)
            ON l.k = r.k AND record_join_pair(l.v, r.v)
        ) j";
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+----+----+",
            "| k | lv | rv |",
            "+---+----+----+",
            "| 1 |    | 7  |",
            "| 1 |    | 7  |",
            "| 1 | 2  | 3  |",
            "| 1 | 2  | 3  |",
            "| 1 | 2  | 4  |",
            "| 1 | 2  | 4  |",
            "| 1 | 5  |    |",
            "| 1 | 5  |    |",
            "+---+----+----+",
        ],
        &ctx.sql(sql).await?.collect().await?
    );
    assert_eq!(calls.load(Ordering::Relaxed), 8);
    Ok(())
}

fn asof_input_rows(
    plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> DFResult<Vec<Option<usize>>> {
    use datafusion::physical_plan::joins::AsOfJoinExec;

    let mut counts = vec![];
    plan.apply(|node| {
        if node.downcast_ref::<AsOfJoinExec>().is_some() {
            counts.push(node.children()[1].metrics().unwrap().output_rows());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(counts)
}

#[tokio::test]
async fn lateral_asof_restricts_candidates_by_both_keys() -> DFResult<()> {
    use datafusion::physical_plan::collect;

    let ctx = enabled();
    for (upper_reading, expected_input_rows) in [("v", 5), ("other", 2)] {
        let plan = ctx
            .sql(&format!(
                "SELECT l.id, r.ts
                 FROM (VALUES (1, 10, 0, 3, 0, 4), (1, 10, 0, 3, 0, 4),
                              (2, 10, 1, 3, 2, 6), (3, 10, 0, NULL, 0, 4),
                              (4, 10, 0, 3, 0, NULL)) l(id, ts, k, g, lo, hi)
                 ASOF JOIN LATERAL (
                   SELECT i.ts, i.g AS grp, i.k
                   FROM (VALUES (0, 3, 7, 1, 1), (0, 3, 9, 4, 4), (1, 3, 8, 3, 3),
                                (1, 2, 10, 3, 3), (0, NULL, 6, 1, 1)) i(k, g, ts, v, other)
                   WHERE i.v >= l.lo AND i.{upper_reading} < l.hi
                 ) r MATCH_CONDITION (l.ts >= r.ts) ON l.k = r.k AND l.g = r.grp",
            ))
            .await?
            .create_physical_plan()
            .await?;
        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        datafusion::assert_batches_sorted_eq!(
            [
                "+----+----+",
                "| id | ts |",
                "+----+----+",
                "| 1  | 7  |",
                "| 1  | 7  |",
                "| 2  | 8  |",
                "| 3  |    |",
                "| 4  |    |",
                "+----+----+",
            ],
            &batches
        );
        // The direct search reads all five observations. With two different
        // columns the keyed domain admits only the two eligible pairs.
        assert_eq!(asof_input_rows(&plan)?, [Some(expected_input_rows)]);
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_uses_captured_equality_as_a_join_key() -> DFResult<()> {
    let ctx = enabled();
    for (projection, predicate, constraint) in [
        ("i.ts", "i.g = l.k", ""),
        ("i.ts, i.g AS k", "l.k = i.g", "USING (k)"),
    ] {
        let sql = format!(
            "SELECT l.id, r.ts
             FROM (VALUES (1, 10, 1), (2, 10, 1), (3, 10, NULL), (4, 10, 3)) l(id, ts, k)
             ASOF JOIN LATERAL (
               SELECT {projection} FROM (VALUES (7, 1), (8, NULL), (9, 2), (10, 1)) i(ts, g)
               WHERE {predicate} AND i.ts < 10
             ) r MATCH_CONDITION (l.ts >= r.ts) {constraint}
             ORDER BY l.id"
        );
        let frame = ctx.sql(&sql).await?;
        let plan = frame.clone().into_optimized_plan()?;
        assert_eq!(plan.schema(), frame.logical_plan().schema());
        let mut joins = 0;
        plan.apply(|node| {
            if let LogicalPlan::AsOfJoin(join) = node {
                joins += 1;
                assert_eq!(join.on.len(), 1, "{}", plan.display_indent());
                assert_eq!(join.on[0].0, col("l.k"));
                assert!(join.bounds.is_empty());
            }
            assert!(
                !matches!(node, LogicalPlan::MaterializedCte(_)),
                "{}",
                plan.display_indent()
            );
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(joins, 1);
        datafusion::assert_batches_eq!(
            [
                "+----+----+",
                "| id | ts |",
                "+----+----+",
                "| 1  | 7  |",
                "| 2  | 7  |",
                "| 3  |    |",
                "| 4  |    |",
                "+----+----+",
            ],
            &frame.collect().await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_guards_a_captured_key_without_filtering_requests() -> DFResult<()> {
    let ctx = enabled();
    for constraint in ["", "ON l.k = r.k", "USING (k)"] {
        let sql = format!(
            "SELECT l.id, l.k, r.ts FROM (VALUES
               (1, 10, 1, true), (2, 10, 1, false), (3, 10, 1, NULL), (4, 10, NULL, true)
             ) l(id, ts, k, active)
             ASOF JOIN LATERAL (
               SELECT i.ts, i.k FROM (VALUES (7, 1), (9, NULL)) i(ts, k)
               WHERE i.k = l.k AND l.active
             ) r MATCH_CONDITION (l.ts >= r.ts) {constraint} ORDER BY l.id"
        );
        let frame = ctx.sql(&sql).await?;
        let plan = frame.clone().into_optimized_plan()?;
        assert_eq!(plan.schema(), frame.logical_plan().schema());
        assert!(
            !plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?,
            "{}",
            plan.display_indent()
        );
        let rendered = datafusion::sql::unparser::plan_to_sql(&plan)?.to_string();
        if constraint.starts_with("USING") {
            assert!(rendered.contains("USING(k)"), "{rendered}");
        }
        for df in [frame, ctx.sql(&rendered).await?] {
            datafusion::assert_batches_eq!(
                [
                    "+----+---+----+",
                    "| id | k | ts |",
                    "+----+---+----+",
                    "| 1  | 1 | 7  |",
                    "| 2  | 1 |    |",
                    "| 3  | 1 |    |",
                    "| 4  |   |    |",
                    "+----+---+----+"
                ],
                &df.collect().await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_keeps_inherited_and_extra_using_keys_in_the_domain() -> DFResult<()>
{
    let ctx = enabled();
    for (sql, second) in [
        (
            "SELECT o.k, j.ts FROM (VALUES (1), (2)) o(k)
          CROSS JOIN LATERAL (
            SELECT r.ts FROM (VALUES (1, 10)) l(k, ts)
            ASOF JOIN LATERAL (
              SELECT i.ts FROM (VALUES (7, 1, 1), (9, 1, 2)) i(ts, k, g)
              WHERE i.k = l.k AND i.g = o.k
            ) r MATCH_CONDITION (l.ts >= r.ts)
          ) j ORDER BY o.k",
            "| 2 | 9  |",
        ),
        (
            "SELECT l.k, r.ts FROM (VALUES (1, 10, 2), (2, 10, 2)) l(k, ts, g)
          ASOF JOIN LATERAL (
            SELECT i.k, i.ts FROM (VALUES (1, 7, 2), (1, 9, 1), (2, 8, 1)) i(k, ts, g)
            WHERE i.g = l.g
          ) r MATCH_CONDITION (l.ts >= r.ts) USING (k) ORDER BY l.k",
            "| 2 |    |",
        ),
    ] {
        let frame = ctx.sql(sql).await?;
        let plan = frame.clone().into_optimized_plan()?;
        assert!(plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?);
        datafusion::assert_batches_eq!(
            [
                "+---+----+",
                "| k | ts |",
                "+---+----+",
                "| 1 | 7  |",
                second,
                "+---+----+"
            ],
            &frame.collect().await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_rejects_a_volatile_sibling() -> DFResult<()> {
    let branch = "SELECT r.ts FROM (VALUES (1, 10)) l(k, ts)
        ASOF JOIN LATERAL (
          SELECT i.ts FROM (VALUES (7, 1)) i(ts, k) WHERE i.k = l.k
        ) r MATCH_CONDITION (l.ts >= r.ts)";
    let volatile = branch.replace("i.k = l.k", "i.k = l.k AND random() < 1");
    let frame = enabled()
        .sql(&format!("{branch} UNION ALL {volatile}"))
        .await?;
    let err = frame.collect().await.unwrap_err();
    assert!(
        err.to_string()
            .contains("requires a bounded, decorrelatable plan"),
        "{err}"
    );
    Ok(())
}

#[tokio::test]
async fn asof_roundtrip_preserves_lateral_eligibility() -> DFResult<()> {
    let ctx = enabled();
    let frame = ctx
        .sql(
            "SELECT l.id, r.ts
         FROM (VALUES (1, 10, 2), (2, 10, 4)) l(id, ts, upper_v)
         ASOF JOIN LATERAL (
           SELECT i.ts FROM (VALUES (7, 1), (9, 3)) i(ts, v)
           WHERE i.v < l.upper_v
         ) r MATCH_CONDITION (l.ts >= r.ts)
         ORDER BY l.id",
        )
        .await?;
    let optimized = frame.clone().into_optimized_plan()?;
    for plan in [frame.logical_plan(), &optimized] {
        let rendered = datafusion::sql::unparser::plan_to_sql(plan)?.to_string();
        let parsed = ctx.sql(&rendered).await?;
        assert_eq!(parsed.logical_plan().schema(), plan.schema());
        datafusion::assert_batches_eq!(
            [
                "+----+----+",
                "| id | ts |",
                "+----+----+",
                "| 1  | 7  |",
                "| 2  | 9  |",
                "+----+----+"
            ],
            &parsed.collect().await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn legacy_asof_rejects_direct_lateral_capture_of_its_left_input() -> DFResult<()> {
    let mut config = SessionConfig::new();
    config.options_mut().optimizer.enable_top_down_decorrelation = false;
    let ctx = SessionContext::new_with_config(config);
    let sql = "SELECT l.ts, r.ts FROM (VALUES (1)) l(ts)
              ASOF JOIN LATERAL (SELECT ts FROM (VALUES (1)) q(ts) WHERE q.ts = l.ts) r
              MATCH_CONDITION (l.ts >= r.ts)";
    for prefix in ["", "EXPLAIN ANALYZE "] {
        let error = ctx.sql(&format!("{prefix}{sql}")).await.unwrap_err();
        assert!(
            error.to_string().contains(
                "ASOF JOIN does not support a correlated LATERAL right operand"
            ),
            "{error}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_reads_each_observation_once_for_256_limits() -> DFResult<()> {
    use datafusion::physical_plan::collect;

    let ctx = enabled();
    ctx.sql(
        "CREATE TABLE requests AS SELECT value AS hi, 10 AS ts, 1 AS k FROM range(256)",
    )
    .await?;
    for (predicate, keys) in [
        ("i.v < l.hi", ""),
        ("l.hi > i.v", "ON l.k = r.k"),
        ("i.v < l.hi", "USING (k)"),
        ("i.v < l.hi AND l.k = i.g", ""),
    ] {
        let sql = format!(
            "SELECT count(r.t) AS matches, sum(r.t) AS total
             FROM requests l
             ASOF JOIN LATERAL (
               SELECT i.ts AS t, i.g AS k
               FROM (VALUES (7, 1, 1), (9, 3, 1), (10, 0, 0)) i(ts, v, g)
               WHERE {predicate} AND i.g > 0
             ) r MATCH_CONDITION (l.ts >= r.t) {keys}"
        );
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        datafusion::assert_batches_eq!(
            [
                "+---------+-------+",
                "| matches | total |",
                "+---------+-------+",
                "| 254     | 2282  |",
                "+---------+-------+"
            ],
            &batches
        );
        assert_eq!(asof_input_rows(&plan)?, [Some(2)], "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_interval_keeps_one_copy_of_each_observation() -> DFResult<()> {
    use datafusion::physical_plan::collect;

    let ctx = enabled();
    ctx.sql(
        "CREATE TABLE requests AS
         SELECT value AS hi, value - 85 AS lo, 256 AS ts FROM range(256)",
    )
    .await?;
    ctx.sql(
        "CREATE TABLE observations AS SELECT value AS ts, value AS v FROM range(256)",
    )
    .await?;
    for predicate in ["i.v < l.hi AND i.v >= l.lo", "l.lo <= i.v AND l.hi > i.v"] {
        let sql = format!(
            "SELECT count(*) AS requests, count(r.ts) AS matches, sum(r.ts) AS total
             FROM requests l ASOF JOIN LATERAL (
                 SELECT i.ts FROM observations i WHERE {predicate}
             ) r MATCH_CONDITION (l.ts >= r.ts)"
        );
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        datafusion::assert_batches_eq!(
            [
                "+----------+---------+-------+",
                "| requests | matches | total |",
                "+----------+---------+-------+",
                "| 256      | 255     | 32385 |",
                "+----------+---------+-------+"
            ],
            &batches
        );
        assert_eq!(asof_input_rows(&plan)?, [Some(256)], "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_interval_leaves_future_keys_unevaluated() -> DFResult<()> {
    use arrow::array::{ArrayRef, RecordBatch};
    use datafusion::datasource::MemTable;
    use datafusion::physical_plan::{collect, joins::AsOfJoinExec};

    let mut config = SessionConfig::new().with_target_partitions(1);
    config.options_mut().optimizer.enable_top_down_decorrelation = true;
    let ctx = SessionContext::new_with_config(config);
    let observations = RecordBatch::try_from_iter([
        ("k", Arc::new(Int64Array::from(vec![1; 256])) as ArrayRef),
        ("ts", Arc::new(Int64Array::from_iter_values(0..256))),
        ("v", Arc::new(Int64Array::from_iter_values(0..256))),
    ])?;
    let batches = (0..256)
        .step_by(2)
        .map(|i| observations.slice(i, 2))
        .collect();
    let table =
        MemTable::try_new(observations.schema(), vec![batches])?.with_sort_order(vec![
            vec![col("k").sort(true, true), col("ts").sort(true, true)],
        ]);
    ctx.register_table("observations", Arc::new(table))?;

    let mut builds = Vec::new();
    for (lo, expected) in [(1, None), (0, Some(0))] {
        let sql = format!(
            "SELECT r.ts
             FROM (VALUES (1, 0, 1, 2), (1, 0, {lo}, 2)) l(k, ts, lo, hi)
             ASOF JOIN LATERAL (
                 SELECT k, ts FROM observations i WHERE l.lo <= i.v AND i.v < l.hi
             ) r MATCH_CONDITION (l.ts >= r.ts) ON l.k = r.k"
        );
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        let mut times = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
            })
            .collect::<Vec<_>>();
        times.sort();
        assert_eq!(times, [None, expected]);
        plan.apply(|node| {
            if node.downcast_ref::<AsOfJoinExec>().is_some() {
                let metrics = node.metrics().unwrap();
                assert!(metrics.sum_by_name("interval_sort_mem_used").is_some());
                builds.push(metrics.sum_by_name("build_mem_used").unwrap().as_usize());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    assert_eq!(builds.len(), 2);
    assert_eq!(builds[0], builds[1]);
    Ok(())
}

#[tokio::test]
async fn explain_analyze_lateral_asof() -> DFResult<()> {
    use datafusion::common::test_util::batches_to_string;

    let ctx = enabled();
    let sql = "SELECT l.id, r.ts
         FROM (VALUES (1, 10, 2), (2, 10, 4)) l(id, ts, hi)
         ASOF JOIN LATERAL (
           SELECT i.ts FROM (VALUES (7, 1), (9, 3)) i(ts, v)
           WHERE i.v < l.hi
         ) r MATCH_CONDITION (l.ts >= r.ts)";
    let rows = ctx.sql(sql).await?.collect().await?;
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    let analyze = ctx.sql(&format!("EXPLAIN ANALYZE VERBOSE {sql}")).await?;
    let schema = analyze.schema().as_arrow().clone();
    let result = analyze.collect().await?;
    assert_eq!(result[0].schema().as_ref(), &schema);
    let text = batches_to_string(&result);
    assert!(
        text.lines()
            .any(|line| line.contains("AsOfJoinExec:") && line.contains("output_rows=2")),
        "{text}"
    );
    assert!(text.contains("Plan with Full Metrics"), "{text}");
    let scalar = "SELECT (SELECT max(v) FROM (VALUES (1), (2)) i(v) WHERE i.v = l.id)
                  FROM (VALUES (1), (2)) l(id)";
    let result = ctx
        .sql(&format!("EXPLAIN ANALYZE {scalar}"))
        .await?
        .collect()
        .await?;
    assert!(batches_to_string(&result).contains("output_rows=2"));
    let unsupported = sql.replace("i.v < l.hi", "i.v < l.hi + random()");
    let expected = ctx.sql(&unsupported).await?.collect().await.unwrap_err();
    let actual = ctx
        .sql(&format!("EXPLAIN ANALYZE {unsupported}"))
        .await?
        .collect()
        .await
        .unwrap_err();
    assert_eq!(actual.strip_backtrace(), expected.strip_backtrace());
    Ok(())
}

#[tokio::test]
async fn lateral_asof_projects_computed_bounds() -> DFResult<()> {
    check_computed_bounds(false).await
}

#[cfg(feature = "parquet")]
#[tokio::test]
async fn lateral_asof_projects_computed_parquet_bounds() -> DFResult<()> {
    check_computed_bounds(true).await
}

async fn check_computed_bounds(parquet: bool) -> DFResult<()> {
    use datafusion::logical_expr::ExprSchemable;

    let ctx = enabled();
    let dir = tempfile::tempdir()?;
    for (table, rows) in [
        (
            "requests",
            "(VALUES (1,10,2,true), (2,10,4,true), (3,10,4,false),
                          (4,10,4,NULL), (5,10,NULL,true))",
        ),
        (
            "observations",
            "(VALUES (1,7,1,true), (2,9,3,true), (3,10,1,false))",
        ),
    ] {
        let source = format!(
            "SELECT *, CAST(v AS INT) AS small_v FROM {rows} t(id, ts, v, active)"
        );
        if parquet {
            let path = dir.path().join(format!("{table}.parquet"));
            ctx.sql(&format!(
                "COPY ({source}) TO '{}' STORED AS PARQUET",
                path.display()
            ))
            .await?
            .collect()
            .await?;
            ctx.sql(&format!(
                "CREATE EXTERNAL TABLE {table} STORED AS PARQUET LOCATION '{}'",
                path.display()
            ))
            .await?;
        } else {
            ctx.sql(&format!("CREATE TABLE {table} AS {source}"))
                .await?;
        }
    }
    for (value, limit, guard) in [
        ("i.v * 1", "l.v - 0", "AND l.active"),
        ("CAST(i.small_v AS BIGINT)", "l.v", "AND l.active"),
        ("i.v", "CAST(l.small_v AS BIGINT)", "AND l.active"),
        ("CASE WHEN i.ts = 7 THEN i.v END", "l.v", "AND l.active"),
        ("i.v", "CASE WHEN l.active THEN l.v END", ""),
        ("i.v + 1", "l.v + 1", "AND l.active"),
    ] {
        let sql = format!(
            "SELECT l.id, r.ts, r.reading FROM requests l
             ASOF JOIN LATERAL (
               SELECT i.ts, {value} AS reading FROM observations i
               WHERE i.ts < 10 AND {value} < {limit} {guard}
             ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY l.id"
        );
        let frame = ctx.sql(&sql).await?;
        let plan = frame
            .clone()
            .into_optimized_plan()
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(plan.schema(), frame.logical_plan().schema());
        let mut joins = 0;
        plan.apply(|node| {
            if let LogicalPlan::AsOfJoin(join) = node {
                joins += 1;
                let bound = join
                    .bounds
                    .first()
                    .unwrap_or_else(|| panic!("{}", plan.display_indent()));
                assert_eq!(bound.right, col("r.reading"));
                assert_eq!(bound.left.get_type(join.left.schema())?, DataType::Int64);
                assert_eq!(bound.right.get_type(join.right.schema())?, DataType::Int64);
            }
            assert!(
                !matches!(node, LogicalPlan::MaterializedCte(_)),
                "{}",
                plan.display_indent()
            );
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(joins, 1);
        let (first, time, second) = match value {
            "i.v + 1" => (2, 9, 4),
            "CASE WHEN i.ts = 7 THEN i.v END" => (1, 7, 1),
            _ => (1, 9, 3),
        };
        let direct = frame.clone().collect().await?;
        for input in [frame.logical_plan(), &plan] {
            let rendered = datafusion::sql::unparser::plan_to_sql(input)?.to_string();
            let parsed = ctx.sql(&rendered).await?;
            assert_eq!(parsed.logical_plan().schema(), input.schema(), "{rendered}");
            let rows = parsed
                .collect()
                .await
                .unwrap_or_else(|error| panic!("{rendered}: {error}"));
            assert_eq!(
                datafusion::common::test_util::batches_to_string(&rows),
                datafusion::common::test_util::batches_to_string(&direct),
                "{rendered}"
            );
            datafusion::assert_batches_eq!(
                [
                    "+----+----+---------+",
                    "| id | ts | reading |",
                    "+----+----+---------+",
                    &format!("| 1  | 7  | {first}       |"),
                    &format!("| 2  | {time}  | {second}       |"),
                    "| 3  |    |         |",
                    "| 4  |    |         |",
                    "| 5  |    |         |",
                    "+----+----+---------+"
                ],
                &rows
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_rejects_unsafe_expression_movement() -> DFResult<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let ctx = enabled();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    ctx.register_udf(create_udf(
        "record_bound",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(move |args| {
            observed.fetch_add(
                ColumnarValue::values_to_arrays(args)?[0].len(),
                Ordering::Relaxed,
            );
            Ok(args[0].clone())
        }),
    ));
    for predicate in [
        "CAST(i.bad AS BIGINT) < l.v",
        "CAST(i.v AS INT) < l.v",
        "ABS(i.v) < l.v",
        "i.v / i.zero < l.v",
        "i.v / -1 < l.v",
        "-i.v < l.v",
        "CAST(i.v AS BIGINT UNSIGNED) < CAST(l.v AS BIGINT UNSIGNED)",
        "i.v * 2 < l.v AND i.v - 1 > l.v",
        "i.v * 2 < l.v AND i.v - 1 <= l.v",
        "CASE WHEN i.zero <> 0 THEN i.v / i.zero ELSE i.v END < l.v",
        "record_bound(i.v) < l.v",
        "i.v < record_bound(l.v)",
        "i.v < l.v AND record_bound(l.v) > 0",
        "i.v < l.v AND record_bound(i.v) > 0",
        "i.v < l.v AND i.v / i.zero > 0",
        "l.v / l.zero > 0",
        "record_bound(l.v) > 0",
        "CAST(i.v AS TIMESTAMP) < CAST(l.v AS TIMESTAMP)",
        "i.v < CAST(l.bad AS BIGINT)",
        "i.v < l.v / l.zero",
        "CASE WHEN i.zero = 0 THEN i.v ELSE record_bound(i.v) END < l.v",
    ] {
        let sql = format!(
            "SELECT r.ts FROM (SELECT 10 AS ts, 4 AS v, 'bad' AS bad, 0 AS zero WHERE FALSE) l
             ASOF JOIN LATERAL (
               SELECT i.ts FROM (VALUES (9, -9223372036854775808, 'bad', 0)) i(ts, v, bad, zero)
               WHERE {predicate}
             ) r MATCH_CONDITION (l.ts >= r.ts)"
        );
        let error = ctx.sql(&sql).await?.into_optimized_plan().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("requires a bounded, decorrelatable plan"),
            "{sql}: {error}"
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let sql = "SELECT CASE WHEN r.ts IS NOT NULL THEN record_bound(r.ts) END
        FROM (VALUES (10,2), (10,2), (10,NULL)) l(ts,v)
        ASOF JOIN LATERAL (
          SELECT i.ts FROM (VALUES (7,1), (9,3)) i(ts,v)
          WHERE i.v + 1 <= l.v
        ) r MATCH_CONDITION (l.ts >= r.ts)";
    ctx.sql(sql).await?.collect().await?;
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    Ok(())
}

#[tokio::test]
async fn lateral_asof_keeps_mixed_and_disjunctive_filters_in_the_domain() -> DFResult<()>
{
    let ctx = enabled();
    for predicate in [
        "i.v + l.hi < l.hi + l.hi",
        "i.v < l.hi OR i.v = 1",
        "i.v < l.hi AND i.ts <= l.ts",
    ] {
        let sql = format!(
            "SELECT l.id, r.ts FROM (VALUES (1, 10, 3, 1), (2, 10, 5, 2)) l(id, ts, hi, lo)
             ASOF JOIN LATERAL (
               SELECT i.ts FROM (VALUES (7, 1), (9, 3)) i(ts, v)
               WHERE {predicate}
             ) r MATCH_CONDITION (l.ts >= r.ts)"
        );
        let frame = ctx.sql(&sql).await?;
        let optimized = frame.clone().into_optimized_plan()?;
        assert!(
            optimized.exists(|node| Ok(
                matches!(node, LogicalPlan::AsOfJoin(join) if join.bounds.is_empty())
            ))?,
            "{sql}"
        );
        datafusion::assert_batches_sorted_eq!(
            [
                "+----+----+",
                "| id | ts |",
                "+----+----+",
                "| 1  | 7  |",
                "| 2  | 9  |",
                "+----+----+"
            ],
            &frame.collect().await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_matches_sql_order_for_bytes_and_booleans() -> DFResult<()> {
    use datafusion::common::test_util::batches_to_string;

    let ctx = enabled();
    for ty in [
        "Utf8",
        "LargeUtf8",
        "Utf8View",
        "Binary",
        "LargeBinary",
        "BinaryView",
        "FixedSizeBinary(2)",
        "Boolean",
    ] {
        let source = match ty {
            "Boolean" => "s > 'b'",
            "FixedSizeBinary(2)" => "code",
            _ => "s",
        };
        ctx.sql(&format!(
            "CREATE OR REPLACE TABLE readings AS
             SELECT ts, arrow_cast({source}, '{ty}') AS tag FROM (VALUES
               (1, '', X'0000'), (2, 'a', X'0080'), (3, 'b', X'00FF'),
               (4, 'é shared prefix a', X'FF00'), (5, 'é shared prefix b', X'FF01'),
               (6, 'é shared prefix a', X'FF00'), (7, NULL, NULL)
             ) i(ts,s,code)"
        ))
        .await?;
        let table = ctx.table("readings").await?;
        assert_eq!(table.schema().field(1).data_type().to_string(), ty);
        for op in ["<", "<=", ">", ">="] {
            let frame = ctx
                .sql(&format!(
                    "SELECT l.ts AS id, r.ts FROM readings l
                     ASOF JOIN LATERAL (
                       SELECT i.ts FROM readings i WHERE i.tag {op} l.tag
                     ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY id"
                ))
                .await?;
            let plan = frame.clone().into_optimized_plan()?;
            assert_eq!(plan.schema(), frame.logical_plan().schema());
            assert!(
                plan.exists(|node| Ok(
                    matches!(node, LogicalPlan::AsOfJoin(join) if !join.bounds.is_empty())
                ))?,
                "{ty} {op}: {}",
                plan.display_indent()
            );
            let expected = ctx
                .sql(&format!(
                    "SELECT l.ts AS id, max(i.ts) AS ts FROM readings l
                     LEFT JOIN readings i ON l.ts >= i.ts AND i.tag {op} l.tag
                     GROUP BY l.ts ORDER BY id"
                ))
                .await?
                .collect()
                .await?;
            let actual = frame.collect().await?;
            assert_eq!(
                batches_to_string(&actual),
                batches_to_string(&expected),
                "{ty} {op}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_compares_exact_bounds_independently_of_time() -> DFResult<()> {
    let ctx = enabled();
    for ty in [
        "Timestamp(Nanosecond, None)",
        r#"Timestamp(Microsecond, Some("UTC"))"#,
        "Time32(Millisecond)",
        "Time64(Nanosecond)",
        "Duration(Second)",
        "Decimal32(9, 2)",
        "Decimal64(18, 2)",
        "Decimal128(38, 2)",
    ] {
        let value = if ty.starts_with("Time32") {
            "CAST(v AS INT)"
        } else {
            "v"
        };
        ctx.sql(&format!(
            "CREATE OR REPLACE TABLE readings AS
             SELECT ts, arrow_cast({value}, '{ty}') AS v
             FROM (VALUES (7, 1), (9, 3), (10, NULL)) i(ts,v)"
        ))
        .await?;
        ctx.sql(&format!(
            "CREATE OR REPLACE TABLE requests AS
             SELECT id, 10 AS ts, arrow_cast({value}, '{ty}') AS hi
             FROM (VALUES (1, 3), (2, 4), (3, NULL)) i(id,v)"
        ))
        .await?;
        let frame = ctx
            .sql(
                "SELECT l.id, r.ts FROM requests l
             ASOF JOIN LATERAL (
               SELECT i.ts FROM readings i WHERE i.v < l.hi
             ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY l.id",
            )
            .await?;
        let plan = frame.clone().into_optimized_plan()?;
        assert!(
            plan.exists(|node| Ok(
                matches!(node, LogicalPlan::AsOfJoin(join) if !join.bounds.is_empty())
            ))?,
            "{ty}: {}",
            plan.display_indent()
        );
        datafusion::assert_batches_eq!(
            [
                "+----+----+",
                "| id | ts |",
                "+----+----+",
                "| 1  | 7  |",
                "| 2  | 9  |",
                "| 3  |    |",
                "+----+----+"
            ],
            &frame.collect().await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_intersects_limits_before_matching() -> DFResult<()> {
    let ctx = enabled();
    for (predicate, loose, tied) in [
        ("i.v <= l.a AND l.b > i.v AND i.v <= l.a", 4, 7),
        ("l.a <= i.v AND i.v > l.b AND l.a <= i.v", 0, 8),
    ] {
        let sql = format!(
            "SELECT l.id, r.ts
             FROM (VALUES (1,10,2,2), (2,10,2,{loose}), (2,10,2,{loose}),
                          (3,10,NULL,2), (4,10,2,NULL)) l(id,ts,a,b)
             ASOF JOIN LATERAL (
               SELECT i.ts,i.v FROM (VALUES (7,1),(8,3),(9,2),(10,NULL)) i(ts,v)
               WHERE i.ts > 0 AND {predicate}
             ) r MATCH_CONDITION (l.ts >= r.ts)
             ORDER BY l.id LIMIT 5"
        );
        let frame = ctx.sql(&sql).await?;
        let plan = frame.clone().into_optimized_plan()?;
        assert_eq!(plan.schema(), frame.logical_plan().schema());
        plan.apply(|node| {
            if let LogicalPlan::AsOfJoin(join) = node {
                let rebuilt = node
                    .with_new_exprs(
                        node.expressions(),
                        vec![join.left.as_ref().clone(), join.right.as_ref().clone()],
                    )?
                    .recompute_schema()?;
                assert_eq!(join.bounds.len(), 3, "{}", plan.display_indent());
                assert_eq!(&rebuilt, node);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        for input in [frame.logical_plan(), &plan] {
            let rendered = datafusion::sql::unparser::plan_to_sql(input)?.to_string();
            let parsed = ctx.sql(&rendered).await?;
            assert_eq!(parsed.logical_plan().schema(), input.schema(), "{rendered}");
            datafusion::assert_batches_eq!(
                [
                    "+----+----+",
                    "| id | ts |",
                    "+----+----+",
                    &format!("| 1  | {tied}  |"),
                    "| 2  | 9  |",
                    "| 2  | 9  |",
                    "| 3  |    |",
                    "| 4  |    |",
                    "+----+----+"
                ],
                &parsed.collect().await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_shares_a_computed_reading_through_renames() -> DFResult<()> {
    let ctx = enabled();
    let sql = "SELECT l.id, r.ts
        FROM (VALUES (1,10,6,6,true), (2,10,6,7,true),
                     (3,10,6,7,false), (4,10,6,7,NULL)) l(id,ts,a,b,active)
        ASOF JOIN LATERAL (
            SELECT s.t AS ts,s.reading AS v FROM (
                SELECT i.ts AS t,i.v * 2 AS reading FROM (VALUES (7,1),(9,3)) i(ts,v)
                WHERE i.v * 2 <= l.a
            ) s WHERE l.b > s.reading AND l.active
        ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY l.id";
    let frame = ctx.sql(sql).await?;
    let plan = frame.clone().into_optimized_plan()?;
    assert!(
        plan.exists(|node| Ok(
            matches!(node, LogicalPlan::AsOfJoin(join) if join.bounds.len() == 2)
        ))?,
        "{}",
        plan.display_indent()
    );
    datafusion::assert_batches_eq!(
        [
            "+----+----+",
            "| id | ts |",
            "+----+----+",
            "| 1  | 7  |",
            "| 2  | 9  |",
            "| 3  |    |",
            "| 4  |    |",
            "+----+----+"
        ],
        &frame.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn lateral_asof_reuses_projected_limits() -> DFResult<()> {
    let ctx = enabled();
    let sql = "SELECT l.id, r.ts FROM (VALUES
                 (1,10,4,4), (2,10,6,4), (3,10,6,NULL)
               ) l(id,ts,cap,units)
               ASOF JOIN LATERAL (
                 SELECT i.ts FROM (VALUES (7,1),(9,3)) i(ts,v)
                 WHERE i.v * 2 <= l.cap + 1 AND l.units * 2 > i.v * 2
                   AND i.v * 2 <= l.units * 2
               ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY l.id";
    let frame = ctx.sql(sql).await?;
    let plan = frame.clone().into_optimized_plan()?;
    plan.apply(|node| {
        if let LogicalPlan::AsOfJoin(join) = node {
            let [a, b, c] = join.bounds.as_ref() else {
                panic!("{}", plan.display_indent())
            };
            assert_ne!(a.left, b.left);
            assert_eq!(b.left, c.left, "{}", plan.display_indent());
            assert_eq!(a.right, b.right);
            assert_eq!(b.right, c.right);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    datafusion::assert_batches_eq!(
        [
            "+----+----+",
            "| id | ts |",
            "+----+----+",
            "| 1  | 7  |",
            "| 2  | 9  |",
            "| 3  |    |",
            "+----+----+"
        ],
        &frame.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn lateral_asof_keeps_distinct_slots_with_the_same_name_in_the_domain()
-> DFResult<()> {
    let ctx = enabled();
    let frame = ctx.sql(
        "SELECT r.ts FROM (VALUES (10, 3, 5)) l(ts,a,b)
         ASOF JOIN LATERAL (
           SELECT s.ts FROM (
             SELECT i.ts, i.other AS v FROM (VALUES (7,1,4), (8,4,1), (9,1,6)) i(ts,v,other)
             WHERE i.v < l.a
           ) s WHERE s.v < l.b
         ) r MATCH_CONDITION (l.ts >= r.ts)"
    ).await?;
    let plan = frame.clone().into_optimized_plan()?;
    assert!(
        plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?,
        "{}",
        plan.display_indent()
    );
    datafusion::assert_batches_eq!(
        ["+----+", "| ts |", "+----+", "| 7  |", "+----+"],
        &frame.collect().await?
    );
    Ok(())
}

async fn check_asof_pair(
    requests: &str,
    candidates: [&str; 2],
    expected_bounds: usize,
    second: &str,
) -> DFResult<()> {
    let ctx = enabled();
    for candidate in candidates {
        let sql = format!(
            "SELECT l.id, r.ts FROM {requests} l(id,ts,a,b)
             ASOF JOIN LATERAL ({candidate}) r
             MATCH_CONDITION (l.ts >= r.ts) ORDER BY l.id"
        );
        let frame = ctx.sql(&sql).await?;
        let plan = frame.clone().into_optimized_plan()?;
        assert_eq!(plan.schema(), frame.logical_plan().schema());
        assert!(
            plan.exists(|node| Ok(matches!(
                node, LogicalPlan::AsOfJoin(join) if join.bounds.len() == expected_bounds
                    && join.bounds.iter().all(|b| b.right == join.bounds[0].right)
            )))?,
            "{}",
            plan.display_indent()
        );
        assert!(
            !plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?
        );
        let original = datafusion::sql::unparser::plan_to_sql(frame.logical_plan())?;
        for df in [frame, ctx.sql(&original.to_string()).await?] {
            datafusion::assert_batches_eq!(
                [
                    "+----+----+",
                    "| id | ts |",
                    "+----+----+",
                    "| 1  | 7  |",
                    second,
                    "| 3  |    |",
                    "+----+----+"
                ],
                &df.collect().await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_tracks_raw_operands_across_reordered_aliases() -> DFResult<()> {
    check_asof_pair(
        "(VALUES (1,10,6,6),(2,10,6,7),(3,10,6,NULL))",
        [
            "SELECT s.t AS ts FROM (
               SELECT i.v * 2 AS reading, i.ts AS t FROM (VALUES (7,1),(9,3)) i(ts,v)
               WHERE i.v * 2 <= l.a
             ) s WHERE s.reading < l.b",
            "SELECT s.t AS ts FROM (
               SELECT d.ts AS t, d.v AS raw_v FROM (
                 SELECT i.v, i.ts FROM (VALUES (7,1),(9,3)) i(ts,v)
                 WHERE l.a >= i.v * 2
               ) d
             ) s WHERE l.b > s.raw_v * 2",
        ],
        2,
        "| 2  | 9  |",
    )
    .await
}

#[tokio::test]
async fn lateral_asof_accepts_a_separate_request_guard() -> DFResult<()> {
    check_asof_pair(
        "(VALUES (1,10,2,0),(2,10,4,4),(3,10,NULL,1))",
        [
            "SELECT i.ts FROM (VALUES (7,1),(9,3)) i(ts,v)
             WHERE i.v < CASE WHEN l.a - l.b > 0 THEN l.a END",
            "SELECT i.ts FROM (VALUES (7,1),(9,3)) i(ts,v)
             WHERE l.a > i.v AND l.a - l.b > 0",
        ],
        1,
        "| 2  |    |",
    )
    .await
}

#[tokio::test]
async fn lateral_asof_keeps_a_computed_local_filter_below_matching() -> DFResult<()> {
    check_asof_pair(
        "(VALUES (1,10,2,0),(2,10,4,4),(3,10,NULL,1))",
        [
            "SELECT i.ts FROM (VALUES (7,1),(9,3),(10,-1)) i(ts,v)
             WHERE CASE WHEN i.v * 2 > 0 THEN i.v END < l.a",
            "SELECT i.ts FROM (VALUES (7,1),(9,3),(10,-1)) i(ts,v)
             WHERE i.v < l.a AND i.v * 2 > 0",
        ],
        1,
        "| 2  | 9  |",
    )
    .await
}

#[tokio::test]
async fn lateral_asof_guard_alone_preserves_unmatched_requests() -> DFResult<()> {
    let ctx = enabled();
    for constraint in ["", "ON l.k = r.k", "USING (k)"] {
        let sql = format!(
            "SELECT l.id, r.ts FROM (VALUES
               (1,8,1,2,1), (2,9,1,4,4), (3,10,1,4,NULL), (4,11,1,4,1)
             ) l(id,ts,k,a,b)
             ASOF JOIN LATERAL (
               SELECT i.ts, i.k FROM (VALUES (7,1),(9,1)) i(ts,k)
               WHERE l.a - l.b > 0
             ) r MATCH_CONDITION (l.ts >= r.ts) {constraint} ORDER BY l.id"
        );
        let frame = ctx.sql(&sql).await?;
        let plan = frame.clone().into_optimized_plan()?;
        assert_eq!(plan.schema(), frame.logical_plan().schema());
        assert!(
            !plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?
        );
        let original = datafusion::sql::unparser::plan_to_sql(frame.logical_plan())?;
        let optimized = datafusion::sql::unparser::plan_to_sql(&plan)?;
        for df in [
            frame,
            ctx.sql(&original.to_string()).await?,
            ctx.sql(&optimized.to_string()).await?,
        ] {
            datafusion::assert_batches_eq!(
                [
                    "+----+----+",
                    "| id | ts |",
                    "+----+----+",
                    "| 1  | 7  |",
                    "| 2  |    |",
                    "| 3  |    |",
                    "| 4  | 9  |",
                    "+----+----+"
                ],
                &df.collect().await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_keeps_the_named_using_key_among_equivalent_aliases() -> DFResult<()>
{
    let ctx = enabled();
    let sql = "SELECT l.id, r.ts, r.copy FROM (VALUES (1,10,1,true), (2,10,2,false)) l(id,ts,k,active)
               ASOF JOIN LATERAL (
                 SELECT s.copy, s.k, s.ts FROM (
                   SELECT i.k AS copy, i.k, i.ts FROM (VALUES (7,1),(9,2)) i(ts,k)
                 ) s WHERE s.k = l.k AND l.active
               ) r MATCH_CONDITION (l.ts >= r.ts) USING (k) ORDER BY l.id";
    let frame = ctx.sql(sql).await?;
    let plan = frame.clone().into_optimized_plan()?;
    assert_eq!(plan.schema(), frame.logical_plan().schema());
    assert!(
        plan.exists(|p| Ok(matches!(p, LogicalPlan::AsOfJoin(join)
        if join.on == [(col("l.k"), col("r.k"))])))?,
        "{}",
        plan.display_indent()
    );
    assert!(!plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?);
    let rendered = datafusion::sql::unparser::plan_to_sql(&plan)?.to_string();
    assert!(rendered.contains("USING(k)"), "{rendered}");
    for df in [frame, ctx.sql(&rendered).await?] {
        datafusion::assert_batches_eq!(
            [
                "+----+----+------+",
                "| id | ts | copy |",
                "+----+----+------+",
                "| 1  | 7  | 1    |",
                "| 2  |    |      |",
                "+----+----+------+"
            ],
            &df.collect().await?
        );
    }
    Ok(())
}
