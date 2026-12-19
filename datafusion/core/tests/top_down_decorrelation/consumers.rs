// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use datafusion::arrow::array::RecordBatch;

fn enabled() -> DFResult<SessionContext> {
    let mut config = SessionConfig::new()
        .with_batch_size(2)
        .with_target_partitions(4);
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    Ok(SessionContext::new_with_config(config))
}

async fn run(ctx: &SessionContext, sql: &str) -> DFResult<Vec<RecordBatch>> {
    ctx.sql(sql).await?.collect().await
}

async fn inherited_rows(ctx: &SessionContext, sql: &str) -> DFResult<Vec<RecordBatch>> {
    let frame = ctx.sql(sql).await?;
    let plan = frame.clone().into_optimized_plan()?;
    plan.apply_with_subqueries(|node| {
        if matches!(node, LogicalPlan::Extension(_)) {
            return Ok(TreeNodeRecursion::Jump);
        }
        assert!(
            !node.contains_outer_reference(),
            "{}",
            plan.display_indent()
        );
        Ok(TreeNodeRecursion::Continue)
    })?;
    frame.collect().await
}

#[tokio::test]
async fn inherited_aggregate_crosses_a_lateral_input() -> DFResult<()> {
    let ctx = enabled()?;
    for (value, input, expected) in [
        ("COUNT(o.k)", "(VALUES (5), (NULL), (5))", 2),
        ("MAX(o.k)", "(VALUES (5), (NULL), (5))", 5),
        ("COUNT(o.k) + i.k", "(VALUES (5), (NULL), (5))", 3),
        ("COUNT(o.k)", "(SELECT 1 WHERE false)", 0),
    ] {
        let sql = format!(
            "SELECT (SELECT l.n FROM (VALUES (1)) i(k)
                     CROSS JOIN LATERAL (SELECT {value} AS n) l LIMIT 1) AS n
             FROM {input} o(k)"
        );
        let rows = inherited_rows(&ctx, &sql).await?;
        datafusion::assert_batches_eq!(
            [
                "+---+",
                "| n |",
                "+---+",
                &format!("| {expected} |"),
                "+---+"
            ],
            &rows
        );
    }
    Ok(())
}

#[tokio::test]
async fn inherited_values_cross_scopes_without_local_captures() -> DFResult<()> {
    let ctx = enabled()?;
    for inner in [
        "SELECT (SELECT o.k) FROM (VALUES (1)) i(k)",
        "SELECT l.n FROM (VALUES (1)) i(k) LEFT JOIN LATERAL (SELECT o.k AS n) l ON TRUE",
        "SELECT l.n FROM (VALUES (1)) i(k) CROSS JOIN LATERAL (SELECT (SELECT o.k) AS n) l",
    ] {
        let sql = format!(
            "SELECT o.k, ({inner} LIMIT 1) AS n
             FROM (VALUES ('x'), (NULL), ('y'), ('x')) o(k) ORDER BY o.k"
        );
        let rows = inherited_rows(&ctx, &sql).await?;
        datafusion::assert_batches_eq!(
            [
                "+---+---+",
                "| k | n |",
                "+---+---+",
                "| x | x |",
                "| x | x |",
                "| y | y |",
                "|   |   |",
                "+---+---+"
            ],
            &rows
        );
    }
    Ok(())
}

#[tokio::test]
async fn inherited_scope_excludes_references_bound_inside_the_lateral() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT o.k, l.n FROM (VALUES (1)) o(k)
        CROSS JOIN LATERAL (
            SELECT (SELECT o.k) AS n FROM (VALUES (2)) o(k)
        ) l";
    let frame = ctx.sql(sql).await?;
    let plan = frame.logical_plan();
    assert!(
        !plan.exists(|node| Ok(matches!(node, LogicalPlan::Subquery(_))))?,
        "{}",
        plan.display_indent()
    );
    datafusion::assert_batches_eq!(
        [
            "+---+---+",
            "| k | n |",
            "+---+---+",
            "| 1 | 2 |",
            "+---+---+"
        ],
        &inherited_rows(&ctx, sql).await?
    );
    Ok(())
}

#[tokio::test]
async fn inherited_and_local_references_can_have_the_same_name_and_type() -> DFResult<()>
{
    let ctx = enabled()?;
    let local = "(SELECT (SELECT o.k) FROM (VALUES (2)) o(k) LIMIT 1)";
    let inherited = "(SELECT o.k)";
    for (left, right) in [(local, inherited), (inherited, local)] {
        let sql = format!(
            "SELECT o.k, l.n FROM (VALUES (5), (6)) o(k)
             CROSS JOIN LATERAL (SELECT {left} + {right} AS n) l ORDER BY o.k"
        );
        datafusion::assert_batches_eq!(
            [
                "+---+---+",
                "| k | n |",
                "+---+---+",
                "| 5 | 7 |",
                "| 6 | 8 |",
                "+---+---+"
            ],
            &inherited_rows(&ctx, &sql).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn inherited_membership_compares_the_outer_value() -> DFResult<()> {
    let ctx = enabled()?;
    let sql =
        "SELECT o.k, (SELECT 5 IN (SELECT o.k) FROM (VALUES (1)) i(k) LIMIT 1) AS hit
               FROM (VALUES (5), (NULL), (6)) o(k) ORDER BY o.k";
    let rows = inherited_rows(&ctx, sql).await?;
    datafusion::assert_batches_eq!(
        [
            "+---+-------+",
            "| k | hit   |",
            "+---+-------+",
            "| 5 | true  |",
            "| 6 | false |",
            "|   |       |",
            "+---+-------+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn inherited_predicate_in_a_negated_subquery() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT o.k, (SELECT NOT EXISTS (SELECT 1 WHERE o.k = 5)
                           FROM (VALUES (1)) i(k) LIMIT 1) AS hit
               FROM (VALUES (5), (NULL), (6)) o(k) ORDER BY o.k";
    let rows = inherited_rows(&ctx, sql).await?;
    datafusion::assert_batches_eq!(
        [
            "+---+-------+",
            "| k | hit   |",
            "+---+-------+",
            "| 5 | false |",
            "| 6 | true  |",
            "|   | true  |",
            "+---+-------+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn exists_requests_rows_and_set_comparison_requests_values() -> DFResult<()> {
    let ctx = enabled()?;
    let scalar = "(SELECT v FROM (VALUES (1), (2)) AS s(v))";
    let plain = format!("SELECT EXISTS (SELECT {scalar}) AS has_row");
    let rows = run(&ctx, &plain).await?;
    datafusion::assert_batches_eq!(
        [
            "+---------+",
            "| has_row |",
            "+---------+",
            "| true    |",
            "+---------+"
        ],
        &rows
    );

    for rhs in [
        format!("SELECT {scalar} INTERSECT SELECT 1"),
        format!("SELECT 1 FROM (SELECT {scalar} AS v) s WHERE s.v = 1"),
        format!("SELECT DISTINCT {scalar} FROM (VALUES (1), (2)) v(k) OFFSET 1"),
    ] {
        let sql = format!("SELECT EXISTS ({rhs}) AS matched");
        let error = run(&ctx, &sql).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Scalar subquery returned more than one row"),
            "{sql}: {error}"
        );
    }
    Ok(())
}

async fn analyzed(ctx: &SessionContext, sql: &str) -> DFResult<LogicalPlan> {
    let state = ctx.state();
    let plan = state.create_logical_plan(sql).await?;
    state
        .analyzer()
        .execute_and_check(plan, state.config_options(), |_, _| {})
}

#[tokio::test]
async fn correlated_membership_compares_formatted_integers_as_text() -> DFResult<()> {
    let ctx = enabled()?;
    let cases = [
        (
            "SELECT o.id FROM (VALUES (1, 0, '1'), (2, 0, '01'), (3, 0, '2'),
                                      (4, 1, '1'), (5, 2, '1'), (6, 0, NULL)) o(id, lo, probe)
             WHERE o.probe IN (SELECT CAST(i.k AS VARCHAR)
               FROM (VALUES (1), (2), (NULL)) i(k) WHERE i.k > o.lo)",
            vec![1, 3],
            true,
        ),
        (
            "SELECT o.id FROM (VALUES (1, 0, '1'), (2, 0, '01'), (3, 0, '2'),
                                      (4, 1, '1'), (5, 2, '1'), (6, 0, NULL),
                                      (7, 2, NULL)) o(id, lo, probe)
             WHERE o.probe NOT IN (SELECT CAST(i.k AS VARCHAR)
               FROM (VALUES (1), (2), (NULL)) i(k)
               WHERE i.k > o.lo OR (o.id = 2 AND i.k IS NULL))",
            vec![4, 5, 7],
            true,
        ),
        (
            "SELECT o.id FROM (VALUES (1, '-9223372036854775808'),
                                      (2, '9223372036854775807'),
                                      (3, '0009223372036854775807')) o(id, probe)
             WHERE o.probe IN (SELECT CAST(i.k AS VARCHAR)
               FROM (VALUES (1, '-9223372036854775808'::BIGINT),
                            (2, 9223372036854775807::BIGINT),
                            (3, 9223372036854775807::BIGINT)) i(id, k)
               WHERE i.id = o.id)",
            vec![1, 2],
            false,
        ),
    ];
    for (sql, expected, uses_domain) in cases {
        let plan = analyzed(&ctx, sql).await?;
        assert_eq!(
            plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?,
            uses_domain,
            "{}",
            plan.display_indent()
        );
        let batches = run(&ctx, &format!("{sql} ORDER BY o.id")).await?;
        let mut actual = Vec::new();
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            actual.extend(ids.values().iter().copied());
        }
        assert_eq!(actual, expected, "{sql}");
    }
    run(&ctx, "CREATE TABLE t0 (c0 BIGINT) AS VALUES (1)").await?;
    run(&ctx, "CREATE TABLE t1 (c0 BIGINT) AS VALUES (0)").await?;
    datafusion::assert_batches_eq!(
        ["+----+", "| c0 |", "+----+", "| 0  |", "+----+"],
        &run(
            &ctx,
            "SELECT c0 FROM t1 WHERE '1' IN (
                SELECT CAST(t0.c0 AS VARCHAR) FROM t0 WHERE t0.c0 > t1.c0
            )",
        )
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn correlated_membership_keeps_null_aware_keys_with_an_independent_cast()
-> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT o.k
        FROM (VALUES (1, 1, 2), (2, 3, CAST(NULL AS INT))) o(k, a, b)
        WHERE (o.a, o.b) NOT IN (
            SELECT i.x, i.y FROM (VALUES (1, CAST(NULL AS INT), 2)) i(k, x, y)
            WHERE i.k = o.k
        )";
    let plan = ctx.sql(sql).await?.into_optimized_plan()?;
    assert!(
        plan.exists(|node| Ok(matches!(node, LogicalPlan::Join(join)
            if join.join_type == JoinType::LeftAnti && join.null_aware
                && join.on.len() == 3 && join.null_aware_value_keys == 2)))?,
        "{}",
        plan.display_indent(),
    );
    datafusion::assert_batches_eq!(
        ["+---+", "| k |", "+---+", "| 2 |", "+---+"],
        &run(&ctx, sql).await?
    );
    Ok(())
}

#[tokio::test]
async fn conditional_scalar_stays_above_the_join() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT o.k
               FROM (VALUES (1), (2), (3)) o(k)
               CROSS JOIN (VALUES (1, 7), (2, 9), (3, 11)) b(k, cost)
               WHERE b.k = o.k AND b.cost = CASE WHEN o.k <> 2 THEN (
                   SELECT i.cost FROM (VALUES (1, 7), (2, 8), (2, 9), (3, 0)) i(k, cost)
                   WHERE i.k = o.k
               ) ELSE 9 END";
    datafusion::assert_batches_sorted_eq!(
        ["+---+", "| k |", "+---+", "| 1 |", "| 2 |", "+---+"],
        &run(&ctx, sql).await?
    );
    Ok(())
}

#[tokio::test]
async fn nested_exists_in_a_filter_keeps_its_binding() -> DFResult<()> {
    let ctx = enabled()?;
    run(
        &ctx,
        "CREATE TABLE probes (x BIGINT) AS VALUES (1), (3), (3)",
    )
    .await?;
    run(
        &ctx,
        "CREATE TABLE candidates (k BIGINT) AS VALUES (1), (2)",
    )
    .await?;
    run(&ctx, "CREATE TABLE matches (v BIGINT) AS VALUES (2)").await?;
    let exists = "EXISTS (SELECT 1 FROM matches j WHERE j.v = i.k)";
    for predicate in [
        format!("o.x = i.k OR {exists}"),
        format!("o.x = i.k OR (i.k > 0 AND {exists})"),
        format!("NOT (o.x <> i.k AND NOT {exists})"),
        format!("CASE WHEN o.x = i.k THEN true ELSE {exists} END"),
        format!("COALESCE(CASE WHEN o.x = i.k THEN true END, {exists})"),
        format!("o.x = i.k OR (CASE WHEN {exists} THEN 1 ELSE 0 END) + 1 = 2"),
        "o.x = i.k OR (SELECT count(*) FROM matches j WHERE j.v = i.k) > 0".into(),
    ] {
        let sql = format!(
            "SELECT o.x FROM probes o WHERE EXISTS (
                 SELECT 1 FROM candidates i WHERE {predicate}
             )"
        );
        datafusion::assert_batches_sorted_eq!(
            [
                "+---+", "| x |", "+---+", "| 1 |", "| 3 |", "| 3 |", "+---+"
            ],
            &run(&ctx, &sql).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn nested_membership_keeps_the_probe_and_the_filter_together() -> DFResult<()> {
    let ctx = enabled()?;
    for predicate in [
        "coalesce(nullif(i.k = o.k, false), EXISTS (
             SELECT 1 FROM (VALUES (1)) j(v) WHERE j.v = i.k
         ))",
        "i.k = o.k OR (SELECT count(*) FROM (VALUES (1)) j(v) WHERE j.v = i.k) > 0",
        "i.k = o.k OR EXISTS (SELECT 1 FROM (VALUES (1)) j(v) WHERE j.v = i.k)",
    ] {
        for (probe, op, expected) in [
            ("o.mark", "IN", ["true", "NULL", "false", "NULL", "false"]),
            (
                "6 / o.p",
                "NOT IN",
                ["false", "NULL", "true", "NULL", "false"],
            ),
            (
                "6 / o.p",
                "> ANY",
                ["false", "true", "true", "NULL", "false"],
            ),
            (
                "6 / o.p",
                "< ALL",
                ["false", "false", "false", "NULL", "false"],
            ),
        ] {
            let sql = format!(
                "SELECT CASE WHEN ask THEN {probe} {op} (
                     SELECT nullif(i.k, 2) FROM (VALUES (1), (2)) i(k)
                     WHERE {predicate}
                 ) ELSE false END AS answer
                 FROM (VALUES (1, 1, 6, 1, true), (2, 2, 3, 2, true), (3, 3, 2, 3, true),
                              (4, NULL, NULL, 1, true), (5, 0, 0, 1, false)) o(id, mark, p, k, ask)
                 ORDER BY id"
            );
            let rows = run(&ctx, &sql).await?;
            let mut answers = Vec::new();
            for batch in rows {
                for row in 0..batch.num_rows() {
                    answers.push(
                        ScalarValue::try_from_array(batch.column(0), row)?.to_string(),
                    );
                }
            }
            assert_eq!(answers, expected, "{sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn subquery_boolean_fields() -> DFResult<()> {
    use arrow::array::AsArray;

    let ctx = enabled()?;
    ctx.sql("CREATE TABLE pairs AS SELECT * FROM (VALUES (1, 1), (2, NULL)) i(k, v)")
        .await?;
    for (predicate, expected) in [
        (
            "EXISTS (SELECT 1 FROM pairs i WHERE i.k = o.x)",
            [Some(true), Some(true), Some(false)],
        ),
        (
            "NOT EXISTS (SELECT 1 FROM pairs i WHERE i.k = o.x LIMIT 1)",
            [Some(false), Some(false), Some(true)],
        ),
        (
            "(o.x IS NOT NULL) IN (SELECT i.v IS NOT NULL FROM pairs i WHERE i.k = o.x)",
            [Some(true), Some(false), Some(false)],
        ),
        (
            "(o.x IS NULL) NOT IN (SELECT i.v IS NULL FROM pairs i
             WHERE i.k = o.x AND (i.v = o.x OR i.v IS NULL))",
            [Some(false), Some(true), Some(true)],
        ),
        (
            "CASE WHEN o.x > 0 THEN coalesce(o.x, 0) IN
             (SELECT COUNT(*) FROM pairs i WHERE i.k = o.x) ELSE false END",
            [Some(true), Some(false), Some(false)],
        ),
        (
            "o.x NOT IN (SELECT i.v FROM pairs i WHERE i.k = o.x)",
            [Some(false), None, Some(true)],
        ),
    ] {
        let sql = format!(
            "SELECT {predicate} AS answer FROM (VALUES (1), (2), (NULL)) o(x)
             ORDER BY o.x NULLS LAST"
        );
        let frame = ctx.sql(&sql).await?;
        let fields = frame.schema().as_arrow().fields().clone();
        assert_eq!(fields[0].is_nullable(), expected.contains(&None), "{sql}");
        let optimized = frame.clone().into_optimized_plan()?;
        assert_eq!(optimized.schema().as_arrow().fields(), &fields, "{sql}");
        let batches = frame.collect().await?;
        let mut actual = vec![];
        for batch in &batches {
            assert_eq!(batch.schema().fields(), &fields, "{sql}");
            actual.extend(batch.column(0).as_boolean().iter());
        }
        assert_eq!(actual, expected, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn guarded_membership_preserves_non_nullable_results() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = |ask| {
        format!(
            "SELECT CASE WHEN ask THEN 6 / o.p IN (
             SELECT k FROM (VALUES (1), (2)) i(k) WHERE i.k = o.x
         ) ELSE false END AS hit
         FROM (VALUES (1, 6, true), (2, 0, {ask})) o(x, p, ask)"
        )
    };
    let frame = ctx.sql(&sql(false)).await?;
    assert!(!frame.schema().field(0).is_nullable());
    datafusion::assert_batches_sorted_eq!(
        [
            "+-------+",
            "| hit   |",
            "+-------+",
            "| false |",
            "| true  |",
            "+-------+"
        ],
        &frame.collect().await?
    );
    let err = run(&ctx, &sql(true)).await.unwrap_err().to_string();
    assert!(err.contains("Divide by zero"), "{err}");
    Ok(())
}

#[tokio::test]
async fn case_over_correlated_set_replaces_each_exists_in_place() -> DFResult<()> {
    let ctx = enabled()?;
    let set =
        "SELECT l.v FROM (VALUES (1, 7), (1, 7), (2, 9), (NULL, 4), (NULL, 4)) l(k, v)
               WHERE l.k IS NOT DISTINCT FROM o.k
               EXCEPT ALL
               SELECT r.v FROM (VALUES (1, 7), (2, 9), (NULL, 4), (NULL, 4)) r(k, v)
               WHERE r.k IS NOT DISTINCT FROM o.k";
    let sql = format!(
        "SELECT o.id, (SELECT count(*) FROM ({set}) bag) AS n,
             CASE WHEN o.active THEN -7
                  WHEN EXISTS ({set}) THEN CASE WHEN NOT EXISTS ({set}) THEN -8 ELSE 1 END
                  ELSE 0 END AS present
         FROM (VALUES (10, 1, true), (20, 1, false), (30, 2, NULL),
                      (40, 1, NULL), (50, NULL, NULL)) o(id, k, active)
         ORDER BY o.id"
    );
    let plan = analyzed(&ctx, &sql).await?;
    let mut marks = 0;
    let mut cases = 0;
    plan.apply(|node| {
        if matches!(node, LogicalPlan::Join(join) if join.join_type == JoinType::LeftMark)
        {
            marks += 1;
        }
        if let LogicalPlan::Projection(projection) = node {
            for (slot, expr) in projection.expr.iter().enumerate() {
                expr.apply(|child| {
                    if matches!(child, LogicalExpr::Case(_))
                        && projection.schema.field(slot).name() == "present"
                    {
                        cases += 1;
                    }
                    assert!(!matches!(child, LogicalExpr::Exists(_)));
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(marks, 2, "{}", plan.display_indent());
    assert_eq!(cases, 2, "{}", plan.display_indent());
    datafusion::assert_batches_eq!(
        [
            "+----+---+---------+",
            "| id | n | present |",
            "+----+---+---------+",
            "| 10 | 1 | -7      |",
            "| 20 | 1 | 1       |",
            "| 30 | 0 | 0       |",
            "| 40 | 1 | 1       |",
            "| 50 | 0 | 0       |",
            "+----+---+---------+",
        ],
        &run(&ctx, &sql).await?
    );
    Ok(())
}

#[tokio::test]
async fn case_keeps_native_demand_after_extracting_a_pure_exists() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = |key| {
        format!(
            "SELECT CASE WHEN EXISTS (
               SELECT l.v FROM (VALUES (1, 7), (1, 7)) l(k, v) WHERE l.k = o.k
               EXCEPT ALL
               SELECT r.v FROM (VALUES (1, 7)) r(k, v) WHERE r.k = o.k
             ) THEN 9 ELSE CAST(o.txt AS BIGINT) END AS result
             FROM (VALUES ({key}, 'invalid integer')) o(k, txt)"
        )
    };
    datafusion::assert_batches_eq!(
        [
            "+--------+",
            "| result |",
            "+--------+",
            "| 9      |",
            "+--------+"
        ],
        &run(&ctx, &sql(1)).await?
    );
    let error = run(&ctx, &sql(2)).await.unwrap_err();
    assert!(error.to_string().contains("invalid integer"), "{error}");

    for skip in [true, false] {
        let sql = format!(
            "SELECT CASE WHEN o.skip THEN true ELSE EXISTS (
                SELECT 1 FROM (VALUES ('invalid integer')) i(txt)
                WHERE CAST(i.txt AS BIGINT) = o.k
             ) END AS kept FROM (VALUES ({skip}, 1)) o(skip, k)"
        );
        if skip {
            datafusion::assert_batches_eq!(
                ["+------+", "| kept |", "+------+", "| true |", "+------+"],
                &run(&ctx, &sql).await?
            );
        } else {
            let error = run(&ctx, &sql).await.unwrap_err();
            assert!(error.to_string().contains("invalid integer"), "{error}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn conditional_aggregate_exists_observes_the_rows_it_requests() -> DFResult<()> {
    let ctx = enabled()?;
    let dependent = "SELECT count(*) FROM (VALUES (1)) i(k) WHERE i.k = o.id";
    let independent = "SELECT count(*) FROM (VALUES (1)) i(k)";
    let with_having = format!("{dependent} HAVING count(*) > 0");
    let grouped = "SELECT min(k) FROM (VALUES (1)) i(k)
        WHERE i.k = o.id GROUP BY i.k";
    for (query, expected_missing) in [
        (dependent, 1),
        (with_having.as_str(), 2),
        (grouped, 2),
        (independent, 1),
    ] {
        let sql = format!(
            "SELECT CASE WHEN o.id > 1 THEN 0 WHEN EXISTS ({query})
               THEN 1 ELSE 2 END
             FROM (VALUES (0), (1), (2)) o(id) ORDER BY o.id"
        );
        let frame = ctx.sql(&sql).await?;
        let schema = frame.schema().clone();
        let plan = frame.clone().into_optimized_plan()?;
        assert_eq!(plan.schema().as_ref(), &schema);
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
            [expected_missing, 1, 0].map(|value| ScalarValue::Int64(Some(value)))
        );
    }
    Ok(())
}

#[tokio::test]
async fn unreachable_case_arms_keep_existing_results() -> DFResult<()> {
    let ctx = enabled()?;
    for expression in [
        "CASE WHEN true THEN 1
              WHEN EXISTS (SELECT 1 FROM (VALUES (1)) i(k) WHERE i.k / 0 = 1)
              THEN 2 ELSE 3 END",
        "CASE WHEN true THEN 1
              WHEN EXISTS (SELECT 1 FROM (VALUES (1)) i(k) WHERE i.k / 0 = o.k)
              THEN 2 ELSE 3 END",
        "CASE WHEN 1 = 1 THEN 1
              WHEN EXISTS (SELECT 1 FROM (VALUES (1)) i(k) WHERE i.k / 0 = o.k)
              THEN 2 ELSE 3 END",
        "CASE WHEN NOT false THEN 1
              WHEN EXISTS (SELECT 1 FROM (VALUES (1)) i(k) WHERE i.k / 0 = o.k)
              THEN 2 ELSE 3 END",
        "CASE WHEN false THEN EXISTS (SELECT 1 FROM (VALUES (1)) i(k) WHERE i.k / 0 = o.k)
              ELSE true END::BIGINT",
    ] {
        let sql = format!(
            "SELECT o.k, {expression} AS result FROM (VALUES (1), (2)) o(k) ORDER BY o.k"
        );
        let batches = run(&ctx, &sql).await?;
        datafusion::assert_batches_eq!(
            [
                "+---+--------+",
                "| k | result |",
                "+---+--------+",
                "| 1 | 1      |",
                "| 2 | 1      |",
                "+---+--------+"
            ],
            &batches
        );
    }
    Ok(())
}

#[tokio::test]
async fn conditional_exists_accepts_an_independent_join() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT o.k, CASE WHEN o.k > 0 THEN EXISTS (
                   SELECT 1 FROM (VALUES (1)) l(a) FULL JOIN (VALUES (2)) r(b) ON a = b
                   WHERE abs(coalesce(a,b)) IS NOT DISTINCT FROM o.k
               ) END AS found FROM (VALUES (0), (2), (3)) o(k) ORDER BY o.k";
    datafusion::assert_batches_eq!(
        [
            "+---+-------+",
            "| k | found |",
            "+---+-------+",
            "| 0 |       |",
            "| 2 | true  |",
            "| 3 | false |",
            "+---+-------+"
        ],
        &run(&ctx, sql).await?
    );
    Ok(())
}

#[tokio::test]
async fn conditional_exists_accepts_duplicate_matches_in_a_bounded_snapshot()
-> DFResult<()> {
    let ctx = enabled()?;
    run(&ctx, "CREATE TABLE inner_snapshot AS VALUES (2), (2)").await?;
    let sql = "SELECT o.k, CASE WHEN o.k = 1 THEN 1 WHEN EXISTS (
        SELECT 1 FROM inner_snapshot i WHERE i.column1 = o.k
    ) THEN 2 ELSE 3 END AS result FROM (VALUES (1), (2), (3)) o(k) ORDER BY o.k";
    datafusion::assert_batches_eq!(
        [
            "+---+--------+",
            "| k | result |",
            "+---+--------+",
            "| 1 | 1      |",
            "| 2 | 2      |",
            "| 3 | 3      |",
            "+---+--------+"
        ],
        &run(&ctx, sql).await?
    );
    Ok(())
}

#[tokio::test]
async fn frontier_marks_keep_unknown_and_empty_bindings() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT o.k, o.a,
        (o.a, CAST(NULL AS BIGINT)) IN (SELECT i.a, i.b
          FROM (VALUES (1, 1, 5), (2, 7, 5), (4, 4, NULL)) i(k,a,b) WHERE i.k = o.k) AS m,
        o.a = ANY (SELECT i.b FROM (VALUES (1, NULL), (1, 1), (2, NULL), (4, 4), (NULL, NULL)) i(k,b)
          WHERE i.k IS NOT DISTINCT FROM o.k) AS any_match,
        o.a <> ALL (SELECT i.b FROM (VALUES (1, NULL), (1, 1), (2, NULL), (4, 4), (NULL, NULL)) i(k,b)
          WHERE i.k IS NOT DISTINCT FROM o.k) AS all_differ
        FROM (VALUES (1, 1), (1, 1), (2, 2), (3, 3), (NULL, 3), (4, 4)) o(k,a)";
    let plan = analyzed(&ctx, sql).await?;
    assert!(
        plan.exists(|node| Ok(matches!(
            node,
            LogicalPlan::Join(join) if join.join_type == JoinType::LeftMark
        )))?,
        "{}",
        plan.display_indent()
    );
    let rows = run(&ctx, sql).await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+---+-------+-----------+------------+",
            "| k | a | m     | any_match | all_differ |",
            "+---+---+-------+-----------+------------+",
            "|   | 3 | false |           |            |",
            "| 1 | 1 |       | true      | false      |",
            "| 1 | 1 |       | true      | false      |",
            "| 2 | 2 | false |           |            |",
            "| 3 | 3 | false | false     | true       |",
            "| 4 | 4 |       | true      | false      |",
            "+---+---+-------+-----------+------------+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn frontier_lateral_values_keep_constructor_and_outer_multiplicity() -> DFResult<()>
{
    let ctx = enabled()?;
    let sql = "SELECT o.k, r.v
        FROM (VALUES (1), (1), (2), (NULL)) o(k)
        CROSS JOIN LATERAL (VALUES (o.k), (o.k + 1)) r(v)";
    let plan = analyzed(&ctx, sql).await?;
    assert!(
        plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?,
        "{}",
        plan.display_indent()
    );
    let rows = run(&ctx, sql).await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+---+",
            "| k | v |",
            "+---+---+",
            "|   |   |",
            "|   |   |",
            "| 1 | 1 |",
            "| 1 | 1 |",
            "| 1 | 2 |",
            "| 1 | 2 |",
            "| 2 | 2 |",
            "| 2 | 3 |",
            "+---+---+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn frontier_single_preserves_missing_and_null_payloads() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT o.k, (SELECT o.v WHERE o.k IS NOT NULL) AS single_value
        FROM (VALUES (1, CAST(NULL AS BIGINT)), (1, NULL), (2, 7), (NULL, 9)) o(k,v)";
    let plan = analyzed(&ctx, sql).await?;
    assert!(
        plan.exists(|node| Ok(matches!(
            node, LogicalPlan::Join(join) if join.join_type == JoinType::Left
        )))?,
        "{}",
        plan.display_indent()
    );
    let rows = run(&ctx, sql).await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+--------------+",
            "| k | single_value |",
            "+---+--------------+",
            "|   |              |",
            "| 1 |              |",
            "| 1 |              |",
            "| 2 | 7            |",
            "+---+--------------+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn guarded_scalar_stays_in_its_expression() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT CASE
        WHEN o.k = 1 THEN 42
        ELSE CASE WHEN o.k = 2 THEN (SELECT o.k) ELSE 0 END
        END AS v FROM (VALUES (1), (1), (2), (NULL)) o(k)";
    let plan = analyzed(&ctx, sql).await?;
    assert!(!plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?);
    assert!(
        plan.expressions()
            .iter()
            .any(LogicalExpr::contains_scalar_subquery)
    );
    let independent = sql.replace("(SELECT o.k)", "(SELECT 2)");
    let rows = run(&ctx, &independent).await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+----+", "| v  |", "+----+", "| 0  |", "| 2  |", "| 42 |", "| 42 |",
            "+----+"
        ],
        &rows
    );

    let sql = "SELECT COALESCE(42, (SELECT v FROM (VALUES (1), (2)) s(v))) AS v";
    let rows = run(&ctx, sql).await?;
    datafusion::assert_batches_eq!(
        ["+----+", "| v  |", "+----+", "| 42 |", "+----+"],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn unused_exists_payload_keeps_surviving_lexical_captures() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT o.k FROM (VALUES (1), (1), (2), (NULL)) o(k)
        WHERE EXISTS (
            SELECT (SELECT v FROM (VALUES (1), (2)) s(v))
            FROM (VALUES (1), (2)) p(k)
            WHERE p.k = o.k AND EXISTS (
                SELECT 1 FROM (VALUES (1), (NULL)) q(k)
                WHERE q.k = p.k AND q.k = o.k
            )
        )";
    let plan = analyzed(&ctx, sql).await?;
    assert!(
        plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?,
        "{}",
        plan.display_indent()
    );
    let rows = run(&ctx, sql).await?;
    datafusion::assert_batches_sorted_eq!(
        ["+---+", "| k |", "+---+", "| 1 |", "| 1 |", "+---+"],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn lateral_join_keys_survive_aliases_and_hidden_columns() -> DFResult<()> {
    let ctx = enabled()?;
    run(&ctx, "CREATE TABLE t AS VALUES (1), (1), (2), (3), (NULL)").await?;
    run(
        &ctx,
        "CREATE TABLE u AS SELECT * FROM (VALUES
        (1, 101), (1, 102), (3, 303), (NULL, 404)) u(a, b)",
    )
    .await?;

    for projection in [
        "x.a AS xa, x.b AS payload",
        "x.b AS payload, x.a AS xa",
        "x.b AS payload",
        "x.b AS payload, x.b AS a",
    ] {
        let sql = format!(
            "SELECT t.a, l.payload
            FROM t AS t(a) CROSS JOIN LATERAL (
                SELECT {projection}
                FROM (SELECT * FROM u WHERE u.a = t.a) x
            ) l"
        );
        let plan = ctx.sql(&sql).await?.into_optimized_plan()?;
        let mut joins = 0;
        plan.apply(|node| {
            if let LogicalPlan::Join(join) = node {
                joins += 1;
                assert_eq!(join.join_type, JoinType::Inner);
                assert_eq!(join.on.len(), 1, "{}", plan.display_indent());
                assert_eq!(join.on[0].0, col("t.a"));
            }
            assert!(
                !matches!(
                    node,
                    LogicalPlan::MaterializedCte(_) | LogicalPlan::Subquery(_)
                ),
                "{}",
                plan.display_indent()
            );
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(joins, 1);
        datafusion::assert_batches_sorted_eq!(
            [
                "+---+---------+",
                "| a | payload |",
                "+---+---------+",
                "| 1 | 101     |",
                "| 1 | 101     |",
                "| 1 | 102     |",
                "| 1 | 102     |",
                "| 3 | 303     |",
                "+---+---------+",
            ],
            &run(&ctx, &sql).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn left_lateral_pads_each_unmatched_outer_occurrence() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT o.k, r.v FROM (VALUES (1), (1), (2), (NULL)) o(k)
        LEFT JOIN LATERAL (
            SELECT i.v FROM (VALUES (1, 10), (1, 20)) i(k,v)
            WHERE i.k = o.k
        ) r ON TRUE";
    let plan = analyzed(&ctx, sql).await?;
    assert!(
        !plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?,
        "{}",
        plan.display_indent()
    );
    let rows = run(&ctx, sql).await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+----+",
            "| k | v  |",
            "+---+----+",
            "|   |    |",
            "| 1 | 10 |",
            "| 1 | 10 |",
            "| 1 | 20 |",
            "| 1 | 20 |",
            "| 2 |    |",
            "+---+----+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn lateral_limit_stays_inside_each_binding() -> DFResult<()> {
    let ctx = enabled()?;
    // Rejecting the largest match in ON must not expose the runner-up.
    let sql = "SELECT o.k, r.v FROM (VALUES (1), (1), (2), (NULL)) o(k)
        LEFT JOIN LATERAL (
            SELECT i.v FROM (VALUES (1, 10), (1, 20), (2, 5)) i(k,v)
            WHERE i.k = o.k ORDER BY i.v DESC LIMIT 1
        ) r ON r.v < 20";
    let plan = analyzed(&ctx, sql).await?;
    assert!(
        plan.exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?,
        "{}",
        plan.display_indent()
    );
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+---+",
            "| k | v |",
            "+---+---+",
            "|   |   |",
            "| 1 |   |",
            "| 1 |   |",
            "| 2 | 5 |",
            "+---+---+",
        ],
        &run(&ctx, sql).await?
    );
    Ok(())
}

#[tokio::test]
async fn volatile_case_base_and_coalesce_prefix_remain_single_evaluations() -> DFResult<()>
{
    use std::sync::atomic::{AtomicUsize, Ordering};

    let ctx = enabled()?;
    let calls = Arc::new(AtomicUsize::new(0));
    let udf_calls = Arc::clone(&calls);
    ctx.register_udf(create_udf(
        "ticket",
        vec![],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(move |_| {
            let ticket = udf_calls.fetch_add(1, Ordering::Relaxed) + 1;
            Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(
                ticket as i64,
            ))))
        }),
    ));
    for (index, expr) in [
        "CASE ticket() WHEN 0 THEN 0 WHEN 1 THEN 42 ELSE (SELECT 99) END",
        "COALESCE(ticket() + 40, (SELECT 99))",
    ]
    .into_iter()
    .enumerate()
    {
        let sql = format!("SELECT {expr} AS v");
        let plan = analyzed(&ctx, &sql).await?;
        assert!(
            plan.expressions()
                .iter()
                .any(LogicalExpr::contains_scalar_subquery)
        );
        let rows = run(&ctx, &sql).await?;
        datafusion::assert_batches_eq!(
            ["+----+", "| v  |", "+----+", "| 42 |", "+----+"],
            &rows
        );
        assert_eq!(calls.load(Ordering::Relaxed), index + 1, "{expr}");
    }
    Ok(())
}

#[tokio::test]
async fn eager_case_and_coalesce_inputs_check_scalar_cardinality() -> DFResult<()> {
    let ctx = enabled()?;
    let scalar = "(SELECT i.k FROM (VALUES (1), (2), (2)) i(k) WHERE i.k = o.k)";
    for expr in [
        format!("COALESCE({scalar}, 7)"),
        format!("CASE {scalar} WHEN 1 THEN 1 ELSE 7 END"),
    ] {
        let sql = |k| format!("SELECT {expr} AS v FROM (VALUES (1), ({k})) o(k)");
        datafusion::assert_batches_sorted_eq!(
            ["+---+", "| v |", "+---+", "| 1 |", "| 7 |", "+---+"],
            &run(&ctx, &sql(3)).await?
        );
        let err = run(&ctx, &sql(2)).await.unwrap_err().to_string();
        assert!(err.contains("more than one row"), "{err}");
    }
    Ok(())
}

#[tokio::test]
async fn inactive_independent_scalar_skips_the_build() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT CASE WHEN active THEN
        (SELECT v FROM (VALUES (1), (2)) s(v)) ELSE 7 END AS v
        FROM (VALUES (FALSE), (NULL)) f(active)";
    let rows = run(&ctx, sql).await?;
    datafusion::assert_batches_eq!(
        ["+---+", "| v |", "+---+", "| 7 |", "| 7 |", "+---+"],
        &rows
    );
    Ok(())
}

pub(super) fn ticket(ctx: &SessionContext) -> Arc<std::sync::atomic::AtomicUsize> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let counter = Arc::new(AtomicUsize::new(0));
    let udf_calls = Arc::clone(&counter);
    ctx.register_udf(create_udf(
        "ticket",
        vec![],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(move |_| {
            let n = udf_calls.fetch_add(1, Ordering::Relaxed) + 1;
            Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(n as i64))))
        }),
    ));
    counter
}

#[tokio::test]
async fn volatile_case_guard_selects_the_correlated_scalar_at_execution() -> DFResult<()>
{
    use datafusion::physical_plan::collect;
    use std::sync::atomic::Ordering;

    let ctx = enabled()?;
    let calls = ticket(&ctx);
    let sql = "SELECT CASE WHEN ticket() = 1
                    THEN (SELECT v FROM (VALUES (1), (2)) i(v) WHERE v <= o.k)
                    ELSE 7 END AS n
               FROM (VALUES (2)) o(k)";
    let frame = ctx.sql(sql).await?;
    let first = frame.clone().create_physical_plan().await?;
    let second = frame.create_physical_plan().await?;
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let err = collect(first, ctx.task_ctx())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("more than one row"), "{err}");
    datafusion::assert_batches_eq!(
        ["+---+", "| n |", "+---+", "| 7 |", "+---+"],
        &collect(second, ctx.task_ctx()).await?
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    Ok(())
}

#[tokio::test]
async fn volatile_case_calls_in_when_and_then_are_independent() -> DFResult<()> {
    let ctx = enabled()?;
    ticket(&ctx);
    let sql = "SELECT CASE WHEN nullif(ticket(), 2) IS NOT NULL THEN nullif(ticket(), 2)
                    ELSE (SELECT count(*) FROM (VALUES (1), (2)) i(v) WHERE v = o.k)
               END AS n FROM (VALUES (2)) o(k)";
    let frame = ctx.sql(sql).await?;
    let rows = frame.clone().collect().await?;
    assert!(frame.schema().field(0).is_nullable());
    assert!(rows[0].schema().field(0).is_nullable());
    datafusion::assert_batches_eq!(["+---+", "| n |", "+---+", "|   |", "+---+"], &rows);
    Ok(())
}

#[tokio::test]
async fn volatile_case_guard_preserves_the_column_null_check() -> DFResult<()> {
    let ctx = enabled()?;
    ticket(&ctx);
    let sql = "SELECT CASE WHEN ticket() = 1 AND k IS NOT NULL THEN k ELSE 0 END AS n
               FROM (VALUES (2), (NULL)) o(k)";
    let frame = ctx.sql(sql).await?;
    assert!(!frame.schema().field(0).is_nullable());
    let rows = frame.collect().await?;
    assert!(!rows[0].schema().field(0).is_nullable());
    datafusion::assert_batches_sorted_eq!(
        ["+---+", "| n |", "+---+", "| 0 |", "| 2 |", "+---+"],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn volatile_case_comparison_under_count() -> DFResult<()> {
    let ctx = enabled()?;
    ticket(&ctx);
    for guard in ["o.k = x.k AND ticket() = 1", "ticket() = o.k"] {
        let sql = format!(
            "SELECT count(n) AS c FROM (
                 SELECT CASE WHEN {guard} THEN o.k
                      ELSE (SELECT count(*) FROM (VALUES (1), (2)) i(v) WHERE v = o.k)
                 END AS n FROM (VALUES (1), (NULL)) o(k) CROSS JOIN (VALUES (1), (4)) x(k)
             ) t"
        );
        datafusion::assert_batches_eq!(
            ["+---+", "| c |", "+---+", "| 4 |", "+---+"],
            &run(&ctx, &sql).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn independent_volatile_occurrences_survive_optimizer_and_cache_by_slot()
-> DFResult<()> {
    use std::sync::atomic::Ordering;
    let ctx = enabled()?;
    let calls = ticket(&ctx);
    let queries = [
        (
            "SELECT (SELECT ticket()) = (SELECT ticket()) AS same",
            vec!["false"],
            2,
        ),
        (
            "SELECT (SELECT ticket()) AS a, (SELECT ticket()) AS b FROM (VALUES (1), (2), (3), (4)) v(n)",
            vec!["1 2", "1 2", "1 2", "1 2"],
            2,
        ),
        (
            "SELECT (SELECT ticket()) AS a, CASE WHEN n < 0 THEN (SELECT ticket()) ELSE 7 END AS b FROM (VALUES (1), (2), (3), (4)) v(n)",
            vec!["1 7", "1 7", "1 7", "1 7"],
            1,
        ),
    ];
    for (sql, expected, count) in queries {
        calls.store(0, Ordering::Relaxed);
        let state = ctx.state();
        let raw = state.create_logical_plan(sql).await?;
        if sql.contains("AS same") {
            let inspect = |stage: &str, plan: &LogicalPlan| {
                let mut scalars = Vec::new();
                for expr in plan.expressions() {
                    expr.apply(|expr| {
                        if matches!(expr, LogicalExpr::ScalarSubquery(_)) {
                            scalars.push(expr.clone());
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })
                    .unwrap();
                }
                assert_eq!(scalars.len(), 2, "{stage}");
                assert_ne!(scalars[0], scalars[1], "{stage}");
            };
            inspect("raw", &raw);
            let analyzed = state.analyzer().execute_and_check(
                raw.clone(),
                state.config_options(),
                |plan, rule| inspect(rule.name(), plan),
            )?;
            let _ = state
                .optimizer()
                .optimize(analyzed, &state, |plan, rule| inspect(rule.name(), plan))?;
        }
        let actual = run(&ctx, sql).await?;
        let formatted = actual
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(|row| {
                    batch
                        .columns()
                        .iter()
                        .map(|col| {
                            ScalarValue::try_from_array(col, row).unwrap().to_string()
                        })
                        .collect::<Vec<_>>()
                        .join(" ")
                })
            })
            .collect::<Vec<_>>();
        let mut formatted = formatted;
        // Parallel independent demands have no specified left-to-right order.
        if expected[0] == "1 2" && formatted.first().is_some_and(|row| row == "2 1") {
            for row in &mut formatted {
                assert_eq!(row, "2 1");
                *row = "1 2".into();
            }
        }
        assert_eq!(formatted, expected, "{sql}\n{}", raw.display_indent());
        assert_eq!(calls.load(Ordering::Relaxed), count, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn independent_volatile_aggregate_and_window_calls() -> DFResult<()> {
    use std::sync::atomic::Ordering;
    let ctx = enabled()?;
    let calls = ticket(&ctx);
    for over in ["", " OVER ()"] {
        let sql = format!(
            "SELECT MAX((SELECT ticket())){over} AS a, MAX((SELECT ticket())){over} AS b
             FROM (VALUES (1)) AS input(k)"
        );
        calls.store(0, Ordering::Relaxed);
        let raw = ctx.state().create_logical_plan(&sql).await?;
        assert!(
            raw.exists(|plan| Ok(match plan {
                LogicalPlan::Aggregate(agg) if over.is_empty() =>
                    agg.aggr_expr.len() == 2,
                LogicalPlan::Window(window) if !over.is_empty() =>
                    window.window_expr.len() == 2,
                _ => false,
            }))?,
            "{}",
            raw.display_indent()
        );
        let rows = run(&ctx, &sql).await?;
        let mut values: Vec<_> = rows[0]
            .columns()
            .iter()
            .map(|col| col.as_any().downcast_ref::<Int64Array>().unwrap().value(0))
            .collect();
        values.sort_unstable();
        assert_eq!(values, [1, 2], "{sql}");
        assert_eq!(calls.load(Ordering::Relaxed), 2, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn filtered_aggregate_keeps_nested_case_demand() -> DFResult<()> {
    use std::sync::atomic::Ordering;
    let sql = "SELECT SUM(CASE o.k WHEN 1 THEN
                    CASE WHEN o.active THEN (SELECT ticket() + o.k FROM (VALUES (10)) o(k))
                         ELSE (SELECT ticket()) END
                ELSE (SELECT ticket()) END) FILTER (WHERE o.keep_row) AS total
            FROM (VALUES (1, true, true), (1, false, false), (2, true, false)) o(k, active, keep_row)
            ORDER BY total";
    let ctx = enabled()?;
    let calls = ticket(&ctx);
    let rows = run(&ctx, sql).await?;
    datafusion::assert_batches_eq!(
        [
            "+-------+",
            "| total |",
            "+-------+",
            "| 11    |",
            "+-------+"
        ],
        &rows
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1, "{sql}");
    Ok(())
}

#[tokio::test]
async fn order_by_reuses_the_selected_volatile_scalar() -> DFResult<()> {
    use std::sync::atomic::Ordering;
    for setting in ["true", "false"] {
        let mut config = SessionConfig::new();
        config.options_mut().set(DECORRELATION_OPTION, setting)?;
        let ctx = SessionContext::new_with_config(config);
        let calls = ticket(&ctx);
        for expr in [
            "(SELECT ticket())",
            "MAX((SELECT ticket()))",
            "MAX((SELECT ticket())) OVER ()",
        ] {
            let sql =
                format!("SELECT {expr} AS a FROM (VALUES (1)) AS input(k) ORDER BY a");
            calls.store(0, Ordering::Relaxed);
            let rows = run(&ctx, &sql).await?;
            datafusion::assert_batches_eq!(
                ["+---+", "| a |", "+---+", "| 1 |", "+---+"],
                &rows
            );
            assert_eq!(calls.load(Ordering::Relaxed), 1, "{setting}: {sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn guarded_correlated_scalars_check_only_active_bindings() -> DFResult<()> {
    let ctx = enabled()?;
    let right = "(SELECT CAST(i.v AS BIGINT) FROM (VALUES (1, '5'), (2, 'bad')) i(k,v) WHERE i.k = o.k)";
    let sql = format!("SELECT o.k, CASE WHEN o.active THEN {right} ELSE 7 END AS v
        FROM (VALUES (1, TRUE), (2, FALSE), (2, NULL), (3, TRUE), (1, TRUE)) o(k, active)");
    let frame = ctx.sql(&sql).await?;
    let plan = frame.clone().create_physical_plan().await?;
    let plan = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(false)
        .to_string();
    assert!(
        plan.contains("ScalarDemandExec") && plan.contains("ScalarCaptureExec"),
        "{plan}"
    );
    let rows = frame.collect().await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+---+",
            "| k | v |",
            "+---+---+",
            "| 1 | 5 |",
            "| 1 | 5 |",
            "| 2 | 7 |",
            "| 2 | 7 |",
            "| 3 |   |",
            "+---+---+"
        ],
        &rows
    );
    let fail = sql.replace("(2, FALSE)", "(2, TRUE)");
    assert!(
        run(&ctx, &fail)
            .await
            .unwrap_err()
            .to_string()
            .contains("bad")
    );

    let right =
        "(SELECT i.v FROM (VALUES (1, 5), (2, 9), (2, 9)) i(k,v) WHERE i.k = o.k)";
    let sql = format!(
        "SELECT CASE WHEN o.active THEN {right} ELSE 7 END
        FROM (VALUES (2, TRUE)) o(k,active)"
    );
    assert!(
        run(&ctx, &sql)
            .await
            .unwrap_err()
            .to_string()
            .contains("more than one row")
    );
    Ok(())
}

#[tokio::test]
async fn sort_keeps_a_capture_omitted_from_select() -> DFResult<()> {
    let ctx = enabled()?;
    let batches = run(
        &ctx,
        "SELECT o.id FROM (VALUES (1, 7, TRUE), (2, 8, FALSE), (3, 9, TRUE)) o(id, k, active)
         ORDER BY CASE WHEN o.active THEN
             (SELECT i.v FROM (VALUES (7, 5), (8, 1), (8, 2), (9, 3)) i(k, v)
              WHERE i.k = o.k) ELSE 10 END",
    )
    .await?;
    datafusion::assert_batches_eq!(
        [
            "+----+", "| id |", "+----+", "| 3  |", "| 1  |", "| 2  |", "+----+"
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn dependent_count_recomputes_volatile_keys_for_duplicate_bindings() -> DFResult<()>
{
    use std::sync::atomic::Ordering;
    let ctx = enabled()?;
    let calls = ticket(&ctx);
    let sql = "SELECT (SELECT count(*) FROM (
                  SELECT ticket() AS k FROM generate_series(1, 1)
               ) i WHERE i.k = o.k) AS n FROM (VALUES (1), (1)) o(k)";
    let rows = run(&ctx, sql).await?;
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    datafusion::assert_batches_sorted_eq!(
        ["+---+", "| n |", "+---+", "| 0 |", "| 1 |", "+---+"],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn volatile_correlated_scalar_runs_per_selected_outer_occurrence() -> DFResult<()> {
    use std::sync::atomic::Ordering;
    let ctx = enabled()?;
    let calls = ticket(&ctx);
    let sql = "SELECT CASE WHEN active THEN (SELECT ticket() + o.k) ELSE 7 END AS v
        FROM (VALUES (0, TRUE), (0, TRUE), (0, FALSE), (0, NULL)) o(k,active)";
    let rows = run(&ctx, sql).await?;
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+", "| v |", "+---+", "| 1 |", "| 2 |", "| 7 |", "| 7 |", "+---+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn conditional_predicates_in_aggregate_inputs() -> DFResult<()> {
    let ctx = enabled()?;
    let exists = "EXISTS (SELECT 1 FROM generate_series(1, 2) i(k)
                         WHERE k = o.x AND 10 / (o.x - 2) <> 0)";
    let values = "(SELECT k FROM (VALUES (1), (2)) i(k) WHERE k = o.x)";
    for expr in [
        format!("bool_or({exists}) FILTER (WHERE active)"),
        format!("bool_or(CASE WHEN active THEN {exists} END)"),
        format!("count(*) FILTER (WHERE active AND {exists}) > 0"),
        format!("bool_or(1 / (2 - o.x) IN {values}) FILTER (WHERE active)"),
        format!("count(*) FILTER (WHERE active AND 2 / (2 - o.x) > ANY {values}) > 0"),
    ] {
        let sql = format!(
            "SELECT {expr} AS answer FROM (VALUES (1, true), (2, false)) o(x, active)"
        );
        datafusion::assert_batches_eq!(
            [
                "+--------+",
                "| answer |",
                "+--------+",
                "| true   |",
                "+--------+"
            ],
            &run(&ctx, &sql).await?
        );
        let selected = sql.replace("(2, false)", "(2, true)");
        let err = run(&ctx, &selected).await.unwrap_err().to_string();
        assert!(err.contains("Divide by zero"), "{err}");
    }
    Ok(())
}

#[tokio::test]
async fn demand_stays_with_aggregate_window_and_order_inputs() -> DFResult<()> {
    let ctx = enabled()?;
    let right = "(SELECT v FROM (VALUES (1), (2)) AS i(v))";
    let source = "FROM (VALUES (1,FALSE),(2,NULL)) o(id,active)";
    for (sql, expected) in [
        (
            format!("SELECT SUM(CASE WHEN active THEN {right} ELSE 7 END) AS v {source}"),
            vec![Some(14)],
        ),
        (
            format!("SELECT SUM({right}) FILTER (WHERE active) AS v {source}"),
            vec![None],
        ),
        (
            format!(
                "SELECT SUM(CASE WHEN active THEN {right} ELSE 7 END) OVER () AS v {source}"
            ),
            vec![Some(14), Some(14)],
        ),
        (
            format!(
                "SELECT id {source} ORDER BY CASE WHEN active THEN {right} ELSE id END"
            ),
            vec![Some(1), Some(2)],
        ),
    ] {
        let rows = run(&ctx, &sql).await?;
        let mut output = Vec::new();
        for batch in &rows {
            output.extend(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter(),
            );
        }
        assert_eq!(output, expected, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn volatile_lateral_values_keep_active_constructor_occurrences() -> DFResult<()> {
    use std::sync::atomic::Ordering;
    let ctx = enabled()?;
    let calls = ticket(&ctx);
    let sql = "SELECT o.k, r.v
        FROM (SELECT k FROM (VALUES (0, TRUE), (0, TRUE), (5, FALSE), (6, NULL)) outer_rows(k, active)
              WHERE active) o
        CROSS JOIN LATERAL (VALUES (o.k + ticket()), (o.k + ticket())) r(v)";
    let analyzed_plan = analyzed(&ctx, sql).await?;
    assert!(
        analyzed_plan
            .exists(|node| Ok(matches!(node, LogicalPlan::MaterializedCte(_))))?,
        "{}",
        analyzed_plan.display_indent()
    );
    let rows = run(&ctx, sql).await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+---+",
            "| k | v |",
            "+---+---+",
            "| 0 | 1 |",
            "| 0 | 2 |",
            "| 0 | 3 |",
            "| 0 | 4 |",
            "+---+---+"
        ],
        &rows
    );
    assert_eq!(calls.load(Ordering::Relaxed), 4);
    Ok(())
}

#[tokio::test]
async fn independent_demand_reuses_one_result_across_partitions_and_resets()
-> DFResult<()> {
    use arrow::datatypes::{Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::physical_plan::{
        ExecutionPlanProperties, collect, execution_plan::reset_plan_states,
    };
    use std::sync::atomic::Ordering;

    let ctx = enabled()?;
    let counter = ticket(&ctx);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "active",
        DataType::Boolean,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(BooleanArray::from(vec![true, true]))],
    )?;
    ctx.register_table(
        "active_rows",
        Arc::new(MemTable::try_new(
            schema,
            vec![vec![batch.clone()], vec![batch]],
        )?),
    )?;
    let frame = ctx.sql("SELECT CASE WHEN active THEN (SELECT ticket()) ELSE -1 END AS value FROM active_rows").await?;
    let task = Arc::new(frame.task_ctx());
    let first = frame.create_physical_plan().await?;
    assert!(first.output_partitioning().partition_count() > 1);
    let mut plan = first;
    for run in 1..=2 {
        let batches = collect(Arc::clone(&plan), Arc::clone(&task)).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
        assert!(batches.iter().all(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .all(|v| v == Some(run))
        }));
        assert_eq!(counter.load(Ordering::Relaxed), run as usize);
        plan = reset_plan_states(plan)?;
    }
    Ok(())
}

#[tokio::test]
async fn equivalent_total_scalar_still_has_one_physical_result_slot() -> DFResult<()> {
    let ctx = enabled()?;
    let frame = ctx
        .sql(
            "SELECT (SELECT MAX(k) FROM (VALUES (1),(2)) i(k)) AS a,
        (SELECT MAX(k) FROM (VALUES (1),(2)) i(k)) AS b",
        )
        .await?;
    let plan = frame.clone().create_physical_plan().await?;
    let plan = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(false)
        .to_string();
    assert!(plan.contains("ScalarSubqueryExec: subqueries=1"), "{plan}");
    let rows = frame.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+---+---+",
            "| a | b |",
            "+---+---+",
            "| 2 | 2 |",
            "+---+---+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn coalesce_aliases_share_the_same_demand_contract() -> DFResult<()> {
    use std::sync::atomic::Ordering;
    let ctx = enabled()?;
    let calls = ticket(&ctx);
    for (index, name) in ["coalesce", "nvl", "ifnull"].into_iter().enumerate() {
        let rows = run(
            &ctx,
            &format!(
                "SELECT {name}(ticket(), (SELECT v FROM (VALUES (1), (2)) i(v))) AS v"
            ),
        )
        .await?;
        assert_eq!(
            ScalarValue::try_from_array(rows[0].column(0), 0)?,
            ScalarValue::Int64(Some(index as i64 + 1))
        );
        assert_eq!(calls.load(Ordering::Relaxed), index + 1);
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_scalar_demand_counts_each_active_row() -> DFResult<()> {
    use datafusion::sql::unparser::plan_to_sql;
    use std::sync::atomic::Ordering;

    let ctx = enabled()?;
    let calls = ticket(&ctx);
    let query = "SELECT o.k FROM (VALUES (1, TRUE), (1, TRUE), (2, FALSE), (3, NULL)) o(k, active)
                 WHERE CASE WHEN o.active THEN (SELECT ticket() WHERE o.k > 0)
                            ELSE 0 END > 0";
    let plan = ctx.state().create_logical_plan(query).await?;
    let optimized = ctx.state().optimize(&plan)?;
    for sql in [
        query.to_owned(),
        plan_to_sql(&plan)?.to_string(),
        plan_to_sql(&optimized)?.to_string(),
    ] {
        calls.store(0, Ordering::Relaxed);
        let batches = ctx.sql(&sql).await?.collect().await?;
        assert_eq!(calls.load(Ordering::Relaxed), 2, "{sql}");
        datafusion::assert_batches_eq!(
            ["+---+", "| k |", "+---+", "| 1 |", "| 1 |", "+---+"],
            &batches
        );
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_scalar_cannot_share_a_volatile_constructor() -> DFResult<()> {
    use datafusion::sql::unparser::plan_to_sql;
    use std::sync::atomic::Ordering;

    let ctx = enabled()?;
    let calls = ticket(&ctx);
    let sql = "SELECT r.v, r.k FROM (VALUES (1), (1)) o(k)
               CROSS JOIN LATERAL (VALUES (ticket(), o.k)) r(v, k)";
    let frame = ctx.sql(sql).await?;
    let plan = ctx.state().optimize(frame.logical_plan())?;
    frame.collect().await?;
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    let error = plan_to_sql(&plan).unwrap_err();
    datafusion_common::assert_contains!(
        error.to_string(),
        "per-row scalar without a captured column"
    );

    calls.store(0, Ordering::Relaxed);
    ctx.sql("SELECT (SELECT ticket()), o.k FROM (VALUES (1), (1)) o(k)")
        .await?
        .collect()
        .await?;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn reconstructed_expansion_reads_each_argument_once() -> DFResult<()> {
    use datafusion::sql::unparser::plan_to_sql;
    use std::sync::atomic::Ordering;

    let ctx = enabled()?;
    let calls = ticket(&ctx);
    for active in [true, false] {
        let query = format!(
            "SELECT s.v FROM (SELECT n FROM (VALUES (2), (2)) t(n) WHERE {active}) o
             CROSS JOIN LATERAL generate_series(ticket(), o.n) s(v) ORDER BY s.v"
        );
        let plan = ctx.state().create_logical_plan(&query).await?;
        let optimized = ctx.state().optimize(&plan)?;
        for sql in [
            query,
            plan_to_sql(&plan)?.to_string(),
            plan_to_sql(&optimized)?.to_string(),
        ] {
            calls.store(0, Ordering::Relaxed);
            let batches = ctx.sql(&sql).await?.collect().await?;
            if active {
                assert_eq!(calls.load(Ordering::Relaxed), 2, "{sql}");
                datafusion::assert_batches_eq!(
                    [
                        "+---+", "| v |", "+---+", "| 1 |", "| 2 |", "| 2 |", "+---+"
                    ],
                    &batches
                );
            } else {
                assert_eq!(calls.load(Ordering::Relaxed), 0, "{sql}");
                assert!(batches.iter().all(|batch| batch.num_rows() == 0));
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn comparison_join_needs_a_total_probe() -> DFResult<()> {
    let ctx = enabled()?;
    let sql = "SELECT o.k FROM (
            SELECT CAST(v AS INT UNSIGNED) AS k FROM (VALUES (0), (1)) t(v)
        ) o WHERE nullif(o.k + 12, 1) NOT IN (
            SELECT i.k FROM (VALUES (3), (4)) i(k) WHERE i.k = o.k
        )";
    let plan = ctx.sql(sql).await?.into_optimized_plan()?;
    let anti = plan.exists(|node| {
        Ok(matches!(node, LogicalPlan::Join(join) if join.join_type == JoinType::LeftAnti))
    })?;
    assert!(anti, "{}", plan.display_indent());
    let expected = ["+---+", "| k |", "+---+", "| 0 |", "| 1 |", "+---+"];
    let division = sql.replace("o.k + 12", "12 / o.k");
    datafusion::assert_batches_sorted_eq!(expected, &run(&ctx, &division).await?);
    ctx.register_udf(create_udf(
        "nullif",
        vec![DataType::Int64, DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|_| datafusion::common::exec_err!("replacement called")),
    ));
    datafusion::assert_batches_sorted_eq!(expected, &run(&ctx, sql).await?);
    let error = run(&ctx, &sql.replace("(3)", "(1)")).await.unwrap_err();
    assert!(error.to_string().contains("replacement called"), "{error}");
    Ok(())
}

#[tokio::test]
async fn comparison_reuses_an_independent_scalar_probe() -> DFResult<()> {
    use datafusion::logical_expr::{in_subquery, scalar_subquery};
    use std::sync::atomic::Ordering;

    let ctx = enabled()?;
    let calls = ticket(&ctx);
    let outer = ctx.sql("SELECT * FROM (VALUES (1), (2), (1)) o(k)").await?;
    let key = LogicalExpr::OuterReferenceColumn(
        Arc::clone(outer.schema().field(0)),
        Column::from_qualified_name("o.k"),
    );
    let inner = ctx
        .sql("SELECT * FROM (VALUES (1, 1), (2, 1)) i(k, v)")
        .await?
        .filter(col("i.k").eq(key))?
        .select(vec![col("i.v")])?;
    let value = ctx.sql("SELECT ticket()").await?.into_unoptimized_plan();
    let probe = scalar_subquery(Arc::new(value));
    let flag = in_subquery(probe, Arc::new(inner.into_unoptimized_plan()));
    let rows = outer.select(vec![flag.alias("flag")])?.collect().await?;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    datafusion::assert_batches_eq!(
        [
            "+------+", "| flag |", "+------+", "| true |", "| true |", "| true |",
            "+------+"
        ],
        &rows
    );
    calls.store(0, Ordering::Relaxed);
    let sql = "SELECT CASE WHEN p.n > 0 THEN (
        SELECT count(*) FROM (VALUES (1),(2),(1)) o(k) WHERE o.k <= p.n
        AND (SELECT ticket()) IN (
            SELECT i.v FROM (VALUES (1,1),(2,1)) i(k,v) WHERE i.k=o.k
        )
    ) ELSE 0 END AS n FROM (VALUES (1),(2)) p(n)";
    let rows = run(&ctx, sql).await?;
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    datafusion::assert_batches_eq!(
        ["+---+", "| n |", "+---+", "| 2 |", "| 0 |", "+---+"],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn reconstructed_comparison_keeps_an_empty_group_under_the_guard() -> DFResult<()> {
    use datafusion::sql::unparser::plan_to_sql;

    let ctx = enabled()?;
    for (op, group) in [("NOT IN", "GROUP BY i.v"), ("> ALL", "")] {
        let sql = format!(
            "SELECT CASE WHEN o.x <> 0 THEN (10 / o.x) {op} (
                SELECT count(*) FROM (VALUES (1)) i(v) WHERE i.v = o.x AND false {group}
             ) ELSE false END AS flag FROM (VALUES (0), (1)) o(x) ORDER BY o.x"
        );
        let plan = ctx.sql(&sql).await?.into_optimized_plan()?;
        for query in [sql, plan_to_sql(&plan)?.to_string()] {
            datafusion::assert_batches_eq!(
                [
                    "+-------+",
                    "| flag  |",
                    "+-------+",
                    "| false |",
                    "| true  |",
                    "+-------+"
                ],
                &run(&ctx, &query).await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_comparison_evaluates_the_probe_under_its_guard() -> DFResult<()> {
    use datafusion::sql::unparser::plan_to_sql;
    use std::sync::atomic::Ordering;

    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_batch_size(1)
            .set_bool(DECORRELATION_OPTION, true),
    );
    let calls = ticket(&ctx);
    let query = "SELECT CASE WHEN o.d <> 0 THEN ticket() / o.d > ANY (
                    SELECT i.v FROM (VALUES (1,1), (1,NULL)) i(k,v) WHERE i.k = o.k
                 ) ELSE false END AS flag
                 FROM (VALUES (1,1), (1,0), (2,1), (1,1)) o(k,d)";
    let plan = ctx.sql(query).await?.into_optimized_plan()?;
    for sql in [query.to_owned(), plan_to_sql(&plan)?.to_string()] {
        calls.store(0, Ordering::Relaxed);
        let rows = run(&ctx, &sql).await?;
        assert_eq!(calls.load(Ordering::Relaxed), 2, "{sql}");
        datafusion::assert_batches_sorted_eq!(
            [
                "+-------+",
                "| flag  |",
                "+-------+",
                "|       |",
                "| false |",
                "| false |",
                "| true  |",
                "+-------+",
            ],
            &rows
        );
    }
    Ok(())
}

async fn membership_tables() -> DFResult<SessionContext> {
    let ctx = enabled()?;
    ctx.sql(
        "CREATE TABLE probes (id INT, g INT) AS VALUES
         (1,10), (1,10), (2,20), (3,30), (NULL,10)",
    )
    .await?;
    ctx.sql(
        "CREATE TABLE candidates (id INT, g INT) AS VALUES (1,10), (NULL,20), (4,30)",
    )
    .await?;
    Ok(ctx)
}

#[tokio::test]
async fn reconstructed_membership_keeps_the_projected_field() -> DFResult<()> {
    use datafusion::sql::unparser::plan_to_sql;

    let ctx = membership_tables().await?;
    for (probe, candidate) in [("CAST(o.id AS BIGINT)", "i.id"), ("o.id + 1", "i.id + 1")]
    {
        let query = format!(
            "SELECT o.g, {probe} IN (SELECT {candidate} FROM candidates i WHERE i.g = o.g)
                 AS flag, o.id FROM probes o"
        );
        let plan = ctx.sql(&query).await?.into_optimized_plan()?;
        for sql in [query, plan_to_sql(&plan)?.to_string()] {
            datafusion::assert_batches_sorted_eq!(
                [
                    "+----+-------+----+",
                    "| g  | flag  | id |",
                    "+----+-------+----+",
                    "| 10 | true  | 1  |",
                    "| 10 | true  | 1  |",
                    "| 10 |       |    |",
                    "| 20 |       | 2  |",
                    "| 30 | false | 3  |",
                    "+----+-------+----+",
                ],
                &run(&ctx, &sql).await?
            );
        }
    }
    Ok(())
}

async fn check_reconstructed_rows(
    ctx: &SessionContext,
    frame: datafusion::dataframe::DataFrame,
) -> DFResult<()> {
    use datafusion::common::test_util::batches_to_sort_string;
    use datafusion::sql::unparser::Unparser;

    let expected = batches_to_sort_string(&frame.clone().collect().await?);
    let (state, original) = frame.into_parts();
    let optimized = state.optimize(&original)?;
    for plan in [&original, &optimized] {
        for pretty in [false, true] {
            let sql = Unparser::default()
                .with_pretty(pretty)
                .plan_to_sql(plan)?
                .to_string();
            assert_eq!(
                batches_to_sort_string(&run(ctx, &sql).await?),
                expected,
                "{sql}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn projected_alias_can_spell_a_qualified_filter_column() -> DFResult<()> {
    let ctx = membership_tables().await?;
    // "i.g" is the candidate id. The filter still compares the original groups.
    let sql = r#"SELECT o.grp FROM probes o(probe, grp)
        WHERE o.probe < ALL (
            SELECT i.id AS "i.g" FROM candidates i WHERE i.g = o.grp
        )"#;
    datafusion::assert_batches_eq!(
        ["+-----+", "| grp |", "+-----+", "| 30  |", "+-----+"],
        &run(&ctx, sql).await?
    );
    check_reconstructed_rows(&ctx, ctx.sql(sql).await?).await
}

#[tokio::test]
async fn reconstructed_groups_preserve_field_order_and_names() -> DFResult<()> {
    let ctx = membership_tables().await?;
    for query in [
        "SELECT o.g, max(o.id) FROM probes o
         WHERE EXISTS (SELECT 1 FROM candidates i WHERE i.g = o.g) GROUP BY o.g",
        "SELECT max(o.id), o.g FROM probes o
         WHERE o.id < ALL (SELECT i.id FROM candidates i WHERE i.g = o.g) GROUP BY o.g",
    ] {
        check_reconstructed_rows(&ctx, ctx.sql(query).await?).await?;
    }
    Ok(())
}

async fn ranked_tables() -> DFResult<SessionContext> {
    let ctx = membership_tables().await?;
    ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
        .await?;
    ctx.sql(
        "CREATE TABLE ranked (grp INT, sort_key INT, unused INT) AS VALUES
         (1,3,0), (2,2,0), (3,1,0), (4,4,0)",
    )
    .await?;
    Ok(ctx)
}

#[tokio::test]
async fn reconstructed_slice_orders_before_offset() -> DFResult<()> {
    use datafusion::prelude::lit;
    use datafusion::sql::unparser::{Unparser, dialect::PostgreSqlDialect};

    let ctx = ranked_tables().await?;
    for key in ["grp", "grp AS x"] {
        let query = format!(
            "SELECT o.id, (SELECT count(*) FROM (
                 SELECT {key} FROM ranked r ORDER BY r.sort_key OFFSET 1
             ) q(k) WHERE q.k = o.id) AS n FROM probes o"
        );
        check_reconstructed_rows(&ctx, ctx.sql(&query).await?).await?;
    }
    let table = ctx.table("ranked").await?;
    let projected = table.clone().select(vec![
        col("grp").alias("x"),
        col("sort_key"),
        (lit(1_i32) + col("unused")).alias("extra"),
    ])?;
    for (input, name) in [(table, "grp"), (projected, "x")] {
        let frame = input
            .sort(vec![col("sort_key").sort(true, false)])?
            .select_columns(&[name])?
            .limit(1, None)?;
        let sql = Unparser::new(&PostgreSqlDialect {})
            .plan_to_sql(frame.logical_plan())?
            .to_string();
        ctx.sql(&sql).await?;
        check_reconstructed_rows(&ctx, frame).await?;
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_slice_retains_the_next_sort_key() -> DFResult<()> {
    let ctx = ranked_tables().await?;
    let query = "SELECT o.id, (SELECT count(*) FROM (
                     SELECT grp FROM (SELECT * FROM ranked r ORDER BY grp DESC LIMIT 3)
                     ORDER BY sort_key DESC LIMIT 1 OFFSET 1
                 ) q WHERE q.grp = o.id) AS n FROM probes o";
    check_reconstructed_rows(&ctx, ctx.sql(query).await?).await
}

#[tokio::test]
async fn reconstructed_sort_binds_the_inner_alias() -> DFResult<()> {
    use datafusion::prelude::lit;
    use datafusion::sql::unparser::{Unparser, dialect::PostgreSqlDialect};

    let ctx = ranked_tables().await?;
    for (value, group) in [
        ("r.grp", ""),
        ("5 - r.grp", ""),
        ("r.grp", "GROUP BY r.grp, r.sort_key"),
        ("max(r.grp)", "GROUP BY r.sort_key"),
    ] {
        let query = format!(
            "SELECT o.id, (SELECT count(*) FROM (
                 SELECT {value} AS id FROM ranked r {group}
                 ORDER BY ({value}) % 2, r.sort_key OFFSET 1
             ) q WHERE q.id = o.id) AS n FROM probes o"
        );
        let (state, original) = ctx.sql(&query).await?.into_parts();
        for plan in [&original, &state.optimize(&original)?] {
            let sql = Unparser::new(&PostgreSqlDialect {})
                .plan_to_sql(plan)?
                .to_string();
            // PostgreSQL would bind an unqualified id inside the remainder to o.id.
            let order = sql.split_once("ORDER BY ").unwrap().1;
            let first = order.split_once(" ASC").unwrap().0;
            assert!(
                first.contains(r#"".""#) && !first.contains(r#""o"."id""#),
                "{sql}"
            );
        }
    }
    let frame = ctx
        .table("ranked")
        .await?
        .limit(0, Some(4))?
        .select(vec![col("grp").alias("id"), col("sort_key"), col("unused")])?
        .sort(vec![
            (col("id") % lit(2_i32)).sort(true, false),
            col("sort_key").sort(true, false),
        ])?
        .select_columns(&["id"])?
        .limit(1, None)?;
    check_reconstructed_rows(&ctx, frame).await
}

#[tokio::test]
async fn reconstructed_sort_reuses_the_volatile_operand() -> DFResult<()> {
    use datafusion::sql::unparser::plan_to_sql;
    use std::sync::atomic::Ordering;

    let ctx = ranked_tables().await?;
    let calls = ticket(&ctx);
    let query =
        "SELECT ticket() AS pin FROM ranked r ORDER BY pin % 3, r.sort_key OFFSET 1";
    let (state, original) = ctx.sql(query).await?.into_parts();
    run(&ctx, query).await?;
    let expected = calls.swap(0, Ordering::Relaxed);
    assert!(expected > 0);
    for plan in [&original, &state.optimize(&original)?] {
        let sql = plan_to_sql(plan)?.to_string();
        run(&ctx, &sql).await?;
        assert_eq!(calls.swap(0, Ordering::Relaxed), expected, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_count_names_the_empty_input() -> DFResult<()> {
    use datafusion::sql::unparser::{Unparser, dialect::PostgreSqlDialect};

    let ctx = ranked_tables().await?;
    let query = "SELECT o.id, (SELECT count(*) FROM (
                     SELECT r.grp FROM ranked r ORDER BY r.sort_key OFFSET 1
                 ) q WHERE q.grp = o.id) AS n FROM probes o";
    let plan = ctx.sql(query).await?.into_optimized_plan()?;
    let sql = Unparser::new(&PostgreSqlDialect {})
        .plan_to_sql(&plan)?
        .to_string();
    assert!(sql.contains("LIMIT 0) AS "), "{sql}");
    Ok(())
}

#[tokio::test]
async fn reconstructed_scan_preserves_stacked_projection_names() -> DFResult<()> {
    use datafusion::logical_expr::{LogicalPlanBuilder, cast, lit};

    let ctx = membership_tables().await?;
    let input = ctx
        .sql("SELECT id, g FROM candidates")
        .await?
        .into_optimized_plan()?;
    let plan = LogicalPlanBuilder::from(input)
        .project([col("candidates.id"), col("candidates.g")])?
        .project([
            cast(col("candidates.id"), DataType::Int64),
            col("candidates.g") + lit(1_i32),
        ])?
        .alias("r")?
        .build()?;
    let fields = plan.schema().columns();
    let plan = LogicalPlanBuilder::from(plan).project(fields)?.build()?;
    check_reconstructed_rows(&ctx, ctx.execute_logical_plan(plan).await?).await
}

#[tokio::test]
async fn reconstructed_membership_tests_the_negated_result() -> DFResult<()> {
    let ctx = membership_tables().await?;
    for test in [
        "IS NULL",
        "IS NOT UNKNOWN",
        "IS TRUE",
        "IS NOT FALSE",
        "IS DISTINCT FROM (o.g > 10)",
        "IN (TRUE, FALSE)",
        "BETWEEN FALSE AND TRUE",
    ] {
        let query = format!(
            "SELECT o.id, o.g FROM probes o
             WHERE (o.id NOT IN (SELECT i.id FROM candidates i WHERE i.g = o.g)) {test}"
        );
        check_reconstructed_rows(&ctx, ctx.sql(&query).await?).await?;
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_membership_keeps_a_negated_probe() -> DFResult<()> {
    let ctx = membership_tables().await?;
    ctx.sql("CREATE TABLE flags (g INT, active BOOLEAN) AS VALUES (30,true), (0,false)")
        .await?;
    for probe in ["NOT o.active", "NOT (o.active OR o.g = 0)"] {
        let query = format!(
            "SELECT o.g, ({probe}) IN (SELECT i.id = 1 FROM candidates i WHERE i.g <= o.g)
             AS flag FROM flags o"
        );
        check_reconstructed_rows(&ctx, ctx.sql(&query).await?).await?;
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_membership_keeps_the_group_filter() -> DFResult<()> {
    let ctx = membership_tables().await?;
    let query = "SELECT o.id, o.g, o.id IN (SELECT i.id FROM candidates i
                 WHERE i.g = o.g AND (i.id IS NULL OR i.id = o.id)) AS m FROM probes o";
    check_reconstructed_rows(&ctx, ctx.sql(query).await?).await
}

#[tokio::test]
async fn reconstructed_join_preserves_boolean_operands() -> DFResult<()> {
    let ctx = membership_tables().await?;
    ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
        .await?;
    for query in [
        "SELECT o.id, o.g, (SELECT COUNT(*) FROM candidates i
         WHERE i.g = o.g AND (i.id = o.id OR i.id IS NULL)) AS n FROM probes o",
        "SELECT o.id, o.g, (SELECT COUNT(*) FROM candidates i
         WHERE (o.id = 1 OR o.g = 30) = (i.id IS NULL)) AS n FROM probes o",
        "SELECT o.id, o.g, (SELECT COUNT(*) FROM candidates i
         WHERE i.g = o.g AND (o.g IS DISTINCT FROM 10) = (i.id = 4)) AS n FROM probes o",
        "SELECT o.id, o.g, (SELECT COUNT(*) FROM candidates i
         WHERE i.g = o.g AND (o.g > 10) = (i.id > 1)) AS n FROM probes o",
    ] {
        check_reconstructed_rows(&ctx, ctx.sql(query).await?).await?;
    }
    Ok(())
}

#[tokio::test]
async fn reconstructed_filter_reads_a_computed_mark() -> DFResult<()> {
    use datafusion::logical_expr::{LogicalPlanBuilder, lit, when};
    use datafusion::sql::unparser::plan_to_sql;
    use std::sync::atomic::Ordering;
    let ctx = enabled()?;
    let calls = ticket(&ctx);
    let state = ctx.state();
    let requests = state
        .create_logical_plan("SELECT o.k FROM (VALUES (1), (2)) o(k)")
        .await?;
    let lookup = state.create_logical_plan("SELECT ticket() AS k").await?;
    let lookup = LogicalPlanBuilder::from(lookup).alias("i")?.build()?;
    for (left, right, kind) in [
        (requests.clone(), lookup.clone(), JoinType::LeftMark),
        (lookup, requests, JoinType::RightMark),
    ] {
        let marked = LogicalPlanBuilder::from(left)
            .join_on(right, kind, [col("o.k").eq(col("i.k"))])?
            .build()?;
        for predicate in [
            when(col("o.k").eq(lit(0_i64)), col("i.mark")).otherwise(lit(true))?,
            col("i.mark").or(col("i.mark").is_false()),
            col("o.k").gt(lit(0_i64)).or(col("i.mark")),
        ] {
            let plan = LogicalPlanBuilder::from(marked.clone())
                .filter(predicate)?
                .project([col("o.k")])?
                .build()?;
            let sql = plan_to_sql(&plan)?.to_string();
            let reconstructed = state.create_logical_plan(&sql).await?;
            assert_eq!(
                reconstructed.schema().as_arrow(),
                plan.schema().as_arrow(),
                "{sql}"
            );
            for source in [plan, reconstructed] {
                calls.store(0, Ordering::Relaxed);
                let batches = ctx.execute_logical_plan(source).await?.collect().await?;
                assert_eq!(calls.load(Ordering::Relaxed), 1, "{sql}");
                datafusion::assert_batches_sorted_eq!(
                    ["+---+", "| k |", "+---+", "| 1 |", "| 2 |", "+---+"],
                    &batches
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn computed_key_evaluation() -> DFResult<()> {
    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.sql("CREATE TABLE keyed (k BIGINT PRIMARY KEY) AS VALUES (1), (2), (3)")
        .await?;
    let mut failures = Vec::new();
    for source in [
        "keyed",
        "(VALUES (1), (2), (3)) t(k)",
        "generate_series(1, 3) t(k)",
    ] {
        let projection = format!("SELECT k, 10 / (k - 2) AS p FROM {source}");
        for (input, required) in [
            (projection.clone(), false),
            (format!("SELECT k, p FROM ({projection}) t"), false),
            (
                format!("SELECT k, sum(10 / (k - 2)) AS p FROM {source} GROUP BY k"),
                false,
            ),
            (
                format!("SELECT k, sum(p) AS p FROM ({projection}) t GROUP BY k"),
                false,
            ),
            (
                format!("SELECT k, sum(10 / (k - 2)) OVER () AS p FROM {source}"),
                false,
            ),
            (
                format!("SELECT k, p, unnest([1]) AS i FROM ({projection}) t"),
                false,
            ),
            (
                format!(
                    "SELECT k, p FROM ({projection}) t JOIN (VALUES (1), (2), (3)) r(x) ON k = x"
                ),
                false,
            ),
            (format!("({projection}) UNION ALL ({projection})"), false),
            (
                format!("SELECT k, p FROM ({projection}) t GROUP BY k, p"),
                true,
            ),
            (format!("SELECT DISTINCT k, p FROM ({projection}) t"), true),
        ] {
            for clause in ["GROUP BY k", "ORDER BY k", "GROUP BY k, p", "ORDER BY k, p"] {
                let sql = format!("SELECT k FROM ({input}) t {clause}");
                let result = ctx.sql(&sql).await?.collect().await;
                let must_fail = required || clause.ends_with(", p");
                match result {
                    Err(e) if must_fail && e.to_string().contains("Divide by zero") => (),
                    Ok(_) if !must_fail => (),
                    other => failures.push(format!("{sql}: {other:?}")),
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[tokio::test]
async fn computed_key_volatile_calls() -> DFResult<()> {
    use std::sync::atomic::Ordering;
    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.sql("CREATE TABLE keyed (k BIGINT PRIMARY KEY) AS VALUES (1), (2), (3)")
        .await?;
    let calls = ticket(&ctx);
    for (query, expected) in [
        ("SELECT k FROM t GROUP BY k, p", 1),
        ("SELECT k FROM t ORDER BY k, p", 1),
        ("SELECT k FROM t GROUP BY k", 0),
        ("SELECT k FROM t GROUP BY k, k", 0),
        ("SELECT k FROM t GROUP BY k, 1 + 1", 0),
        ("SELECT grouping(k) FROM t GROUP BY k", 0),
        ("SELECT count(DISTINCT k) FROM t GROUP BY k", 0),
        ("SELECT k FROM t ORDER BY k", 0),
        ("SELECT k FROM (SELECT k, p FROM t GROUP BY k) g", 0),
        ("SELECT k, 1 AS p FROM t GROUP BY k ORDER BY p", 0),
        ("SELECT k FROM t GROUP BY k ORDER BY k, p", 1),
        ("SELECT k, p FROM t GROUP BY k", 1),
    ] {
        let sql = format!("WITH t AS (SELECT k, ticket() AS p FROM keyed) {query}");
        ctx.sql(&sql).await?.collect().await?;
        assert_eq!(calls.swap(0, Ordering::Relaxed), expected, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn computed_key_dataframe() -> DFResult<()> {
    let ctx = SessionContext::new();
    ctx.sql("CREATE TABLE keyed (k BIGINT PRIMARY KEY) AS VALUES (1), (2), (3)")
        .await?;
    let frame = ctx
        .sql("SELECT k, 10 / (k - 2) AS p, k AS k2 FROM keyed")
        .await?;
    let grouped = frame.clone().aggregate(vec![col("k")], vec![])?;
    assert_eq!(grouped.schema().field_names(), ["keyed.k"]);
    assert_eq!(grouped.count().await?, 3);
    for plan in [
        frame.clone().aggregate(vec![col("k"), col("p")], vec![])?,
        frame.sort(vec![col("k").sort(true, true), col("p").sort(true, true)])?,
    ] {
        let error = plan.select(vec![col("k")])?.collect().await.unwrap_err();
        datafusion::common::assert_contains!(error.to_string(), "Divide by zero");
    }
    Ok(())
}

#[tokio::test]
async fn implicit_group_keys_roundtrip() -> DFResult<()> {
    let ctx = SessionContext::new();
    let input = "(SELECT x AS k, sum(10 / (x - 2)) AS p
                  FROM (VALUES (1), (2), (3)) v(x) GROUP BY x) q";
    for (sql, explicit) in [
        (format!("SELECT k FROM {input} GROUP BY k"), false),
        (
            format!("SELECT k FROM (SELECT k, p FROM {input} GROUP BY k) g"),
            false,
        ),
        (format!("SELECT k FROM {input} GROUP BY k, p"), true),
    ] {
        let plan = ctx.sql(&sql).await?.into_unoptimized_plan();
        let sql = datafusion::sql::unparser::plan_to_sql(&plan)?.to_string();
        let decoded = ctx.sql(&sql).await?.into_unoptimized_plan();
        let result = ctx.execute_logical_plan(decoded).await?.collect().await;
        if explicit {
            datafusion::common::assert_contains!(
                result.unwrap_err().to_string(),
                "Divide by zero"
            );
        } else {
            datafusion::assert_batches_sorted_eq!(
                [
                    "+---+", "| k |", "+---+", "| 1 |", "| 2 |", "| 3 |", "+---+"
                ],
                &result?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn integer_series_key() -> DFResult<()> {
    let ctx = SessionContext::new();
    for (source, unique) in [
        ("generate_series(3, 1, -1)", true),
        ("range(1, 4)", true),
        (
            "generate_series(DATE '2024-01-01', DATE '2024-01-03', INTERVAL '1' DAY)",
            false,
        ),
        (
            "generate_series(TIMESTAMP '2024-01-01', TIMESTAMP '2024-01-03', INTERVAL '1' DAY)",
            false,
        ),
    ] {
        let frame = ctx.sql(&format!("SELECT * FROM {source}")).await?;
        assert_eq!(
            !frame.schema().functional_dependencies().is_empty(),
            unique,
            "{source}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn computed_key_after_pull_up() -> DFResult<()> {
    for ctx in [SessionContext::new(), enabled()?] {
        ctx.sql("CREATE TABLE keyed (k BIGINT PRIMARY KEY) AS VALUES (1), (2), (3)")
            .await?;
        for source in ["keyed", "generate_series(1, 3) t(k)"] {
            let input = format!("(SELECT k, 10 / (k - 2) AS p FROM {source}) z");
            let outer = "(VALUES (2), (2), (3)) o(x)";
            for (keys, explicit) in [("k", false), ("k, p", true)] {
                let inner =
                    format!("SELECT k, p FROM {input} WHERE k = o.x GROUP BY {keys}");
                for sql in [
                    format!("SELECT x FROM {outer} WHERE EXISTS ({inner})"),
                    format!("SELECT x FROM {outer} CROSS JOIN LATERAL ({inner}) s"),
                    format!(
                        "SELECT x FROM {outer} WHERE (SELECT count(*) FROM ({inner}) s) = 1"
                    ),
                ] {
                    let result = run(&ctx, &sql).await;
                    if explicit {
                        datafusion::common::assert_contains!(
                            result.unwrap_err().to_string(),
                            "Divide by zero"
                        );
                    } else {
                        datafusion::assert_batches_sorted_eq!(
                            [
                                "+---+", "| x |", "+---+", "| 2 |", "| 2 |", "| 3 |",
                                "+---+"
                            ],
                            &result?
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn dataframe_stored_group_columns() -> DFResult<()> {
    let ctx = SessionContext::new();
    ctx.sql("CREATE TABLE keyed (k INT PRIMARY KEY, v INT) AS VALUES (1, 10), (2, 20)")
        .await?;
    let frame = ctx.sql(
        "SELECT l.k AS lk, r.k AS rk, l.v AS lv, r.v AS rv, l.v AS repeated, 10 / (l.k - 2) AS p
         FROM keyed l CROSS JOIN keyed r WHERE r.k > 0",
    ).await?.aggregate(vec![col("lk"), col("rk")], vec![])?;
    assert_eq!(frame.schema().field_names(), ["lk", "rk", "lv", "rv"]);
    assert_eq!(frame.filter(col("lv").lt(col("rv")))?.count().await?, 1);
    let series = ctx
        .sql("SELECT value AS k, value AS k2 FROM generate_series(1, 3)")
        .await?
        .aggregate(vec![col("k")], vec![])?;
    assert_eq!(series.schema().field_names(), ["k"]);
    Ok(())
}

#[tokio::test]
async fn mixed_grouping_sets_keep_their_masks() -> DFResult<()> {
    let ctx = SessionContext::new();
    ctx.sql("CREATE TABLE keyed (k INT PRIMARY KEY, v INT, z INT) AS VALUES (1, 10, 7), (2, 20, 8)").await?;
    let input = "(SELECT *, 10 / (k - 2) AS p FROM keyed) t";
    for sets in ["ROLLUP(z)", "CUBE(z)", "GROUPING SETS ((z), ())"] {
        let sql =
            format!("SELECT k, v, z, grouping(z) AS g FROM {input} GROUP BY k, {sets}");
        let batches = run(&ctx, &sql).await?;
        datafusion::assert_batches_sorted_eq!(
            [
                "+---+----+---+---+",
                "| k | v  | z | g |",
                "+---+----+---+---+",
                "| 1 | 10 | 7 | 0 |",
                "| 1 | 10 |   | 1 |",
                "| 2 | 20 | 8 | 0 |",
                "| 2 | 20 |   | 1 |",
                "+---+----+---+---+"
            ],
            &batches
        );
    }
    let err = run(
        &ctx,
        &format!("SELECT k FROM {input} GROUP BY k, ROLLUP(z), p"),
    )
    .await
    .unwrap_err();
    datafusion::common::assert_contains!(err.to_string(), "Divide by zero");
    Ok(())
}
