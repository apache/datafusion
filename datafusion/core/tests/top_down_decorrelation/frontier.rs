// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow::array::{
    ArrayRef, DurationMillisecondArray, DurationSecondArray, Int64Array,
    IntervalMonthDayNanoArray, RecordBatch,
};
use arrow::datatypes::{DataType, Field, IntervalMonthDayNanoType, Schema, SchemaRef};
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion::common::{JoinType, NullEquality};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{
    ColumnarValue, Distinct, LogicalPlanBuilder, MaterializedCtePlan, Volatility,
    create_udf,
};
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{RecordBatchStream, displayable, execute_stream};
use futures::{Stream, StreamExt};
use tokio::sync::Notify;

use super::cases::{Inputs, SEEDS, Shape, select, values};
use super::oracle::{Comparison, Expr, Query, Relation, Value};
use super::{
    DECORRELATION_OPTION, DFResult, LogicalPlan, SessionConfig, SessionContext,
    native_sql,
};

const EXACT_DOMAIN: &str = "top_down_decorrelation_exact_domain";
const EQUALITY: &str = "top_down_decorrelation_equality";
const STREAMING: &str = "top_down_decorrelation_streaming_equality";

fn enabled_context() -> DFResult<SessionContext> {
    let mut config = SessionConfig::new();
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    Ok(SessionContext::new_with_config(config))
}

async fn analyzed(
    ctx: &SessionContext,
    sql: &str,
) -> DFResult<(LogicalPlan, Option<&'static str>)> {
    let state = ctx.state();
    let plan = state.create_logical_plan(sql).await?;
    let mut route = None;
    let result = state.analyzer().execute_and_check(
        plan,
        state.config_options(),
        |plan, rule| {
            if rule.name() == "top_down_decorrelation" {
                plan.apply(|node| {
                    match node {
                        LogicalPlan::MaterializedCte(_) => route = Some(EXACT_DOMAIN),
                        LogicalPlan::Join(join)
                            if join.join_type == JoinType::RightSemi =>
                        {
                            route = Some(STREAMING);
                        }
                        LogicalPlan::Join(join)
                            if join.join_type == JoinType::LeftSemi
                                && join.null_equality
                                    == NullEquality::NullEqualsNothing
                                && route.is_none() =>
                        {
                            route = Some(EQUALITY);
                        }
                        _ => {}
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            }
        },
    )?;
    Ok((result, route))
}

#[tokio::test]
async fn independent_output_expressions_keep_the_grouped_rewrite() -> DFResult<()> {
    let ctx = enabled_context()?;
    let calls = Arc::new(AtomicUsize::new(0));
    ctx.register_udf(create_udf(
        "observe_id",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new({
            let calls = Arc::clone(&calls);
            move |args| {
                let input = &args[0];
                calls.fetch_add(
                    match input {
                        ColumnarValue::Array(array) => array.len(),
                        ColumnarValue::Scalar(_) => 1,
                    },
                    Ordering::Relaxed,
                );
                Ok(input.clone())
            }
        }),
    ));
    let sql = "SELECT id, label, n, total FROM (
        SELECT observe_id(o.id) AS id, repeat(o.label, 2) AS label,
            (SELECT COUNT(*) FROM (VALUES (1, 10), (1, NULL)) i(k, v) WHERE i.k = o.k) AS n,
            (SELECT SUM(i.v) FROM (VALUES (1, 10), (1, NULL)) i(k, v) WHERE i.k = o.k) AS total
        FROM (VALUES (BIGINT '1', 1, 'a'), (2, 1, 'b'), (3, 2, 'c'), (4, NULL, 'd')) o(id, k, label)
    ) AS projected ORDER BY id";
    let (_, route) = analyzed(&ctx, sql).await?;
    assert_eq!(route, Some(EXACT_DOMAIN));
    let rows = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+----+-------+---+-------+",
            "| id | label | n | total |",
            "+----+-------+---+-------+",
            "| 1  | aa    | 2 | 10    |",
            "| 2  | bb    | 2 | 10    |",
            "| 3  | cc    | 0 |       |",
            "| 4  | dd    | 0 |       |",
            "+----+-------+---+-------+",
        ],
        &rows
    );
    assert_eq!(calls.load(Ordering::Relaxed), 4);
    Ok(())
}

#[tokio::test]
async fn grouped_scalar_in_eager_projection_operands() -> DFResult<()> {
    let ctx = enabled_context()?;
    ctx.sql(
        "CREATE TABLE facts AS SELECT * FROM (VALUES (1, 2), (1, 5), (2, 0)) i(k, d)",
    )
    .await?
    .collect()
    .await?;
    let count = "(SELECT COUNT(*) FROM (
        SELECT k FROM facts i
        WHERE i.k = o.k GROUP BY k, 10 / d
    ) g)";
    for (expr, order) in [
        (count.to_string(), ""),
        (format!("COALESCE(ABS(2 + {count}), 99) - 2"), ""),
        (format!("2 + {count} - 2"), "ORDER BY o.k"),
    ] {
        let sql = format!(
            "SELECT o.k, {expr} AS n FROM (VALUES (1), (1), (3), (NULL)) o(k) {order}"
        );
        let (plan, route) = analyzed(&ctx, &sql).await?;
        assert_eq!(route, Some(EXACT_DOMAIN), "{plan}");
        datafusion::assert_batches_sorted_eq!(
            [
                "+---+---+",
                "| k | n |",
                "+---+---+",
                "|   | 0 |",
                "| 1 | 2 |",
                "| 1 | 2 |",
                "| 3 | 0 |",
                "+---+---+",
            ],
            &ctx.sql(&sql).await?.collect().await?
        );
    }
    let sql = format!(
        "SELECT COALESCE(CASE WHEN o.k = 2 THEN -1 END, ABS(2 + {count})) AS n
         FROM (VALUES (1), (2)) o(k)"
    );
    let rows = ctx.sql(&sql).await?.collect().await?;
    datafusion::assert_batches_sorted_eq!(
        ["+----+", "| n  |", "+----+", "| -1 |", "| 4  |", "+----+"],
        &rows
    );
    let sql = format!("SELECT 2 + {count} AS n FROM (VALUES (1)) o(k)");
    let (_, route) = analyzed(&ctx, &sql).await?;
    assert_eq!(route, None);
    Ok(())
}

#[tokio::test]
async fn grouped_operand_admission_does_not_invoke_a_function() -> DFResult<()> {
    let ctx = enabled_context()?;
    let calls = Arc::new(AtomicUsize::new(0));
    ctx.register_udf(create_udf(
        "observe_count",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new({
            let calls = Arc::clone(&calls);
            move |args| {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(args[0].clone())
            }
        }),
    ));
    let sql = "SELECT observe_count(0 * (SELECT COUNT(*) FROM (
                   SELECT k FROM (VALUES (2, 0)) i(k, d)
                   WHERE i.k = o.k GROUP BY k, 10 / d
               ) g)) AS n FROM (VALUES (1), (2)) o(k)";
    let (_, route) = analyzed(&ctx, sql).await?;
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(route, None);
    let rows = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        ["+---+", "| n |", "+---+", "| 0 |", "| 0 |", "+---+"],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn scalar_equality_groups_before_joining_outer_rows() -> DFResult<()> {
    let ctx = enabled_context()?;
    let sql = "WITH i(k, g, v) AS (VALUES (1, 8, 10), (1, 8, 20), (1, 8, NULL),
               (1, 9, -7), (2, 8, NULL), (NULL, 8, 25), (9, 9, 30))
        SELECT o.id,
            (SELECT COUNT(i.v) FILTER (WHERE i.v > 10) FROM i
             WHERE i.k = o.k AND i.g = o.g) AS n,
            (SELECT MIN(i.v) FROM i WHERE i.k = o.k AND i.g = o.g) AS lo
        FROM (VALUES (1, 1, 8), (2, 1, 8), (3, 1, 9), (4, 2, 8),
                     (5, 3, 8), (6, NULL, 8)) o(id, k, g)
        ORDER BY o.id";
    let (plan, route) = analyzed(&ctx, sql).await?;
    assert_eq!(route, None, "{plan}");
    let mut joins = 0;
    plan.apply(|node| {
        if let LogicalPlan::Join(join) = node
            && join.join_type == JoinType::Left
            && join.null_equality == NullEquality::NullEqualsNothing
        {
            assert_eq!(join.on.len(), 2);
            joins += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(joins, 2, "{plan}");
    let rows = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+----+---+----+",
            "| id | n | lo |",
            "+----+---+----+",
            "| 1  | 1 | 10 |",
            "| 2  | 1 | 10 |",
            "| 3  | 0 | -7 |",
            "| 4  | 0 |    |",
            "| 5  | 0 |    |",
            "| 6  | 0 |    |",
            "+----+---+----+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn sparse_scalar_bindings_keep_the_domain_filter() -> DFResult<()> {
    let ctx = enabled_context()?;
    ctx.sql("CREATE TABLE keys AS SELECT value AS k FROM generate_series(1, 16)")
        .await?
        .collect()
        .await?;
    let sql = "SELECT o.k, (SELECT COUNT(*) FROM keys i WHERE i.k = o.k) AS n
               FROM (VALUES (1), (2)) o(k) ORDER BY o.k";
    let (plan, route) = analyzed(&ctx, sql).await?;
    assert_eq!(route, Some(EXACT_DOMAIN), "{plan}");
    let rows = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+---+---+",
            "| k | n |",
            "+---+---+",
            "| 1 | 1 |",
            "| 2 | 1 |",
            "+---+---+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn output_projection_admission_stops_at_binding_inputs_and_limits() -> DFResult<()>
{
    let ctx = enabled_context()?;
    for sql in [
        "SELECT (SELECT COUNT(*) FROM (VALUES (BIGINT '1')) i(k) WHERE i.k = o.k)
         FROM (SELECT CAST(raw AS BIGINT) AS k FROM (VALUES ('1'), ('2')) t(raw)) o",
        "SELECT repeat(o.label, 2), (SELECT COUNT(*) FROM (VALUES (1)) i(k) WHERE i.k = o.k)
         FROM (VALUES (1, 'a'), (2, 'b')) o(k, label) ORDER BY o.k LIMIT 1",
    ] {
        let (_, route) = analyzed(&ctx, sql).await?;
        assert_ne!(route, Some(EXACT_DOMAIN), "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn transitive_equalities_remove_the_domain() -> DFResult<()> {
    let ctx = enabled_context()?;
    let sql = "SELECT o.payload FROM (VALUES
        (1, 1, 10), (1, 1, 10), (1, 2, 20), (2, 2, 30), (3, 3, 40),
        (4, 4, 50), (NULL, NULL, 60), (5, 5, 70)) o(k, other, payload)
        WHERE EXISTS (
            SELECT 1 FROM (VALUES (1, 1, 0), (1, 1, 0), (99, 2, 0),
                (3, 3, 9), (NULL, 4, 0), (NULL, NULL, 0), (5, NULL, 0)) i(a, k, p)
            WHERE i.k = o.k AND i.a = i.k AND i.k = o.other AND i.p < o.k
        )";
    let (plan, route) = analyzed(&ctx, sql).await?;
    assert_eq!(route, Some(EQUALITY));
    let mut keys = Vec::new();
    plan.apply(|node| {
        if let LogicalPlan::Join(join) = node
            && join.join_type == JoinType::LeftSemi
        {
            keys.extend(
                join.on
                    .iter()
                    .map(|(left, right)| (left.to_string(), right.to_string())),
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(
        keys,
        [
            ("o.k".into(), "i.a".into()),
            ("o.other".into(), "i.a".into())
        ]
    );
    let rows = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---------+",
            "| payload |",
            "+---------+",
            "| 10      |",
            "| 10      |",
            "+---------+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn unproven_equalities_do_not_supply_representatives() -> DFResult<()> {
    let ctx = enabled_context()?;
    for (predicate, route) in [
        ("i.k = o.k OR i.p = o.k", Some(EXACT_DOMAIN)),
        ("i.k IS NOT DISTINCT FROM o.k", Some(EXACT_DOMAIN)),
        ("CAST(i.k AS BIGINT) = o.k", Some(EXACT_DOMAIN)),
        ("CAST(i.k AS INTEGER) = o.k", None),
    ] {
        let sql = format!(
            "SELECT o.k FROM (VALUES (1), (NULL)) o(k)
            WHERE EXISTS (SELECT 1 FROM (VALUES (1, 2), (NULL, NULL)) i(k, p)
                WHERE {predicate})"
        );
        assert_eq!(analyzed(&ctx, &sql).await?.1, route, "{predicate}");
    }
    for sql in [
        "SELECT o.k FROM (VALUES (CAST('-0.0' AS DOUBLE)), (CAST('0.0' AS DOUBLE))) o(k)
            WHERE EXISTS (SELECT 1 FROM (VALUES (CAST('0.0' AS DOUBLE))) i(k) WHERE i.k = o.k)",
        "SELECT o.k FROM (VALUES (named_struct('part', CAST(NULL AS BIGINT)))) o(k)
            WHERE EXISTS (SELECT 1 FROM (VALUES (named_struct('part', CAST(NULL AS BIGINT)))) i(k)
                WHERE i.k = o.k)",
    ] {
        assert_eq!(analyzed(&ctx, sql).await?.1, None, "{sql}");
    }
    // The equality is established after null extension, where i.k is an
    // ordinary input slot of the filter and r.k remains a nullable payload.
    let sql = "SELECT o.id FROM (VALUES (1, 1), (2, 2)) o(k, id)
            WHERE EXISTS (SELECT 1
                FROM (VALUES (1), (2)) i(k) LEFT JOIN (VALUES (2)) r(k) ON i.k = r.k
                WHERE i.k = o.k AND r.k IS NULL)";
    assert_eq!(analyzed(&ctx, sql).await?.1, Some(EQUALITY));
    datafusion::assert_batches_eq!(
        ["+----+", "| id |", "+----+", "| 1  |", "+----+"],
        &ctx.sql(sql).await?.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn dataframe_null_safe_join_keeps_temporal_comparisons() -> DFResult<()> {
    let intervals = |days, nanos| {
        Arc::new(IntervalMonthDayNanoArray::from(vec![
            Some(IntervalMonthDayNanoType::make_value(0, days, nanos)),
            None,
        ])) as ArrayRef
    };
    let sets = [
        (
            intervals(0, 240 * 60 * 60 * 1_000_000_000),
            intervals(10, 0),
            1,
        ),
        (
            Arc::new(DurationSecondArray::from(vec![Some(1), None])) as ArrayRef,
            Arc::new(DurationMillisecondArray::from(vec![Some(1000), None])) as ArrayRef,
            2,
        ),
    ];
    for default in ["false", "true"] {
        let mut config = SessionConfig::new();
        config.options_mut().set(DECORRELATION_OPTION, default)?;
        let ctx = SessionContext::new_with_config(config);
        for (left, right, expected) in &sets {
            let left = ctx.read_batch(RecordBatch::try_from_iter([(
                "left_key",
                Arc::clone(left),
            )])?)?;
            let right = ctx.read_batch(RecordBatch::try_from_iter([(
                "right_key",
                Arc::clone(right),
            )])?)?;
            let plan = LogicalPlanBuilder::from(left.into_unoptimized_plan())
                .join_detailed(
                    right.into_unoptimized_plan(),
                    JoinType::Inner,
                    (vec!["left_key"], vec!["right_key"]),
                    None,
                    NullEquality::NullEqualsNull,
                )?
                .build()?;
            let rows = ctx.execute_logical_plan(plan).await?.collect().await?;
            assert_eq!(
                rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
                *expected
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn incomplete_proof_keeps_the_full_binding_tuple() -> DFResult<()> {
    let ctx = enabled_context()?;
    let sql = "SELECT o.payload FROM (VALUES (1, 5, 10), (1, 1, 20), (2, 5, 30)) o(k, cap, payload)
        WHERE EXISTS (SELECT 1 FROM (VALUES (1, 3)) i(k, p)
            WHERE i.k = o.k AND i.p < o.cap)";
    let (plan, route) = analyzed(&ctx, sql).await?;
    assert_eq!(route, Some(EXACT_DOMAIN));
    let mut key_count = None;
    plan.apply(|node| {
        if let LogicalPlan::Join(join) = node
            && join.join_type == JoinType::LeftSemi
        {
            assert_eq!(join.null_equality, NullEquality::NullEqualsNull);
            key_count = Some(join.on.len());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(key_count, Some(2));
    let rows = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+---------+",
            "| payload |",
            "+---------+",
            "| 10      |",
            "+---------+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn exact_domain_keeps_qualified_duplicate_names_and_public_order() -> DFResult<()> {
    let ctx = enabled_context()?;
    let sql = "SELECT j.k, o.k, o.payload
        FROM (VALUES (1, 10), (2, 20)) o(k, payload) CROSS JOIN (VALUES (3)) j(k)
        WHERE EXISTS (SELECT 1 FROM (VALUES (1), (2)) i(k) WHERE i.k IS NOT DISTINCT FROM o.k)
        ORDER BY o.k DESC";
    let (plan, route) = analyzed(&ctx, sql).await?;
    assert_eq!(route, Some(EXACT_DOMAIN));
    assert_eq!(plan.schema().field_names(), ["j.k", "o.k", "o.payload"]);
    let rows = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+---+---+---------+",
            "| k | k | payload |",
            "+---+---+---------+",
            "| 3 | 2 | 20      |",
            "| 3 | 1 | 10      |",
            "+---+---+---------+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn out_of_scope_exists_uses_the_original_plan() -> DFResult<()> {
    let ctx = enabled_context()?;
    let sql = "SELECT o.k FROM (VALUES (1), (2), (NULL)) o(k)
        WHERE NOT EXISTS (SELECT 1 FROM (VALUES (1), (NULL)) i(k) WHERE i.k = o.k)";
    assert_eq!(analyzed(&ctx, sql).await?.1, None);
    for ctx in [&ctx, &SessionContext::new()] {
        let rows = ctx.sql(sql).await?.collect().await?;
        datafusion::assert_batches_sorted_eq!(
            ["+---+", "| k |", "+---+", "|   |", "| 2 |", "+---+"],
            &rows
        );
    }
    Ok(())
}

#[tokio::test]
async fn exists_reads_correlated_values() -> DFResult<()> {
    let ctx = enabled_context()?;
    let sql = "SELECT o.k FROM (VALUES (1), (1), (2), (NULL)) o(k)
        WHERE EXISTS (SELECT 1 FROM (VALUES (o.k)) i(k) WHERE i.k = 1)";
    let rows = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_sorted_eq!(
        ["+---+", "| k |", "+---+", "| 1 |", "| 1 |", "+---+"],
        &rows
    );
    assert_eq!(analyzed(&ctx, sql).await?.1, Some(EXACT_DOMAIN));
    Ok(())
}

#[tokio::test]
async fn nested_exists_uses_parent_and_grandparent() -> DFResult<()> {
    let ctx = enabled_context()?;
    let sql = "SELECT o.k FROM (VALUES (1), (1), (2), (NULL)) o(k)
        WHERE EXISTS (
            SELECT 1 FROM (VALUES (1), (2), (NULL)) i(k)
            WHERE EXISTS (
                SELECT 1 FROM (VALUES (1), (2)) j(k)
                WHERE j.k = o.k AND j.k = i.k
            )
        )";
    let rows = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+", "| k |", "+---+", "| 1 |", "| 1 |", "| 2 |", "+---+"
        ],
        &rows
    );
    assert_eq!(analyzed(&ctx, sql).await?.1, Some(EXACT_DOMAIN));
    Ok(())
}

#[tokio::test]
async fn generated_equality_elimination_matches_oracle() -> DFResult<()> {
    let ctx = enabled_context()?;
    for seed in SEEDS {
        let query = Inputs::generate(seed).query(Shape::Exists);
        assert_eq!(
            analyzed(&ctx, &query.sql()).await?.1,
            Some(EQUALITY),
            "seed {seed}"
        );
        let actual = native_sql(&ctx, &query).await;
        assert!(
            actual.matches(&query.evaluate().result),
            "seed {seed}\n{}\n{actual:?}",
            query.sql()
        );
    }
    Ok(())
}

fn nested(level: usize, last: usize) -> Relation {
    let number = |value| Value::Int(Some(value));
    let pair = |key, payload| vec![number(key), number(payload)];
    if level == 0 {
        return select(
            values(
                2,
                vec![
                    pair(1, 10),
                    pair(1, 10),
                    pair(2, 20),
                    vec![Value::Int(None), number(20)],
                ],
            ),
            Some(Expr::Exists(Box::new(nested(1, last)))),
            vec![Expr::int_col(0, 0), Expr::int_col(0, 1)],
        );
    }
    let test = if level == last {
        let eq = |local, depth, captured| {
            Expr::Compare(
                Comparison::Equal,
                Box::new(Expr::int_col(0, local)),
                Box::new(Expr::int_col(depth, captured)),
            )
        };
        Expr::And(
            Box::new(eq(0, last, 0)),
            Box::new(Expr::And(Box::new(eq(1, last, 1)), Box::new(eq(0, 1, 0)))),
        )
    } else {
        Expr::Exists(Box::new(nested(level + 1, last)))
    };
    select(
        values(2, vec![pair(1, 10), pair(1, 20), pair(2, 10)]),
        Some(test),
        vec![Expr::int_col(0, 0)],
    )
}

#[tokio::test]
async fn deep_exists_owns_each_dependency_and_reads_each_domain_once() -> DFResult<()> {
    let ctx = enabled_context()?;
    for depth in 2..=10 {
        let query = Query {
            relation: nested(0, depth),
            order_by: vec![],
        };
        let (plan, route) = analyzed(&ctx, &query.sql()).await?;
        assert_eq!(route, Some(EXACT_DOMAIN), "depth {depth}");
        let mut domains = 0;
        let mut semis = 0;
        plan.apply(|node| {
            match node {
                LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte))
                    if matches!(
                        cte.body().as_ref(),
                        LogicalPlan::Distinct(Distinct::All(_))
                    ) =>
                {
                    domains += 1;
                    assert_eq!(cte.scans()?.len(), 1, "depth {depth}");
                }
                LogicalPlan::Join(join) if join.join_type == JoinType::LeftSemi => {
                    semis += 1
                }
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!((domains, semis), (depth, depth), "depth {depth}");
        let actual = native_sql(&ctx, &query).await;
        assert!(
            actual.matches(&query.evaluate().result),
            "depth {depth}\n{}\n{actual:?}",
            query.sql()
        );
    }
    Ok(())
}

#[tokio::test]
async fn independent_frontier_finishes_local_exists_before_attaching_parent()
-> DFResult<()> {
    let ctx = enabled_context()?;
    let sql = "SELECT o.k FROM (VALUES (1), (1), (2)) o(k)
        WHERE EXISTS (
            SELECT 1 FROM (
                SELECT i.k FROM (VALUES (1), (2)) i(k)
                WHERE EXISTS (SELECT 1 FROM (VALUES (2)) j(k) WHERE j.k = i.k)
                  AND EXISTS (SELECT 1 FROM (VALUES (1)) j(k) WHERE j.k < i.k)
            ) m
            WHERE m.k = o.k
        )";
    assert_eq!(analyzed(&ctx, sql).await?.1, Some(EXACT_DOMAIN));
    let rows = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_eq!(["+---+", "| k |", "+---+", "| 2 |", "+---+"], &rows);
    Ok(())
}

#[tokio::test]
async fn null_safe_user_comparison_keeps_null_binding() -> DFResult<()> {
    let ctx = enabled_context()?;
    let sql = "SELECT o.k FROM (VALUES (1), (NULL), (NULL)) o(k)
        WHERE EXISTS (SELECT 1 FROM (VALUES (2), (NULL)) i(k)
                      WHERE i.k IS NOT DISTINCT FROM o.k)";
    assert_eq!(analyzed(&ctx, sql).await?.1, Some(EXACT_DOMAIN));
    let rows = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        ["+---+", "| k |", "+---+", "|   |", "|   |", "+---+"],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn independent_exists_has_empty_and_nonempty_identity() -> DFResult<()> {
    let ctx = enabled_context()?;
    for (predicate, expected) in [("i.k = 1", 3), ("i.k = 2", 0)] {
        let sql = format!(
            "SELECT o.k FROM (VALUES (1), (1), (NULL)) o(k)
             WHERE EXISTS (SELECT 1 FROM (VALUES (1)) i(k) WHERE {predicate})"
        );
        let (plan, _) = analyzed(&ctx, &sql).await?;
        assert!(plan.exists(|node| Ok(matches!(node, LogicalPlan::Join(join) if join.join_type == JoinType::LeftSemi && join.on.is_empty())))?);
        let batches = ctx.sql(&sql).await?.collect().await?;
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected
        );
    }
    Ok(())
}

#[tokio::test]
async fn correlated_values_constructor_rows_are_a_bag() -> DFResult<()> {
    let ctx = enabled_context()?;
    let (plan, route) = analyzed(
        &ctx,
        "SELECT o.k FROM (VALUES (1), (1), (NULL)) o(k)
        WHERE EXISTS (SELECT * FROM (VALUES (o.k), (o.k)) i(k))",
    )
    .await?;
    assert_eq!(route, Some(EXACT_DOMAIN));
    let LogicalPlan::Projection(projection) = plan else {
        panic!("expected a public projection");
    };
    let inner_bag = Arc::unwrap_or_clone(projection.input)
        .transform_down(|node| match node {
            LogicalPlan::Join(join) if join.join_type == JoinType::LeftSemi => {
                Ok(Transformed::yes(Arc::unwrap_or_clone(join.right)))
            }
            _ => Ok(Transformed::no(node)),
        })
        .data()?;
    let value = inner_bag.schema().columns()[0].clone();
    let rows = ctx
        .execute_logical_plan(inner_bag)
        .await?
        .select(vec![datafusion::logical_expr::Expr::Column(value)])?
        .collect()
        .await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+", "| k |", "+---+", "|   |", "|   |", "| 1 |", "| 1 |", "+---+"
        ],
        &rows
    );
    Ok(())
}

#[derive(Debug)]
struct OpenEnded {
    batch: RecordBatch,
    dropped: Arc<Notify>,
}

struct OpenEndedStream {
    first: Option<RecordBatch>,
    schema: SchemaRef,
    dropped: Arc<Notify>,
}

impl Drop for OpenEndedStream {
    fn drop(&mut self) {
        self.dropped.notify_one();
    }
}

impl Stream for OpenEndedStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        match self.first.take() {
            Some(batch) => Poll::Ready(Some(Ok(batch))),
            None => Poll::Pending,
        }
    }
}

impl RecordBatchStream for OpenEndedStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl PartitionStream for OpenEnded {
    fn schema(&self) -> &SchemaRef {
        self.batch.schema_ref()
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        Box::pin(OpenEndedStream {
            first: Some(self.batch.clone()),
            schema: self.batch.schema(),
            dropped: Arc::clone(&self.dropped),
        })
    }
}

#[tokio::test]
async fn live_outer_returns_first_row_and_releases_on_drop() -> DFResult<()> {
    for enabled in [false, true] {
        let mut config = SessionConfig::new();
        config
            .options_mut()
            .set(DECORRELATION_OPTION, if enabled { "true" } else { "false" })?;
        let ctx = SessionContext::new_with_config(config);
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )?;
        let dropped = Arc::new(Notify::new());
        let source = StreamingTable::try_new(
            schema,
            vec![Arc::new(OpenEnded {
                batch,
                dropped: Arc::clone(&dropped),
            })],
        )?
        .with_infinite_table(true);
        ctx.register_table("live", Arc::new(source))?;
        let sql = "SELECT o.k FROM live o WHERE EXISTS
            (SELECT 1 FROM (VALUES (1), (2)) i(k) WHERE i.k = o.k) LIMIT 1";
        assert_eq!(analyzed(&ctx, sql).await?.1, enabled.then_some(STREAMING));
        let frame = ctx.sql(sql).await?;
        let task = Arc::new(frame.task_ctx());
        let plan = frame.create_physical_plan().await?;
        let physical = displayable(plan.as_ref()).indent(false).to_string();
        assert!(
            physical.lines().any(|line| {
                line.contains("HashJoinExec")
                    && line.contains("join_type=RightSemi")
                    && line.contains("fetch=1")
            }),
            "{physical}"
        );
        let mut stream = execute_stream(plan, task)?;
        let first = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("the first match must arrive while the input remains pending")
            .expect("the first match")?;
        datafusion::assert_batches_eq!(
            ["+---+", "| k |", "+---+", "| 1 |", "+---+"],
            &[first]
        );
        drop(stream);
        tokio::time::timeout(Duration::from_secs(3), dropped.notified())
            .await
            .expect("dropping execution must release the probe stream");
    }
    Ok(())
}

#[tokio::test]
async fn live_outer_aggregate_returns_before_eof() -> DFResult<()> {
    let mut config = SessionConfig::new();
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    let ctx = SessionContext::new_with_config(config);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )?;
    let dropped = Arc::new(Notify::new());
    let source = StreamingTable::try_new(
        schema,
        vec![Arc::new(OpenEnded {
            batch,
            dropped: Arc::clone(&dropped),
        })],
    )?
    .with_infinite_table(true);
    ctx.register_table("live", Arc::new(source))?;
    let sql =
        "SELECT o.k, (SELECT SUM(i.v) FROM (VALUES (1), (2)) i(v) WHERE i.v <= o.k) AS s
               FROM live o LIMIT 1";
    let frame = ctx.sql(sql).await?;
    let task = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await?;
    let mut stream = execute_stream(plan, task)?;
    let first = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("the aggregate must return while the outer input remains pending")
        .expect("first outer binding")?;
    datafusion::assert_batches_eq!(
        [
            "+---+---+",
            "| k | s |",
            "+---+---+",
            "| 1 | 1 |",
            "+---+---+"
        ],
        &[first]
    );
    drop(stream);
    tokio::time::timeout(Duration::from_secs(3), dropped.notified())
        .await
        .expect("dropping execution must release the outer stream");
    Ok(())
}
