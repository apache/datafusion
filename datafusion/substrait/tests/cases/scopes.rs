// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::{
    LogicalPlan, LogicalPlanBuilder, MaterializedCteBuilder, MaterializedCtePlan,
    Volatility, create_udf,
};
use datafusion::prelude::SessionContext;
use datafusion_substrait::logical_plan::consumer::from_substrait_plan;
use datafusion_substrait::logical_plan::producer::to_substrait_plan;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn projected_readers_with_the_same_cte_name() -> Result<()> {
    let ctx = SessionContext::new();
    let pair = ctx
        .sql("SELECT a.v, b.v FROM (VALUES (10)) a(v) CROSS JOIN (VALUES (20)) b(v)")
        .await?
        .into_unoptimized_plan();
    let outer = MaterializedCteBuilder::new("shared", pair);
    let inner = MaterializedCteBuilder::new(
        "shared",
        ctx.sql("SELECT 30 AS v").await?.into_unoptimized_plan(),
    );
    let scan = outer.scan().with_projection(&[1, 0])?;
    let count = outer.scan().with_projection(&[])?;
    let reads = LogicalPlanBuilder::from(LogicalPlan::from(scan))
        .cross_join(LogicalPlan::from(count))?
        .cross_join(
            LogicalPlanBuilder::from(LogicalPlan::from(inner.scan()))
                .alias("c")?
                .build()?,
        )?
        .build()?;
    let plan = LogicalPlan::from(outer.build(inner.build(reads)?.into())?);
    let wire = to_substrait_plan(&plan, &ctx.state())?;
    let reader = SessionContext::new();
    let decoded = from_substrait_plan(&reader.state(), &wire).await?;
    let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(outer)) = &decoded else {
        panic!()
    };
    let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(inner)) =
        outer.continuation().as_ref()
    else {
        panic!()
    };
    assert_ne!(outer.id(), inner.id());
    let scans = outer.scans()?;
    assert_eq!(scans.len(), 2);
    assert_eq!(scans[0].projection(), Some([1, 0].as_slice()));
    assert_eq!(scans[1].projection(), Some([].as_slice()));
    assert_eq!(inner.scans()?.len(), 1);
    assert_eq!(decoded.schema(), plan.schema());
    let batches = reader
        .execute_logical_plan(decoded)
        .await?
        .collect()
        .await?;
    datafusion::assert_batches_eq!(
        [
            "+----+----+----+",
            "| v  | v  | v  |",
            "+----+----+----+",
            "| 20 | 10 | 30 |",
            "+----+----+----+"
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn materialized_body_runs_once_per_execution() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let ctx = SessionContext::new();
    let reader = SessionContext::new();
    for session in [&ctx, &reader] {
        let calls = Arc::clone(&calls);
        session.register_udf(create_udf(
            "ticket",
            vec![DataType::Int64],
            DataType::Int64,
            Volatility::Volatile,
            Arc::new(move |args| {
                calls.fetch_add(args[0].to_array(1)?.len(), Ordering::Relaxed);
                Ok(args[0].clone())
            }),
        ));
    }
    ctx.sql("SET datafusion.sql_parser.dialect='PostgreSQL'")
        .await?;
    let plan = ctx.sql(
        "WITH shared AS MATERIALIZED (SELECT ticket(t.v) AS x FROM (VALUES (1),(2)) t(v))
         SELECT l.x AS a, r.x AS b FROM shared l CROSS JOIN shared r ORDER BY a, b"
    ).await?.into_unoptimized_plan();
    let wire = to_substrait_plan(&plan, &ctx.state())?;
    for n in 1..=2 {
        let decoded = from_substrait_plan(&reader.state(), &wire).await?;
        assert_eq!(calls.load(Ordering::Relaxed), 2 * (n - 1));
        let batches = reader
            .execute_logical_plan(decoded)
            .await?
            .collect()
            .await?;
        datafusion::assert_batches_eq!(
            [
                "+---+---+",
                "| a | b |",
                "+---+---+",
                "| 1 | 1 |",
                "| 1 | 2 |",
                "| 2 | 1 |",
                "| 2 | 2 |",
                "+---+---+"
            ],
            &batches
        );
        assert_eq!(calls.load(Ordering::Relaxed), 2 * n);
    }
    Ok(())
}

#[tokio::test]
async fn lateral_unnest_filters_before_padding() -> Result<()> {
    let sql = "SELECT o.id, u.v, u.n FROM (VALUES
                   (1, 2, ARRAY[5, NULL, 5]), (1, 3, ARRAY[5, NULL, 5]),
                   (2, 1, ARRAY[]::BIGINT[]), (2, 1, ARRAY[]::BIGINT[])) o(id, wanted, items)
               LEFT JOIN LATERAL UNNEST(o.items) WITH ORDINALITY AS u(v,n) ON u.n = o.wanted
               ORDER BY o.id, u.n";
    let writer = SessionContext::new();
    let reader = SessionContext::new();
    for session in [&writer, &reader] {
        session
            .sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
            .await?;
    }
    let frame = writer.sql(sql).await?;
    for plan in [
        frame.clone().into_unoptimized_plan(),
        frame.into_optimized_plan()?,
    ] {
        let wire = to_substrait_plan(&plan, &writer.state())?;
        let decoded = from_substrait_plan(&reader.state(), &wire).await?;
        let batches = reader
            .execute_logical_plan(decoded)
            .await?
            .collect()
            .await?;
        datafusion::assert_batches_eq!(
            [
                "+----+---+---+",
                "| id | v | n |",
                "+----+---+---+",
                "| 1  |   | 2 |",
                "| 1  | 5 | 3 |",
                "| 2  |   |   |",
                "| 2  |   |   |",
                "+----+---+---+"
            ],
            &batches
        );
    }
    Ok(())
}

#[tokio::test]
async fn duplicate_result_names_need_no_required_extension() -> Result<()> {
    use substrait::proto::{plan_rel, rel};
    let ctx = SessionContext::new();
    let reader = SessionContext::new();
    let frame = ctx
        .sql("SELECT a.column1, b.column1 FROM (VALUES (1)) a CROSS JOIN (VALUES (2)) b")
        .await?;
    for plan in [
        frame.clone().into_unoptimized_plan(),
        frame.into_optimized_plan()?,
    ] {
        let mut wire = to_substrait_plan(&plan, &ctx.state())?;
        let Some(plan_rel::RelType::Root(root)) = &wire.relations[0].rel_type else {
            panic!()
        };
        assert!(matches!(
            root.input.as_ref().unwrap().rel_type,
            Some(rel::RelType::Project(_) | rel::RelType::Cross(_))
        ));
        let decoded = from_substrait_plan(&reader.state(), &wire).await?;
        assert_eq!(decoded.schema(), plan.schema());
        assert!(
            wire.advanced_extensions
                .take()
                .unwrap()
                .enhancement
                .is_none()
        );
        let without_hints = from_substrait_plan(&reader.state(), &wire).await?;
        let batches = reader
            .execute_logical_plan(without_hints)
            .await?
            .collect()
            .await?;
        datafusion::assert_batches_eq!(
            [
                "+---------+---------+",
                "| column1 | column1 |",
                "+---------+---------+",
                "| 1       | 2       |",
                "+---------+---------+"
            ],
            &batches
        );
    }
    Ok(())
}

#[tokio::test]
async fn raw_lateral_rollup_rebuilds_grouping_id() -> Result<()> {
    let ctx = SessionContext::new();
    let reader = SessionContext::new();
    for session in [&ctx, &reader] {
        session
            .sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
            .await?;
    }
    let plan = ctx
        .sql(
            "SELECT o.k, s.n FROM (VALUES (1), (2)) o(k)
         CROSS JOIN LATERAL (
             SELECT COUNT(*) AS n FROM (VALUES (1, NULL)) i(k, v)
             WHERE i.k = o.k GROUP BY ROLLUP(i.v) HAVING GROUPING(i.v) = 1
         ) s ORDER BY o.k",
        )
        .await?
        .into_unoptimized_plan();
    let wire = to_substrait_plan(&plan, &ctx.state())?;
    let decoded = from_substrait_plan(&reader.state(), &wire).await?;
    let rows = reader
        .execute_logical_plan(decoded)
        .await?
        .collect()
        .await?;
    datafusion::assert_batches_eq!(
        [
            "+---+---+",
            "| k | n |",
            "+---+---+",
            "| 1 | 1 |",
            "| 2 | 0 |",
            "+---+---+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn lateral_reordered_grouping_sets() -> Result<()> {
    use datafusion::common::tree_node::TreeNode;
    use datafusion::logical_expr::Aggregate;

    let ctx = SessionContext::new();
    ctx.sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
        .await?;
    let plan = ctx
        .sql(
            "SELECT o.k, s.mask FROM (VALUES (1), (2)) o(k)
             CROSS JOIN LATERAL (
                SELECT GROUPING(a,h) AS mask
                FROM (VALUES (CAST(NULL AS BIGINT),2,3,4,5,6,7,8)) i(a,b,c,d,e,f,g,h)
                WHERE i.b = o.k
                GROUP BY GROUPING SETS ((a,b,c,d,e,f,g,h), (a,b), (b,a))
             ) s",
        )
        .await?
        .into_unoptimized_plan();
    let wire = to_substrait_plan(&plan, &ctx.state())?;
    let decoded = from_substrait_plan(&ctx.state(), &wire).await?;
    assert!(
        decoded.exists(|node| Ok(matches!(node, LogicalPlan::Aggregate(agg)
        if agg.schema.field(8).name() == Aggregate::INTERNAL_GROUPING_ID
            && agg.schema.field(8).data_type() == &DataType::UInt16)))?
    );
    let rows = ctx.execute_logical_plan(decoded).await?.collect().await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+------+",
            "| k | mask |",
            "+---+------+",
            "| 2 | 0    |",
            "| 2 | 1    |",
            "| 2 | 1    |",
            "+---+------+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn resolved_function_is_not_a_named_table() -> Result<()> {
    use datafusion::catalog::{
        MemTable, TableFunctionArgs, TableFunctionImpl, TableProvider,
    };
    use datafusion::common::{ScalarValue, TableReference, plan_err};
    use datafusion::logical_expr::Expr;

    #[derive(Debug)]
    struct Keys;
    impl TableFunctionImpl for Keys {
        fn call_with_args(
            &self,
            args: TableFunctionArgs<'_, '_>,
        ) -> Result<Arc<dyn TableProvider>> {
            let [Expr::Literal(key @ ScalarValue::Int64(_), _)] = args.exprs() else {
                return plan_err!("expected an Int64 key");
            };
            let batch = datafusion::arrow::record_batch::RecordBatch::try_from_iter([(
                "k",
                key.to_array()?,
            )])?;
            Ok(Arc::new(MemTable::try_new(
                batch.schema(),
                vec![vec![batch]],
            )?))
        }
    }
    let ctx = SessionContext::new();
    ctx.sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
        .await?;
    ctx.register_udtf("foo", Arc::new(Keys));
    let reader = SessionContext::new();
    reader
        .sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
        .await?;
    for (prefix, name) in [("", "foo()"), ("LATERAL ", "foo")] {
        let table = TableReference::bare(name);
        let batch = datafusion::arrow::record_batch::RecordBatch::try_from_iter([(
            "k",
            ScalarValue::Int64(Some(2)).to_array()?,
        )])?;
        reader.register_batch(table.clone(), batch.clone())?;
        ctx.register_batch(table, batch)?;
        let sql = format!(
            "SELECT o.k FROM (VALUES (1), (2)) o(k)
            WHERE EXISTS (SELECT 1 FROM {prefix}foo(1) a WHERE a.k = o.k)
              AND NOT EXISTS (SELECT 1 FROM {prefix}foo(2) b WHERE b.k = o.k)"
        );
        let query = ctx.sql(&sql).await?;
        let plan = query.logical_plan().clone();
        let optimized = query.into_optimized_plan()?;
        for input in [plan, optimized] {
            let batches = ctx
                .execute_logical_plan(input.clone())
                .await?
                .collect()
                .await?;
            datafusion::assert_batches_eq!(
                ["+---+", "| k |", "+---+", "| 1 |", "+---+"],
                &batches
            );
            let err = to_substrait_plan(&input, &ctx.state()).unwrap_err();
            assert!(err.to_string().contains("table function 'foo'"), "{err}");
        }

        let named = ctx
            .sql(&format!(r#"SELECT * FROM "{name}""#))
            .await?
            .into_optimized_plan()?;
        let wire = to_substrait_plan(&named, &ctx.state())?;
        let decoded = from_substrait_plan(&reader.state(), &wire).await?;
        let batches = reader
            .execute_logical_plan(decoded)
            .await?
            .collect()
            .await?;
        datafusion::assert_batches_eq!(
            ["+---+", "| k |", "+---+", "| 2 |", "+---+"],
            &batches
        );
    }
    Ok(())
}

#[tokio::test]
async fn implicit_group_keys_roundtrip() -> Result<()> {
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
        let wire = to_substrait_plan(&plan, &ctx.state())?;
        let decoded = from_substrait_plan(&ctx.state(), &wire).await?;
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
async fn projected_scan_preserves_group_key() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql("CREATE TABLE keyed (a INT, k INT PRIMARY KEY) AS VALUES (1, 10), (2, 20)")
        .await?;
    let plan = ctx
        .sql("SELECT k, p FROM (SELECT k, k + 1 AS p FROM keyed) t GROUP BY k")
        .await?
        .into_optimized_plan()?;
    let wire = to_substrait_plan(&plan, &ctx.state())?;
    let decoded = from_substrait_plan(&ctx.state(), &wire).await?;
    let result = ctx.execute_logical_plan(decoded).await?.collect().await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+----+----+",
            "| k  | p  |",
            "+----+----+",
            "| 10 | 11 |",
            "| 20 | 21 |",
            "+----+----+"
        ],
        &result
    );
    Ok(())
}
