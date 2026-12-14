// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::logical_expr::{AsOfJoin, LogicalPlan};
use datafusion::prelude::SessionContext;
use datafusion_substrait::logical_plan::consumer::from_substrait_plan;
use datafusion_substrait::logical_plan::producer::to_substrait_plan;
use prost::Message;
use substrait::proto::Plan;

fn asof(plan: &LogicalPlan) -> &AsOfJoin {
    match plan {
        LogicalPlan::AsOfJoin(join) => join,
        plan => asof(plan.inputs()[0]),
    }
}

async fn sender() -> Result<SessionContext> {
    let ctx = SessionContext::new();
    ctx.sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
        .await?;
    Ok(ctx)
}

async fn execute(
    ctx: &SessionContext,
    reader: &SessionContext,
    source: LogicalPlan,
) -> Result<Vec<RecordBatch>> {
    let expected = asof(&source);
    let bytes = to_substrait_plan(&source, &ctx.state())?.encode_to_vec();
    reader
        .sql("SET datafusion.optimizer.enable_top_down_decorrelation = false")
        .await?;
    let wire = Plan::decode(bytes.as_slice()).unwrap();
    let plan = from_substrait_plan(&reader.state(), &wire).await?;
    let actual = asof(&plan);
    assert_eq!(expected.left.schema(), actual.left.schema());
    assert_eq!(expected.right.schema(), actual.right.schema());
    assert_eq!(expected.join_constraint, actual.join_constraint);
    assert_eq!(expected.on, actual.on);
    assert_eq!(expected.match_condition, actual.match_condition);
    assert_eq!(expected.bounds, actual.bounds);
    assert_eq!(source.schema().fields(), plan.schema().fields());
    reader.execute_logical_plan(plan).await?.collect().await
}

async fn check<const N: usize>(
    sql: &str,
    names: [&str; N],
    rows: &[[Option<i64>; N]],
) -> Result<()> {
    let ctx = sender().await?;
    let plan = ctx.sql(sql).await?.into_optimized_plan()?;
    let fields = plan.schema().fields();
    assert_eq!(
        fields.iter().map(|f| f.name().as_str()).collect::<Vec<_>>(),
        names
    );
    assert!(fields.iter().all(|f| f.data_type() == &DataType::Int64));
    let batches = execute(&ctx, &SessionContext::new(), plan).await?;
    let mut actual = vec![];
    for batch in batches {
        for row in 0..batch.num_rows() {
            actual.push(std::array::from_fn::<_, N, _>(|index| {
                let values = batch.column(index).as_primitive::<Int64Type>();
                values.is_valid(row).then(|| values.value(row))
            }));
        }
    }
    assert_eq!(actual, rows, "{sql}");
    Ok(())
}

#[tokio::test]
async fn lateral_asof_intervals() -> Result<()> {
    check(
        "SELECT l.id, r.seen, r.ts FROM (VALUES
          (1, 10, 1, 3, 5), (1, 10, 1, 3, 5), (2, 10, 1, 2, 3),
          (3, 10, 1, NULL, 5), (4, 10, 2, 3, 5)
        ) l(id, ts, k, lo, hi)
        ASOF JOIN LATERAL (
          SELECT i.decoy AS seen, i.ts, i.k FROM (VALUES
            (7, 1, 3, 2), (9, 1, 2, 3), (10, 1, 5, 4), (8, 2, 4, 6)
          ) i(ts, k, v, decoy)
          WHERE l.lo <= i.v AND i.v < l.hi
        ) r MATCH_CONDITION (l.ts >= r.ts) USING (k)
        ORDER BY l.id;",
        ["id", "seen", "ts"],
        &[
            [Some(1), Some(2), Some(7)],
            [Some(1), Some(2), Some(7)],
            [Some(2), Some(3), Some(9)],
            [Some(3), None, None],
            [Some(4), Some(6), Some(8)],
        ],
    )
    .await?;
    check(
        "SELECT l.id, r.seen, r.ts FROM (VALUES
          (1, 6, 1, 3, 5), (2, 6, 1, 2, 3), (3, 6, 1, 4, NULL), (4, 6, 2, 3, 5)
        ) l(id, ts, k, lo, hi)
        ASOF JOIN LATERAL (
          SELECT i.decoy AS seen, i.ts, i.k FROM (VALUES
            (7, 1, 2, 3), (9, 1, 3, 2), (6, 1, 3, 4), (8, 2, 4, 6)
          ) i(ts, k, v, decoy)
          WHERE i.v < l.hi AND i.v >= l.lo
        ) r MATCH_CONDITION (l.ts < r.ts) USING (k)
        ORDER BY l.id;",
        ["id", "seen", "ts"],
        &[
            [Some(1), Some(2), Some(9)],
            [Some(2), Some(3), Some(7)],
            [Some(3), None, None],
            [Some(4), Some(6), Some(8)],
        ],
    )
    .await
}

#[tokio::test]
async fn lateral_asof_equality() -> Result<()> {
    check(
        "SELECT l.id, r.ts FROM (VALUES (1, 10, 1), (2, 10, 2), (3, 10, 3)) l(id, ts, k)
        ASOF JOIN LATERAL (
          SELECT i.ts FROM (VALUES (7, 1), (9, 2)) i(ts, k) WHERE i.k = l.k
        ) r MATCH_CONDITION (l.ts >= r.ts)
        ORDER BY l.id;",
        ["id", "ts"],
        &[[Some(1), Some(7)], [Some(2), Some(9)], [Some(3), None]],
    )
    .await
}

#[tokio::test]
async fn lateral_asof_empty_inputs() -> Result<()> {
    for (left, right, expected) in [
        ("true", "true", vec![[Some(10), Some(7), Some(2)]]),
        ("true", "false", vec![[Some(10), None, None]]),
        ("false", "true", vec![]),
    ] {
        let sql = format!(
            "SELECT l.ts, r.ts, r.v
            FROM (SELECT * FROM (VALUES (10,3)) t(ts,hi) WHERE {left}) l
            ASOF JOIN LATERAL (
                SELECT i.ts,i.v FROM (VALUES (7,2),(9,4)) i(ts,v)
                WHERE {right} AND i.v < l.hi
            ) r MATCH_CONDITION(l.ts>=r.ts)"
        );
        check(&sql, ["ts", "ts", "v"], &expected).await?;
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_guarded_aliases() -> Result<()> {
    for name in ["key_copy", "__datafusion_binding_1", "k__temp__0"] {
        let sql = format!("SELECT l.id, r.ts, r.{name} FROM (VALUES
            (1,10,1,true,3,3), (2,10,2,false,3,5), (3,10,2,NULL,3,5), (4,10,2,true,2,5)
        ) l(id,ts,k,active,lo,hi)
        ASOF JOIN LATERAL (
            SELECT i.k AS {name}, i.k, i.ts FROM (VALUES (7,1,3), (9,1,2), (6,2,4), (9,2,2)) i(ts,k,v)
            WHERE i.k = l.k AND l.active AND i.v <= l.hi AND i.v >= l.lo
        ) r MATCH_CONDITION (l.ts >= r.ts) USING (k)
        ORDER BY l.id");
        check(
            &sql,
            ["id", "ts", name],
            &[
                [Some(1), Some(7), Some(1)],
                [Some(2), None, None],
                [Some(3), None, None],
                [Some(4), Some(9), Some(2)],
            ],
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_exact_values() -> Result<()> {
    check(
        "SELECT l.id, r.ts FROM (VALUES
          (1, 10, CAST('184467440737095516.16' AS DECIMAL(38,2))),
          (2, 10, CAST('184467440737095516.17' AS DECIMAL(38,2)))
        ) l(id, ts, budget)
        ASOF JOIN LATERAL (
          SELECT ts FROM (VALUES
            (7, CAST('184467440737095516.15' AS DECIMAL(38,2))),
            (9, CAST('184467440737095516.16' AS DECIMAL(38,2)))
          ) i(ts, price) WHERE i.price < l.budget
        ) r MATCH_CONDITION (l.ts >= r.ts)
        ORDER BY l.id",
        ["id", "ts"],
        &[[Some(1), Some(7)], [Some(2), Some(9)]],
    )
    .await?;
    check(
        "SELECT r.ts FROM (VALUES (10, TIMESTAMP '1970-01-01 00:00:00')) l(ts, cutoff)
        ASOF JOIN LATERAL (
          SELECT ts FROM (VALUES
            (7, TIMESTAMP '1969-12-31 23:59:59.999999999'),
            (9, TIMESTAMP '1970-01-01 00:00:00.000000001')
          ) i(ts, recorded) WHERE i.recorded <= l.cutoff
        ) r MATCH_CONDITION (l.ts >= r.ts)",
        ["ts"],
        &[[Some(7)]],
    )
    .await
}

#[tokio::test]
async fn lateral_asof_typed_tables() -> Result<()> {
    for ty in [
        "Boolean",
        "Utf8",
        "LargeUtf8",
        "Utf8View",
        "Binary",
        "LargeBinary",
        "BinaryView",
        "FixedSizeBinary(2)",
        "Int8",
        "Int16",
        "Int32",
        "Int64",
        "UInt8",
        "UInt16",
        "UInt32",
        "UInt64",
        "Date32",
        "Date64",
        "Time32(Second)",
        "Time32(Millisecond)",
        "Time64(Microsecond)",
        "Time64(Nanosecond)",
        "Duration(Second)",
        "Duration(Millisecond)",
        "Duration(Microsecond)",
        "Duration(Nanosecond)",
        "Timestamp(Second, None)",
        "Timestamp(Millisecond, None)",
        "Timestamp(Microsecond, None)",
        r#"Timestamp(Nanosecond, Some("UTC"))"#,
        "Decimal128(22, -1)",
        r#"Timestamp(Millisecond, Some("Europe/Paris"))"#,
        "Decimal32(9, 2)",
        "Decimal64(18, 2)",
    ] {
        let value = match ty {
            "Boolean" => "v > 1",
            "FixedSizeBinary(2)" => {
                "CASE v WHEN 1 THEN X'0080' WHEN 2 THEN X'00FF' ELSE X'FF00' END"
            }
            "Date32" | "Time32(Second)" | "Time32(Millisecond)" => "CAST(v AS INT)",
            _ if ty.starts_with("Decimal") => "CAST(v * 10 AS VARCHAR)",
            _ if ty.contains("Binary") || ty.contains("Utf8") => {
                "concat('é', CAST(v AS VARCHAR))"
            }
            _ => "v",
        };
        let ctx = sender().await?;
        let reader = SessionContext::new();
        let requests = format!(
            "CREATE TABLE requests AS SELECT 10 AS ts,
            arrow_cast({value}, '{ty}') AS hi FROM (VALUES (2)) l(v)"
        );
        let readings = |ty: &str| {
            format!(
                "CREATE TABLE readings AS SELECT ts,
            arrow_cast({value}, '{ty}') AS val FROM (VALUES (7,1),(9,3)) i(ts,v)"
            )
        };
        for session in [&ctx, &reader] {
            session.sql(&requests).await?;
            session.sql(&readings(ty)).await?;
        }
        let plan = ctx
            .sql(
                "SELECT r.ts FROM requests l ASOF JOIN LATERAL (
            SELECT i.ts FROM readings i WHERE i.val < l.hi
        ) r MATCH_CONDITION(l.ts >= r.ts)",
            )
            .await?
            .into_optimized_plan()?;
        let join = asof(&plan);
        assert_eq!(join.bounds.len(), 1);
        assert_eq!(
            join.left.schema().field(1).data_type(),
            &ty.parse::<DataType>().unwrap()
        );
        if ty == "BinaryView" {
            let changed = SessionContext::new();
            changed.sql(&requests).await?;
            changed.sql(&readings("Binary")).await?;
            let err = execute(&ctx, &changed, plan.clone())
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("BinaryView") && err.contains("type"), "{err}");
        }
        let result = execute(&ctx, &reader, plan).await;
        if ty.contains("Paris")
            || ty.starts_with("Decimal32")
            || ty.starts_with("Decimal64")
        {
            let error = result.unwrap_err().to_string();
            assert!(
                error.contains("timestamp zone")
                    || error.contains("Unsupported cast type"),
                "{error}"
            );
        } else {
            let batches = result?;
            let winners = batches
                .iter()
                .flat_map(|b| b.column(0).as_primitive::<Int64Type>().iter())
                .collect::<Vec<_>>();
            assert_eq!(winners, [Some(7)], "{ty}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn lateral_asof_nested_time_zone() -> Result<()> {
    let ctx = sender().await?;
    ctx.sql(r#"CREATE TABLE readings AS SELECT 7 AS ts, 2 AS val,
        named_struct('recorded', arrow_cast(1, 'Timestamp(Nanosecond, Some("Europe/Paris"))')) AS note"#).await?;
    let source = ctx
        .sql(
            "SELECT r.note FROM (VALUES (10,3)) l(ts,hi)
        ASOF JOIN LATERAL (SELECT ts, note FROM readings i WHERE i.val < l.hi) r
        MATCH_CONDITION(l.ts >= r.ts)",
        )
        .await?
        .into_optimized_plan()?;
    assert_eq!(asof(&source).bounds.len(), 1);
    let err = to_substrait_plan(&source, &ctx.state()).unwrap_err();
    assert!(err.to_string().contains("Europe/Paris"), "{err}");
    Ok(())
}

async fn check_scoped(sql: &str, optimized: bool, expected: &str) -> Result<()> {
    let ctx = sender().await?;
    let frame = ctx.sql(sql).await?;
    let plan = if optimized {
        frame.into_optimized_plan()?
    } else {
        frame.into_unoptimized_plan()
    };

    let wire = to_substrait_plan(&plan, &ctx.state())?.encode_to_vec();
    for extension in [
        "v1.AsOfJoin",
        if optimized {
            "v1.MaterializedCte"
        } else {
            "v1.Lateral"
        },
    ] {
        assert!(
            wire.windows(extension.len())
                .any(|s| s == extension.as_bytes())
        );
    }
    let reader = if optimized {
        SessionContext::new()
    } else {
        sender().await?
    };
    if optimized {
        reader
            .sql("SET datafusion.optimizer.enable_top_down_decorrelation = false")
            .await?;
    }
    let received =
        from_substrait_plan(&reader.state(), &Plan::decode(wire.as_slice()).unwrap())
            .await?;

    assert_eq!(received.schema().fields(), plan.schema().fields());
    let rows = reader
        .execute_logical_plan(received)
        .await?
        .collect()
        .await?;
    let actual =
        datafusion::arrow::util::pretty::pretty_format_batches(&rows)?.to_string();
    assert_eq!(actual, expected);
    Ok(())
}

#[tokio::test]
async fn raw_lateral_asof() -> Result<()> {
    check_scoped(
        "SELECT a.v, b.v, r.ts
         FROM (VALUES (3,10), (3,10), (4,10)) a(v,t) CROSS JOIN (VALUES (1)) b(v)
         ASOF JOIN LATERAL (
           SELECT s.t AS ts FROM (
             SELECT i.ts AS t, i.v AS reading FROM (VALUES (7,2),(9,3)) i(ts,v)
           ) s WHERE s.reading < a.v
         ) r MATCH_CONDITION (a.t >= r.ts) ORDER BY a.v",
        false,
        "+---+---+----+\n| v | v | ts |\n+---+---+----+\n| 3 | 1 | 7  |\n| 3 | 1 | 7  |\n| 4 | 1 | 9  |\n+---+---+----+",
    ).await
}

#[tokio::test]
async fn shared_asof_domain() -> Result<()> {
    check_scoped(
        "SELECT l.id, r.ts FROM (VALUES (1,10,3,5), (2,10,3,5), (3,10,NULL,5)) l(id,ts,lo,hi)
         ASOF JOIN LATERAL (
           SELECT i.ts FROM (VALUES (7,1,1), (8,3,3), (9,2,2)) i(ts,v,other)
           WHERE l.lo <= i.v AND i.other < l.hi
         ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY l.id",
        true,
        "+----+----+\n| id | ts |\n+----+----+\n| 1  | 8  |\n| 2  | 8  |\n| 3  |    |\n+----+----+",
    ).await
}

#[tokio::test]
async fn nested_lateral_asof() -> Result<()> {
    check_scoped(
        "SELECT o.v, x.ts FROM (VALUES (2), (4)) o(v), LATERAL (
            SELECT r.ts FROM (VALUES (10,1)) l(t,v)
            ASOF JOIN LATERAL (
              SELECT i.ts FROM (VALUES (7,1), (9,3)) i(ts,v)
              WHERE i.v < o.v AND l.v <= i.v
            ) r MATCH_CONDITION (l.t >= r.ts)
         ) x ORDER BY o.v",
        false,
        "+---+----+\n| v | ts |\n+---+----+\n| 2 | 7  |\n| 4 | 9  |\n+---+----+",
    )
    .await
}

#[cfg(feature = "physical")]
#[tokio::test]
async fn raw_lateral_asof_uses_reader_provider() -> Result<()> {
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::prelude::ParquetReadOptions;
    use std::sync::Arc;

    let writer = sender().await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("observations.parquet");
    writer.sql(&format!(
        "COPY (SELECT * FROM (VALUES (7,1), (9,3)) i(ts,v)) TO '{}' STORED AS PARQUET",
        path.display()
    )).await?.collect().await?;
    let reader = sender().await?;
    for ctx in [&writer, &reader] {
        ctx.register_parquet(
            "obs",
            path.to_str().unwrap(),
            ParquetReadOptions::default(),
        )
        .await?;
    }
    let plan = writer
        .sql(
            "SELECT r.ts FROM (VALUES (10,2), (10,4)) l(ts,hi)
         ASOF JOIN LATERAL (SELECT i.ts FROM obs i WHERE i.v < l.hi) r
         MATCH_CONDITION (l.ts >= r.ts) ORDER BY r.ts",
        )
        .await?
        .into_unoptimized_plan();
    let wire = to_substrait_plan(&plan, &writer.state())?;
    let decoded = from_substrait_plan(&reader.state(), &wire).await?;
    let frame = reader.execute_logical_plan(decoded).await?;
    assert_eq!(asof(&frame.clone().into_optimized_plan()?).bounds.len(), 1);
    datafusion::assert_batches_eq!(
        ["+----+", "| ts |", "+----+", "| 7  |", "| 9  |", "+----+"],
        &frame.collect().await?
    );

    // The ordered limit needs distinct bindings, even for file scans.
    let limited = writer
        .sql(
            "SELECT r.ts FROM (VALUES (10,2), (10,4), (10,4)) l(ts,hi)
         ASOF JOIN LATERAL (
             SELECT i.ts FROM obs i WHERE i.v < l.hi ORDER BY i.ts LIMIT 1
         ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY r.ts",
        )
        .await?
        .into_optimized_plan()?;
    let encoded = to_substrait_plan(&limited, &writer.state())?;
    let decoded = from_substrait_plan(&reader.state(), &encoded).await?;
    datafusion::assert_batches_eq!(
        [
            "+----+", "| ts |", "+----+", "| 7  |", "| 7  |", "| 7  |", "+----+"
        ],
        &reader
            .execute_logical_plan(decoded)
            .await?
            .collect()
            .await?
    );

    let unknown = sender().await?;
    let schema = reader.table_provider("obs").await?.schema();
    unknown.register_table("obs", Arc::new(EmptyTable::new(schema)))?;
    let decoded = from_substrait_plan(&unknown.state(), &wire).await?;
    let error = unknown
        .execute_logical_plan(decoded)
        .await?
        .collect()
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("requires a bounded, decorrelatable plan"),
        "{error}"
    );
    Ok(())
}
