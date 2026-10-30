// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use insta::assert_snapshot;

use datafusion::catalog::MemTable;
use datafusion::datasource::stream::{FileStreamProvider, StreamConfig, StreamTable};
use datafusion::physical_plan::joins::AsOfJoinExec;
use datafusion::physical_plan::{Distribution, ExecutionPlanProperties};
use datafusion::test_util::register_unbounded_file_with_ordering;
use datafusion::{assert_batches_eq, assert_batches_sorted_eq};
use datafusion_sql::unparser::plan_to_sql;

use super::*;

#[tokio::test]
async fn volatile_join_filter_preserves_evaluations_below_min() -> Result<()> {
    use arrow::array::record_batch;
    use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Request sort-merge joins; these small inputs remain in a single partition.
    let mut config = SessionConfig::new().with_target_partitions(2);
    config.options_mut().optimizer.prefer_hash_join = false;
    let ctx = SessionContext::new_with_config(config);

    // Return true, false, true, ... across successive input rows, including
    // across batches. Both arguments keep the predicate at the join.
    let evaluations = AtomicUsize::new(0);
    ctx.register_udf(create_udf(
        "alternating",
        vec![DataType::Int32, DataType::Int32],
        DataType::Boolean,
        Volatility::Volatile,
        Arc::new(move |args| {
            let args = ColumnarValue::values_to_arrays(args)?;
            let len = args[0].len();
            let first = evaluations.fetch_add(len, Ordering::Relaxed);
            let values = BooleanArray::from_iter(
                (first..first + len).map(|i| Some(i.is_multiple_of(2))),
            );
            Ok(ColumnarValue::Array(Arc::new(values)))
        }),
    ));

    ctx.register_batch(
        "l",
        record_batch!(("id", Int32, vec![1, 2]), ("x", Int32, vec![20, 10]))?,
    )
    .await?;
    ctx.register_batch(
        "r",
        record_batch!(("id", Int32, vec![1, 1, 2]), ("y", Int32, vec![0, 0, 0]))?,
    )
    .await?;

    // The inner join evaluates both pairs for id=1, so id=2 receives the
    // third (true) result. A semi join would stop after the first match for
    // id=1, give id=2 the second (false) result, and incorrectly return 20.
    let df = ctx
        .sql(
            "SELECT MIN(l.x) AS minimum FROM l JOIN r \
             ON l.id = r.id AND alternating(l.x, r.y)",
        )
        .await?;
    let plan = df.create_physical_plan().await?;
    let formatted = displayable(plan.as_ref()).indent(true).to_string();
    assert_contains!(formatted, "SortMergeJoinExec: join_type=Inner");
    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_batches_eq!(
        [
            "+---------+",
            "| minimum |",
            "+---------+",
            "| 10      |",
            "+---------+",
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn join_change_in_planner() -> Result<()> {
    let config = SessionConfig::new().with_target_partitions(8);
    let ctx = SessionContext::new_with_config(config);
    let tmp_dir = TempDir::new().unwrap();
    let left_file_path = tmp_dir.path().join("left.csv");
    File::create(left_file_path.clone()).unwrap();
    // Create schema
    let schema = Arc::new(Schema::new(vec![
        Field::new("a1", DataType::UInt32, false),
        Field::new("a2", DataType::UInt32, false),
    ]));
    // Specify the ordering:
    let file_sort_order = vec![
        std::iter::once(col("a1"))
            .map(|e| {
                let ascending = true;
                let nulls_first = false;
                e.sort(ascending, nulls_first)
            })
            .collect::<Vec<_>>(),
    ];
    register_unbounded_file_with_ordering(
        &ctx,
        schema.clone(),
        &left_file_path,
        "left",
        file_sort_order.clone(),
    )
    .await?;
    let right_file_path = tmp_dir.path().join("right.csv");
    File::create(right_file_path.clone()).unwrap();
    register_unbounded_file_with_ordering(
        &ctx,
        schema,
        &right_file_path,
        "right",
        file_sort_order,
    )
    .await?;
    let sql = "SELECT t1.a1, t1.a2, t2.a1, t2.a2 FROM left as t1 FULL JOIN right as t2 ON t1.a2 = t2.a2 AND t1.a1 > t2.a1 + 3 AND t1.a1 < t2.a1 + 10";
    let dataframe = ctx.sql(sql).await?;
    let physical_plan = dataframe.create_physical_plan().await?;
    let formatted = displayable(physical_plan.as_ref()).indent(true).to_string();
    let actual = formatted.trim();

    assert_snapshot!(
        actual,
        @r"
    SymmetricHashJoinExec: mode=Partitioned, join_type=Full, on=[(a2@1, a2@1)], filter=CAST(a1@0 AS Int64) > CAST(a1@1 AS Int64) + 3 AND CAST(a1@0 AS Int64) < CAST(a1@1 AS Int64) + 10
      RepartitionExec: partitioning=Hash([a2@1], 8), input_partitions=1, maintains_sort_order=true
        StreamingTableExec: partition_sizes=1, projection=[a1, a2], infinite_source=true, output_ordering=[a1@0 ASC NULLS LAST]
      RepartitionExec: partitioning=Hash([a2@1], 8), input_partitions=1, maintains_sort_order=true
        StreamingTableExec: partition_sizes=1, projection=[a1, a2], infinite_source=true, output_ordering=[a1@0 ASC NULLS LAST]
    "
    );
    Ok(())
}

#[tokio::test]
async fn join_no_order_on_filter() -> Result<()> {
    let config = SessionConfig::new().with_target_partitions(8);
    let ctx = SessionContext::new_with_config(config);
    let tmp_dir = TempDir::new().unwrap();
    let left_file_path = tmp_dir.path().join("left.csv");
    File::create(left_file_path.clone()).unwrap();
    // Create schema
    let schema = Arc::new(Schema::new(vec![
        Field::new("a1", DataType::UInt32, false),
        Field::new("a2", DataType::UInt32, false),
        Field::new("a3", DataType::UInt32, false),
    ]));
    // Specify the ordering:
    let file_sort_order = vec![
        std::iter::once(col("a1"))
            .map(|e| {
                let ascending = true;
                let nulls_first = false;
                e.sort(ascending, nulls_first)
            })
            .collect::<Vec<_>>(),
    ];
    register_unbounded_file_with_ordering(
        &ctx,
        schema.clone(),
        &left_file_path,
        "left",
        file_sort_order.clone(),
    )
    .await?;
    let right_file_path = tmp_dir.path().join("right.csv");
    File::create(right_file_path.clone()).unwrap();
    register_unbounded_file_with_ordering(
        &ctx,
        schema,
        &right_file_path,
        "right",
        file_sort_order,
    )
    .await?;
    let sql = "SELECT * FROM left as t1 FULL JOIN right as t2 ON t1.a2 = t2.a2 AND t1.a3 > t2.a3 + 3 AND t1.a3 < t2.a3 + 10";
    let dataframe = ctx.sql(sql).await?;
    let physical_plan = dataframe.create_physical_plan().await?;
    let formatted = displayable(physical_plan.as_ref()).indent(true).to_string();
    let actual = formatted.trim();

    assert_snapshot!(
        actual,
        @r"
    SymmetricHashJoinExec: mode=Partitioned, join_type=Full, on=[(a2@1, a2@1)], filter=CAST(a3@0 AS Int64) > CAST(a3@1 AS Int64) + 3 AND CAST(a3@0 AS Int64) < CAST(a3@1 AS Int64) + 10
      RepartitionExec: partitioning=Hash([a2@1], 8), input_partitions=1, maintains_sort_order=true
        StreamingTableExec: partition_sizes=1, projection=[a1, a2, a3], infinite_source=true, output_ordering=[a1@0 ASC NULLS LAST]
      RepartitionExec: partitioning=Hash([a2@1], 8), input_partitions=1, maintains_sort_order=true
        StreamingTableExec: partition_sizes=1, projection=[a1, a2, a3], infinite_source=true, output_ordering=[a1@0 ASC NULLS LAST]
    "
    );
    Ok(())
}

#[tokio::test]
async fn join_change_in_planner_without_sort() -> Result<()> {
    let config = SessionConfig::new().with_target_partitions(8);
    let ctx = SessionContext::new_with_config(config);
    let tmp_dir = TempDir::new()?;
    let left_file_path = tmp_dir.path().join("left.csv");
    File::create(left_file_path.clone())?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("a1", DataType::UInt32, false),
        Field::new("a2", DataType::UInt32, false),
    ]));
    let left_source = FileStreamProvider::new_file(schema.clone(), left_file_path);
    let left = StreamConfig::new(Arc::new(left_source));
    ctx.register_table("left", Arc::new(StreamTable::new(Arc::new(left))))
        .await?;

    let right_file_path = tmp_dir.path().join("right.csv");
    File::create(right_file_path.clone())?;
    let right_source = FileStreamProvider::new_file(schema, right_file_path);
    let right = StreamConfig::new(Arc::new(right_source));
    ctx.register_table("right", Arc::new(StreamTable::new(Arc::new(right))))
        .await?;
    let sql = "SELECT t1.a1, t1.a2, t2.a1, t2.a2 FROM left as t1 FULL JOIN right as t2 ON t1.a2 = t2.a2 AND t1.a1 > t2.a1 + 3 AND t1.a1 < t2.a1 + 10";
    let dataframe = ctx.sql(sql).await?;
    let physical_plan = dataframe.create_physical_plan().await?;
    let formatted = displayable(physical_plan.as_ref()).indent(true).to_string();
    let actual = formatted.trim();

    assert_snapshot!(
        actual,
        @r"
    SymmetricHashJoinExec: mode=Partitioned, join_type=Full, on=[(a2@1, a2@1)], filter=CAST(a1@0 AS Int64) > CAST(a1@1 AS Int64) + 3 AND CAST(a1@0 AS Int64) < CAST(a1@1 AS Int64) + 10
      RepartitionExec: partitioning=Hash([a2@1], 8), input_partitions=1
        StreamingTableExec: partition_sizes=1, projection=[a1, a2], infinite_source=true
      RepartitionExec: partitioning=Hash([a2@1], 8), input_partitions=1
        StreamingTableExec: partition_sizes=1, projection=[a1, a2], infinite_source=true
    "
    );
    Ok(())
}

#[tokio::test]
async fn join_change_in_planner_without_sort_not_allowed() -> Result<()> {
    let config = SessionConfig::new()
        .with_target_partitions(8)
        .with_allow_symmetric_joins_without_pruning(false);
    let ctx = SessionContext::new_with_config(config);
    let tmp_dir = TempDir::new()?;
    let left_file_path = tmp_dir.path().join("left.csv");
    File::create(left_file_path.clone())?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("a1", DataType::UInt32, false),
        Field::new("a2", DataType::UInt32, false),
    ]));
    let left_source = FileStreamProvider::new_file(schema.clone(), left_file_path);
    let left = StreamConfig::new(Arc::new(left_source));
    ctx.register_table("left", Arc::new(StreamTable::new(Arc::new(left))))
        .await?;
    let right_file_path = tmp_dir.path().join("right.csv");
    File::create(right_file_path.clone())?;
    let right_source = FileStreamProvider::new_file(schema.clone(), right_file_path);
    let right = StreamConfig::new(Arc::new(right_source));
    ctx.register_table("right", Arc::new(StreamTable::new(Arc::new(right))))
        .await?;
    let df = ctx.sql("SELECT t1.a1, t1.a2, t2.a1, t2.a2 FROM left as t1 FULL JOIN right as t2 ON t1.a2 = t2.a2 AND t1.a1 > t2.a1 + 3 AND t1.a1 < t2.a1 + 10").await?;
    match df.create_physical_plan().await {
        Ok(_) => panic!("Expecting error."),
        Err(e) => {
            assert_eq!(
                e.strip_backtrace(),
                "SanityCheckPlan\ncaused by\nError during planning: Join operation cannot operate on a non-prunable stream without enabling the 'allow_symmetric_joins_without_pruning' configuration flag"
            )
        }
    }
    Ok(())
}

#[tokio::test]
async fn join_using_uppercase_column() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "UPPER",
        DataType::UInt32,
        false,
    )]));
    let tmp_dir = TempDir::new()?;
    let file_path = tmp_dir.path().join("uppercase-column.csv");
    let mut file = File::create(file_path.clone())?;
    file.write_all(b"0")?;
    drop(file);

    let ctx = SessionContext::new();
    ctx.register_csv(
        "test",
        file_path.to_str().unwrap(),
        CsvReadOptions::new().schema(&schema).has_header(false),
    )
    .await?;

    let dataframe = ctx
        .sql(
            r#"
        SELECT test."UPPER" FROM "test"
        INNER JOIN (
            SELECT test."UPPER" FROM "test"
        ) AS selection USING ("UPPER")
        ;
        "#,
        )
        .await?;

    assert_batches_eq!(
        [
            "+-------+",
            "| UPPER |",
            "+-------+",
            "| 0     |",
            "+-------+",
        ],
        &dataframe.collect().await?
    );

    Ok(())
}

// Issue #17359: https://github.com/apache/datafusion/issues/17359
#[tokio::test]
async fn unparse_cross_join() -> Result<()> {
    let ctx = SessionContext::new();

    let j1_schema = Arc::new(Schema::new(vec![
        Field::new("j1_id", DataType::Int32, true),
        Field::new("j1_string", DataType::Utf8, true),
    ]));
    let j2_schema = Arc::new(Schema::new(vec![
        Field::new("j2_id", DataType::Int32, true),
        Field::new("j2_string", DataType::Utf8, true),
    ]));

    ctx.register_table("j1", Arc::new(MemTable::try_new(j1_schema, vec![vec![]])?))
        .await?;
    ctx.register_table("j2", Arc::new(MemTable::try_new(j2_schema, vec![vec![]])?))
        .await?;

    let df = ctx
        .sql(
            r#"
            select j1.j1_id, j2.j2_string
            from j1, j2
            where j2.j2_id = 0
            "#,
        )
        .await?;

    let unopt_sql = plan_to_sql(df.logical_plan())?;
    assert_snapshot!(unopt_sql, @"SELECT j1.j1_id, j2.j2_string FROM j1 CROSS JOIN j2 WHERE (j2.j2_id = 0)");

    let optimized_plan = df.into_optimized_plan()?;

    let opt_sql = plan_to_sql(&optimized_plan)?;
    assert_snapshot!(opt_sql, @"SELECT j1.j1_id, j2.j2_string FROM j1 CROSS JOIN j2 WHERE (j2.j2_id = 0)");

    Ok(())
}

async fn register_asof_test_tables(ctx: &SessionContext) -> Result<()> {
    let trades_schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8, true),
        Field::new("ts", DataType::Int64, true),
        Field::new("trade_id", DataType::Int32, false),
    ]));
    let trades = vec![
        RecordBatch::try_new(
            Arc::clone(&trades_schema),
            vec![
                Arc::new(StringArray::from(vec![Some("A"), Some("B"), None])),
                Arc::new(Int64Array::from(vec![Some(7), Some(2), Some(3)])),
                Arc::new(Int32Array::from(vec![3, 4, 6])),
            ],
        )?,
        RecordBatch::try_new(
            Arc::clone(&trades_schema),
            vec![
                Arc::new(StringArray::from(vec![Some("A"), Some("A"), Some("B")])),
                Arc::new(Int64Array::from(vec![Some(1), Some(4), Some(8)])),
                Arc::new(Int32Array::from(vec![1, 2, 5])),
            ],
        )?,
    ];
    ctx.register_table(
        "trades",
        Arc::new(MemTable::try_new(
            trades_schema,
            trades.into_iter().map(|batch| vec![batch]).collect(),
        )?),
    )
    .await?;

    let prices_schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8, true),
        Field::new("ts", DataType::Int64, true),
        Field::new("price", DataType::Int32, false),
    ]));
    let prices = vec![
        RecordBatch::try_new(
            Arc::clone(&prices_schema),
            vec![
                Arc::new(StringArray::from(vec![Some("A"), Some("B"), None])),
                Arc::new(Int64Array::from(vec![Some(6), Some(1), Some(2)])),
                Arc::new(Int32Array::from(vec![60, 101, 999])),
            ],
        )?,
        RecordBatch::try_new(
            Arc::clone(&prices_schema),
            vec![
                Arc::new(StringArray::from(vec![Some("A"), Some("A"), Some("B")])),
                Arc::new(Int64Array::from(vec![Some(2), Some(4), Some(6)])),
                Arc::new(Int32Array::from(vec![20, 40, 106])),
            ],
        )?,
    ];
    ctx.register_table(
        "prices",
        Arc::new(MemTable::try_new(
            prices_schema,
            prices.into_iter().map(|batch| vec![batch]).collect(),
        )?),
    )
    .await?;
    Ok(())
}

fn find_asof_exec(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if plan.downcast_ref::<AsOfJoinExec>().is_some() {
        return Some(Arc::clone(plan));
    }
    plan.children().into_iter().find_map(find_asof_exec)
}

#[tokio::test]
async fn asof_join_all_match_directions_across_batches() -> Result<()> {
    let config = SessionConfig::new()
        .with_batch_size(2)
        .with_target_partitions(2);
    let ctx = SessionContext::new_with_config(config);
    register_asof_test_tables(&ctx).await?;

    for (op, expected) in [
        (
            ">=",
            [
                "+----------+-------+",
                "| trade_id | price |",
                "+----------+-------+",
                "| 1        |       |",
                "| 2        | 40    |",
                "| 3        | 60    |",
                "| 4        | 101   |",
                "| 5        | 106   |",
                "| 6        |       |",
                "+----------+-------+",
            ],
        ),
        (
            ">",
            [
                "+----------+-------+",
                "| trade_id | price |",
                "+----------+-------+",
                "| 1        |       |",
                "| 2        | 20    |",
                "| 3        | 60    |",
                "| 4        | 101   |",
                "| 5        | 106   |",
                "| 6        |       |",
                "+----------+-------+",
            ],
        ),
        (
            "<=",
            [
                "+----------+-------+",
                "| trade_id | price |",
                "+----------+-------+",
                "| 1        | 20    |",
                "| 2        | 40    |",
                "| 3        |       |",
                "| 4        | 106   |",
                "| 5        |       |",
                "| 6        |       |",
                "+----------+-------+",
            ],
        ),
        (
            "<",
            [
                "+----------+-------+",
                "| trade_id | price |",
                "+----------+-------+",
                "| 1        | 20    |",
                "| 2        | 60    |",
                "| 3        |       |",
                "| 4        | 106   |",
                "| 5        |       |",
                "| 6        |       |",
                "+----------+-------+",
            ],
        ),
    ] {
        let batches = ctx
            .sql(&format!(
                "SELECT t.trade_id, p.price FROM trades t \
                 ASOF JOIN prices p MATCH_CONDITION (t.ts {op} p.ts) \
                 ON t.symbol = p.symbol ORDER BY t.trade_id"
            ))
            .await?
            .collect()
            .await?;
        assert_batches_eq!(expected, &batches);
    }
    Ok(())
}

#[tokio::test]
async fn asof_join_broadcasts_multi_partition_right_input() -> Result<()> {
    let config = SessionConfig::new().with_target_partitions(4);
    let ctx = SessionContext::new_with_config(config);
    register_asof_test_tables(&ctx).await?;
    let df = ctx
        .sql(
            "SELECT t.trade_id, t.ts, p.price FROM trades t ASOF JOIN \
             (SELECT ts, price FROM prices WHERE symbol = 'A') p \
             MATCH_CONDITION (t.ts >= p.ts)",
        )
        .await?;
    let sql = plan_to_sql(df.logical_plan())?.to_string();
    assert_contains!(sql.as_str(), "ASOF JOIN");
    assert!(!sql.contains(" ON "), "unexpected equality clause: {sql}");
    ctx.sql(&sql).await?;
    let plan = df.create_physical_plan().await?;
    let asof = find_asof_exec(&plan).expect("physical ASOF join must be present");
    let output_partitions = asof.output_partitioning().partition_count();
    assert_eq!(
        output_partitions,
        asof.children()[0].output_partitioning().partition_count()
    );
    assert!(
        output_partitions > 1,
        "ASOF join did not preserve left-side parallelism"
    );
    assert_eq!(
        asof.children()[1].output_partitioning().partition_count(),
        1
    );
    let right_plan = displayable(asof.children()[1].as_ref())
        .indent(true)
        .to_string();
    assert_contains!(right_plan.as_str(), "SortPreservingMergeExec");
    assert_contains!(right_plan.as_str(), "DataSourceExec: partitions=2");
    // Keep the left sort key in the embedded projection so the join can expose it.
    assert!(asof.output_ordering().is_some());
    assert!(matches!(
        &asof.input_distribution_requirements().into_per_child()[..],
        [
            Distribution::UnspecifiedDistribution,
            Distribution::SinglePartition
        ]
    ));
    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_batches_sorted_eq!(
        [
            "+----------+----+-------+",
            "| trade_id | ts | price |",
            "+----------+----+-------+",
            "| 1        | 1  |       |",
            "| 2        | 4  | 40    |",
            "| 3        | 7  | 60    |",
            "| 4        | 2  | 20    |",
            "| 5        | 8  | 60    |",
            "| 6        | 3  | 20    |",
            "+----------+----+-------+",
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn asof_join_projection_drops_output_ordering() -> Result<()> {
    let ctx = SessionContext::new();
    register_asof_test_tables(&ctx).await?;
    let plan = ctx
        .sql(
            "SELECT t.trade_id, p.price FROM trades t ASOF JOIN \
             (SELECT ts, price FROM prices WHERE symbol = 'A') p \
             MATCH_CONDITION (t.ts >= p.ts)",
        )
        .await?
        .create_physical_plan()
        .await?;
    let asof = find_asof_exec(&plan).expect("physical ASOF join must be present");

    assert_eq!(
        asof.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec!["trade_id", "price"]
    );
    assert!(asof.output_ordering().is_none());
    Ok(())
}

#[tokio::test]
async fn asof_join_rejects_unbounded_inputs_during_physical_planning() -> Result<()> {
    let ctx = SessionContext::new();
    let tmp_dir = TempDir::new()?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::UInt32, false),
        Field::new("ts", DataType::UInt32, false),
    ]));
    let ordering = vec![vec![
        col("symbol").sort(true, true),
        col("ts").sort(true, true),
    ]];
    for table in ["left_stream", "right_stream"] {
        let path = tmp_dir.path().join(format!("{table}.csv"));
        File::create(&path)?;
        register_unbounded_file_with_ordering(
            &ctx,
            Arc::clone(&schema),
            &path,
            table,
            ordering.clone(),
        )
        .await?;
    }
    let error = ctx
        .sql(
            "SELECT * FROM left_stream l ASOF JOIN right_stream r \
             MATCH_CONDITION (l.ts >= r.ts) ON l.symbol = r.symbol",
        )
        .await?
        .create_physical_plan()
        .await
        .expect_err("ASOF physical planning must reject unbounded inputs");
    assert_contains!(error.to_string(), "AsOfJoinExec requires bounded inputs");
    Ok(())
}

#[tokio::test]
async fn asof_join_using_unparser_round_trips() -> Result<()> {
    let ctx = SessionContext::new();
    register_asof_test_tables(&ctx).await?;
    let df = ctx
        .sql(
            "SELECT * FROM trades t ASOF JOIN prices p \
             MATCH_CONDITION (t.ts >= p.ts) USING (symbol)",
        )
        .await?;
    let sql = plan_to_sql(df.logical_plan())?.to_string();
    assert!(sql.contains("ASOF JOIN"));
    assert!(sql.contains("MATCH_CONDITION"));
    assert!(sql.contains("USING(symbol)"), "unexpected SQL: {sql}");
    ctx.sql(&sql).await?;
    Ok(())
}

#[tokio::test]
async fn asof_join_unparser_preserves_right_preselection() -> Result<()> {
    let ctx = SessionContext::new();
    register_asof_test_tables(&ctx).await?;
    for query in [
        "SELECT t.trade_id, p.price FROM trades t \
         ASOF JOIN (SELECT * FROM prices WHERE price < 100) p \
         MATCH_CONDITION (t.ts >= p.ts) ON t.symbol = p.symbol \
         ORDER BY t.trade_id",
        "SELECT * FROM trades t \
         ASOF JOIN (SELECT * FROM prices WHERE price < 100) p \
         MATCH_CONDITION (t.ts >= p.ts) USING (symbol) \
         ORDER BY t.trade_id",
        "SELECT t.trade_id, p.price FROM trades t \
         JOIN prices q ON t.symbol = q.symbol AND t.ts = q.ts \
         ASOF JOIN prices p MATCH_CONDITION (t.ts >= p.ts) \
         ON q.symbol = p.symbol ORDER BY t.trade_id",
        "SELECT t.trade_id, q.trade_id FROM trades t \
         ASOF JOIN (prices p JOIN trades q \
         ON p.symbol = q.symbol AND p.ts = q.ts) \
         MATCH_CONDITION (t.ts >= q.ts) ON t.symbol = p.symbol \
         ORDER BY t.trade_id",
    ] {
        let expected = ctx.sql(query).await?.collect().await?;
        let plan = ctx.sql(query).await?.into_optimized_plan()?;
        let sql = plan_to_sql(&plan)?.to_string();
        let actual = ctx.sql(&sql).await?.collect().await?;
        assert_eq!(
            datafusion_common::test_util::batches_to_string(&expected),
            datafusion_common::test_util::batches_to_string(&actual),
            "unparsed SQL changed ASOF candidate preselection: {sql}"
        );
    }
    Ok(())
}

/// Registers `o(a, b)` and `i(x, y)` with the fields that
/// `RecordBatch::try_from_iter` infers, which count only the null bits.
async fn hidden_null_context(b: ArrayRef, y: ArrayRef) -> Result<SessionContext> {
    let outer = RecordBatch::try_from_iter(vec![
        (
            "a",
            Arc::new(Int32Array::from(vec![Some(1), None])) as ArrayRef,
        ),
        ("b", b),
    ])?;
    let inner = RecordBatch::try_from_iter(vec![
        ("x", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
        ("y", y),
    ])?;
    assert!(!outer.schema().field_with_name("b")?.is_nullable());
    assert!(!inner.schema().field_with_name("y")?.is_nullable());
    let ctx = SessionContext::new();
    ctx.register_batch("o", outer).await?;
    ctx.register_batch("i", inner).await?;
    Ok(ctx)
}

/// A dictionary with keys `keys` into `values`.
fn dictionary(keys: Vec<i32>, values: ArrayRef) -> Result<ArrayRef> {
    Ok(Arc::new(DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(keys),
        values,
    )?))
}

const HIDDEN_NULL_PROJECTED: &str = "SELECT a, (a, b) NOT IN (SELECT x, y FROM i) AS r \
     FROM o ORDER BY a NULLS LAST";
const HIDDEN_NULL_FILTERED: &str =
    "SELECT a FROM o WHERE (a, b) NOT IN (SELECT x, y FROM i)";

/// A dictionary key can point to a NULL value without a null bit, so the
/// field inferred for `b` is non-nullable although `b` holds a NULL. The
/// multi-column `NOT IN` must still see that NULL: `(1, NULL) NOT IN ((1, 2))`
/// is NULL, so a `WHERE` drops the row.
#[tokio::test]
async fn multi_column_not_in_sees_null_dictionary_values() -> Result<()> {
    let ctx = hidden_null_context(
        dictionary(vec![0, 1], Arc::new(Int32Array::from(vec![None, Some(3)])))?,
        dictionary(vec![0], Arc::new(Int32Array::from(vec![2])))?,
    )
    .await?;
    let projected = ctx.sql(HIDDEN_NULL_PROJECTED).await?.collect().await?;
    assert_batches_eq!(
        [
            "+---+------+",
            "| a | r    |",
            "+---+------+",
            "| 1 |      |",
            "|   | true |",
            "+---+------+",
        ],
        &projected
    );
    let filtered = ctx.sql(HIDDEN_NULL_FILTERED).await?.collect().await?;
    assert_batches_eq!(["+---+", "| a |", "+---+", "|   |", "+---+"], &filtered);
    Ok(())
}

/// Every slot of a `Null` array is NULL without a null bit, so the inferred
/// fields of `b` and `y` are non-nullable. Each row compares a NULL `b`, so
/// `NOT IN` is NULL for both and a `WHERE` drops both.
#[tokio::test]
async fn multi_column_not_in_sees_null_type_values() -> Result<()> {
    let ctx =
        hidden_null_context(Arc::new(NullArray::new(2)), Arc::new(NullArray::new(1)))
            .await?;
    let projected = ctx.sql(HIDDEN_NULL_PROJECTED).await?.collect().await?;
    assert_batches_eq!(
        [
            "+---+---+",
            "| a | r |",
            "+---+---+",
            "| 1 |   |",
            "|   |   |",
            "+---+---+",
        ],
        &projected
    );
    let filtered = ctx.sql(HIDDEN_NULL_FILTERED).await?.collect().await?;
    assert_batches_eq!(["++", "++"], &filtered);
    Ok(())
}

/// The `NOT IN` value key count of every decorrelated mark join in `sql`'s
/// optimized plan, with whether the join is null-aware.
async fn mark_join_value_keys(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Vec<(bool, usize)>> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::logical_expr::{JoinType, LogicalPlan};

    let plan = ctx.sql(sql).await?.into_optimized_plan()?;
    let mut joins = vec![];
    plan.apply(|plan| {
        if let LogicalPlan::Join(join) = plan
            && join.join_type == JoinType::LeftMark
        {
            joins.push((join.null_aware, join.null_aware_value_keys));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(joins)
}

/// Decorrelation sets the value key count only on a null-aware join, which is
/// the only one that reads it. Any other join keeps it unset (`0`), the same as a
/// join built through `Join::try_new` or `LogicalPlanBuilder`, so equal plans
/// compare equal however they were built.
#[tokio::test]
async fn decorrelated_mark_join_sets_value_keys_only_when_null_aware() -> Result<()> {
    let ctx = SessionContext::new();
    for (name, nullable) in [("t", false), ("n", true)] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, nullable),
            Field::new("b", DataType::Int32, nullable),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![3, 4])),
            ],
        )?;
        ctx.register_table(
            name,
            Arc::new(MemTable::try_new(schema, vec![vec![batch]])?),
        )
        .await?;
    }

    // Non-nullable keys: neither the scalar nor the multi-column `IN` is
    // null-aware.
    for sql in [
        "SELECT a IN (SELECT a FROM t AS s) FROM t",
        "SELECT (a, b) IN (SELECT a, b FROM t AS s) FROM t",
    ] {
        assert_eq!(
            mark_join_value_keys(&ctx, sql).await?,
            [(false, 0)],
            "{sql}"
        );
    }
    // Nullable keys: both are null-aware and state their count.
    assert_eq!(
        mark_join_value_keys(&ctx, "SELECT a IN (SELECT a FROM n AS s) FROM n").await?,
        [(true, 1)]
    );
    assert_eq!(
        mark_join_value_keys(&ctx, "SELECT (a, b) IN (SELECT a, b FROM n AS s) FROM n")
            .await?,
        [(true, 2)]
    );
    Ok(())
}
