// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

// Keep physical tests focused on basic executor results, batch-boundary
// state, shared build memory, and constructor/statistics contracts.

use std::fmt::Formatter;
use std::sync::Arc;
use std::task::Context;

use arrow::array::{Array, ArrayRef, RecordBatch};
use arrow::datatypes::{Schema, SchemaRef};
use datafusion_common::stats::Precision;
use datafusion_common::utils::memory::{
    RecordBatchMemoryCounter, get_record_batch_memory_size,
};
use datafusion_common::{
    ColumnStatistics, Result, ScalarValue, Statistics, assert_contains, exec_err,
};
use datafusion_execution::TaskContext;
use datafusion_expr::Operator;
use datafusion_physical_expr::expressions::Column as PhysicalColumn;
use datafusion_physical_expr_common::physical_expr::PhysicalExprRef;
use futures::{StreamExt, stream};

use crate::joins::utils::JoinOn;
use crate::projection::ProjectionExec;
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::stream::RecordBatchStreamAdapter;
use crate::streaming::{PartitionStream, StreamingTableExec};
use crate::test::TestMemoryExec;
use crate::test::exec::MockExec;
use crate::{ExecutionPlan, SendableRecordBatchStream, collect};

use super::{AsOfJoinExec, AsOfMatchExpr};
use arrow::array::{Float64Array, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field};
use datafusion_common::test_util::batches_to_sort_string;
use datafusion_execution::config::SessionConfig;
use datafusion_execution::runtime_env::RuntimeEnvBuilder;
use datafusion_expr::ColumnarValue;
use datafusion_physical_expr::expressions::{BinaryExpr, CastExpr};
use datafusion_physical_expr::projection::ProjectionExpr;
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use insta::assert_snapshot;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct VolatileExpr;

impl std::fmt::Display for VolatileExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "volatile")
    }
}

impl PhysicalExpr for VolatileExpr {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, _batch: &RecordBatch) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(1))))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(self)
    }

    fn is_volatile_node(&self) -> bool {
        true
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "volatile()")
    }
}

fn make_batch(
    schema: &SchemaRef,
    keys: Vec<Option<&str>>,
    times: Vec<Option<i64>>,
    values: Vec<i32>,
) -> Result<RecordBatch> {
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(StringArray::from(keys)),
            Arc::new(Int64Array::from(times)),
            Arc::new(Int32Array::from(values)),
        ],
    )
    .map_err(Into::into)
}

fn test_exec() -> Result<Arc<AsOfJoinExec>> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("ts", DataType::Int64, true),
        Field::new("id", DataType::Int32, false),
    ]));
    let left_batches = vec![
        RecordBatch::new_empty(Arc::clone(&left_schema)),
        make_batch(&left_schema, vec![None], vec![Some(3)], vec![0])?,
        make_batch(
            &left_schema,
            vec![Some("A"), Some("A")],
            vec![None, Some(1)],
            vec![1, 2],
        )?,
        make_batch(
            &left_schema,
            vec![Some("A"), Some("A")],
            vec![Some(4), Some(7)],
            vec![3, 4],
        )?,
        make_batch(
            &left_schema,
            vec![Some("B"), Some("C")],
            vec![Some(2), Some(3)],
            vec![5, 6],
        )?,
    ];
    let left =
        TestMemoryExec::try_new_exec(&[left_batches], Arc::clone(&left_schema), None)?;

    let right_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("ts", DataType::Int64, true),
        Field::new("price", DataType::Int32, false),
    ]));
    let right_batches = vec![
        RecordBatch::new_empty(Arc::clone(&right_schema)),
        make_batch(
            &right_schema,
            vec![None, Some("A")],
            vec![Some(2), None],
            vec![999, 777],
        )?,
        make_batch(&right_schema, vec![Some("A")], vec![Some(2)], vec![20])?,
        make_batch(&right_schema, vec![Some("A")], vec![Some(4)], vec![40])?,
        RecordBatch::new_empty(Arc::clone(&right_schema)),
        make_batch(
            &right_schema,
            vec![Some("A"), Some("B")],
            vec![Some(6), Some(1)],
            vec![60, 101],
        )?,
    ];
    let right =
        TestMemoryExec::try_new_exec(&[right_batches], Arc::clone(&right_schema), None)?;

    let on: JoinOn = vec![(
        Arc::new(PhysicalColumn::new("key", 0)),
        Arc::new(PhysicalColumn::new("key", 0)),
    )];
    Ok(Arc::new(AsOfJoinExec::try_new(
        left,
        right,
        on,
        AsOfMatchExpr::new(
            Arc::new(PhysicalColumn::new("ts", 1)),
            Operator::GtEq,
            Arc::new(PhysicalColumn::new("ts", 1)),
        ),
        Some(vec![0, 1, 2, 5]),
    )?))
}

#[tokio::test]
async fn simple_query() -> Result<()> {
    let exec = test_exec()?;
    let context = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(2)),
    );
    let batches = collect(Arc::clone(&exec) as _, context).await?;
    assert_eq!(
        batches
            .iter()
            .map(RecordBatch::num_rows)
            .collect::<Vec<_>>(),
        vec![2, 2, 2, 1]
    );
    assert_snapshot!(batches_to_sort_string(&batches), @r"
    +-----+----+----+-------+
    | key | ts | id | price |
    +-----+----+----+-------+
    |     | 3  | 0  |       |
    | A   |    | 1  |       |
    | A   | 1  | 2  |       |
    | A   | 4  | 3  | 40    |
    | A   | 7  | 4  | 60    |
    | B   | 2  | 5  | 101   |
    | C   | 3  | 6  |       |
    +-----+----+----+-------+
    ");

    let metrics = exec.metrics().expect("ASOF metrics must be present");
    assert_eq!(metrics.output_rows(), Some(7));
    assert!(metrics.elapsed_compute().is_some());
    Ok(())
}

#[tokio::test]
async fn embeds_output_projection() -> Result<()> {
    let exec = Arc::new(test_exec()?.with_projection(None)?);
    let input = Arc::clone(&exec) as Arc<dyn ExecutionPlan>;
    let projection = ProjectionExec::try_new(
        [
            ProjectionExpr {
                expr: Arc::new(PhysicalColumn::new("id", 2)),
                alias: "id".to_string(),
            },
            ProjectionExpr {
                expr: Arc::new(PhysicalColumn::new("price", 5)),
                alias: "price".to_string(),
            },
        ],
        input,
    )?;

    let embedded = exec
        .try_swapping_with_projection(&projection)?
        .expect("projection should be embedded");
    let embedded_exec = embedded
        .downcast_ref::<AsOfJoinExec>()
        .expect("identity projection should be removed");
    assert_eq!(embedded_exec.projection.as_deref(), Some(&[2, 5][..]));
    assert_eq!(
        embedded_exec
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec!["id", "price"]
    );

    let batches = collect(embedded, Arc::new(TaskContext::default())).await?;
    assert_snapshot!(batches_to_sort_string(&batches), @r"
    +----+-------+
    | id | price |
    +----+-------+
    | 0  |       |
    | 1  |       |
    | 2  |       |
    | 3  | 40    |
    | 4  | 60    |
    | 5  | 101   |
    | 6  |       |
    +----+-------+
    ");
    Ok(())
}

#[tokio::test]
async fn empty_projection_preserves_row_count() -> Result<()> {
    let exec = Arc::new(test_exec()?.with_projection(None)?);
    let input = Arc::clone(&exec) as Arc<dyn ExecutionPlan>;
    let projection = ProjectionExec::try_new(Vec::<ProjectionExpr>::new(), input)?;

    let embedded = exec
        .try_swapping_with_projection(&projection)?
        .expect("empty projection should be embedded");
    let embedded_exec = embedded
        .downcast_ref::<AsOfJoinExec>()
        .expect("empty projection should remove ProjectionExec");
    assert_eq!(embedded_exec.projection.as_deref(), Some(&[][..]));
    assert!(embedded_exec.schema().fields().is_empty());

    let batches = collect(embedded, Arc::new(TaskContext::default())).await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 7);
    assert!(batches.iter().all(|batch| batch.num_columns() == 0));
    Ok(())
}

#[test]
fn declines_projection_when_already_embedded() -> Result<()> {
    let exec = test_exec()?;
    let input = Arc::clone(&exec) as Arc<dyn ExecutionPlan>;
    let projection = ProjectionExec::try_new(
        [ProjectionExpr {
            expr: Arc::new(PhysicalColumn::new("id", 2)),
            alias: "id".to_string(),
        }],
        input,
    )?;

    assert!(exec.try_swapping_with_projection(&projection)?.is_none());
    Ok(())
}

fn exec_without_equality_keys(
    left_times: Vec<i64>,
    right_times: Vec<i64>,
    op: Operator,
) -> Result<Arc<AsOfJoinExec>> {
    let left_batch = RecordBatch::try_from_iter(vec![
        (
            "ts",
            Arc::new(Int64Array::from(left_times.clone())) as ArrayRef,
        ),
        (
            "id",
            Arc::new(Int32Array::from(
                left_times
                    .into_iter()
                    .map(|value| value as i32)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
    ])?;
    let left_schema = left_batch.schema();
    let left = TestMemoryExec::try_new_exec(
        &[vec![left_batch]],
        Arc::clone(&left_schema),
        None,
    )?;

    let right_batch = RecordBatch::try_from_iter(vec![
        (
            "ts",
            Arc::new(Int64Array::from(right_times.clone())) as ArrayRef,
        ),
        (
            "price",
            Arc::new(Int32Array::from(
                right_times
                    .into_iter()
                    .map(|value| value as i32 * 10)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
    ])?;
    let right_schema = right_batch.schema();
    let right = TestMemoryExec::try_new_exec(
        &[vec![right_batch]],
        Arc::clone(&right_schema),
        None,
    )?;

    Ok(Arc::new(AsOfJoinExec::try_new(
        left,
        right,
        vec![],
        AsOfMatchExpr::new(
            Arc::new(PhysicalColumn::new("ts", 0)),
            op,
            Arc::new(PhysicalColumn::new("ts", 0)),
        ),
        Some(vec![1, 3]),
    )?))
}

#[tokio::test]
async fn comparison_directions_without_equality_keys() -> Result<()> {
    let predecessor =
        exec_without_equality_keys(vec![1, 4, 7], vec![2, 4, 6], Operator::GtEq)?;
    let predecessor = collect(predecessor, Arc::new(TaskContext::default())).await?;
    assert_snapshot!(batches_to_sort_string(&predecessor), @r"
    +----+-------+
    | id | price |
    +----+-------+
    | 1  |       |
    | 4  | 40    |
    | 7  | 60    |
    +----+-------+
    ");

    let successor =
        exec_without_equality_keys(vec![7, 4, 1], vec![6, 4, 2], Operator::Lt)?;
    let successor = collect(successor, Arc::new(TaskContext::default())).await?;
    assert_snapshot!(batches_to_sort_string(&successor), @r"
    +----+-------+
    | id | price |
    +----+-------+
    | 1  | 20    |
    | 4  | 60    |
    | 7  |       |
    +----+-------+
    ");
    Ok(())
}

#[tokio::test]
async fn floating_match_treats_signed_zero_as_equal() -> Result<()> {
    let left_batch = RecordBatch::try_from_iter(vec![
        ("ts", Arc::new(Float64Array::from(vec![0.0])) as ArrayRef),
        ("id", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
    ])?;
    let left_schema = left_batch.schema();
    let left = TestMemoryExec::try_new_exec(
        &[vec![left_batch]],
        Arc::clone(&left_schema),
        None,
    )?;

    let right_batch = RecordBatch::try_from_iter(vec![
        ("ts", Arc::new(Float64Array::from(vec![-0.0])) as ArrayRef),
        ("price", Arc::new(Int32Array::from(vec![42])) as ArrayRef),
    ])?;
    let right_schema = right_batch.schema();
    let right = TestMemoryExec::try_new_exec(
        &[vec![right_batch]],
        Arc::clone(&right_schema),
        None,
    )?;

    let exec = Arc::new(AsOfJoinExec::try_new(
        left,
        right,
        vec![],
        AsOfMatchExpr::new(
            Arc::new(PhysicalColumn::new("ts", 0)),
            Operator::Gt,
            Arc::new(PhysicalColumn::new("ts", 0)),
        ),
        Some(vec![1, 3]),
    )?);
    let batches = collect(exec, Arc::new(TaskContext::default())).await?;
    let price = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("price must be Int32");
    assert!(price.is_null(0));
    Ok(())
}

#[tokio::test]
async fn complex_equality_and_match_expressions() -> Result<()> {
    let left_batch = RecordBatch::try_from_iter(vec![
        ("g1", Arc::new(Int64Array::from(vec![0, 1])) as ArrayRef),
        ("g2", Arc::new(Int64Array::from(vec![1, 1])) as ArrayRef),
        ("ts", Arc::new(Int64Array::from(vec![4, 4])) as ArrayRef),
        ("offset", Arc::new(Int64Array::from(vec![1, 0])) as ArrayRef),
        ("id", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
    ])?;
    let left_schema = left_batch.schema();
    let left = TestMemoryExec::try_new_exec(
        &[vec![left_batch]],
        Arc::clone(&left_schema),
        None,
    )?;

    let right_batch = RecordBatch::try_from_iter(vec![
        ("g1", Arc::new(Int64Array::from(vec![0, 0, 1])) as ArrayRef),
        ("g2", Arc::new(Int64Array::from(vec![1, 1, 1])) as ArrayRef),
        ("ts", Arc::new(Int64Array::from(vec![2, 5, 3])) as ArrayRef),
        (
            "price",
            Arc::new(Int64Array::from(vec![12, 15, 23])) as ArrayRef,
        ),
    ])?;
    let right_schema = right_batch.schema();
    let right = TestMemoryExec::try_new_exec(
        &[vec![right_batch]],
        Arc::clone(&right_schema),
        None,
    )?;

    let left_group = Arc::new(BinaryExpr::new(
        Arc::new(PhysicalColumn::new("g1", 0)),
        Operator::Plus,
        Arc::new(PhysicalColumn::new("g2", 1)),
    ));
    let right_group = Arc::new(BinaryExpr::new(
        Arc::new(PhysicalColumn::new("g1", 0)),
        Operator::Plus,
        Arc::new(PhysicalColumn::new("g2", 1)),
    ));
    let left_match = Arc::new(BinaryExpr::new(
        Arc::new(PhysicalColumn::new("ts", 2)),
        Operator::Plus,
        Arc::new(PhysicalColumn::new("offset", 3)),
    ));
    let exec = Arc::new(AsOfJoinExec::try_new(
        left,
        right,
        vec![(left_group, right_group)],
        AsOfMatchExpr::new(
            left_match,
            Operator::GtEq,
            Arc::new(PhysicalColumn::new("ts", 2)),
        ),
        Some(vec![4, 8]),
    )?);

    let batches = collect(exec, Arc::new(TaskContext::default())).await?;
    assert_snapshot!(batches_to_sort_string(&batches), @r"
    +----+-------+
    | id | price |
    +----+-------+
    | 10 | 15    |
    | 20 | 23    |
    +----+-------+
    ");
    Ok(())
}

// Ensure the build-side memory usage equals the sum of all build-side input
// batches, verifying that the build-side buffer is shared. Two left
// partitions force broadcast mode, and the memory limit fits only one copy.
#[tokio::test]
async fn shared_right_buffers_are_reserved_once() -> Result<()> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("id", DataType::Int32, false),
    ]));
    let left = TestMemoryExec::try_new_exec(
        &[
            vec![make_batch(
                &left_schema,
                vec![Some("A")],
                vec![Some(4095)],
                vec![0],
            )?],
            vec![make_batch(
                &left_schema,
                vec![Some("A")],
                vec![Some(2047)],
                vec![1],
            )?],
        ],
        Arc::clone(&left_schema),
        None,
    )?;

    let right_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("price", DataType::Int32, false),
    ]));
    let row_count = 4096;
    let parent = make_batch(
        &right_schema,
        vec![Some("A"); row_count],
        (0..row_count).map(|value| Some(value as i64)).collect(),
        (0..row_count as i32).collect(),
    )?;
    let mut memory_counter = RecordBatchMemoryCounter::new();
    let retained_size = memory_counter.count_batch(&parent);
    let right_batches = (0..16)
        .map(|index| parent.slice(index * 256, 256))
        .collect();
    let right =
        TestMemoryExec::try_new_exec(&[right_batches], Arc::clone(&right_schema), None)?;

    let exec = Arc::new(AsOfJoinExec::try_new(
        left,
        right,
        vec![(
            Arc::new(PhysicalColumn::new("key", 0)),
            Arc::new(PhysicalColumn::new("key", 0)),
        )],
        AsOfMatchExpr::new(
            Arc::new(PhysicalColumn::new("ts", 1)),
            Operator::GtEq,
            Arc::new(PhysicalColumn::new("ts", 1)),
        ),
        Some(vec![0, 1, 2, 5]),
    )?);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(retained_size, 1.0)
        .build_arc()?;
    let context = Arc::new(TaskContext::default().with_runtime(runtime));

    let batches = collect(Arc::clone(&exec) as _, context).await?;
    let mut prices = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(3)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .iter()
        })
        .collect::<Vec<_>>();
    prices.sort();
    assert_eq!(prices, vec![Some(2047), Some(4095)]);

    let metrics = exec.metrics().expect("ASOF metrics must be present");
    assert_eq!(
        metrics
            .sum_by_name("build_mem_used")
            .map(|value| value.as_usize()),
        Some(retained_size)
    );
    Ok(())
}

#[test]
fn rejects_volatile_physical_expressions() -> Result<()> {
    let exec = test_exec()?;
    let volatile = Arc::new(VolatileExpr) as PhysicalExprRef;
    let match_error = AsOfJoinExec::try_new(
        Arc::clone(&exec.left),
        Arc::clone(&exec.right),
        exec.on.clone(),
        AsOfMatchExpr::new(
            Arc::clone(&volatile),
            Operator::GtEq,
            Arc::new(PhysicalColumn::new("ts", 1)),
        ),
        Some(vec![0, 1, 2, 5]),
    )
    .expect_err("volatile match expression must be rejected");
    assert!(match_error.to_string().contains("must be deterministic"));

    let equality_error = AsOfJoinExec::try_new(
        Arc::clone(&exec.left),
        Arc::clone(&exec.right),
        vec![(volatile, Arc::new(PhysicalColumn::new("key", 0)))],
        exec.match_condition.clone(),
        Some(vec![0, 1, 2, 5]),
    )
    .expect_err("volatile equality expression must be rejected");
    assert!(equality_error.to_string().contains("must be deterministic"));
    Ok(())
}

#[test]
fn rejects_floating_equality_expressions() -> Result<()> {
    let exec = test_exec()?;
    for data_type in [DataType::Float16, DataType::Float32, DataType::Float64] {
        let left = Arc::new(CastExpr::new(
            Arc::new(PhysicalColumn::new("ts", 1)),
            data_type.clone(),
            None,
        ));
        let right = Arc::new(CastExpr::new(
            Arc::new(PhysicalColumn::new("ts", 1)),
            data_type.clone(),
            None,
        ));
        let error = AsOfJoinExec::try_new(
            Arc::clone(&exec.left),
            Arc::clone(&exec.right),
            vec![(left, right)],
            exec.match_condition.clone(),
            Some(vec![0, 1, 2, 5]),
        )
        .expect_err("floating equality expressions must be rejected");
        assert!(
            error.to_string().contains(&format!(
                "equality expressions do not support floating-point type {data_type}"
            )),
            "unexpected error: {error}"
        );
    }
    Ok(())
}

#[test]
fn statistics_follow_left_preserving_contract() -> Result<()> {
    let exec = test_exec()?;
    let mut key_stats = ColumnStatistics::new_unknown();
    key_stats.null_count = Precision::Exact(1);
    key_stats.distinct_count = Precision::Exact(4);
    let mut ts_stats = ColumnStatistics::new_unknown();
    ts_stats.min_value = Precision::Exact(ScalarValue::Int64(Some(1)));
    ts_stats.max_value = Precision::Exact(ScalarValue::Int64(Some(7)));
    let mut id_stats = ColumnStatistics::new_unknown();
    id_stats.null_count = Precision::Exact(0);
    id_stats.distinct_count = Precision::Exact(7);
    let left_column_statistics = vec![key_stats, ts_stats, id_stats];
    let left_stats = Arc::new(Statistics {
        num_rows: Precision::Exact(7),
        total_byte_size: Precision::Exact(128),
        column_statistics: left_column_statistics.clone(),
    });
    let right_stats = Arc::new(Statistics::new_unknown(&exec.right.schema()));
    let stats =
        exec.statistics_from_inputs(&[left_stats, right_stats], &StatisticsArgs::new())?;
    assert_eq!(stats.num_rows, Precision::Exact(7));
    assert_eq!(stats.total_byte_size, Precision::Absent);
    assert_eq!(stats.column_statistics.len(), 4);
    assert_eq!(
        &stats.column_statistics[..3],
        left_column_statistics.as_slice()
    );
    assert_eq!(stats.column_statistics[3], ColumnStatistics::new_unknown());
    assert_eq!(
        exec.child_stats_requests(None),
        vec![ChildStats::At(None), ChildStats::Skip]
    );
    Ok(())
}

/// 16 left rows and 16 separately allocated right batches of 256 rows each.
/// Left row `i` matches row `match_row` of right batch `i`.
fn sparse_inputs(match_row: i64) -> Result<(RecordBatch, Vec<RecordBatch>)> {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("id", DataType::Int32, false),
    ]));
    let left_batch = make_batch(
        &left_schema,
        vec![Some("A"); 16],
        (0..16).map(|row| Some(row * 256 + match_row)).collect(),
        (0..16).collect(),
    )?;

    let right_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let right_batches = (0..16)
        .map(|batch| {
            let rows = batch * 256..(batch + 1) * 256;
            make_batch(
                &right_schema,
                vec![Some("A"); 256],
                rows.clone().map(|row| Some(row as i64)).collect(),
                rows.collect(),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((left_batch, right_batches))
}

/// Joins the inputs from [`sparse_inputs`] and outputs the left `id` and
/// the matched right `value`.
fn sparse_join(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
) -> Result<Arc<AsOfJoinExec>> {
    AsOfJoinExec::try_new(
        left,
        right,
        vec![(
            Arc::new(PhysicalColumn::new("key", 0)),
            Arc::new(PhysicalColumn::new("key", 0)),
        )],
        AsOfMatchExpr::new(
            Arc::new(PhysicalColumn::new("ts", 1)),
            Operator::GtEq,
            Arc::new(PhysicalColumn::new("ts", 1)),
        ),
        Some(vec![2, 5]),
    )
    .map(Arc::new)
}

/// The join from [`sparse_join`] over in-memory inputs, with the left rows
/// in `left_partitions` partitions.
fn streaming_memory_exec(
    left_partitions: usize,
) -> Result<(Arc<AsOfJoinExec>, Vec<RecordBatch>)> {
    let (left_batch, right_batches) = sparse_inputs(100)?;
    let left_schema = left_batch.schema();
    let mut left_batches = vec![vec![]; left_partitions];
    left_batches[0].push(left_batch);
    let left = TestMemoryExec::try_new_exec(&left_batches, left_schema, None)?;
    let right = TestMemoryExec::try_new_exec(
        std::slice::from_ref(&right_batches),
        right_batches[0].schema(),
        None,
    )?;
    Ok((sparse_join(left, right)?, right_batches))
}

/// An input partition that returns `Pending` once before each batch.
#[derive(Debug)]
struct PendingPartition(Vec<RecordBatch>);

impl PartitionStream for PendingPartition {
    fn schema(&self) -> &SchemaRef {
        self.0[0].schema_ref()
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let batches = stream::iter(self.0.clone()).then(|batch| async move {
            tokio::task::yield_now().await;
            Ok(batch)
        });
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(self.schema()),
            batches,
        ))
    }
}

fn pending_exec(batches: Vec<RecordBatch>) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = batches[0].schema();
    let partition: Arc<dyn PartitionStream> = Arc::new(PendingPartition(batches));
    Ok(Arc::new(StreamingTableExec::try_new(
        schema,
        vec![partition],
        None,
        vec![],
        false,
        None,
    )?))
}

// With one left partition the right input is streamed, so the join fits
// under a limit that broadcasting exceeds. Each left row matches in a
// different right batch, so without flushing pending rows the join would
// hold all 16 right batches. Flushing before loading the next right batch
// bounds it to at most two: the cursor's batch and the candidate's batch.
#[tokio::test]
async fn streaming_reserves_only_retained_batches() -> Result<()> {
    let (exec, right_batches) = streaming_memory_exec(1)?;
    let right_batch_size = get_record_batch_memory_size(&right_batches[0]);
    let limit = right_batch_size * right_batches.len() / 2;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(limit, 1.0)
        .build_arc()?;
    let context = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(256))
            .with_runtime(Arc::clone(&runtime)),
    );

    let batches = collect(Arc::clone(&exec) as _, Arc::clone(&context)).await?;
    let values = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        (0..16).map(|row| row * 256 + 100).collect::<Vec<_>>()
    );

    let metrics = exec.metrics().expect("ASOF metrics must be present");
    let peak = metrics
        .sum_by_name("peak_mem_used")
        .expect("streaming reports its peak")
        .as_usize();
    assert_eq!(peak, 2 * right_batch_size);
    assert_eq!(metrics.sum_by_name("build_mem_used"), None);
    assert_eq!(runtime.memory_pool.reserved(), 0);

    let (broadcast, _) = streaming_memory_exec(2)?;
    let err = collect(broadcast as _, context).await.unwrap_err();
    assert_contains!(err.to_string(), "AsOfJoinInput");
    Ok(())
}

#[tokio::test]
async fn streaming_fails_when_retained_batches_exceed_limit() -> Result<()> {
    let (exec, right_batches) = streaming_memory_exec(1)?;
    let limit = get_record_batch_memory_size(&right_batches[0]) / 2;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(limit, 1.0)
        .build_arc()?;
    let context = Arc::new(TaskContext::default().with_runtime(runtime));

    let err = collect(exec as _, context).await.unwrap_err();
    assert_contains!(err.to_string(), "AsOfJoinStream[0]");
    Ok(())
}

// Both inputs return `Pending` before every batch. Each left row matches
// the last row of a right batch, so the join only knows it has its match
// after loading the next right batch, which first returns `Pending`. Early
// flushes at those loads also return partial batches from inside the join
// loop.
#[tokio::test]
async fn streaming_resumes_after_pending_inputs() -> Result<()> {
    let (left_batch, right_batches) = sparse_inputs(255)?;
    let exec = sparse_join(
        pending_exec(vec![left_batch])?,
        pending_exec(right_batches)?,
    )?;
    let context = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(5)),
    );

    let batches = collect(exec as _, context).await?;
    assert!(batches.len() > 1);
    let values = batches
        .iter()
        .flat_map(|batch| {
            let values = batch.column(1).as_any().downcast_ref::<Int32Array>();
            values.unwrap().values().to_vec()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        (0..16).map(|row| row * 256 + 255).collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test]
async fn streaming_returns_right_input_error() -> Result<()> {
    let (left_batch, right_batches) = sparse_inputs(100)?;
    let left = TestMemoryExec::try_new_exec(
        &[vec![left_batch.clone()]],
        left_batch.schema(),
        None,
    )?;
    let right = MockExec::new(
        vec![
            Ok(right_batches[0].clone()),
            exec_err!("right input failed"),
        ],
        right_batches[0].schema(),
    )
    .with_use_task(false);

    let exec = sparse_join(left, Arc::new(right))?;
    let err = collect(exec as _, Arc::new(TaskContext::default()))
        .await
        .unwrap_err();
    assert_contains!(err.to_string(), "right input failed");
    Ok(())
}

#[tokio::test]
async fn streaming_releases_right_batch_before_polling_next() -> Result<()> {
    #[derive(Debug)]
    struct ObservingPartition {
        batches: Vec<RecordBatch>,
        reserved_on_poll: Arc<std::sync::Mutex<Vec<usize>>>,
    }

    impl PartitionStream for ObservingPartition {
        fn schema(&self) -> &SchemaRef {
            self.batches[0].schema_ref()
        }

        fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            let pool = Arc::clone(ctx.memory_pool());
            let observed = Arc::clone(&self.reserved_on_poll);
            let batches = self.batches.clone();
            let stream = stream::iter(batches).map(move |batch| {
                observed.lock().unwrap().push(pool.reserved());
                Ok(batch)
            });
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(self.schema()),
                stream,
            ))
        }
    }

    let left_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("id", DataType::Int32, false),
    ]));
    let left_batch = make_batch(
        &left_schema,
        vec![Some("A"), Some("B")],
        vec![Some(100), Some(300)],
        vec![0, 1],
    )?;
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let right_batch_0 = make_batch(
        &right_schema,
        vec![Some("A"); 256],
        (0..256).map(|row| Some(row as i64)).collect(),
        (0..256).collect(),
    )?;
    let right_batch_1 = make_batch(
        &right_schema,
        vec![Some("B"); 256],
        (256..512).map(|row| Some(row as i64)).collect(),
        (256..512).collect(),
    )?;

    let reserved_on_poll = Arc::new(std::sync::Mutex::new(Vec::new()));
    let right_partition: Arc<dyn PartitionStream> = Arc::new(ObservingPartition {
        batches: vec![right_batch_0, right_batch_1],
        reserved_on_poll: Arc::clone(&reserved_on_poll),
    });
    let left = TestMemoryExec::try_new_exec(&[vec![left_batch]], left_schema, None)?;
    let right = Arc::new(StreamingTableExec::try_new(
        right_schema,
        vec![right_partition],
        None,
        vec![],
        false,
        None,
    )?);
    let exec = sparse_join(left, right)?;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(1024 * 1024, 1.0)
        .build_arc()?;
    let context = Arc::new(TaskContext::default().with_runtime(runtime));

    let _ = collect(exec as _, context).await?;
    // When group "B" clears the "A" candidate and polls for batch 1, batch 0
    // and its pending row must already be released from the reservation.
    assert_eq!(*reserved_on_poll.lock().unwrap(), vec![0, 0]);
    Ok(())
}

#[tokio::test]
async fn streaming_counts_combined_key_validity_bitmap() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Int32, true),
        Field::new("k2", DataType::Int32, true),
        Field::new("ts", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(
                (0..256).map(|i| (i != 0).then_some(1)).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                (0..256).map(|i| (i != 1).then_some(1)).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from_iter_values(0..256)),
        ],
    )?;
    let batch_size = get_record_batch_memory_size(&batch);

    let run_peak = |keys: Vec<(PhysicalExprRef, PhysicalExprRef)>| {
        let batch = batch.clone();
        let schema = Arc::clone(&schema);
        async move {
            let left = TestMemoryExec::try_new_exec(
                &[vec![batch.slice(2, 1)]],
                Arc::clone(&schema),
                None,
            )?;
            let right = TestMemoryExec::try_new_exec(&[vec![batch]], schema, None)?;
            let exec = Arc::new(AsOfJoinExec::try_new(
                left,
                right,
                keys,
                AsOfMatchExpr::new(
                    Arc::new(PhysicalColumn::new("ts", 2)),
                    Operator::GtEq,
                    Arc::new(PhysicalColumn::new("ts", 2)),
                ),
                Some(vec![2, 5]),
            )?);
            let _ =
                collect(Arc::clone(&exec) as _, Arc::new(TaskContext::default())).await?;
            Ok::<usize, datafusion_common::DataFusionError>(
                exec.metrics()
                    .unwrap()
                    .sum_by_name("peak_mem_used")
                    .unwrap()
                    .as_usize(),
            )
        }
    };

    let k1 = || Arc::new(PhysicalColumn::new("k1", 0)) as PhysicalExprRef;
    let k2 = || Arc::new(PhysicalColumn::new("k2", 1)) as PhysicalExprRef;

    // One nullable key shares the column's existing null buffer.
    assert_eq!(run_peak(vec![(k1(), k1())]).await?, batch_size);
    // Two nullable keys allocate a combined validity bitmap in matchable_join_keys.
    let combined_peak = run_peak(vec![(k1(), k1()), (k2(), k2())]).await?;
    assert!(
        combined_peak > batch_size,
        "expected combined key validity bitmap to be counted: {combined_peak} <= {batch_size}"
    );
    Ok(())
}

#[tokio::test]
async fn streaming_releases_replaced_candidate_before_polling_left() -> Result<()> {
    let (left, right) = sparse_inputs(100)?;
    // The first left row skips past batch 0 and replaces its candidate in batch 1.
    let expected = get_record_batch_memory_size(&right[1]);
    let left = pending_exec(vec![left.slice(1, 1), left.slice(2, 1)])?;
    let right = TestMemoryExec::try_new_exec(
        std::slice::from_ref(&right),
        right[0].schema(),
        None,
    )?;
    let exec = sparse_join(left, right)?;
    let ctx = Arc::new(TaskContext::default());
    let mut output = exec.execute(0, Arc::clone(&ctx))?;
    let mut cx = Context::from_waker(futures::task::noop_waker_ref());
    assert!(output.poll_next_unpin(&mut cx).is_pending());
    assert!(output.poll_next_unpin(&mut cx).is_pending());
    assert_eq!(ctx.memory_pool().reserved(), expected);
    Ok(())
}
