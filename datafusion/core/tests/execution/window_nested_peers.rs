// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    Array, ArrayRef, DictionaryArray, Float64Array, Int8Array, Int32Array, ListArray,
    StringArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{Field, Int8Type, SchemaRef};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use datafusion::catalog::MemTable;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::windows::{BoundedWindowAggExec, create_window_expr};
use datafusion::physical_plan::{
    ExecutionPlan, InputOrderMode, SendableRecordBatchStream, execute_stream,
};
use datafusion::prelude::{SessionConfig, SessionContext, col};
use datafusion_common::Result;
use datafusion_expr::{
    SortExpr, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition,
};
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_window::rank::{dense_rank_udwf, rank_udwf};
use datafusion_physical_expr::PhysicalSortExpr;
use datafusion_physical_expr::expressions::col as physical_col;
use datafusion_physical_expr_common::sort_expr::LexOrdering;
use futures::{FutureExt, StreamExt, TryStreamExt};

const GROUPS: &str =
    "SELECT count(*) OVER (ORDER BY k GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) FROM t";
const RANKS: &str =
    "SELECT rank() OVER (ORDER BY k), dense_rank() OVER (ORDER BY k) FROM t";

fn dictionary_batch(
    keys: Vec<Option<i8>>,
    values: Vec<Option<i32>>,
    secondary: &[i32],
    partitions: &[i32],
) -> Result<RecordBatch> {
    let len = keys.len();
    let child = Arc::new(DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(keys),
        Arc::new(Int32Array::from(values)),
    )?);
    let key: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("item", child.data_type().clone(), true)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(1, len)),
        child,
        None,
    ));
    Ok(RecordBatch::try_from_iter([
        ("k", key),
        ("s", Arc::new(Int32Array::from(secondary.to_vec()))),
        ("p", Arc::new(Int32Array::from(partitions.to_vec()))),
    ])?)
}

fn window(plan: &dyn ExecutionPlan) -> &dyn ExecutionPlan {
    if matches!(plan.name(), "BoundedWindowAggExec" | "WindowAggExec") {
        return plan;
    }
    assert_eq!(plan.children().len(), 1);
    window(plan.children()[0].as_ref())
}

async fn assert_query(
    batches: Vec<RecordBatch>,
    ordering: Vec<SortExpr>,
    sql: &str,
    expected: &[&str],
    operator: &str,
) -> Result<()> {
    let input_sizes: Vec<_> = batches.iter().map(RecordBatch::num_rows).collect();
    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let table = MemTable::try_new(batches[0].schema(), vec![batches])?
        .with_sort_order(vec![ordering]);
    ctx.register_table("t", Arc::new(table))?;
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let window = window(plan.as_ref());
    assert_eq!(window.name(), operator, "{sql}");
    let input = execute_stream(Arc::clone(window.children()[0]), ctx.task_ctx())?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(
        input.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
        input_sizes,
        "window input batch boundaries: {sql}"
    );
    let output = execute_stream(plan, ctx.task_ctx())?
        .try_collect::<Vec<_>>()
        .await?;
    let mut rows = Vec::new();
    for batch in output {
        for row in 0..batch.num_rows() {
            let values = batch
                .columns()
                .iter()
                .map(|array| array_value_to_string(array.as_ref(), row))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            rows.push(values.join(","));
        }
    }
    assert_eq!(rows, expected, "{sql}");
    Ok(())
}

#[tokio::test]
async fn dictionary_null_peers_and_execution_controls() -> Result<()> {
    let batch = dictionary_batch(vec![None, Some(0)], vec![None], &[0, 0], &[0, 0])?;
    let independent = vec![
        dictionary_batch(vec![None], vec![Some(7)], &[0], &[0])?,
        dictionary_batch(vec![Some(1)], vec![Some(7), None], &[0], &[0])?,
    ];
    for batches in [
        vec![batch.clone()],
        vec![batch.slice(0, 1), batch.slice(1, 1)],
        independent.clone(),
        independent.into_iter().rev().collect(),
        vec![
            dictionary_batch(vec![Some(0)], vec![Some(7), Some(9)], &[0], &[0])?,
            dictionary_batch(vec![Some(1)], vec![Some(9), Some(7)], &[0], &[0])?,
        ],
    ] {
        for (sql, expected, operator) in [
            (GROUPS, &["2", "2"][..], "BoundedWindowAggExec"),
            (RANKS, &["1,1", "1,1"][..], "BoundedWindowAggExec"),
            (
                "SELECT count(*) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM t",
                &["2", "2"][..],
                "BoundedWindowAggExec",
            ),
            (
                "SELECT rank() OVER (ORDER BY k), dense_rank() OVER (ORDER BY k), percent_rank() OVER (ORDER BY k) FROM t",
                &["1,1,0.0", "1,1,0.0"][..],
                "WindowAggExec",
            ),
        ] {
            assert_query(
                batches.clone(),
                vec![col("k").sort(true, false)],
                sql,
                expected,
                operator,
            )
            .await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn composite_nested_peers() -> Result<()> {
    let batch = dictionary_batch(
        vec![None, Some(0), None, Some(1), Some(1)],
        vec![None, Some(1)],
        &[10, 10, 20, 10, 10],
        &[0; 5],
    )?;
    let batches = (0..5).map(|row| batch.slice(row, 1)).collect::<Vec<_>>();
    let ordering = vec![col("k").sort(true, true), col("s").sort(true, false)];
    assert_query(batches.clone(), ordering.clone(),
        "SELECT count(*) OVER (ORDER BY k NULLS FIRST, s GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) FROM t",
        &["2", "2", "1", "2", "2"], "BoundedWindowAggExec").await?;
    assert_query(batches, ordering,
        "SELECT rank() OVER (ORDER BY k NULLS FIRST, s ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), dense_rank() OVER (ORDER BY k NULLS FIRST, s ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t",
        &["1,1", "1,1", "3,2", "4,3", "4,3"], "BoundedWindowAggExec").await?;

    let batch = dictionary_batch(
        vec![None, Some(0), Some(1), None],
        vec![None, Some(1)],
        &[20, 20, 20, 10],
        &[0; 4],
    )?;
    assert_query(vec![batch], vec![col("s").sort(false, false), col("k").sort(true, true)],
        "SELECT rank() OVER (ORDER BY s DESC NULLS LAST, k NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), dense_rank() OVER (ORDER BY s DESC NULLS LAST, k NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t",
        &["1,1", "1,1", "3,2", "4,3"], "BoundedWindowAggExec").await?;
    Ok(())
}

#[tokio::test]
async fn null_container_empty_list_and_null_element_are_distinct() -> Result<()> {
    let child = Arc::new(DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![Some(0), None, Some(1)]),
        Arc::new(Int32Array::from(vec![Some(7), None])),
    )?);
    let key: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("item", child.data_type().clone(), true)),
        OffsetBuffer::from_lengths([1, 0, 0, 0, 1, 1]),
        child,
        Some(NullBuffer::from(vec![false, false, true, true, true, true])),
    ));
    let batch = RecordBatch::try_from_iter([("k", key)])?;
    let batches = (0..6).map(|row| batch.slice(row, 1)).collect::<Vec<_>>();
    assert_query(batches.clone(), vec![col("k").sort(true, true)],
        "SELECT count(*) OVER (ORDER BY k NULLS FIRST GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) FROM t",
        &["2"; 6], "BoundedWindowAggExec").await?;
    assert_query(batches, vec![col("k").sort(true, true)],
        "SELECT rank() OVER (ORDER BY k NULLS FIRST), dense_rank() OVER (ORDER BY k NULLS FIRST) FROM t",
        &["1,1", "1,1", "3,2", "3,2", "5,3", "5,3"], "BoundedWindowAggExec").await?;
    Ok(())
}

#[tokio::test]
async fn primitive_peer_controls() -> Result<()> {
    let keys: [ArrayRef; 2] = [
        Arc::new(Int32Array::from(vec![
            None,
            None,
            Some(1),
            Some(1),
            Some(2),
        ])),
        Arc::new(StringArray::from(vec![
            None,
            None,
            Some("a"),
            Some("a"),
            Some("b"),
        ])),
    ];
    for key in keys {
        let batch = RecordBatch::try_from_iter([("k", key)])?;
        assert_query(vec![batch.clone()], vec![col("k").sort(true, true)],
            "SELECT count(*) OVER (ORDER BY k NULLS FIRST GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) FROM t",
            &["2", "2", "2", "2", "1"], "BoundedWindowAggExec").await?;
        assert_query(vec![batch], vec![col("k").sort(true, true)],
            "SELECT rank() OVER (ORDER BY k NULLS FIRST), dense_rank() OVER (ORDER BY k NULLS FIRST) FROM t",
            &["1,1", "1,1", "3,2", "3,2", "5,3"], "BoundedWindowAggExec").await?;
    }
    let key: ArrayRef = Arc::new(Float64Array::from(vec![
        -0.0,
        0.0,
        1.0,
        f64::from_bits(0x7ff8000000000001),
        f64::from_bits(0x7ff8000000000001),
        f64::from_bits(0x7ff8000000000002),
    ]));
    let batch = RecordBatch::try_from_iter([("k", key)])?;
    assert_query(
        vec![batch],
        vec![col("k").sort(true, false)],
        RANKS,
        &["1,1", "2,2", "3,3", "4,4", "4,4", "6,5"],
        "BoundedWindowAggExec",
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn dictionary_peers_at_partition_boundaries() -> Result<()> {
    let batches = vec![
        dictionary_batch(vec![None], vec![Some(7)], &[0], &[1])?,
        dictionary_batch(vec![Some(0)], vec![None], &[0], &[1])?,
        dictionary_batch(vec![None], vec![Some(9)], &[0], &[2])?,
        dictionary_batch(vec![Some(1)], vec![Some(9), None], &[0], &[2])?,
    ];
    let ordering = vec![col("p").sort(true, false), col("k").sort(true, false)];
    assert_query(batches.clone(), ordering.clone(),
        "SELECT count(*) OVER (PARTITION BY p ORDER BY k GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) FROM t",
        &["2"; 4], "BoundedWindowAggExec").await?;
    assert_query(batches, ordering,
        "SELECT rank() OVER (PARTITION BY p ORDER BY k), dense_rank() OVER (PARTITION BY p ORDER BY k) FROM t",
        &["1,1"; 4], "BoundedWindowAggExec").await?;
    Ok(())
}

// Keep the source pending after the final batch: completed peers must be emitted
// without relying on EOF to repair peer boundaries.
#[derive(Debug)]
struct PendingPeerBatches(Vec<RecordBatch>);

impl PartitionStream for PendingPeerBatches {
    fn schema(&self) -> &SchemaRef {
        self.0[0].schema_ref()
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            self.0[0].schema(),
            futures::stream::iter(self.0.clone().into_iter().map(Ok))
                .chain(futures::stream::pending()),
        ))
    }
}

#[tokio::test]
async fn completed_peers_emit_before_eof_in_all_partition_modes() -> Result<()> {
    let batches = vec![
        dictionary_batch(vec![None], vec![Some(7)], &[0], &[0])?,
        dictionary_batch(vec![Some(1)], vec![Some(7), None], &[0], &[0])?,
        dictionary_batch(vec![Some(0)], vec![Some(1)], &[0], &[0])?,
        dictionary_batch(vec![Some(1)], vec![Some(9), Some(1)], &[0], &[0])?,
        dictionary_batch(vec![Some(0)], vec![Some(2)], &[0], &[0])?,
    ];
    let schema = batches[0].schema();
    for mode in [
        InputOrderMode::Sorted,
        InputOrderMode::Linear,
        InputOrderMode::PartiallySorted(vec![0]),
    ] {
        let key = PhysicalSortExpr::new(
            physical_col("k", &schema)?,
            arrow::compute::SortOptions {
                descending: false,
                nulls_first: true,
            },
        );
        let mut ordering = vec![];
        if mode != InputOrderMode::Linear {
            ordering.push(PhysicalSortExpr::new_default(physical_col("p", &schema)?));
        }
        ordering.push(key.clone());
        let source: Arc<dyn ExecutionPlan> = Arc::new(StreamingTableExec::try_new(
            Arc::clone(&schema),
            vec![Arc::new(PendingPeerBatches(batches.clone()))],
            None,
            vec![LexOrdering::new(ordering).unwrap()],
            true,
            None,
        )?);
        let mut partition_by = vec![physical_col("p", &schema)?];
        if matches!(mode, InputOrderMode::PartiallySorted(_)) {
            partition_by.push(physical_col("s", &schema)?);
        }
        for (function, units, expected) in [
            (
                WindowFunctionDefinition::AggregateUDF(count_udaf()),
                WindowFrameUnits::Groups,
                vec!["2", "2", "2", "2"],
            ),
            (
                WindowFunctionDefinition::WindowUDF(rank_udwf()),
                WindowFrameUnits::Rows,
                vec!["1", "1", "3", "3", "5"],
            ),
            (
                WindowFunctionDefinition::WindowUDF(dense_rank_udwf()),
                WindowFrameUnits::Rows,
                vec!["1", "1", "2", "2", "3"],
            ),
        ] {
            let args = if matches!(function, WindowFunctionDefinition::AggregateUDF(_)) {
                vec![physical_col("p", &schema)?]
            } else {
                vec![]
            };
            let expr = create_window_expr(
                &function,
                "peer_result".into(),
                &args,
                &partition_by,
                &LexOrdering::new(vec![key.clone()]).unwrap(),
                Arc::new(WindowFrame::new_bounds(
                    units,
                    WindowFrameBound::CurrentRow,
                    WindowFrameBound::CurrentRow,
                )),
                Arc::clone(&schema),
                false,
                false,
                None,
            )?;
            let plan = BoundedWindowAggExec::try_new(
                vec![expr],
                Arc::clone(&source),
                mode.clone(),
                false,
            )?;
            let mut stream = plan.execute(0, SessionContext::new().task_ctx())?;
            let actual = tokio::time::timeout(Duration::from_secs(5), async {
                let mut actual = vec![];
                while actual.len() < expected.len() {
                    let batch = stream.next().await.expect("source remains open")?;
                    for row in 0..batch.num_rows() {
                        actual.push(array_value_to_string(
                            batch.column(schema.fields().len()).as_ref(),
                            row,
                        )?);
                    }
                }
                Ok::<_, datafusion_common::DataFusionError>(actual)
            })
            .await
            .expect("completed peers should emit before EOF")?;
            assert_eq!(actual, expected, "{function:?}, mode={mode:?}");
            assert!(stream.next().now_or_never().is_none());
        }
    }
    Ok(())
}

#[tokio::test]
async fn wrapped_dictionary_peers_across_sliced_batches() -> Result<()> {
    use arrow::array::StructArray;
    for batch_size in [2, 8] {
        let mut batches = Vec::new();
        for start in (0..16).step_by(batch_size) {
            let missing = start % 4 == 0;
            let mut batch = dictionary_batch(
                (0..batch_size + 2)
                    .map(|i| {
                        if (i + start) % 2 == 0 {
                            None
                        } else {
                            Some(i8::from(!missing))
                        }
                    })
                    .collect(),
                if missing {
                    vec![None, Some(7)]
                } else {
                    vec![Some(7), None]
                },
                &vec![0; batch_size + 2],
                &vec![0; batch_size + 2],
            )?;
            let mut key = Arc::clone(batch.column(0));
            for _ in 0..2 {
                key = Arc::new(StructArray::new(
                    vec![Arc::new(Field::new("key", key.data_type().clone(), true))]
                        .into(),
                    vec![key],
                    None,
                ));
            }
            batch = RecordBatch::try_from_iter([("k", key)])?.slice(1, batch_size);
            batches.push(batch);
        }
        assert_query(
            batches.clone(),
            vec![col("k").sort(true, false)],
            GROUPS,
            &["16"; 16],
            "BoundedWindowAggExec",
        )
        .await?;
        assert_query(
            batches.clone(),
            vec![col("k").sort(true, false)],
            "SELECT rank() OVER w, dense_rank() OVER w FROM t WINDOW w AS (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
            &["1,1"; 16],
            "BoundedWindowAggExec",
        )
        .await?;
        assert_query(batches,vec![col("k").sort(true,false)],"SELECT rank() OVER w, dense_rank() OVER w, percent_rank() OVER w FROM t WINDOW w AS (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",&["1,1,0.0";16],"WindowAggExec").await?;
    }
    Ok(())
}
