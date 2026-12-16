// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;

use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::catalog::streaming::StreamingTable;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{RecordBatchStream, displayable, execute_stream};
use futures::{Stream, StreamExt};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

#[derive(Debug, Default)]
struct ReadCounts {
    starts: AtomicUsize,
    reads: AtomicUsize,
    drops: AtomicUsize,
}

#[derive(Debug)]
struct LiveInput {
    schema: SchemaRef,
    feed: Mutex<Option<UnboundedReceiver<DFResult<Option<i64>>>>>,
    counts: Arc<ReadCounts>,
}

struct LiveStream {
    schema: SchemaRef,
    feed: UnboundedReceiver<DFResult<Option<i64>>>,
    counts: Arc<ReadCounts>,
}

impl Drop for LiveStream {
    fn drop(&mut self) {
        self.counts.drops.fetch_add(1, Ordering::SeqCst);
    }
}

impl Stream for LiveStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        self.feed.poll_recv(cx).map(|value| {
            value.map(|value| {
                self.counts.reads.fetch_add(1, Ordering::SeqCst);
                Ok(RecordBatch::try_new(
                    Arc::clone(&self.schema),
                    vec![Arc::new(Int64Array::from(vec![value?]))],
                )?)
            })
        })
    }
}

impl RecordBatchStream for LiveStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl PartitionStream for LiveInput {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        self.counts.starts.fetch_add(1, Ordering::SeqCst);
        Box::pin(LiveStream {
            schema: Arc::clone(&self.schema),
            feed: self
                .feed
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| mpsc::unbounded_channel().1),
            counts: Arc::clone(&self.counts),
        })
    }
}

type LiveFixture = (
    SessionContext,
    UnboundedSender<DFResult<Option<i64>>>,
    Arc<ReadCounts>,
);

fn live_fixture(scalar_exec: bool) -> DFResult<LiveFixture> {
    let (ctx, source) = stream_fixture(scalar_exec, true, 4)?;
    let (send, receive) = mpsc::unbounded_channel();
    *source.feed.lock().unwrap() = Some(receive);
    Ok((ctx, send, Arc::clone(&source.counts)))
}

fn stream_fixture(
    scalar_exec: bool,
    infinite: bool,
    partitions: usize,
) -> DFResult<(SessionContext, Arc<LiveInput>)> {
    let mut config = SessionConfig::new().with_target_partitions(partitions);
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    config
        .options_mut()
        .optimizer
        .enable_physical_uncorrelated_scalar_subquery = scalar_exec;
    let ctx = SessionContext::new_with_config(config);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let source = Arc::new(LiveInput {
        schema: Arc::clone(&schema),
        feed: Mutex::new(None),
        counts: Arc::default(),
    });
    ctx.register_table(
        "live",
        Arc::new(
            StreamingTable::try_new(schema, vec![Arc::<LiveInput>::clone(&source)])?
                .with_infinite_table(infinite),
        ),
    )?;
    Ok((ctx, source))
}

const DEADLINE: Duration = Duration::from_secs(3);
const MUST_WAIT: Duration = Duration::from_millis(30);

async fn assert_cancelled(counts: &ReadCounts) {
    tokio::time::timeout(DEADLINE, async {
        while counts.drops.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("input stream was not released");
    assert_eq!(counts.drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unbounded_external_table_uses_the_live_exists_path() -> DFResult<()> {
    let mut config = SessionConfig::new();
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    let ctx = SessionContext::new_with_config(config);
    ctx.sql(
        "CREATE UNBOUNDED EXTERNAL TABLE events(k BIGINT)
             STORED AS CSV LOCATION 'tests/data/empty.csv'",
    )
    .await?;
    let plan = ctx
        .sql("SELECT 1 WHERE EXISTS (SELECT 1 FROM events WHERE k = 1)")
        .await?
        .create_physical_plan()
        .await?;
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(text.contains("PrefixSubqueryExec"), "{text}");
    Ok(())
}

#[tokio::test]
async fn decisive_live_inner_cancels_the_stream_before_eof() -> DFResult<()> {
    for (sql, expected) in [
        (
            "SELECT 1 WHERE EXISTS (SELECT k FROM live WHERE k = 1)",
            "1",
        ),
        (
            "SELECT 1 WHERE EXISTS (SELECT k FROM live WHERE k = 1 LIMIT 1)",
            "1",
        ),
        ("SELECT 1 = ANY (SELECT k FROM live) AS mark", "true"),
        ("SELECT 1 <> ALL (SELECT k FROM live) AS mark", "false"),
    ] {
        let (ctx, feed, counts) = live_fixture(true)?;
        feed.send(Ok(Some(1))).unwrap();
        let frame = ctx.sql(sql).await?;
        let task = Arc::new(frame.task_ctx());
        let plan = frame.create_physical_plan().await?;
        let explanation = displayable(plan.as_ref()).indent(false).to_string();
        assert!(explanation.contains("PrefixSubqueryExec"), "{explanation}");
        let mut stream = execute_stream(Arc::clone(&plan), task)?;
        let row = tokio::time::timeout(DEADLINE, stream.next())
            .await
            .expect(sql)
            .unwrap()?;
        assert_eq!(
            ScalarValue::try_from_array(row.column(0), 0)?.to_string(),
            expected,
            "{sql}"
        );
        drop(stream);
        assert_eq!(counts.reads.load(Ordering::SeqCst), 1);
        assert_cancelled(&counts).await;
        drop(plan);
    }
    Ok(())
}

#[tokio::test]
async fn unknown_waits_for_decision_or_eof_and_cancels_when_abandoned() -> DFResult<()> {
    for (decisive, expected) in
        [(Some(1), Some("true")), (None, Some("NULL")), (None, None)]
    {
        let (ctx, feed, counts) = live_fixture(true)?;
        feed.send(Ok(None)).unwrap();
        let frame = ctx
            .sql("SELECT 1 = ANY (SELECT k FROM live) AS mark")
            .await?;
        let task = Arc::new(frame.task_ctx());
        let plan = frame.create_physical_plan().await?;
        let mut stream = execute_stream(Arc::clone(&plan), task)?;
        assert!(
            tokio::time::timeout(MUST_WAIT, stream.next())
                .await
                .is_err()
        );
        assert_eq!(counts.reads.load(Ordering::SeqCst), 1);
        if let Some(expected) = expected {
            if let Some(decisive) = decisive {
                feed.send(Ok(Some(decisive))).unwrap();
            } else {
                drop(feed);
            }
            let row = tokio::time::timeout(DEADLINE, stream.next())
                .await
                .unwrap()
                .unwrap()?;
            assert_eq!(
                ScalarValue::try_from_array(row.column(0), 0)?.to_string(),
                expected
            );
        }
        drop(stream);
        assert_cancelled(&counts).await;
        drop(plan);
    }
    Ok(())
}

#[tokio::test]
async fn guarded_live_scalar_does_not_open_when_skipped_and_errors_on_second_row()
-> DFResult<()> {
    for scalar_exec in [true, false] {
        for (active, expected_reads) in [(false, 0), (true, 2)] {
            let (ctx, feed, counts) = live_fixture(scalar_exec)?;
            feed.send(Ok(Some(1))).unwrap();
            feed.send(Ok(Some(2))).unwrap();
            let sql = format!(
                "SELECT CASE WHEN active THEN (SELECT k FROM live) ELSE 7 END AS v\n\
                 FROM (VALUES ({active})) o(active)"
            );
            let frame = ctx.sql(&sql).await?;
            let task = Arc::new(frame.task_ctx());
            let plan = frame.create_physical_plan().await?;
            let mut stream = execute_stream(Arc::clone(&plan), task)?;
            let result = tokio::time::timeout(DEADLINE, stream.next())
                .await
                .expect(&sql)
                .unwrap();
            if active {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("Scalar subquery returned more than one row")
                );
            } else {
                assert_eq!(
                    ScalarValue::try_from_array(result?.column(0), 0)?,
                    ScalarValue::Int64(Some(7))
                );
            }
            drop(stream);
            assert_eq!(counts.reads.load(Ordering::SeqCst), expected_reads);
            assert_eq!(counts.starts.load(Ordering::SeqCst), usize::from(active));
            assert_eq!(counts.drops.load(Ordering::SeqCst), usize::from(active));
            let _ = reset_plan_states(plan)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn repeated_calls_to_exists_share_the_input() -> DFResult<()> {
    check_input_reuse(
        "EXISTS (SELECT 1 FROM live WHERE k = o.x)",
        ["true", "true", "true", "false"],
        3,
    )
    .await
}

#[tokio::test]
async fn conditional_exists_preserves_derived_inputs() -> DFResult<()> {
    for body in [
        "SELECT k FROM live WHERE k <= o.x ORDER BY k OFFSET 1 LIMIT 1",
        "SELECT DISTINCT k FROM (SELECT k FROM live UNION ALL SELECT 1) i
         WHERE k <= o.x OFFSET 1",
        "SELECT k FROM (SELECT k, row_number() OVER (ORDER BY k) AS n FROM live) i
         WHERE k <= o.x AND n = 2",
        "SELECT k FROM (SELECT k FROM live ORDER BY k DESC LIMIT 2) i WHERE k <= o.x",
        "SELECT k FROM live i WHERE i.k <= o.x AND EXISTS (
           SELECT 1 FROM (VALUES (2)) j(k) WHERE j.k = i.k
         )",
        "SELECT k FROM live i WHERE i.k <= o.x AND i.k IN (
           SELECT v FROM (VALUES (2), (NULL)) j(v) WHERE j.v = i.k OR j.v IS NULL
         )",
    ] {
        check_input_reuse(
            &format!("NOT EXISTS ({body})"),
            ["true", "true", "false", "false"],
            3,
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn predicate_input_is_shared_by_decisive_and_unknown_checks() -> DFResult<()> {
    for (comparison, hit) in [("> ALL", false), (">= ANY", true)] {
        let (ctx, source) = stream_fixture(true, false, 3)?;
        let (feed, receive) = mpsc::unbounded_channel();
        for value in [Some(1), None, Some(2)] {
            feed.send(Ok(value)).unwrap();
        }
        drop(feed);
        *source.feed.lock().unwrap() = Some(receive);
        let sql = format!(
            "SELECT o.x {comparison} (SELECT i.k FROM live i
                                     WHERE i.k IS NOT DISTINCT FROM o.x)
             FROM (VALUES (1), (2), (NULL), (4), (2)) o(x) ORDER BY x NULLS LAST"
        );
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let description = displayable(plan.as_ref()).indent(false).to_string();
        assert!(!description.contains("ScalarDemandExec"), "{description}");
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
        let actual: Vec<_> = batches
            .iter()
            .flat_map(|b| b.column(0).as_boolean().iter())
            .collect();
        assert_eq!(
            actual,
            [Some(hit), Some(hit), Some(hit), Some(!hit), None],
            "{sql}"
        );
        assert_eq!(source.counts.starts.load(Ordering::SeqCst), 1, "{sql}");
        assert_eq!(source.counts.reads.load(Ordering::SeqCst), 3, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn predicate_input_error_only_reaches_a_selected_output() -> DFResult<()> {
    for predicate in [
        "EXISTS (SELECT i.k FROM live i WHERE i.k = o.x)",
        "o.x IN (SELECT i.k FROM live i WHERE i.k = o.x)",
        "o.x > ANY (SELECT i.k FROM live i WHERE i.k = o.x)",
        "o.x > ALL (SELECT i.k FROM live i WHERE i.k = o.x AND i.k = (SELECT 1))",
        "o.x > ALL (WITH q AS MATERIALIZED (SELECT k FROM live)
                    SELECT k FROM q WHERE k = o.x)",
    ] {
        let (ctx, source) = stream_fixture(true, false, 1)?;
        ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
            .await?;
        let (feed, receive) = mpsc::unbounded_channel();
        feed.send(Err(DataFusionError::Execution("first batch failed".into())))
            .unwrap();
        drop(feed);
        *source.feed.lock().unwrap() = Some(receive);
        let subquery = format!(
            "SELECT o.x, {predicate} AS answer
             FROM (VALUES (1), (NULL), (1)) o(x)"
        );
        let dropped = format!("SELECT x FROM ({subquery}) q");
        let batches = ctx.sql(&dropped).await?.collect().await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert_eq!(source.counts.starts.load(Ordering::SeqCst), 0, "{dropped}");
        let err = ctx.sql(&subquery).await?.collect().await.unwrap_err();
        assert!(err.to_string().contains("first batch failed"), "{err}");
        assert_eq!(source.counts.starts.load(Ordering::SeqCst), 1, "{subquery}");
    }
    Ok(())
}

#[tokio::test]
async fn predicate_input_counts_global_and_missing_groups() -> DFResult<()> {
    for (op, grouping, miss) in [
        ("=", "", true),
        ("IS NOT DISTINCT FROM", "GROUP BY i.k", false),
    ] {
        let (ctx, source) = stream_fixture(true, false, 1)?;
        let (feed, receive) = mpsc::unbounded_channel();
        for value in [1, 2, 3] {
            feed.send(Ok(Some(value))).unwrap();
        }
        drop(feed);
        *source.feed.lock().unwrap() = Some(receive);
        let sql = format!(
            "SELECT o.key >= ANY (SELECT count(*) FROM (VALUES (1), (1), (NULL)) i(k)
                                  WHERE i.k {op} o.key {grouping}) AS p
             FROM (SELECT k, CASE WHEN k = 2 THEN NULL ELSE k % 3 END AS key
                   FROM live) o ORDER BY k"
        );
        let batches = ctx.sql(&sql).await?.collect().await?;
        let values: Vec<_> = batches
            .iter()
            .flat_map(|b| b.column(0).as_boolean().iter())
            .collect();
        assert_eq!(values, [Some(false), None, Some(miss)], "{sql}");
        assert_eq!(source.counts.starts.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
async fn live_comparison_requests_one_probe_at_the_first_candidate() -> DFResult<()> {
    for (limit, divisor, expected) in [("LIMIT 2", 0, false), ("", 1, true)] {
        let (ctx, feed, counts) = live_fixture(true)?;
        let calls = consumers::ticket(&ctx);
        let sql = format!(
            "SELECT (ticket() / o.d) = ANY (
                SELECT i.k FROM (SELECT k FROM live {limit}) i
                WHERE i.k = o.x OR i.k IS NULL
             ) FROM (VALUES (1, {divisor})) o(x, d)"
        );
        let mut stream = ctx.sql(&sql).await?.execute_stream().await?;
        feed.send(Ok(Some(0))).unwrap();
        feed.send(Ok(Some(0))).unwrap();
        if expected {
            feed.send(Ok(None)).unwrap();
            assert!(
                tokio::time::timeout(MUST_WAIT, stream.next())
                    .await
                    .is_err()
            );
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            feed.send(Ok(Some(1))).unwrap();
        }
        let row = tokio::time::timeout(DEADLINE, stream.next())
            .await
            .expect(&sql)
            .unwrap()?;
        assert_eq!(
            row.column(0).as_boolean().iter().next(),
            Some(Some(expected))
        );
        assert_eq!(calls.load(Ordering::Relaxed), usize::from(expected));
        assert_eq!(
            counts.reads.load(Ordering::SeqCst),
            if expected { 4 } else { 2 }
        );
        drop(stream);
        assert_cancelled(&counts).await;
    }
    Ok(())
}

#[tokio::test]
async fn predicate_input_live_match_can_decide_one_request() -> DFResult<()> {
    for (comparison, limit, expected) in [
        ("o.x IN", "", Some(true)),
        ("o.x NOT IN", "", Some(false)),
        ("2 > ANY", "", Some(true)),
        ("1 > ALL", "", Some(false)),
        ("o.x IN", "LIMIT 1", None),
        ("o.x NOT IN", "LIMIT 0", Some(true)),
    ] {
        let (ctx, source) = stream_fixture(true, true, 1)?;
        let (feed, receive) = mpsc::unbounded_channel();
        *source.feed.lock().unwrap() = Some(receive);
        feed.send(Ok(None)).unwrap();
        feed.send(Ok(Some(1))).unwrap();
        let sql = format!(
            "SELECT {comparison} (SELECT k FROM live WHERE k = o.x OR k IS NULL {limit})
             FROM (VALUES (1)) o(x)"
        );
        let batches = tokio::time::timeout(DEADLINE, ctx.sql(&sql).await?.collect())
            .await
            .expect(&sql)?;
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0)?,
            ScalarValue::Boolean(expected),
            "{sql}"
        );
        if limit == "LIMIT 0" {
            assert_eq!(source.counts.starts.load(Ordering::SeqCst), 0, "{sql}");
        } else {
            assert_eq!(source.counts.starts.load(Ordering::SeqCst), 1, "{sql}");
            assert_cancelled(&source.counts).await;
        }
    }
    Ok(())
}

#[tokio::test]
async fn guarded_membership_shares_only_the_requested_source() -> DFResult<()> {
    for expr in [
        "o.x IN (SELECT i.k FROM live i WHERE i.k <= o.x)",
        "o.x >= ANY (SELECT v FROM (SELECT unnest([k]) AS v FROM live) i
                     WHERE v = o.x)",
        "o.x IN (SELECT i.k FROM (VALUES (1), (2), (4)) i(k)
                 WHERE CASE WHEN i.k > o.x THEN false ELSE EXISTS (
                     SELECT 1 FROM live j WHERE j.k = i.k
                 ) END)",
    ] {
        check_input_reuse(expr, ["true", "true", "true", "false"], 3).await?;
    }
    Ok(())
}

#[tokio::test]
async fn conditional_exists_respects_the_selected_rows() -> DFResult<()> {
    let predicate = "EXISTS (SELECT 1 FROM live WHERE k = o.x AND 10 / (o.x - 2) <> 0)";
    for expr in [
        format!(
            "COALESCE(CASE WHEN active THEN NULL::BOOLEAN ELSE false END, {predicate})"
        ),
        format!("NVL(CASE WHEN active THEN NULL::BOOLEAN ELSE false END, {predicate})"),
        format!("(active IS TRUE) AND {predicate}"),
        format!("NOT ((active IS NOT TRUE) OR NOT {predicate})"),
    ] {
        for active in [false, true] {
            let (ctx, source) = stream_fixture(true, false, 3)?;
            let (send, receive) = mpsc::unbounded_channel();
            if active {
                send.send(Ok(Some(1))).unwrap();
                send.send(Ok(Some(2))).unwrap();
            } else {
                send.send(Err(DataFusionError::Execution("unused input".into())))
                    .unwrap();
            }
            drop(send);
            *source.feed.lock().unwrap() = Some(receive);
            let sql = format!(
                "SELECT {expr} AS answer FROM (VALUES
                  (1, {active}), (1, {active}), (2, false), (2, NULL), (NULL, {active})
                 ) o(x, active) ORDER BY x NULLS LAST"
            );
            let batches = ctx.sql(&sql).await?.collect().await?;
            let results: Vec<_> = batches
                .iter()
                .flat_map(|batch| batch.column(0).as_boolean().iter())
                .collect();
            assert_eq!(
                results,
                [active, active, false, false, false].map(Some),
                "{sql}"
            );
            assert_eq!(
                source.counts.starts.load(Ordering::SeqCst),
                usize::from(active),
                "{sql}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn repeated_calls_to_a_scalar_share_the_input() -> DFResult<()> {
    check_input_reuse(
        "(SELECT k FROM live WHERE k = o.x)",
        ["1", "1", "2", "NULL"],
        3,
    )
    .await
}

#[tokio::test]
async fn repeated_calls_keep_the_limit_on_its_input() -> DFResult<()> {
    check_input_reuse(
        "(SELECT k FROM live WHERE k = o.x LIMIT 1)",
        ["1", "1", "2", "NULL"],
        3,
    )
    .await?;
    check_input_reuse(
        "(SELECT k FROM (SELECT k FROM live LIMIT 1) i WHERE k = o.x)",
        ["1", "1", "NULL", "NULL"],
        1,
    )
    .await?;
    check_input_reuse(
        "(SELECT k FROM (SELECT k FROM live LIMIT 3) i WHERE k = o.x LIMIT 1)",
        ["1", "1", "2", "NULL"],
        3,
    )
    .await?;
    check_input_reuse(
        "(SELECT count(*) FROM (SELECT k FROM live LIMIT 1) i WHERE k = o.x)",
        ["1", "1", "0", "0"],
        1,
    )
    .await
}

#[tokio::test]
async fn repeated_aggregates_share_the_ordered_input_after_offset() -> DFResult<()> {
    check_input_reuse(
        "(SELECT count(*) FROM (
            SELECT k FROM (SELECT k FROM live ORDER BY k LIMIT 3) j OFFSET 1
          ) i WHERE i.k IS NOT DISTINCT FROM o.x)",
        ["0", "0", "1", "0"],
        3,
    )
    .await?;
    check_input_reuse(
        "(SELECT min(i.k) FROM (
            SELECT k FROM (SELECT k FROM live LIMIT 3) j ORDER BY k OFFSET 1
          ) i WHERE i.k = o.x)",
        ["NULL", "NULL", "2", "NULL"],
        3,
    )
    .await
}

#[tokio::test]
async fn repeated_aggregates_share_the_offset_on_a_capped_live_input() -> DFResult<()> {
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use datafusion::physical_plan::materialized_cte::MaterializedCteExec;

    let (ctx, feed, counts) = live_fixture(true)?;
    feed.send(Ok(Some(1))).unwrap();
    feed.send(Ok(Some(2))).unwrap();
    let sql = "SELECT CASE WHEN x > 0 THEN (
                 SELECT count(*) FROM (
                   SELECT k FROM (SELECT k FROM live LIMIT 2) j ORDER BY k DESC OFFSET 1
                 ) i WHERE i.k IS NOT DISTINCT FROM o.x
               ) END AS n FROM (VALUES (1), (1), (2)) o(x) ORDER BY x";
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    // Reapplying OFFSET after repartitioning can skip a different row on each call.
    assert!(plan.exists(|node| {
        let Some(cte) = node.downcast_ref::<MaterializedCteExec>() else {
            return Ok(false);
        };
        cte.body().exists(|input| {
            Ok(input
                .downcast_ref::<GlobalLimitExec>()
                .is_some_and(|limit| limit.skip() == 1))
        })
    })?);
    let rows = tokio::time::timeout(
        DEADLINE,
        datafusion::physical_plan::collect(plan, ctx.task_ctx()),
    )
    .await
    .expect(sql)?;
    datafusion::assert_batches_eq!(
        [
            "+---+", "| n |", "+---+", "| 1 |", "| 1 |", "| 0 |", "+---+"
        ],
        &rows
    );
    assert_eq!(counts.starts.load(Ordering::SeqCst), 1);
    assert_cancelled(&counts).await;
    Ok(())
}

#[tokio::test]
async fn scalar_declines_an_independent_three_row_fetch() -> DFResult<()> {
    use datafusion::logical_expr::{
        LogicalPlanBuilder, lit, out_ref_col, scalar_subquery, when,
    };

    let (ctx, _) = stream_fixture(true, false, 1)?;
    let input = ctx.table("live").await?.into_unoptimized_plan();
    let body = LogicalPlanBuilder::from(input)
        .sort_with_limit([col("k").sort(true, false)], Some(3))?
        .filter(col("k").lt_eq(out_ref_col(DataType::Int64, "o.x")))?
        .build()?;
    let value = when(col("o.x").gt(lit(0_i64)), scalar_subquery(Arc::new(body))).end()?;
    let err = ctx
        .sql("SELECT * FROM (VALUES (3), (2)) o(x)")
        .await?
        .select(vec![value])?
        .into_optimized_plan()
        .unwrap_err();
    datafusion::common::assert_contains!(err.to_string(), "return at most one row");
    Ok(())
}

async fn check_input_reuse(
    body: &str,
    expected: [&str; 4],
    reads: usize,
) -> DFResult<()> {
    use datafusion::physical_plan::collect;

    let (ctx, source) = stream_fixture(true, false, 4)?;
    for active in [true, false] {
        let sql = format!(
            "SELECT CASE WHEN x {} 0 THEN {body} END AS v
                       FROM (VALUES (1), (1), (2), (4)) o(x) ORDER BY x",
            if active { ">" } else { "<" }
        );
        let mut plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        for _ in 0..2 {
            let (send, receive) = mpsc::unbounded_channel();
            for k in 1..=reads as i64 {
                send.send(Ok(Some(k))).unwrap();
            }
            if reads == 1 {
                send.send(Err(DataFusionError::Execution("read beyond LIMIT".into())))
                    .unwrap();
            }
            drop(send);
            *source.feed.lock().unwrap() = Some(receive);
            let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
            let mut actual = vec![];
            for batch in batches {
                for row in 0..batch.num_rows() {
                    actual.push(
                        ScalarValue::try_from_array(batch.column(0), row)?.to_string(),
                    );
                }
            }
            assert_eq!(actual, if active { expected } else { ["NULL"; 4] }, "{sql}");
            assert_eq!(
                source.counts.starts.swap(0, Ordering::SeqCst),
                usize::from(active),
                "{sql}"
            );
            assert_eq!(
                source.counts.reads.swap(0, Ordering::SeqCst),
                if active { reads } else { 0 },
                "{sql}"
            );
            plan = reset_plan_states(plan)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn repeated_calls_in_a_recursive_term_share_the_input() -> DFResult<()> {
    for input in ["live", "(SELECT k FROM live LIMIT 2) i"] {
        let (ctx, source) = stream_fixture(true, false, 1)?;
        let (send, receive) = mpsc::unbounded_channel();
        send.send(Ok(Some(1))).unwrap();
        send.send(Ok(Some(2))).unwrap();
        drop(send);
        *source.feed.lock().unwrap() = Some(receive);
        let sql = format!(
            "WITH RECURSIVE t(x) AS (
              SELECT 1 UNION ALL
              SELECT CASE WHEN w.x > 0 THEN (
                SELECT k + 1 FROM {input} WHERE k = w.x
              ) END FROM (SELECT x FROM t WHERE x < 3 LIMIT 1) w
             ) SELECT * FROM t ORDER BY x"
        );
        let batches = ctx.sql(&sql).await?.collect().await?;
        datafusion::assert_batches_eq!(
            [
                "+---+", "| x |", "+---+", "| 1 |", "| 2 |", "| 3 |", "+---+"
            ],
            &batches
        );
        assert_eq!(source.counts.starts.load(Ordering::SeqCst), 1, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn repeated_calls_release_a_pending_finite_input_on_cancellation() -> DFResult<()> {
    let (ctx, source) = stream_fixture(true, false, 4)?;
    let (_send, receive) = mpsc::unbounded_channel();
    *source.feed.lock().unwrap() = Some(receive);
    let mut stream = ctx
        .sql(
            "SELECT CASE WHEN x > 0 THEN EXISTS (SELECT 1 FROM live WHERE k = o.x)
                           END FROM (VALUES (1), (2)) o(x)",
        )
        .await?
        .execute_stream()
        .await?;
    assert!(
        tokio::time::timeout(MUST_WAIT, stream.next())
            .await
            .is_err()
    );
    drop(stream);
    assert_cancelled(&source.counts).await;
    Ok(())
}

#[tokio::test]
async fn single_live_request_can_stop_at_the_first_match() -> DFResult<()> {
    for sql in [
        "SELECT EXISTS (SELECT 1 FROM live WHERE k = o.x) FROM (VALUES (1)) o(x)",
        "SELECT (o.x IS NOT NULL) IN (SELECT k IS NOT NULL FROM live WHERE k = o.x)
         FROM (VALUES (1)) o(x)",
        "SELECT EXISTS (SELECT 1 FROM (SELECT k FROM live LIMIT 4) i WHERE i.k = o.x)
         FROM (VALUES (1)) o(x)",
        "SELECT x FROM (VALUES (1)) o(x) WHERE NOT EXISTS (SELECT 1 FROM live WHERE k = o.x)",
    ] {
        let (ctx, feed, counts) = live_fixture(true)?;
        feed.send(Ok(Some(1))).unwrap();
        let batches = tokio::time::timeout(DEADLINE, ctx.sql(sql).await?.collect())
            .await
            .expect(sql)?;
        if sql.contains("NOT EXISTS") {
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        } else {
            assert!(!batches[0].schema().field(0).is_nullable(), "{sql}");
            assert_eq!(
                ScalarValue::try_from_array(batches[0].column(0), 0)?,
                ScalarValue::Boolean(Some(true))
            );
        }
        assert_cancelled(&counts).await;
    }
    Ok(())
}

#[tokio::test]
async fn live_filters_return_the_second_match_before_eof() -> DFResult<()> {
    for (expr, cardinality_error) in [
        ("EXISTS (SELECT k FROM live WHERE k <= o.x OFFSET 1)", false),
        (
            "EXISTS (SELECT k FROM (SELECT k FROM live OFFSET 1) i WHERE i.k <= o.x)",
            false,
        ),
        ("(SELECT k FROM live WHERE k <= o.x)", true),
    ] {
        let (ctx, source) = stream_fixture(true, true, 3)?;
        let (feed, receive) = mpsc::unbounded_channel();
        *source.feed.lock().unwrap() = Some(receive);
        let sql = format!("SELECT {expr} FROM (VALUES (2)) o(x)");
        let mut stream = ctx.sql(&sql).await?.execute_stream().await?;
        feed.send(Ok(Some(1))).unwrap();
        assert!(
            tokio::time::timeout(MUST_WAIT, stream.next())
                .await
                .is_err()
        );
        feed.send(Ok(Some(2))).unwrap();
        let result = tokio::time::timeout(DEADLINE, stream.next())
            .await
            .expect(&sql)
            .unwrap();
        if cardinality_error {
            let err = result.unwrap_err();
            assert!(err.to_string().contains("more than one row"), "{err}");
        } else {
            assert_eq!(
                ScalarValue::try_from_array(result?.column(0), 0)?,
                ScalarValue::Boolean(Some(true))
            );
        }
        drop(stream);
        assert_cancelled(&source.counts).await;
    }
    Ok(())
}

#[tokio::test]
async fn single_call_stops_before_a_failing_batch() -> DFResult<()> {
    // A round-robin exchange can prefetch a later batch.
    let (ctx, source) = stream_fixture(true, false, 1)?;
    let (send, receive) = mpsc::unbounded_channel();
    send.send(Ok(Some(1))).unwrap();
    send.send(Err(DataFusionError::Execution("past first match".into())))
        .unwrap();
    *source.feed.lock().unwrap() = Some(receive);
    let batches = ctx
        .sql(
            "SELECT CASE WHEN x > 0 THEN EXISTS (SELECT 1 FROM live WHERE k = o.x)
                           END FROM (VALUES (1)) o(x)",
        )
        .await?
        .collect()
        .await?;
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0)?,
        ScalarValue::Boolean(Some(true))
    );
    assert_eq!(source.counts.reads.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn repeated_calls_do_not_reopen_a_live_input() -> DFResult<()> {
    for (guard, repeated) in [("x = 1", false), ("x > 0", true)] {
        let (ctx, feed, counts) = live_fixture(true)?;
        feed.send(Ok(Some(1))).unwrap();
        feed.send(Ok(Some(2))).unwrap();
        let sql = format!(
            "SELECT CASE WHEN {guard} THEN EXISTS (SELECT 1 FROM live WHERE k = o.x)
                     ELSE false END AS found FROM (VALUES (1), (2)) o(x)"
        );
        let result = tokio::time::timeout(DEADLINE, ctx.sql(&sql).await?.collect())
            .await
            .expect(&sql);
        if repeated {
            let error = result.unwrap_err();
            assert!(error.to_string().contains("unbounded"), "{error}");
        } else {
            datafusion::assert_batches_eq!(
                [
                    "+-------+",
                    "| found |",
                    "+-------+",
                    "| true  |",
                    "| false |",
                    "+-------+"
                ],
                &result?
            );
        }
        assert_eq!(counts.starts.load(Ordering::SeqCst), 1);
        assert_cancelled(&counts).await;
    }
    Ok(())
}

#[tokio::test]
async fn eager_exists_selectors_stop_at_the_first_match() -> DFResult<()> {
    let exists = "EXISTS (SELECT 1 FROM live WHERE k = o.x)";
    for expr in [
        format!("CASE WHEN {exists} THEN 1 ELSE 0 END = 1"),
        format!("CASE {exists} WHEN true THEN 1 ELSE 0 END = 1"),
        format!("COALESCE({exists}, false)"),
        format!("{exists} AND o.x > 0"),
        format!("{exists} OR o.x < 0"),
    ] {
        for active in [true, false] {
            let (ctx, feed, counts) = live_fixture(true)?;
            feed.send(Ok(Some(1))).unwrap();
            let input = if active {
                "(VALUES (1))"
            } else {
                "(SELECT value FROM generate_series(1, 3) WHERE value < 0)"
            };
            let sql = format!("SELECT {expr} AS found FROM {input} o(x)");
            let rows = tokio::time::timeout(DEADLINE, ctx.sql(&sql).await?.collect())
                .await
                .expect(&sql)?;
            if active {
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
                assert_cancelled(&counts).await;
            } else {
                assert!(rows.iter().all(|batch| batch.num_rows() == 0), "{sql}");
            }
            assert_eq!(
                counts.starts.load(Ordering::SeqCst),
                usize::from(active),
                "{sql}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn guarded_live_exists_skips_the_input_or_returns_before_eof() -> DFResult<()> {
    for predicate in ["k = 1", "k = o.k"] {
        for active in [false, true] {
            let (ctx, feed, counts) = live_fixture(true)?;
            feed.send(Ok(Some(1))).unwrap();
            let sql = format!(
                "SELECT CASE WHEN o.active THEN EXISTS (SELECT 1 FROM live WHERE {predicate})
                      ELSE false END AS found
                 FROM (VALUES ({active}, 1)) o(active, k)"
            );
            let frame = ctx.sql(&sql).await?;
            let task = Arc::new(frame.task_ctx());
            let plan = frame.create_physical_plan().await?;
            let mut stream = execute_stream(plan, task)?;
            let row = tokio::time::timeout(DEADLINE, stream.next())
                .await
                .expect(&sql)
                .unwrap()?;
            assert_eq!(
                ScalarValue::try_from_array(row.column(0), 0)?,
                ScalarValue::Boolean(Some(active))
            );
            drop(stream);
            if active {
                assert_cancelled(&counts).await;
            }
            assert_eq!(counts.starts.load(Ordering::SeqCst), usize::from(active));
            assert_eq!(counts.reads.load(Ordering::SeqCst), usize::from(active));
        }
    }
    Ok(())
}

#[tokio::test]
async fn runtime_empty_outer_never_opens_an_independent_live_scalar() -> DFResult<()> {
    use datafusion::datasource::MemTable;

    let (ctx, _feed, counts) = live_fixture(true)?;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "ignored",
        DataType::Int64,
        false,
    )]));
    ctx.register_table(
        "no_rows",
        Arc::new(MemTable::try_new(schema, vec![vec![]])?),
    )?;
    let frame = ctx
        .sql("SELECT (SELECT k FROM live) AS value FROM no_rows")
        .await?;
    let task = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await?;
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(text.contains("ScalarDemandExec"), "{text}");
    let mut stream = execute_stream(plan, task)?;
    assert!(
        tokio::time::timeout(DEADLINE, stream.next())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(counts.starts.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn skipped_correlated_scalar_keeps_an_unbounded_input_unopened() -> DFResult<()> {
    let (ctx, _feed, counts) = live_fixture(true)?;
    let frame = ctx
        .sql(
            "SELECT CASE WHEN o.active THEN (SELECT k FROM live WHERE k = o.k)
         ELSE 7 END AS v FROM (VALUES (false, 1), (false, 2)) o(active, k)",
        )
        .await?;
    let task = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await?;
    let explanation = displayable(plan.as_ref()).indent(false).to_string();
    assert!(explanation.contains("ScalarDemandExec"), "{explanation}");
    assert!(!explanation.contains("ScalarLookupExec"), "{explanation}");
    let mut stream = execute_stream(plan, task)?;
    let row = tokio::time::timeout(DEADLINE, stream.next())
        .await
        .unwrap()
        .unwrap()?;
    assert_eq!(row.num_rows(), 2);
    assert_eq!(
        ScalarValue::try_from_array(row.column(0), 0)?,
        ScalarValue::Int64(Some(7))
    );
    assert_eq!(counts.starts.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn asof_rejects_unbounded_inputs_before_execution() -> DFResult<()> {
    let (ctx, _feed, counts) = live_fixture(true)?;
    for (operand, reason) in [
        ("live r", "AsOfJoinExec requires bounded inputs"),
        (
            "LATERAL (SELECT k FROM live WHERE k < l.k) r",
            "requires a bounded, decorrelatable plan",
        ),
    ] {
        let sql = format!(
            "SELECT r.k FROM (VALUES (10)) l(k)
            ASOF JOIN {operand} MATCH_CONDITION (l.k >= r.k)"
        );
        let err = ctx
            .sql(&sql)
            .await?
            .create_physical_plan()
            .await
            .unwrap_err();
        assert!(err.to_string().contains(reason), "{err}");
        assert_eq!(counts.starts.load(Ordering::SeqCst), 0);
    }
    Ok(())
}
