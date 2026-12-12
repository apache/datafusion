// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;

type Request = (i64, i64, Option<i64>, Option<i64>);

fn requests(rows: &[Request]) -> Result<RecordBatch> {
    let column = |value: fn(&Request) -> Option<i64>| {
        Arc::new(Int64Array::from_iter(rows.iter().map(value))) as ArrayRef
    };
    Ok(RecordBatch::try_from_iter([
        ("key", column(|r| Some(r.0))),
        ("ts", column(|r| Some(r.1))),
        ("lo", column(|r| r.2)),
        ("hi", column(|r| r.3)),
    ])?)
}

fn interval_join(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    [time, lower, upper]: [Operator; 3],
) -> Result<Arc<AsOfJoinExec>> {
    let col = |name, index| Arc::new(PhysicalColumn::new(name, index));
    let join = AsOfJoinExec::try_new(
        left,
        right,
        vec![(col("key", 0), col("key", 0))],
        AsOfMatchExpr::new(col("ts", 1), time, col("ts", 1)),
        Some(vec![5, 6]),
    )?
    .with_bounds(Arc::from([
        AsOfMatchExpr::new(col("lo", 2), Operator::LtEq, col("v", 2)),
        AsOfMatchExpr::new(col("hi", 3), upper, col("v", 2)),
        AsOfMatchExpr::new(col("lo", 2), lower, col("v", 2)),
        AsOfMatchExpr::new(col("hi", 3), Operator::GtEq, col("v", 2)),
    ]))?;
    Ok(Arc::new(join))
}

#[tokio::test]
async fn asof_interval_keeps_the_earlier_eligible_reading() -> Result<()> {
    let left = requests(&[(1, 10, Some(3), Some(5))])?;
    let right =
        ordered_input(&[(Some(1), Some(8), Some(3)), (Some(1), Some(9), Some(2))])?;
    let join = interval_join(
        TestMemoryExec::try_new_exec(&[vec![left.clone()]], left.schema(), None)?,
        Arc::clone(&right) as _,
        [Operator::GtEq, Operator::LtEq, Operator::Gt],
    )?;
    let stale = TestMemoryExec::try_new_exec(
        &[vec![left]],
        join.left.schema(),
        Some(vec![0, 1, 2]),
    )?;
    let recompute = || ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
    assert!(
        Arc::clone(&join)
            .replace_children(vec![stale, right], recompute())
            .is_err()
    );
    let children = join.children().into_iter().cloned().collect();
    let rebuilt = join.replace_children(children, recompute())?;
    let batches = collect(rebuilt, Arc::new(TaskContext::default())).await?;
    assert_eq!(batches[0].column(1).as_primitive::<Int64Type>().value(0), 3);
    Ok(())
}

#[tokio::test]
async fn asof_interval_reuses_an_existing_broadcast() -> Result<()> {
    let left = requests(&[(1, 10, Some(3), Some(5))])?;
    let right =
        ordered_input(&[(Some(1), Some(8), Some(3)), (Some(1), Some(9), Some(2))])?;
    let join = interval_join(
        TestMemoryExec::try_new_exec(&[vec![left.clone()]], left.schema(), None)?,
        right,
        [Operator::GtEq, Operator::LtEq, Operator::Gt],
    )?;
    let bounds = Arc::clone(&join.bounds);
    let join = Arc::try_unwrap(join)
        .unwrap()
        .with_bound(Some(bounds[1].clone()))?;
    let ctx = Arc::new(TaskContext::default());
    let first = join
        .execute(0, Arc::clone(&ctx))?
        .try_next()
        .await?
        .unwrap();
    assert_eq!(first.column(1).as_primitive::<Int64Type>().value(0), 2);
    let join = join.with_bounds(bounds)?;
    let second = join.execute(0, ctx)?.try_next().await?.unwrap();
    assert_eq!(second.column(1).as_primitive::<Int64Type>().value(0), 3);
    Ok(())
}

#[tokio::test]
async fn asof_interval_lookahead_defers_key_errors() -> Result<()> {
    let batch = RecordBatch::try_from_iter([
        (
            "key",
            Arc::new(StringArray::from(vec!["1", "1", "invalid"])) as ArrayRef,
        ),
        ("ts", Arc::new(Int64Array::from(vec![8, 12, 13]))),
        ("v", Arc::new(Int64Array::from(vec![3, 2, 3]))),
    ])?;
    let right = TestMemoryExec::try_new_exec(
        &[vec![batch.slice(0, 2), batch.slice(2, 1)]],
        batch.schema(),
        None,
    )?;
    let col = |name, index| Arc::new(PhysicalColumn::new(name, index));
    for time in [10, 14] {
        let left = requests(&[(1, time, Some(3), Some(5))])?;
        let key = Arc::new(CastExpr::new(col("key", 0), DataType::Int64, None));
        let join = AsOfJoinExec::try_new(
            TestMemoryExec::try_new_exec(&[vec![left.clone()]], left.schema(), None)?,
            Arc::clone(&right) as _,
            vec![(col("key", 0), key)],
            AsOfMatchExpr::new(col("ts", 1), Operator::GtEq, col("ts", 1)),
            Some(vec![6]),
        )?
        .with_bounds(Arc::from([
            AsOfMatchExpr::new(col("lo", 2), Operator::LtEq, col("v", 2)),
            AsOfMatchExpr::new(col("hi", 3), Operator::Gt, col("v", 2)),
        ]))?;
        let result = collect(Arc::new(join), Arc::new(TaskContext::default())).await;
        if time == 10 {
            assert_eq!(result?[0].column(0).as_primitive::<Int64Type>().value(0), 3);
        } else {
            assert!(result.unwrap_err().to_string().contains("invalid"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn asof_intervals_match_a_scan_in_both_directions() -> Result<()> {
    use Operator::{Gt, GtEq, Lt, LtEq};
    use rand::prelude::*;
    let values = [None, Some(-1), Some(0), Some(1)];
    for time in [Gt, GtEq, Lt, LtEq] {
        let ts = |t: i64| if matches!(time, Gt | GtEq) { t } else { -t };
        let mut observations = Vec::new();
        let mut probes = Vec::new();
        for key in 0..64 {
            for (i, t) in [1, 2, 2].into_iter().enumerate() {
                let value = values[(key as usize >> (i * 2)) & 3];
                observations.push((Some(key), Some(ts(t)), value));
            }
            for t in 1..=3 {
                for lo in values {
                    for hi in values {
                        probes.push((key, ts(t), lo, hi));
                    }
                }
            }
        }
        let mut rng = StdRng::seed_from_u64(41912);
        for t in 0..256 {
            observations.push((
                Some(65),
                Some(ts(t / 2)),
                Some(rng.random_range(-50..=50)),
            ));
            probes.push((
                65,
                ts(t / 2),
                Some(rng.random_range(-50..=50)),
                Some(rng.random_range(-50..=50)),
            ));
        }
        let batch = requests(&probes)?;
        let left =
            TestMemoryExec::try_new_exec(&[vec![batch.clone()]], batch.schema(), None)?;
        let right = ordered_input(&observations)?;
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(7)),
        );
        for (low, high) in [(Lt, Gt), (Lt, GtEq), (LtEq, Gt), (LtEq, GtEq)] {
            let join = interval_join(
                Arc::clone(&left) as _,
                Arc::clone(&right) as _,
                [time, low, high],
            )?;
            let batches = collect(join, Arc::clone(&context)).await?;
            let actual = batches.iter().flat_map(|batch| {
                let column = |i| batch.column(i).as_primitive::<Int64Type>().iter();
                column(0).zip(column(1))
            });
            let expected = probes.iter().map(|&(key, t, lo, hi)| {
                observations
                    .iter()
                    .rev()
                    .find_map(|&(k, s, v)| {
                        let (s, v) = (s?, v?);
                        (key == k?
                            && match time {
                                Gt => t > s,
                                GtEq => t >= s,
                                Lt => t < s,
                                _ => t <= s,
                            }
                            && (lo? < v || low == LtEq && lo? == v)
                            && (hi? > v || high == GtEq && hi? == v))
                            .then_some((Some(s), Some(v)))
                    })
                    .unwrap_or_default()
            });
            let actual: Vec<_> = actual.collect();
            assert_eq!(actual.len(), probes.len());
            for (i, (got, want)) in actual.iter().zip(expected).enumerate() {
                assert_eq!(*got, want, "request {i}: {time}, {low}, {high}");
            }
            assert_eq!(context.memory_pool().reserved(), 0);
        }
    }
    Ok(())
}

#[tokio::test]
async fn asof_interval_reservations_follow_the_group() -> Result<()> {
    let probes = requests(&[(1, 128, Some(0), Some(10)), (2, 128, Some(0), Some(10))])?;
    let left =
        TestMemoryExec::try_new_exec(&[vec![probes.clone()]], probes.schema(), None)?;
    let right = ordered_input(
        &(0..128)
            .map(|i| (Some(1), Some(i), Some(i)))
            .collect::<Vec<_>>(),
    )?;
    let join = || {
        interval_join(
            Arc::clone(&left) as _,
            Arc::clone(&right) as _,
            [Operator::GtEq, Operator::LtEq, Operator::Gt],
        )
    };
    let context = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(1)),
    );
    let exec = join()?;
    let mut stream = exec.execute(0, Arc::clone(&context))?;
    let first = stream.try_next().await?.unwrap();
    assert_eq!(first.column(1).as_primitive::<Int64Type>().value(0), 9);
    let metrics = exec.metrics().unwrap();
    let peak = |name| metrics.sum_by_name(name).unwrap().as_usize();
    let build = peak("build_mem_used");
    let cursor = RecordBatchMemoryCounter::new().count_batch(&probes);
    let scratch = peak("interval_sort_mem_used");
    let index = peak("candidate_mem_used");
    assert_eq!(peak("cursor_mem_used"), cursor);
    assert!(scratch > 0 && index > 0);
    assert_eq!(context.memory_pool().reserved(), build + cursor + index);
    let second = stream.try_next().await?.unwrap();
    assert!(second.column(0).is_null(0));
    assert_eq!(context.memory_pool().reserved(), build + cursor);
    assert!(stream.try_next().await?.is_none());
    assert_eq!(context.memory_pool().reserved(), build);
    drop((stream, exec));
    assert_eq!(context.memory_pool().reserved(), 0);
    for budget in [scratch - 1, scratch + index - 1] {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(build + cursor + budget, 1.0)
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        let plan = join()?;
        let mut stream = plan.execute(0, Arc::clone(&context))?;
        let err = stream.try_next().await.unwrap_err();
        assert!(err.to_string().contains("AsOfJoinCandidates"), "{err}");
        let retained = plan
            .metrics()
            .unwrap()
            .sum_by_name("build_mem_used")
            .unwrap()
            .as_usize();
        assert_eq!(context.memory_pool().reserved(), retained);
        drop((plan, stream));
        assert_eq!(context.memory_pool().reserved(), 0);
    }
    Ok(())
}

#[tokio::test]
async fn asof_interval_holds_pending_left_batches() -> Result<()> {
    use crate::test::exec::BarrierExec;

    let a = requests(&[(1, 10, Some(3), Some(5))])?;
    let b = requests(&[(1, 11, Some(2), Some(4))])?;
    let mut counter = RecordBatchMemoryCounter::new();
    let retained = counter.count_batch(&a) + counter.count_batch(&b);
    let schema = a.schema();
    let left = Arc::new(
        BarrierExec::new(vec![vec![a, b]], schema)
            .without_start_barrier()
            .with_finish_barrier(),
    );
    let right =
        ordered_input(&[(Some(1), Some(8), Some(3)), (Some(1), Some(9), Some(2))])?;
    let join = interval_join(
        Arc::clone(&left) as _,
        right,
        [Operator::GtEq, Operator::LtEq, Operator::Gt],
    )?;
    let ctx = Arc::new(TaskContext::default());
    let mut stream = join.execute(0, Arc::clone(&ctx))?;
    while !left.is_finish_barrier_reached() {
        tokio::task::yield_now().await;
    }
    assert!(futures::poll!(stream.next()).is_pending());
    let metrics = join.metrics().unwrap();
    let peak = |name| metrics.sum_by_name(name).unwrap().as_usize();
    assert_eq!(peak("cursor_mem_used"), retained);
    assert_eq!(
        ctx.memory_pool().reserved(),
        retained + peak("build_mem_used") + peak("candidate_mem_used")
    );
    left.wait_finish().await;
    let output = stream.try_next().await?.unwrap();
    assert_eq!(
        output.column(1).as_primitive::<Int64Type>().values(),
        &[3, 2]
    );
    drop((join, stream));
    assert_eq!(ctx.memory_pool().reserved(), 0);
    Ok(())
}

#[tokio::test]
async fn asof_interval_survives_a_cancelled_build_participant() -> Result<()> {
    use crate::streaming::{PartitionStream, StreamingTableExec};
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use tokio::sync::Notify;

    #[derive(Debug)]
    struct DelayedInput {
        schema: SchemaRef,
        calls: AtomicUsize,
        release: Arc<Notify>,
        batch: RecordBatch,
    }
    impl PartitionStream for DelayedInput {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }
        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            self.calls.fetch_add(1, SeqCst);
            let release = Arc::clone(&self.release);
            let batch = self.batch.clone();
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream::once(async move {
                    release.notified().await;
                    Ok(batch)
                }),
            ))
        }
    }

    for cancel_starter in [false, true] {
        let ctx = Arc::new(TaskContext::default());
        let batch = requests(&[(1, 10, Some(3), Some(5))])?;
        let cursor = RecordBatchMemoryCounter::new().count_batch(&batch);
        let left = TestMemoryExec::try_new_exec(
            &[vec![batch.clone()], vec![batch.clone()], vec![]],
            batch.schema(),
            None,
        )?;
        let batch = RecordBatch::try_from_iter([
            ("key", Arc::new(Int64Array::from(vec![1, 1])) as ArrayRef),
            ("ts", Arc::new(Int64Array::from(vec![8, 9]))),
            ("v", Arc::new(Int64Array::from(vec![3, 2]))),
        ])?;
        let source = Arc::new(DelayedInput {
            schema: batch.schema(),
            calls: AtomicUsize::new(0),
            release: Arc::default(),
            batch,
        });
        let right = StreamingTableExec::try_new(
            Arc::clone(&source.schema),
            vec![Arc::clone(&source) as _],
            None,
            [],
            false,
            None,
        )?;
        let exec = interval_join(
            left,
            Arc::new(right),
            [Operator::GtEq, Operator::LtEq, Operator::Gt],
        )?;
        let mut a = exec.execute(0, Arc::clone(&ctx))?;
        let mut b = exec.execute(1, Arc::clone(&ctx))?;
        let mut idle = exec.execute(2, Arc::clone(&ctx))?;
        assert!(idle.try_next().await?.is_none());
        assert_eq!(source.calls.load(SeqCst), 0);
        assert!(futures::poll!(a.next()).is_pending());
        assert!(futures::poll!(b.next()).is_pending());
        assert_eq!(ctx.memory_pool().reserved(), 2 * cursor);
        let mut survivor = if cancel_starter {
            drop(a);
            b
        } else {
            drop(b);
            a
        };
        assert_eq!(ctx.memory_pool().reserved(), cursor);
        source.release.notify_one();
        let result = survivor.try_next().await?.unwrap();
        assert_eq!(result.column(1).as_primitive::<Int64Type>().value(0), 3);
        assert!(survivor.try_next().await?.is_none());
        assert_eq!(source.calls.load(SeqCst), 1);
        drop((idle, survivor, exec));
        assert_eq!(ctx.memory_pool().reserved(), 0);
    }
    Ok(())
}
