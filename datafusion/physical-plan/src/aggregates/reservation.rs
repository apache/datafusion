// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Memory accounting shared by the grouped aggregation streams.

use datafusion_common::Result;
use datafusion_execution::memory_pool::MemoryReservation;

use crate::metrics::{ExecutionPlanMetricsSet, Gauge, MetricBuilder};

/// A [`MemoryReservation`] that records its largest size in the
/// `peak_mem_used` metric.
///
/// Only successful reservations are recorded.
pub(super) struct AggregateReservation {
    reservation: MemoryReservation,
    peak_mem_used: Gauge,
}

impl AggregateReservation {
    /// Wraps `reservation` and registers `peak_mem_used` for `partition`.
    pub(super) fn new(
        reservation: MemoryReservation,
        metrics: &ExecutionPlanMetricsSet,
        partition: usize,
    ) -> Self {
        let peak_mem_used =
            MetricBuilder::new(metrics).peak_memory_usage("peak_mem_used", partition);
        Self {
            reservation,
            peak_mem_used,
        }
    }

    pub(super) fn try_grow(&self, capacity: usize) -> Result<()> {
        self.reservation.try_grow(capacity)?;
        self.record_peak();
        Ok(())
    }

    pub(super) fn try_resize(&self, capacity: usize) -> Result<()> {
        self.reservation.try_resize(capacity)?;
        self.record_peak();
        Ok(())
    }

    pub(super) fn try_shrink(&self, capacity: usize) -> Result<()> {
        self.reservation.try_shrink(capacity)?;
        Ok(())
    }

    pub(super) fn free(&self) {
        self.reservation.free();
    }

    /// An empty sibling that records into the same metric, for a later phase of
    /// the same operator. Registering the metric again would double count it.
    pub(super) fn new_empty(&self) -> Self {
        Self {
            reservation: self.reservation.new_empty(),
            peak_mem_used: self.peak_mem_used.clone(),
        }
    }

    /// An empty sibling whose size is not recorded in `peak_mem_used`.
    pub(super) fn new_empty_untracked(&self) -> MemoryReservation {
        self.reservation.new_empty()
    }

    fn record_peak(&self) {
        self.peak_mem_used.set_max(self.reservation.size());
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion_execution::TaskContext;
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::memory_pool::{
        GreedyMemoryPool, MemoryPool, PeakRecordingPool,
    };
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_functions_aggregate::sum::sum_udaf;
    use datafusion_physical_expr::PhysicalSortExpr;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::col;
    use datafusion_physical_expr_common::sort_expr::LexOrdering;

    use super::super::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use super::*;
    use crate::ExecutionPlan;
    use crate::common::collect;
    use crate::test::TestMemoryExec;

    /// How the input is ordered relative to the group keys `(a, b)`.
    #[derive(Clone, Copy, Debug)]
    enum Clustering {
        None,
        Partial,
        Full,
    }

    /// Builds `SUM(v) GROUP BY a, b` in `mode`, over input declared sorted as
    /// `clustering` requires.
    fn aggregate(mode: AggregateMode, clustering: Clustering) -> Result<AggregateExec> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let group_by = PhysicalGroupBy::new_single(vec![
            (col("a", &schema)?, "a".to_string()),
            (col("b", &schema)?, "b".to_string()),
        ]);
        let aggregates = vec![Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum")
                .build()?,
        )];

        // Modes other than `Partial` and `Single` read partial states.
        let (input_schema, group_by) = match mode {
            AggregateMode::Partial | AggregateMode::Single => {
                (Arc::clone(&schema), group_by)
            }
            _ => {
                let empty =
                    TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
                let partial = AggregateExec::try_new(
                    AggregateMode::Partial,
                    group_by.clone(),
                    aggregates.clone(),
                    vec![None],
                    empty,
                    Arc::clone(&schema),
                )?;
                (partial.schema(), group_by.as_final())
            }
        };

        // Under partial clustering all rows share `a`, so no group completes
        // before the input ends and the groups accumulate.
        let batches = (0..16)
            .map(|i| {
                let b: ArrayRef =
                    Arc::new(Int64Array::from_iter_values(i * 1024..(i + 1) * 1024));
                let a: ArrayRef = match clustering {
                    Clustering::Partial => Arc::new(Int64Array::from(vec![0; 1024])),
                    _ => Arc::clone(&b),
                };
                RecordBatch::try_new(
                    Arc::clone(&input_schema),
                    vec![a, Arc::clone(&b), b],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let sort_keys: &[&str] = match clustering {
            Clustering::None => &[],
            Clustering::Partial => &["a"],
            Clustering::Full => &["a", "b"],
        };
        let ordering = sort_keys
            .iter()
            .map(|key| Ok(PhysicalSortExpr::new_default(col(key, &input_schema)?)))
            .collect::<Result<Vec<_>>>()?;
        let mut input =
            TestMemoryExec::try_new(&[batches], Arc::clone(&input_schema), None)?;
        if let Some(ordering) = LexOrdering::new(ordering) {
            input = input.try_with_sort_information(vec![ordering])?;
        }

        AggregateExec::try_new(
            mode,
            group_by,
            aggregates,
            vec![None],
            Arc::new(TestMemoryExec::update_cache(&Arc::new(input))),
            schema,
        )
    }

    /// Runs `plan` and returns the pool's peak and the plan's `peak_mem_used`,
    /// which must be registered exactly once.
    async fn run(plan: Arc<AggregateExec>, limit: usize) -> Result<(usize, usize)> {
        let pool = Arc::new(PeakRecordingPool::new(Arc::new(GreedyMemoryPool::new(
            limit,
        ))));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
            .build_arc()?;
        let context = TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(1024))
            .with_runtime(runtime);
        collect(plan.execute(0, Arc::new(context))?).await?;

        let metrics = plan.metrics().unwrap();
        let registered = metrics
            .iter()
            .filter(|metric| metric.value().name() == "peak_mem_used")
            .count();
        assert_eq!(registered, 1);
        let peak = metrics.sum_by_name("peak_mem_used").unwrap().as_usize();
        Ok((pool.peak_reserved(), peak))
    }

    #[tokio::test]
    async fn every_grouped_stream_reports_peak_mem_used() -> Result<()> {
        use AggregateMode::*;
        use Clustering::{Full, Partial as PartiallyClustered};

        // One case per hash and clustered stream.
        for (mode, clustering) in [
            (Partial, Clustering::None),
            (PartialReduce, Clustering::None),
            (FinalPartitioned, Clustering::None),
            (Single, Clustering::None),
            (Partial, PartiallyClustered),
            (Partial, Full),
            (FinalPartitioned, PartiallyClustered),
            (FinalPartitioned, Full),
            (Single, PartiallyClustered),
            (Single, Full),
        ] {
            let plan = Arc::new(aggregate(mode, clustering)?);
            let (pool_peak, peak) = run(plan, usize::MAX).await?;
            assert!(peak > 0, "{mode:?} {clustering:?}");
            assert_eq!(peak, pool_peak, "{mode:?} {clustering:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn spilling_streams_report_peak_mem_used_once() -> Result<()> {
        use AggregateMode::*;

        // Every stream that spills and replays.
        for (mode, clustering) in [
            (FinalPartitioned, Clustering::None),
            (Single, Clustering::None),
            (FinalPartitioned, Clustering::Partial),
            (Single, Clustering::Partial),
        ] {
            let (unlimited, _) =
                run(Arc::new(aggregate(mode, clustering)?), usize::MAX).await?;
            let limit = unlimited / 2;
            let plan = Arc::new(aggregate(mode, clustering)?);
            let (pool_peak, peak) = run(Arc::clone(&plan), limit).await?;

            let spills = plan.metrics().unwrap().spill_count().unwrap();
            assert!(spills > 0, "{mode:?} {clustering:?} did not spill");
            // The pool also holds the merge buffers during replay, which are
            // not part of the aggregation's own reservation.
            assert!(peak > 0 && peak <= pool_peak, "{mode:?} {clustering:?}");
        }
        Ok(())
    }
}
