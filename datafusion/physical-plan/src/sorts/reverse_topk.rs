// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::array::{RecordBatch, UInt64Array};
use arrow::compute::take_record_batch;
use datafusion_common::utils::memory::RecordBatchMemoryTracker;
use datafusion_common::{DataFusionError, Result, internal_datafusion_err};
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::spill_file::SpillFile;
use futures::{StreamExt, TryStreamExt, stream};
use std::{collections::VecDeque, sync::Arc};

use crate::SendableRecordBatchStream;
use crate::coop::cooperative;
use crate::limit::LimitStream;
use crate::metrics::BaselineMetrics;
use crate::spill::{
    gc_columns, in_progress_spill_file::InProgressSpillFile, spill_manager::SpillManager,
};
use crate::stream::RecordBatchStreamAdapter;

/// If the input is already sorted in the inverse order, its winning rows
/// are a suffix. Keep that suffix without evaluating keys or comparing rows.
/// In-memory batches and spill runs are each ordered chronologically.
pub(super) struct ReverseTopK {
    fetch: usize,
    batch_size: usize,
    rows: usize,
    batches: VecDeque<RecordBatch>,
    runs: VecDeque<(usize, Arc<dyn SpillFile>)>,
    spill: SpillManager,
    reservation: MemoryReservation,
    memory: RecordBatchMemoryTracker,
    metrics: BaselineMetrics,
}

impl ReverseTopK {
    pub(super) fn new(
        fetch: usize,
        batch_size: usize,
        partition: usize,
        spill: SpillManager,
        metrics: BaselineMetrics,
    ) -> Self {
        let reservation = MemoryConsumer::new(format!("ReverseTopK[{partition}]"))
            .with_can_spill(spill.env().disk_manager.tmp_files_enabled())
            .register(&spill.env().memory_pool);
        Self {
            fetch,
            batch_size,
            rows: 0,
            batches: VecDeque::new(),
            runs: VecDeque::new(),
            spill,
            reservation,
            memory: RecordBatchMemoryTracker::new(),
            metrics,
        }
    }

    pub(super) async fn insert(&mut self, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let batch = if rows > self.fetch {
            batch.slice(rows - self.fetch, self.fetch)
        } else {
            batch
        };
        if batch.num_rows() <= self.batch_size {
            return self.insert_chunk(batch).await;
        }
        for start in (0..batch.num_rows()).step_by(self.batch_size) {
            let len = (batch.num_rows() - start).min(self.batch_size);
            self.insert_chunk(batch.slice(start, len)).await?;
        }
        Ok(())
    }

    async fn insert_chunk(&mut self, mut batch: RecordBatch) -> Result<()> {
        // A partially needed oldest block can remain until the final limit.
        let keep = self.fetch - batch.num_rows();
        while let Some((rows, _)) = self.runs.front() {
            if self.rows - rows < keep {
                break;
            }
            self.rows -= rows;
            self.runs.pop_front();
        }
        if self.runs.is_empty() {
            while let Some(first) = self.batches.front() {
                if self.rows - first.num_rows() < keep {
                    break;
                }
                let first = self.batches.pop_front().unwrap();
                self.rows -= first.num_rows();
                self.release(&first);
            }
        }
        if let Err(error) = self.reserve(&batch) {
            if !matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)) {
                return Err(error);
            }
            // Arrow slices can pin a large allocation even when only a few rows
            // are needed. Materialize just this chunk before evicting live data
            // or giving up. Take alone still shares view and dictionary buffers.
            batch = {
                let _timer = self.metrics.elapsed_compute().timer();
                let indices = UInt64Array::from_iter_values(0..batch.num_rows() as u64);
                let compact = take_record_batch(&batch, &indices)?;
                let columns: Vec<_> = (0..compact.num_columns()).collect();
                gc_columns(&compact, &columns)?
            };
            if let Err(error) = self.reserve(&batch) {
                if !matches!(error.find_root(), DataFusionError::ResourcesExhausted(_))
                    || self.batches.is_empty()
                    || !self.spill.env().disk_manager.tmp_files_enabled()
                {
                    return Err(error);
                }
                self.spill_batches().await?;
                self.reserve(&batch)?;
            }
        }
        self.rows = self.rows.checked_add(batch.num_rows()).ok_or_else(|| {
            internal_datafusion_err!("ReverseTopK retained row count overflow")
        })?;
        self.batches.push_back(batch);
        Ok(())
    }

    fn reserve(&mut self, batch: &RecordBatch) -> Result<()> {
        let bytes = self.memory.count_batch_with_array_overhead(batch);
        if let Err(error) = self.reservation.try_grow(bytes) {
            self.memory.uncount_batch_with_array_overhead(batch);
            return Err(error);
        }
        Ok(())
    }

    fn release(&mut self, batch: &RecordBatch) {
        self.reservation
            .shrink(self.memory.uncount_batch_with_array_overhead(batch));
    }

    async fn spill_batches(&mut self) -> Result<()> {
        let mut file = self.spill.create_in_progress_file("ReverseTopK")?;
        let rows = match self.write_run(&mut file).await {
            Ok(rows) => rows,
            Err(error) => {
                let _ = file.abort_async().await;
                return Err(error);
            }
        };
        let file = file.finish_async().await?.ok_or_else(|| {
            internal_datafusion_err!("ReverseTopK nonempty run produced no spill file")
        })?;
        self.runs.push_back((rows, file));
        Ok(())
    }

    async fn write_run(&mut self, file: &mut InProgressSpillFile) -> Result<usize> {
        let mut rows = 0;
        while let Some(batch) = self.batches.pop_back() {
            rows += batch.num_rows();
            let reversed = self.reverse_batch(&batch)?;
            file.append_batch_async(&reversed).await?;
            self.release(&batch);
        }
        Ok(rows)
    }

    pub(super) fn finish(mut self) -> SendableRecordBatchStream {
        let metrics = self.metrics.clone();
        let schema = Arc::clone(self.spill.schema());
        let fetch = self.fetch;
        let runs = std::mem::take(&mut self.runs);
        let spill = self.spill.clone();
        let memory = stream::poll_fn(move |_| {
            let Some(batch) = self.batches.pop_back() else {
                return std::task::Poll::Ready(None);
            };
            let reversed = self.reverse_batch(&batch);
            self.release(&batch);
            std::task::Poll::Ready(Some(reversed))
        });
        let spilled = stream::iter(
            runs.into_iter()
                .rev()
                .map(move |(_, file)| spill.read_spill_as_stream_unbuffered(file, None)),
        )
        .try_flatten();
        let output = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            cooperative(memory.chain(spilled)),
        ));
        Box::pin(LimitStream::new(output, 0, Some(fetch), metrics))
    }

    fn reverse_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let _timer = self.metrics.elapsed_compute().timer();
        let indices = UInt64Array::from_iter_values((0..batch.num_rows() as u64).rev());
        Ok(take_record_batch(batch, &indices)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::collect;
    use crate::metrics::{ExecutionPlanMetricsSet, SpillMetrics};
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;

    #[rstest::rstest]
    #[case::small(20, 257, 16_384, false)]
    #[case::split_batches(2_001, 512, 16_384, false)]
    #[case::spill_and_evict(20_001, 1_001, 4_096, true)]
    #[case::spill_and_retain(2_001, 4_001, 4_096, true)]
    #[tokio::test]
    async fn suffix_matches_full_reverse(
        #[case] rows: usize,
        #[case] fetch: usize,
        #[case] budget: usize,
        #[case] expect_spill: bool,
    ) -> Result<()> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(budget, 1.0)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
            )
            .build_arc()?;
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let metrics = ExecutionPlanMetricsSet::new();
        let spill = SpillManager::new(
            Arc::clone(&runtime),
            SpillMetrics::new(&metrics, 0),
            Arc::clone(&schema),
        );
        let mut topk =
            ReverseTopK::new(fetch, 127, 0, spill, BaselineMetrics::new(&metrics, 0));
        let mut offset = 0;
        while offset < rows {
            let len = (1 + (offset * 47 % 213)).min(rows - offset);
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from_iter_values(
                    (offset..offset + len).map(|v| v as i64),
                ))],
            )?;
            topk.insert(batch).await?;
            assert!(runtime.memory_pool.reserved() <= budget);
            offset += len;
        }
        let output = collect(topk.finish()).await?;
        assert!(output.iter().all(|batch| batch.num_rows() <= 127));
        let output: Vec<_> = output
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(
            output,
            (0..rows as i64).rev().take(fetch).collect::<Vec<_>>()
        );
        assert_eq!(
            metrics.clone_inner().spill_count().unwrap_or(0) > 0,
            expect_spill
        );
        assert_eq!(runtime.memory_pool.reserved(), 0);
        assert_eq!(runtime.disk_manager.used_disk_space(), 0);
        Ok(())
    }
}
