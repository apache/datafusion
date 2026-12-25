// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Both sides deliver non-empty batches with their ASOF keys already evaluated.
//! Broadcast collects this stream once, so every replay shares the payload,
//! computed keys and any work needed to drop unmatchable right rows.

use std::sync::Arc;
use std::task::{Poll, ready};

use arrow::array::{ArrayRef, BooleanArray};
use arrow::buffer::NullBuffer;
use arrow::compute::FilterBuilder;
use arrow::record_batch::RecordBatch;
use datafusion_common::utils::memory::RecordBatchMemoryCounter;
use datafusion_common::{JoinSide, NullEquality, Result, float_semantics};
use datafusion_execution::memory_pool::MemoryReservation;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr_common::utils::evaluate_expressions_to_arrays;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt, future};

use crate::SendableRecordBatchStream;
use crate::coop::cooperative;
use crate::joins::utils::{OnceFut, matchable_join_keys};
use crate::metrics::{Gauge, Time};

pub(super) type EvaluatedBatchStream = BoxStream<'static, Result<Arc<EvaluatedBatch>>>;

pub(super) struct EvaluatedBatch {
    /// Unique within one input stream, for the processor's comparator cache.
    pub(super) id: usize,
    pub(super) payload: RecordBatch,
    pub(super) keys: Vec<ArrayRef>,
    pub(super) match_key: ArrayRef,
    /// Combined logical validity of all keys. Only the left retains null keys.
    pub(super) matchable: Option<NullBuffer>,
}

impl EvaluatedBatch {
    pub(super) fn num_rows(&self) -> usize {
        self.payload.num_rows()
    }

    pub(super) fn is_matchable(&self, row: usize) -> bool {
        self.matchable
            .as_ref()
            .is_none_or(|valid| valid.is_valid(row))
    }

    fn evaluate(
        id: usize,
        mut payload: RecordBatch,
        side: JoinSide,
        exprs: &[PhysicalExprRef],
    ) -> Result<Option<Arc<Self>>> {
        if payload.num_rows() == 0 {
            return Ok(None);
        }
        let mut keys = evaluate_expressions_to_arrays(exprs, &payload)?;
        let mut matchable = matchable_join_keys(&keys, NullEquality::NullEqualsNothing);
        if side == JoinSide::Right
            && let Some(valid) = matchable.take()
        {
            // The row before the right cursor must always be a candidate.
            if valid.null_count() == payload.num_rows() {
                return Ok(None);
            }
            let valid = BooleanArray::new(valid.into_inner(), None);
            let filter = FilterBuilder::new(&valid).optimize().build();
            payload = filter.filter_record_batch(&payload)?;
            for (expr, key) in exprs.iter().zip(&mut keys) {
                // Reuse filtered payload columns instead of retaining two copies.
                *key = match expr.downcast_ref::<Column>() {
                    Some(column) => Arc::clone(payload.column(column.index())),
                    None => filter.filter(key.as_ref())?,
                };
            }
        }
        // SQL treats signed zero as equal, unlike Arrow's ordering comparator.
        let match_key =
            float_semantics::normalize(keys.pop().expect("match key is last"));
        Ok(Some(Arc::new(Self {
            id,
            payload,
            keys,
            match_key,
            matchable,
        })))
    }
}

pub(super) fn evaluate_stream<'a>(
    input: SendableRecordBatchStream,
    side: JoinSide,
    keys: impl Iterator<Item = &'a PhysicalExprRef>,
    match_key: &'a PhysicalExprRef,
    elapsed_compute: &Time,
) -> EvaluatedBatchStream {
    let exprs = keys.chain([match_key]).cloned().collect::<Vec<_>>();
    let elapsed_compute = elapsed_compute.clone();
    input
        .enumerate()
        .filter_map(move |(id, batch)| {
            let _timer = elapsed_compute.timer();
            let evaluated =
                batch.and_then(|batch| EvaluatedBatch::evaluate(id, batch, side, &exprs));
            future::ready(evaluated.transpose())
        })
        .boxed()
}

pub(super) struct BroadcastRightInput {
    batches: Vec<Arc<EvaluatedBatch>>,
    _reservation: MemoryReservation,
}

impl BroadcastRightInput {
    pub(super) async fn collect(
        mut input: EvaluatedBatchStream,
        reservation: MemoryReservation,
        build_mem_used: Gauge,
    ) -> Result<Self> {
        let mut batches = Vec::new();
        let mut counter = RecordBatchMemoryCounter::new();
        while let Some(batch) = input.try_next().await? {
            // Computed keys can own buffers or share them with the payload.
            let mut bytes = counter.count_batch(&batch.payload);
            for key in batch.keys.iter().chain([&batch.match_key]) {
                bytes += counter.count_array(key.as_ref());
            }
            reservation.try_grow(bytes)?;
            build_mem_used.add(bytes);
            batches.push(batch);
        }
        Ok(Self {
            batches,
            _reservation: reservation,
        })
    }

    pub(super) fn replay(mut input: OnceFut<Self>) -> EvaluatedBatchStream {
        // Keep the reservation alive even at EOF, when the cursor can still
        // match the last right row. Each partition advances independently.
        let mut next_batch = 0;
        let mut yielded = false;
        let replay = stream::poll_fn(move |cx| {
            let right = ready!(input.get(cx))?;
            // The partition that completes the input wakes the others. Yield
            // before joining so a partition queued on this worker can run.
            if !yielded {
                yielded = true;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let batch = right.batches.get(next_batch).cloned();
            next_batch += 1;
            Poll::Ready(batch.map(Ok))
        });
        cooperative(replay).boxed()
    }
}
