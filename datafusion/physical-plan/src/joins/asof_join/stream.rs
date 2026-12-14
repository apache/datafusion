// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion_common::{JoinSide, internal_err};
use datafusion_execution::async_try_stream;
use futures::TryStreamExt;

use crate::SendableRecordBatchStream;
use crate::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, Gauge, MetricBuilder};
use crate::stream::{ObservedStream, RecordBatchStreamAdapter};

use super::asof_processor::{AsOfProcessor, JoinStep};
use super::exec::BroadcastRightInput;

#[derive(Clone)]
pub(super) struct AsOfJoinMetrics {
    /// Standard output-row and elapsed-compute metrics.
    baseline: BaselineMetrics,
    /// Peak bytes retained for the shared right input.
    ///
    /// `peak_memory_usage` records this as `MetricValue::PeakMemoryUsage`; `Gauge`
    /// is the handle used to update that metric.
    pub(super) build_mem_used: Gauge,
}

impl AsOfJoinMetrics {
    pub(super) fn new(partition: usize, metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            baseline: BaselineMetrics::new(metrics, partition),
            build_mem_used: MetricBuilder::new(metrics)
                .peak_memory_usage("build_mem_used", partition),
        }
    }
}

/// Supplies input and observes output for one partition's synchronous processor.
pub(super) struct AsOfJoinStream {
    pub(super) schema: SchemaRef,
    pub(super) left: SendableRecordBatchStream,
    pub(super) right: SendableRecordBatchStream,
    pub(super) processor: AsOfProcessor,
    /// Retains the shared right batches and their memory reservation.
    pub(super) _right_input: Arc<BroadcastRightInput>,
    pub(super) metrics: AsOfJoinMetrics,
}

impl AsOfJoinStream {
    pub(super) fn into_stream(self) -> SendableRecordBatchStream {
        let Self {
            schema,
            mut left,
            mut right,
            mut processor,
            _right_input: right_input,
            metrics,
        } = self;
        let baseline = metrics.baseline.clone();
        let stream = async_try_stream(|mut emitter| async move {
            loop {
                let step = {
                    let _timer = metrics.baseline.elapsed_compute().timer();
                    processor.next_output_batch()?
                };
                match step {
                    JoinStep::NeedInput(side) => {
                        let batch = match side {
                            JoinSide::Left => left.try_next().await?,
                            JoinSide::Right => right.try_next().await?,
                            JoinSide::None => {
                                return internal_err!(
                                    "AsOfProcessor requested input without a side"
                                );
                            }
                        };
                        let _timer = metrics.baseline.elapsed_compute().timer();
                        processor.push_batch(side, batch)?;
                    }
                    JoinStep::Output(batch) => emitter.emit(batch).await,
                    JoinStep::Finished => break,
                }
            }
            drop(right_input);
            Ok(())
        });
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, stream));
        Box::pin(ObservedStream::new(stream, baseline, None))
    }
}
