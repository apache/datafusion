// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::datatypes::SchemaRef;
use datafusion_common::{JoinSide, internal_err};
use datafusion_execution::async_try_stream;
use futures::TryStreamExt;

use crate::SendableRecordBatchStream;
use crate::metrics::BaselineMetrics;
use crate::stream::{ObservedStream, RecordBatchStreamAdapter};

use super::asof_processor::{AsOfProcessor, JoinStep};
use super::input::EvaluatedBatchStream;

/// Supplies input and observes output for one partition's synchronous processor.
pub(super) struct AsOfJoinStream {
    pub(super) schema: SchemaRef,
    pub(super) left: EvaluatedBatchStream,
    pub(super) right: EvaluatedBatchStream,
    pub(super) processor: AsOfProcessor,
    pub(super) metrics: BaselineMetrics,
}

impl AsOfJoinStream {
    pub(super) fn into_stream(self) -> SendableRecordBatchStream {
        let Self {
            schema,
            mut left,
            mut right,
            mut processor,
            metrics,
        } = self;
        let elapsed_compute = metrics.elapsed_compute().clone();
        let stream = async_try_stream(|mut emitter| async move {
            loop {
                let step = {
                    let _timer = elapsed_compute.timer();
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
                        let _timer = elapsed_compute.timer();
                        processor.push_batch(side, batch)?;
                    }
                    JoinStep::Output(batch) => emitter.emit(batch).await,
                    JoinStep::Finished => break,
                }
            }
            Ok(())
        });
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, stream));
        Box::pin(ObservedStream::new(stream, metrics, None))
    }
}
