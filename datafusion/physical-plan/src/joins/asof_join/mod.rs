// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Broadcast, left-preserving ASOF join execution.
//!
//! An ASOF join emits exactly one output row for every left row. Within an
//! optional equality-key group, it selects the closest right row that satisfies
//! one ordered comparison. This follows Snowflake's [ASOF JOIN] semantics:
//!
//! ```text
//! left.ts >= right.ts  => greatest eligible right.ts
//! left.ts <= right.ts  => smallest eligible right.ts
//! ```
//!
//! The right input is collected and shared by all output partitions. The left
//! input remains partitioned, and each partition performs an independent
//! monotonic scan over the ordered right input.
//!
//! [`AsOfJoinExec::input_distribution_requirements`] requires a single right
//! partition but leaves the left distribution unrestricted.
//! [`AsOfJoinExec::required_input_ordering`] requires both inputs to be ordered.
//! The physical optimizer satisfies these contracts by inserting operators such
//! as `RepartitionExec`, `SortExec`, `CoalescePartitionsExec`, or
//! `SortPreservingMergeExec`, depending on the input properties. The inserted
//! plan shape is therefore not fixed by this operator.
//!
//! Both inputs must be ordered by their equality keys followed by the match
//! key, all ASC NULLS FIRST. Each left partition owns an [`AsOfProcessor`] that
//! scans the evaluated batches and collects output at the configured batch size.
//! [`AsOfJoinStream::into_stream`] supplies the requested input and emits output.
//! Each partition replays the shared, immutable right batches through a
//! [`cooperative`] stream.
//!
//! This mode preserves probe-side parallelism when there are no equality keys
//! or when equality keys have low cardinality or skew. It retains the complete
//! right input in the memory pool and may scan it once per left partition.
//! Alternative strategies, including broadcasting the other side or
//! repartitioning both inputs, remain future work for other input-size and
//! key-distribution profiles.
//!
//! [`AsOfJoinExec::input_distribution_requirements`]: crate::ExecutionPlan::input_distribution_requirements
//! [`AsOfJoinExec::required_input_ordering`]: crate::ExecutionPlan::required_input_ordering
//! [`AsOfProcessor`]: asof_processor::AsOfProcessor
//! [`AsOfJoinStream::into_stream`]: stream::AsOfJoinStream::into_stream
//! [`cooperative`]: crate::coop::cooperative
//! [ASOF JOIN]: https://docs.snowflake.com/en/sql-reference/constructs/asof-join

pub use exec::{AsOfJoinExec, AsOfMatchExpr};

mod asof_processor;
mod exec;
mod output;
mod stream;

#[cfg(test)]
mod tests;
