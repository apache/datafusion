// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Left-preserving ASOF join execution.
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
//! Both inputs must be ordered by their equality keys followed by the match
//! key, all ASC NULLS FIRST. Each output partition owns an [`AsOfProcessor`]
//! that scans one left stream and one right stream forward and collects output
//! at the configured batch size. [`AsOfJoinStream::into_stream`] supplies the
//! requested input and emits output.
//!
//! # Execution modes
//!
//! - [`AsOfJoinMode::Broadcast`]: the single right partition is evaluated
//!   once and every left partition replays the same evaluated batches.
//! - [`AsOfJoinMode::Partitioned`]: both inputs are repartitioned on the
//!   equality keys, and left partition `i` joins right partition `i`.
//!
//! See [`AsOfJoinExec::choose_partition_mode`] for how the mode is chosen.
//!
//! ## Examples
//!
//! Example plan in broadcast mode:
//!
//! ```text
//! AsOfJoinExec: mode=Broadcast
//!   SortExec: preserve_partitioning=[true]      <- left, 4 partitions
//!     RepartitionExec: RoundRobinBatch(4)
//!       DataSourceExec
//!   SortPreservingMergeExec                     <- right, 1 partition
//!     SortExec: preserve_partitioning=[true]
//!       RepartitionExec: RoundRobinBatch(4)
//!         DataSourceExec
//! ```
//!
//! Example plan in partitioned mode:
//!
//! ```text
//! AsOfJoinExec: mode=Partitioned
//!   SortExec: preserve_partitioning=[true]      <- left, 4 partitions
//!     RepartitionExec: Hash([key], 4)
//!       DataSourceExec
//!   SortExec: preserve_partitioning=[true]      <- right, 4 partitions
//!     RepartitionExec: Hash([key], 4)
//!       DataSourceExec
//! ```
//!
//! [`AsOfProcessor`]: asof_processor::AsOfProcessor
//! [`AsOfJoinStream::into_stream`]: stream::AsOfJoinStream::into_stream
//! [`AsOfJoinMode::Broadcast`]: datafusion_common::config::AsOfJoinMode::Broadcast
//! [`AsOfJoinMode::Partitioned`]: datafusion_common::config::AsOfJoinMode::Partitioned
//! [ASOF JOIN]: https://docs.snowflake.com/en/sql-reference/constructs/asof-join

pub use exec::{AsOfJoinExec, AsOfMatchExpr};

mod asof_processor;
mod exec;
mod input;
mod output;
mod stream;

#[cfg(test)]
mod tests;
