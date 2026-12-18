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
//! The left input remains partitioned, and each partition performs an
//! independent monotonic scan over the ordered right input.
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
//! key. For `<` and `<=`, the match ordering is reversed so all directions use
//! the same forward-only state machine. For example:
//!
//! ```text
//! ON left.symbol = right.symbol MATCH_CONDITION(left.ts >= right.ts)
//!   left:  [left.symbol ASC NULLS FIRST, left.ts ASC NULLS FIRST]
//!   right: [right.symbol ASC NULLS FIRST, right.ts ASC NULLS FIRST]
//!
//! ON left.symbol = right.symbol MATCH_CONDITION(left.ts <= right.ts)
//!   left:  [left.symbol ASC NULLS FIRST, left.ts DESC NULLS FIRST]
//!   right: [right.symbol ASC NULLS FIRST, right.ts DESC NULLS FIRST]
//! ```
//!
//! Each left partition owns its cursors, equality-group state, and current
//! candidate. With several left partitions, the right input is collected once
//! and every partition reads the same batches. With a single left partition,
//! the right input is streamed instead, and the stream reserves only the few
//! batches it is holding. The key state-machine entry point is
//! [`stream::AsOfJoinStream::poll_next_impl`].
//!
//! Broadcasting preserves probe-side parallelism when there are no equality keys
//! or when equality keys have low cardinality or skew. It retains the complete
//! right input in the memory pool and may scan it once per left partition.
//! Alternative strategies, including broadcasting the other side or
//! repartitioning both inputs, remain future work for other input-size and
//! key-distribution profiles.
//!
//! [`AsOfJoinExec::input_distribution_requirements`]: crate::ExecutionPlan::input_distribution_requirements
//! [`AsOfJoinExec::required_input_ordering`]: crate::ExecutionPlan::required_input_ordering
//! [ASOF JOIN]: https://docs.snowflake.com/en/sql-reference/constructs/asof-join

pub use exec::{AsOfJoinExec, AsOfMatchExpr};

mod exec;
mod stream;

#[cfg(test)]
mod tests;
