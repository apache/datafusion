// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Pruning: prove from statistics that a container (a file, a row group or
//! a page) has no row that passes a predicate, so a scan can skip it.
//!
//! # Concepts
//!
//! | Concept           | Type                        | Role                                                             |
//! |-------------------|-----------------------------|------------------------------------------------------------------|
//! | Pruning predicate | [`PruningPredicate`]        | The predicate, rewritten to read statistics instead of values    |
//! | Statistics key    | The type parameter `K`      | Names the statistics of one expression of the predicate          |
//! | Resolver          | [`StatisticsResolver`]      | Rewrites each leaf of the predicate in terms of statistics       |
//! | Statistics source | [`PruningStatistics`]       | Returns the statistics of a key, one value for each container    |
//!
//! A statistics key is the link between the predicate and the source. The
//! resolver creates a key when the builder builds the predicate. The
//! predicate stores the key, and gives it back to the source when it prunes.
//! So only the resolver inspects expressions, and the source does a lookup.
//!
//! ```text
//!                 build (one time)                     prune (for each set of containers)
//!
//!  predicate      s['a'] > 15                          PruningPredicate::prune(&source)
//!                     |                                         |
//!                     v                                         v
//!  resolver       resolve(s['a'] > 15) reads key       source.max_values(&key)
//!                     |                                         |
//!                     v                                         v
//!  pruning        s['a']_max > 15                      [20, 9, 31]      one maximum for
//!  predicate      (stores the key)                          |           each container
//!                                                           v
//!                                                      [true, false, true]
//!                                                      false: skip the container
//! ```
//!
//! # Keys for columns
//!
//! By default the key is a [`Column`](datafusion_common::Column), and only
//! columns have statistics:
//!
//! | Part     | Default                                                         |
//! |----------|-----------------------------------------------------------------|
//! | Key      | [`Column`](datafusion_common::Column)                           |
//! | Resolver | [`ColumnResolver`]                                              |
//! | Source   | Any [`PruningStatistics`], whose key defaults to a column       |
//!
//! [`PruningPredicate::try_new`] and [`PruningPredicateBuilder::new`] use
//! these defaults, so code that prunes with column statistics needs none of
//! the other concepts.
//!
//! # Keys for other expressions
//!
//! A source can have statistics for an expression that is not a column. For
//! example, a Parquet file has statistics for the struct field `s['a']`. To
//! prune with such statistics:
//!
//! 1. Choose a key type that lets the source find the statistics, for
//!    example the index of a Parquet leaf column.
//! 2. Implement [`StatisticsResolver`] with that key, and give it to
//!    [`PruningPredicateBuilder::with_resolver`]. The builder returns a
//!    `PruningPredicate<K>`.
//! 3. Implement [`PruningStatistics<K>`](PruningStatistics) for the source,
//!    and give it to [`PruningPredicate::prune`].
//!
//! See [`StatisticsResolver`] for the contract of a resolver. A resolver
//! rewrites leaves with the helpers in [`standard`] and [`bloom`], or with
//! statistics that it registers itself.

#![cfg_attr(test, allow(clippy::needless_pass_by_value))]

mod file_pruner;
mod in_list;
mod key_range_bitmap_expr;
mod literal_guarantee;
mod primitive_in_list;
mod pruning_predicate;
mod statistics_source;
mod string_in_list;

pub use file_pruner::FilePruner;
pub use literal_guarantee::{Guarantee, LiteralGuarantee};
pub use pruning_predicate::{
    MAX_IN_LIST_SIZE, PredicateRewriter, PruningPredicate, PruningPredicateBuilder,
    PruningStatistics, RequiredColumns, UnhandledPredicateHook, bloom,
    build_pruning_predicate, standard,
};
pub use statistics_source::{
    ColumnResolver, ResolveContext, Resolved, StandardStatistic, StatisticsProvider,
    StatisticsResolver,
};
