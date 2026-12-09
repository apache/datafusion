// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Preserve profitable file-native dictionary encodings through supported operators.

use std::collections::{HashMap, HashSet};
use std::mem::size_of;
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef};
use datafusion_common::alias::AliasGenerator;
use datafusion_common::config::ConfigOptions;
use datafusion_common::stats::{
    MIN_DICTIONARY_AGGREGATE_VALUE_BYTES,
    MIN_DICTIONARY_AGGREGATION_ROWS_PER_DISTINCT_VALUE, MIN_DICTIONARY_FILTER_ROWS,
    MIN_DICTIONARY_FILTER_VALUE_WORK_BYTES, MIN_DICTIONARY_VALUE_BYTES_PER_ENCODED_BYTE,
    Precision, UTF8_VIEW_SLOT_BYTES,
};
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{
    Constraint, DictionaryDistinctCountSource, JoinSide, JoinType, NullEquality,
    PhysicalFileStatistics, Result, Statistics,
};
use datafusion_datasource::file::try_rewrite_dictionary_filter_predicate;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_execution::cache::cache_manager::FileStatisticsCacheRef;
use datafusion_expr::Operator;
use datafusion_expr::type_coercion::functions::fields_with_udf;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, InListExpr, Literal, cast,
};
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_plan::aggregates::{
    AggregateExec, AggregateMode, aggregate_expressions,
};
use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_physical_plan::empty::EmptyExec;
use datafusion_physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion_physical_plan::joins::utils::build_join_schema;
use datafusion_physical_plan::joins::{HashJoinExec, NestedLoopJoinExec, PartitionMode};
use datafusion_physical_plan::projection::{
    ProjectionExec, remove_unnecessary_projections,
};
use datafusion_physical_plan::statistics::StatisticsArgs;
use datafusion_physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions,
};

use crate::PhysicalOptimizerRule;
use crate::limited_distinct_aggregation::LimitedDistinctAggregation;
use crate::optimizer::{ConfigOnlyContext, PhysicalOptimizerContext};
use crate::projection_pushdown::{
    ProjectionPushdown, try_push_down_join_filter, try_split_leaf_projection,
};

// Every Utf8View row hashes a 16-byte view, even when its value is inline and
// much shorter. Dictionary grouping hashes each distinct value and then uses
// the 4-byte keys, so cost short strings by their view slot rather than only
// their logical payload width.
// Require the decoded values to be substantially larger than the uncompressed
// Parquet dictionary representation.
const MIN_VALUE_BYTES_PER_PARQUET_BYTE: usize =
    MIN_DICTIONARY_VALUE_BYTES_PER_ENCODED_BYTE;
// Filtering needs a larger storage win than grouping because it does not also
// replace repeated hash-table keys. The TPC-H column sweep found no filter win
// below this ratio, while both Q19 candidates clear it comfortably.
const MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE: usize = 8;
// Avoid changing representation when too little string data reaches the
// aggregate for cheaper key hashing to repay the scan and output conversions.
const MIN_AGGREGATE_VALUE_BYTES: usize = MIN_DICTIONARY_AGGREGATE_VALUE_BYTES;
// TPC-DS Q86 has about 1.2 MiB of repeated, 16-byte-wide joined dictionary
// values after applying the inexact-estimate safety factor and benefits from
// grouping by integer keys. Keep this relaxation specific to joined payloads;
// direct scans retain the more conservative 8 MiB gate above.
const MIN_JOINED_AGGREGATE_VALUE_BYTES: usize = 1024 * 1024;
// The canonical dictionary aggregation benchmark wins at 10M rows / 1K
// distinct values for strings at least 16 bytes wide, but loses by 10K
// distinct values. Keep the NDV signal independent from the byte/work gate so
// this conservative boundary can be calibrated by end-to-end benchmarks.
const MIN_AGGREGATION_ROWS_PER_DISTINCT_VALUE: usize =
    MIN_DICTIONARY_AGGREGATION_ROWS_PER_DISTINCT_VALUE;
// The historical joined aggregation wins include a 712-value dictionary.
// Bound the new inexact-join path at the canonical winning 1K dictionary,
// while exact and non-join cardinalities retain the rows-per-value gate.
const MAX_INEXACT_JOIN_DICTIONARY_DISTINCT_VALUES: usize = 1_000;
// Join cardinalities are estimates rather than bounds. Still require enough
// estimated repetition to keep dictionary setup work small relative to the
// rows that consume it. The historical 712-value joined win has more than 400
// rows per value, leaving margin above this floor.
const MIN_INEXACT_JOIN_ROWS_PER_DISTINCT_VALUE: usize = 256;
// Joined CASE aggregates and grouping sets may credit a synthetic 16-byte slot
// for short values. Require their inexact row estimate to clear the byte-work
// gate with a 2x safety margin; ordinary joined grouping uses measured width.
const INEXACT_JOIN_SYNTHETIC_WORK_SAFETY_FACTOR: usize = 2;
// A small unique build side can keep its dictionary while its payload is
// repeated through a join, then decode immediately before aggregation. These
// bounds are calibrated to the TPC-DS Q12/Q20/Q98 shape.
const MAX_JOIN_PAYLOAD_SOURCE_ROWS: usize = 64 * 1024;
const MIN_JOIN_PAYLOAD_ROWS_PER_SOURCE_ROW: usize = 4;
const MAX_JOIN_PAYLOAD_ROWS_PER_SOURCE_ROW: usize = 64;
const MIN_JOIN_PAYLOAD_SAVED_BYTES: usize = 1024 * 1024;
// TPC-H Q21 repeats the unique supplier build payload through a much larger
// fact-side join and several preserved-side semi/anti joins. Require both
// strong amplification and a material reduction in repeated Utf8View slots.
const MIN_AMPLIFIED_JOIN_ROWS_PER_SOURCE_ROW: usize = 64;
const MIN_AMPLIFIED_JOIN_SAVED_BYTES: usize = 32 * 1024 * 1024;
const MIN_AMPLIFIED_JOIN_PRESERVED_INPUTS: usize = 2;
// For filter-only rewrites, credit only the logical value bytes beyond a
// 4-byte dictionary key, capped by a 16-byte Utf8View slot. This conservative
// work proxy avoids changing representation for short inline strings whose
// direct comparisons are already cheap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DictionaryUse {
    Aggregate,
    JoinedAggregate,
    JoinedCaseAggregate,
    JoinedGroupingSet,
    AmplifiedJoinPayload,
    JoinPayload,
    Filter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AggregateCardinalityEvidence {
    ProvenNdv { upper_bound: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilterCandidateUse {
    Unreferenced,
    Supported,
    Unsupported,
}

impl FilterCandidateUse {
    fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Unsupported, _) | (_, Self::Unsupported) => Self::Unsupported,
            (Self::Supported, _) | (_, Self::Supported) => Self::Supported,
            (Self::Unreferenced, Self::Unreferenced) => Self::Unreferenced,
        }
    }
}

impl DictionaryUse {
    fn min_value_bytes_per_parquet_byte(self) -> usize {
        match self {
            Self::Aggregate
            | Self::JoinedAggregate
            | Self::JoinedCaseAggregate
            | Self::JoinedGroupingSet
            | Self::JoinPayload => MIN_VALUE_BYTES_PER_PARQUET_BYTE,
            // The all-dictionary distinct-count bound already proves every
            // non-empty data page is dictionary encoded. Q21's benefit comes
            // from downstream amplification rather than scan compression, so
            // retain the physical ratio as evidence without requiring a win
            // at the source.
            Self::AmplifiedJoinPayload => 0,
            Self::Filter => MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
        }
    }

    fn min_work_bytes(self) -> usize {
        match self {
            Self::Aggregate => MIN_AGGREGATE_VALUE_BYTES,
            Self::JoinedAggregate
            | Self::JoinedCaseAggregate
            | Self::JoinedGroupingSet => MIN_JOINED_AGGREGATE_VALUE_BYTES,
            Self::AmplifiedJoinPayload => MIN_AMPLIFIED_JOIN_SAVED_BYTES,
            Self::JoinPayload => MIN_JOIN_PAYLOAD_SAVED_BYTES,
            Self::Filter => MIN_DICTIONARY_FILTER_VALUE_WORK_BYTES,
        }
    }

    fn work_bytes_per_row(self, value_bytes_per_row: usize) -> usize {
        match self {
            Self::Aggregate => value_bytes_per_row.max(UTF8_VIEW_SLOT_BYTES),
            Self::JoinedAggregate => {
                if value_bytes_per_row >= UTF8_VIEW_SLOT_BYTES {
                    value_bytes_per_row
                } else {
                    0
                }
            }
            Self::JoinedCaseAggregate | Self::JoinedGroupingSet => {
                value_bytes_per_row.max(UTF8_VIEW_SLOT_BYTES)
            }
            Self::AmplifiedJoinPayload => UTF8_VIEW_SLOT_BYTES - size_of::<i32>(),
            Self::JoinPayload => UTF8_VIEW_SLOT_BYTES - size_of::<i32>(),
            Self::Filter => value_bytes_per_row
                .min(UTF8_VIEW_SLOT_BYTES)
                .saturating_sub(size_of::<i32>()),
        }
    }

    fn inexact_join_work_safety_factor(self) -> usize {
        match self {
            Self::JoinedCaseAggregate | Self::JoinedGroupingSet => {
                INEXACT_JOIN_SYNTHETIC_WORK_SAFETY_FACTOR
            }
            Self::Aggregate
            | Self::JoinedAggregate
            | Self::AmplifiedJoinPayload
            | Self::JoinPayload
            | Self::Filter => 1,
        }
    }
}

/// Rewrites eligible string columns to use dictionaries emitted natively by
/// their file source when grouping or filter-only use can profit from them.
#[derive(Debug, Default)]
pub struct DictionaryPreservation {
    phase: DictionaryPhase,
}

#[derive(Debug)]
pub(crate) struct LimitedDistinctAggregationWithDictionaryPreservation;

impl LimitedDistinctAggregationWithDictionaryPreservation {
    pub(crate) fn new() -> Self {
        Self
    }
}

#[derive(Debug)]
pub(crate) struct ProjectionPushdownWithDictionaryPreservation;

impl ProjectionPushdownWithDictionaryPreservation {
    pub(crate) fn new() -> Self {
        Self
    }
}

#[derive(Debug, Default)]
enum DictionaryPhase {
    #[default]
    Aggregation,
    Filter,
}

#[derive(Debug, Clone)]
struct GroupColumn {
    group_indices: Vec<usize>,
    aggregate_input_index: usize,
    scan: Arc<dyn ExecutionPlan>,
    table_index: usize,
    scan_path: Vec<usize>,
    /// Whether the scan-to-aggregate path contains a `FilterExec`.
    has_filter_exec: bool,
    /// Whether the scan-to-aggregate path contains a `HashJoinExec`.
    has_join_exec: bool,
    /// Preserved-side input of the semi join above a unique CollectLeft build
    /// payload. Its cardinality measures the rows that carry the dictionary.
    join_payload_input: Option<Arc<dyn ExecutionPlan>>,
    /// Preserved-side inputs in the audited Q21 semi/anti join chain. Their
    /// largest cardinality measures the amplified dictionary payload work.
    amplified_join_payload_inputs: Vec<Arc<dyn ExecutionPlan>>,
    /// Whether this candidate decodes immediately before aggregation.
    restore_before_aggregate: bool,
}

#[derive(Debug, Clone)]
struct ScanTarget {
    scan: Arc<dyn ExecutionPlan>,
    table_index: usize,
    scan_path: Vec<usize>,
    /// Whether the traced path contains a `FilterExec`.
    has_filter_exec: bool,
    /// Whether the traced path contains a `HashJoinExec`.
    has_join_exec: bool,
    /// Whether the first join above the scan is the supported unique
    /// CollectLeft inner-build payload anchor.
    unique_build_payload: bool,
    /// Preserved-side input captured at the downstream semi join.
    join_payload_input: Option<Arc<dyn ExecutionPlan>>,
    /// Whether the first join above the scan is the audited Q21 anchor.
    amplified_join_anchor: bool,
    /// Preserved-side inputs captured through the Q21 semi/anti chain.
    amplified_join_payload_inputs: Vec<Arc<dyn ExecutionPlan>>,
}

#[derive(Debug, Clone)]
enum GroupColumnLineage {
    Payload(ScanTarget),
    JoinKey,
}

impl GroupColumnLineage {
    fn prepend_child(self, child_index: usize) -> Self {
        match self {
            Self::Payload(target) => Self::Payload(target.prepend_child(child_index)),
            Self::JoinKey => Self::JoinKey,
        }
    }
}

impl ScanTarget {
    fn prepend_child(mut self, child_index: usize) -> Self {
        self.scan_path.insert(0, child_index);
        self
    }
}

#[derive(Debug)]
struct ScanRewrite {
    scan_path: Vec<usize>,
    table_indices: Vec<usize>,
}

impl DictionaryPreservation {
    /// Create the grouped-aggregation pass of [`DictionaryPreservation`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Create the filter pass that runs after projection pushdown has made
    /// filter-only columns explicit.
    pub fn new_filter_pass() -> Self {
        Self {
            phase: DictionaryPhase::Filter,
        }
    }

    fn try_rewrite_plan_node(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        match self.phase {
            DictionaryPhase::Aggregation => Self::try_rewrite_aggregate(plan, context),
            DictionaryPhase::Filter => Self::try_rewrite_filter(plan, context),
        }
    }

    pub(crate) fn try_rewrite_aggregate(
        plan: &Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(final_agg) = plan.downcast_ref::<AggregateExec>() else {
            return Ok(None);
        };

        match final_agg.mode() {
            AggregateMode::Single | AggregateMode::SinglePartitioned => {
                Self::rewrite_aggregate_chain(final_agg, None, context)
            }
            AggregateMode::Final | AggregateMode::FinalPartitioned => {
                let Some(partial_agg) = final_agg.input().downcast_ref::<AggregateExec>()
                else {
                    return Ok(None);
                };
                if partial_agg.mode() != &AggregateMode::Partial {
                    return Ok(None);
                }
                Self::rewrite_aggregate_chain(final_agg, Some(partial_agg), context)
            }
            AggregateMode::Partial | AggregateMode::PartialReduce => Ok(None),
        }
    }

    pub(crate) fn try_rewrite_filter(
        plan: &Arc<dyn ExecutionPlan>,
        _context: &dyn PhysicalOptimizerContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(filter) = plan.downcast_ref::<FilterExec>() else {
            return Ok(None);
        };
        let Some(projection) = filter.projection() else {
            return Ok(None);
        };
        if filter.fetch().is_some() {
            return Ok(None);
        }

        let Some(scan) = filter.input().downcast_ref::<DataSourceExec>() else {
            return Ok(None);
        };
        let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
            return Ok(None);
        };
        if config.limit.is_some()
            || config.file_source.exact_filter().is_some()
            || !Self::filter_scan_may_meet_minimum_work(config)
            || Self::first_file_physical_statistics(config).is_none()
        {
            return Ok(None);
        }

        let input_schema = filter.input().schema();
        let source_predicate = config.file_source.filter();
        let projected_input_indices: HashSet<_> = projection.iter().copied().collect();
        // ProjectionPushdown leaves a direct scan input containing only output
        // and predicate columns. Start with its discarded string fields so the
        // cost gates can reject cheap scans without walking a large predicate.
        // The use classifier below removes any conservative extras.
        let candidate_input_indices: Vec<_> = input_schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(input_index, field)| {
                (!projected_input_indices.contains(&input_index)
                    && field.data_type() == &DataType::Utf8View)
                    .then_some(input_index)
            })
            .collect();
        if candidate_input_indices.is_empty() {
            return Ok(None);
        }

        let scan_table_indices =
            Self::scan_table_indices(config, &candidate_input_indices);
        let mut candidates = vec![];
        for (input_index, table_index) in
            candidate_input_indices.into_iter().zip(scan_table_indices)
        {
            let Some(table_index) = table_index else {
                continue;
            };
            // Reject obviously ineligible columns before validating the full scan.
            if !Self::first_file_may_be_profitable(
                config,
                table_index,
                DictionaryUse::Filter,
                None,
            ) {
                continue;
            }
            candidates.push((input_index, table_index));
        }
        if candidates.is_empty() {
            return Ok(None);
        }
        let Some(physical_files) = Self::unique_physical_file_statistics(config) else {
            return Ok(None);
        };
        candidates.retain(|(_, table_index)| {
            Self::is_profitable_with_physical_files(
                &physical_files,
                *table_index,
                None,
                DictionaryUse::Filter,
            )
        });
        // Apply the scan-wide work gate before walking a potentially large
        // predicate again for each surviving candidate column.
        let table_indices: Vec<_> = candidates
            .into_iter()
            .filter_map(|(input_index, table_index)| {
                (Self::candidate_filter_use(filter.predicate(), input_index)
                    == FilterCandidateUse::Supported
                    && source_predicate.as_ref().is_none_or(|predicate| {
                        Self::candidate_filter_use(predicate, table_index)
                            != FilterCandidateUse::Unsupported
                    }))
                .then_some(table_index)
            })
            .collect();
        if table_indices.is_empty() {
            return Ok(None);
        }

        let rewrites = [ScanRewrite {
            scan_path: vec![0],
            table_indices,
        }];
        let Some(rewritten) = Self::rewrite_scans(plan, &rewrites, &mut vec![])? else {
            return Ok(None);
        };
        if rewritten.schema() != plan.schema() {
            return Ok(None);
        }
        Ok(Some(rewritten))
    }

    fn scan_table_indices(
        config: &FileScanConfig,
        output_indices: &[usize],
    ) -> Vec<Option<usize>> {
        let Some(projection) = config.file_source.projection() else {
            return output_indices.iter().copied().map(Some).collect();
        };

        let table_indices: Vec<_> = output_indices
            .iter()
            .map(|output_index| {
                projection
                    .as_ref()
                    .get(*output_index)
                    .and_then(|expr| expr.expr.downcast_ref::<Column>())
                    .map(Column::index)
            })
            .collect();
        let requested_table_indices: HashSet<_> =
            table_indices.iter().flatten().copied().collect();
        let mut counts = HashMap::with_capacity(table_indices.len());
        for table_index in projection.iter().filter_map(|expr| {
            expr.expr
                .downcast_ref::<Column>()
                .map(Column::index)
                .filter(|index| requested_table_indices.contains(index))
        }) {
            *counts.entry(table_index).or_insert(0usize) += 1;
        }
        table_indices
            .into_iter()
            .map(|table_index| {
                table_index.filter(|table_index| counts.get(table_index) == Some(&1))
            })
            .collect()
    }

    fn candidate_filter_use(
        expr: &Arc<dyn PhysicalExpr>,
        candidate_index: usize,
    ) -> FilterCandidateUse {
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
            return match binary.op() {
                Operator::And | Operator::Or => {
                    Self::candidate_filter_use(binary.left(), candidate_index).combine(
                        Self::candidate_filter_use(binary.right(), candidate_index),
                    )
                }
                Operator::Eq => {
                    let is_candidate = |expr: &Arc<dyn PhysicalExpr>| {
                        expr.downcast_ref::<Column>()
                            .is_some_and(|column| column.index() == candidate_index)
                    };
                    if (is_candidate(binary.left())
                        && binary.right().downcast_ref::<Literal>().is_some())
                        || (is_candidate(binary.right())
                            && binary.left().downcast_ref::<Literal>().is_some())
                    {
                        FilterCandidateUse::Supported
                    } else if Self::expression_references_column(expr, candidate_index) {
                        FilterCandidateUse::Unsupported
                    } else {
                        FilterCandidateUse::Unreferenced
                    }
                }
                _ if Self::expression_references_column(expr, candidate_index) => {
                    FilterCandidateUse::Unsupported
                }
                _ => FilterCandidateUse::Unreferenced,
            };
        }

        if expr.downcast_ref::<InListExpr>().is_some_and(|in_list| {
            !in_list.negated()
                && !in_list.list().is_empty()
                && in_list
                    .expr()
                    .downcast_ref::<Column>()
                    .is_some_and(|column| column.index() == candidate_index)
                && in_list
                    .list()
                    .iter()
                    .all(|expr| expr.downcast_ref::<Literal>().is_some())
        }) {
            FilterCandidateUse::Supported
        } else if Self::expression_references_column(expr, candidate_index) {
            FilterCandidateUse::Unsupported
        } else {
            FilterCandidateUse::Unreferenced
        }
    }

    fn expression_references_column(
        expr: &Arc<dyn PhysicalExpr>,
        column_index: usize,
    ) -> bool {
        expr.exists(|expr| {
            Ok(expr
                .downcast_ref::<Column>()
                .is_some_and(|column| column.index() == column_index))
        })
        .expect("expression column search is infallible")
    }

    fn expression_references_any_column(
        expr: &Arc<dyn PhysicalExpr>,
        column_indices: &HashSet<usize>,
    ) -> bool {
        expr.exists(|expr| {
            Ok(expr
                .downcast_ref::<Column>()
                .is_some_and(|column| column_indices.contains(&column.index())))
        })
        .expect("expression column search is infallible")
    }

    fn rewrite_aggregate_chain(
        final_agg: &AggregateExec,
        partial_agg: Option<&AggregateExec>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let raw_agg = partial_agg.unwrap_or(final_agg);
        if raw_agg.group_expr().is_empty()
            || (raw_agg.group_expr().has_grouping_set()
                && raw_agg.group_expr().null_expr().len()
                    != raw_agg.group_expr().expr().len())
            || (!raw_agg.group_expr().has_grouping_set()
                && !raw_agg.group_expr().null_expr().is_empty())
            || raw_agg.limit_options().is_some()
            || final_agg.limit_options().is_some()
        {
            return Ok(None);
        }

        // EmptyExec can appear below an aggregate after earlier optimizer
        // rules prove a join input empty. Avoid reconstructing and analyzing
        // complex group expressions when the whole aggregate input is also
        // proven empty. Outer joins and unions may still produce rows, so the
        // EmptyExec alone is not sufficient evidence.
        let contains_empty_exec = raw_agg
            .input()
            .exists(|plan| Ok(plan.downcast_ref::<EmptyExec>().is_some()))?;
        if contains_empty_exec
            && context
                .compute_statistics(raw_agg.input(), &StatisticsArgs::new())
                .is_ok_and(|statistics| statistics.num_rows == Precision::Exact(0))
        {
            return Ok(None);
        }

        let group_expr_count = raw_agg.group_expr().expr().len();
        let (group_columns, has_skipped_join_key) = Self::group_columns(raw_agg)?;
        if !Self::group_columns_cover_supported_shape(
            &group_columns,
            group_expr_count,
            has_skipped_join_key,
        ) {
            return Ok(None);
        }

        // Reject scans without usable physical evidence before computing
        // aggregate input statistics. Most grouped queries do not have a
        // dictionary candidate, and statistics can require a full plan walk.
        let mut exact_scan_rows_by_scan = HashMap::new();
        let group_columns: Vec<_> = group_columns
            .into_iter()
            .filter(|column| {
                let scan = column
                    .scan
                    .downcast_ref::<DataSourceExec>()
                    .expect("group column lineage ends at a data source");
                let config = scan
                    .data_source()
                    .downcast_ref::<FileScanConfig>()
                    .expect("group column lineage ends at a file scan");
                if config.limit.is_some() || config.file_source.exact_filter().is_some() {
                    return false;
                }
                let exact_scan_rows = if column.has_join_exec {
                    None
                } else {
                    *exact_scan_rows_by_scan
                        .entry(std::ptr::from_ref(config))
                        .or_insert_with(|| match config.effective_num_rows() {
                            Precision::Exact(rows) => Some(rows),
                            Precision::Inexact(_) | Precision::Absent => None,
                        })
                };
                Self::first_file_may_be_profitable(
                    config,
                    column.table_index,
                    if column.amplified_join_payload_inputs.len()
                        >= MIN_AMPLIFIED_JOIN_PRESERVED_INPUTS
                    {
                        DictionaryUse::AmplifiedJoinPayload
                    } else if column.join_payload_input.is_some() {
                        DictionaryUse::JoinPayload
                    } else if column.has_join_exec {
                        if column.group_indices.is_empty() {
                            DictionaryUse::JoinedCaseAggregate
                        } else if raw_agg.group_expr().has_grouping_set() {
                            DictionaryUse::JoinedGroupingSet
                        } else {
                            DictionaryUse::JoinedAggregate
                        }
                    } else {
                        DictionaryUse::Aggregate
                    },
                    exact_scan_rows,
                )
            })
            .collect();
        if !Self::group_columns_cover_supported_shape(
            &group_columns,
            group_expr_count,
            has_skipped_join_key,
        ) {
            return Ok(None);
        }

        // Joined group keys must eventually prove a positive number of rows
        // reaching the aggregate. Check that mandatory gate before retracing
        // lineage and validating every file when the join is already empty or
        // its cardinality is unknown.
        let early_statistics = if group_columns.iter().any(|column| column.has_join_exec)
        {
            let statistics =
                context.compute_statistics(raw_agg.input(), &StatisticsArgs::new())?;
            let has_amplified_join_payload = group_columns.iter().any(|column| {
                column.amplified_join_payload_inputs.len()
                    >= MIN_AMPLIFIED_JOIN_PRESERVED_INPUTS
            });
            // Q21's multi-join estimate can underflow to an inexact zero even
            // though its preserved-side inputs have useful cardinalities.
            // Keep the exception scoped to the fully matched multi-join path.
            let has_usable_rows = matches!(
                statistics.num_rows,
                Precision::Exact(rows) | Precision::Inexact(rows) if rows > 0
            ) || (statistics.num_rows == Precision::Inexact(0)
                && has_amplified_join_payload
                && !contains_empty_exec);
            if !has_usable_rows {
                return Ok(None);
            }
            Some(statistics)
        } else {
            None
        };

        // Prove the surviving columns are not evaluated by an intervening
        // filter before validating and deduplicating every file range.
        let mut validated_group_columns = Vec::with_capacity(group_columns.len());
        for column in group_columns {
            let Some(GroupColumnLineage::Payload(target)) = Self::trace_group_column(
                raw_agg.input(),
                column.aggregate_input_index,
                true,
            )?
            else {
                continue;
            };
            if target.table_index != column.table_index
                || target.scan_path != column.scan_path
                || target.has_filter_exec != column.has_filter_exec
                || target.has_join_exec != column.has_join_exec
                || !match (&target.join_payload_input, &column.join_payload_input) {
                    (Some(target), Some(column)) => Arc::ptr_eq(target, column),
                    (None, None) => true,
                    (Some(_), None) | (None, Some(_)) => false,
                }
                || target.amplified_join_payload_inputs.len()
                    != column.amplified_join_payload_inputs.len()
                || !target
                    .amplified_join_payload_inputs
                    .iter()
                    .zip(&column.amplified_join_payload_inputs)
                    .all(|(target, column)| Arc::ptr_eq(target, column))
                || !Arc::ptr_eq(&target.scan, &column.scan)
            {
                continue;
            }
            let scan = target
                .scan
                .downcast_ref::<DataSourceExec>()
                .expect("group column lineage ends at a data source");
            let config = scan
                .data_source()
                .downcast_ref::<FileScanConfig>()
                .expect("group column lineage ends at a file scan");
            if config.file_source.filter().is_some_and(|predicate| {
                Self::expression_references_column(&predicate, target.table_index)
            }) {
                continue;
            }
            validated_group_columns.push(column);
        }
        let group_columns = validated_group_columns;
        if !Self::group_columns_cover_supported_shape(
            &group_columns,
            group_expr_count,
            has_skipped_join_key,
        ) {
            return Ok(None);
        }

        let mut physical_files_by_scan = HashMap::new();
        let group_columns: Vec<_> = group_columns
            .into_iter()
            .filter(|column| {
                if column.has_join_exec {
                    return true;
                }
                let scan = column
                    .scan
                    .downcast_ref::<DataSourceExec>()
                    .expect("group column lineage ends at a data source");
                let config = scan
                    .data_source()
                    .downcast_ref::<FileScanConfig>()
                    .expect("group column lineage ends at a file scan");
                let physical_files = physical_files_by_scan
                    .entry(std::ptr::from_ref(config))
                    .or_insert_with(|| Self::unique_physical_file_statistics(config));
                physical_files.as_deref().is_some_and(|physical_files| {
                    Self::aggregate_candidate_can_meet_cost_with_scan_rows(
                        physical_files,
                        column.table_index,
                    )
                })
            })
            .collect();
        if !Self::group_columns_cover_supported_shape(
            &group_columns,
            group_expr_count,
            has_skipped_join_key,
        ) {
            return Ok(None);
        }

        // A dictionary that is cheap at the scan can still be a loss when an
        // intervening join or projection leaves too little work at the
        // aggregate. Cost the representation change where it is consumed.
        let statistics = match early_statistics {
            Some(statistics) => statistics,
            None => {
                context.compute_statistics(raw_agg.input(), &StatisticsArgs::new())?
            }
        };
        if !matches!(
            statistics.num_rows,
            Precision::Exact(_) | Precision::Inexact(_)
        ) {
            return Ok(None);
        }

        let mut join_payload_rows = Vec::new();
        for input in group_columns.iter().flat_map(|column| {
            column
                .amplified_join_payload_inputs
                .iter()
                .chain(column.join_payload_input.iter())
        }) {
            if join_payload_rows
                .iter()
                .any(|(existing, _)| Arc::ptr_eq(existing, input))
            {
                continue;
            }
            let input_statistics =
                context.compute_statistics(input, &StatisticsArgs::new())?;
            let rows = match input_statistics.num_rows {
                Precision::Exact(rows) | Precision::Inexact(rows)
                    if rows != usize::MAX =>
                {
                    Some(rows)
                }
                Precision::Exact(_) | Precision::Inexact(_) | Precision::Absent => None,
            };
            join_payload_rows.push((Arc::clone(input), rows));
        }

        let group_columns: Vec<_> = group_columns
            .into_iter()
            .filter_map(|mut column| {
                let scan = column
                    .scan
                    .downcast_ref::<DataSourceExec>()
                    .expect("group column lineage ends at a data source");
                let config = scan
                    .data_source()
                    .downcast_ref::<FileScanConfig>()
                    .expect("group column lineage ends at a file scan");
                let has_source_filter = config.file_source.filter().is_some();
                let physical_files = physical_files_by_scan
                    .entry(std::ptr::from_ref(config))
                    .or_insert_with(|| Self::unique_physical_file_statistics(config));
                let physical_files = physical_files.as_deref()?;
                if column.amplified_join_payload_inputs.len()
                    >= MIN_AMPLIFIED_JOIN_PRESERVED_INPUTS
                {
                    let payload_rows = column
                        .amplified_join_payload_inputs
                        .iter()
                        .try_fold(0usize, |maximum, input| {
                            join_payload_rows
                                .iter()
                                .find(|(candidate, _)| Arc::ptr_eq(candidate, input))
                                .and_then(|(_, rows)| *rows)
                                .map(|rows| maximum.max(rows))
                        })?;
                    if Self::is_profitable_with_physical_files(
                        physical_files,
                        column.table_index,
                        Some(payload_rows),
                        DictionaryUse::AmplifiedJoinPayload,
                    ) {
                        return Some(column);
                    }
                    column.join_payload_input.as_ref()?;
                }
                if let Some(payload_input) = &column.join_payload_input {
                    let payload_rows = join_payload_rows
                        .iter()
                        .find(|(input, _)| Arc::ptr_eq(input, payload_input))
                        .and_then(|(_, rows)| *rows)?;
                    if !Self::is_profitable_with_physical_files(
                        physical_files,
                        column.table_index,
                        Some(payload_rows),
                        DictionaryUse::JoinPayload,
                    ) {
                        return None;
                    }
                    column.restore_before_aggregate = true;
                    return Some(column);
                }
                let input_rows = Self::aggregate_input_rows(
                    statistics.num_rows,
                    has_source_filter,
                    column.has_filter_exec,
                    column.has_join_exec,
                )?;
                let may_have_null = statistics
                    .column_statistics
                    .get(column.aggregate_input_index)
                    .is_none_or(|column| {
                        !matches!(column.null_count, Precision::Exact(0))
                    });
                let dictionary_use = if column.has_join_exec {
                    if column.group_indices.is_empty() {
                        DictionaryUse::JoinedCaseAggregate
                    } else if raw_agg.group_expr().has_grouping_set() {
                        DictionaryUse::JoinedGroupingSet
                    } else {
                        DictionaryUse::JoinedAggregate
                    }
                } else {
                    DictionaryUse::Aggregate
                };
                let has_inexact_join_rows = column.has_join_exec
                    && matches!(statistics.num_rows, Precision::Inexact(_));
                let cost_input_rows = Self::aggregate_cost_input_rows(
                    input_rows,
                    has_inexact_join_rows,
                    dictionary_use,
                );
                (Self::has_sufficient_aggregate_evidence(
                    physical_files,
                    column.table_index,
                    input_rows,
                    may_have_null,
                    has_inexact_join_rows,
                ) && Self::is_profitable_with_physical_files(
                    physical_files,
                    column.table_index,
                    Some(cost_input_rows),
                    dictionary_use,
                ))
                .then_some(column)
            })
            .collect();
        if !Self::group_columns_cover_supported_shape(
            &group_columns,
            group_expr_count,
            has_skipped_join_key,
        ) {
            return Ok(None);
        }
        if raw_agg.aggr_expr().is_empty()
            && group_columns
                .iter()
                .all(|column| column.restore_before_aggregate)
        {
            return Ok(None);
        }

        if partial_agg.is_some() {
            let aggregates_are_shared = final_agg.aggr_expr().len()
                == raw_agg.aggr_expr().len()
                && final_agg
                    .aggr_expr()
                    .iter()
                    .zip(raw_agg.aggr_expr())
                    .all(|(final_expr, raw_expr)| Arc::ptr_eq(final_expr, raw_expr));
            if final_agg.group_expr() != &raw_agg.group_expr().as_final()
                || !aggregates_are_shared
            {
                return Ok(None);
            }
            let final_group_indices: HashSet<_> = group_columns
                .iter()
                .flat_map(|column| column.group_indices.iter().copied())
                .collect();
            let final_references_candidate =
                Self::aggregate_references_columns(final_agg, &final_group_indices)?;
            if final_references_candidate {
                return Ok(None);
            }
        }

        let rewrite = (|| -> Result<Option<Arc<dyn ExecutionPlan>>> {
            let scan_rewrites = Self::scan_rewrites(&group_columns);
            let Some(mut new_raw_input) =
                Self::rewrite_scans(raw_agg.input(), &scan_rewrites, &mut vec![])?
            else {
                return Ok(None);
            };
            let restore_input_indices = group_columns
                .iter()
                .filter(|column| column.restore_before_aggregate)
                .map(|column| column.aggregate_input_index)
                .collect::<HashSet<_>>();
            if !restore_input_indices.is_empty() {
                new_raw_input = Self::restore_schema_columns(
                    &raw_agg.input().schema(),
                    new_raw_input,
                    &restore_input_indices,
                )?;
            }
            let raw_input_schema = new_raw_input.schema();
            let aggregate_group_columns = group_columns
                .iter()
                .filter(|column| !column.restore_before_aggregate)
                .cloned()
                .collect::<Vec<_>>();
            let Some(new_raw_group) = Self::retype_group_by(
                raw_agg.group_expr(),
                raw_input_schema.as_ref(),
                &aggregate_group_columns,
            )?
            else {
                return Ok(None);
            };
            let changed_input_indices = aggregate_group_columns
                .iter()
                .map(|column| column.aggregate_input_index)
                .collect::<HashSet<_>>();
            let mut new_aggregate_expr = Vec::with_capacity(raw_agg.aggr_expr().len());
            for old in raw_agg.aggr_expr() {
                let Some(new) = Self::replan_aggregate_expr(
                    old,
                    Arc::clone(&raw_input_schema),
                    &changed_input_indices,
                )?
                else {
                    return Ok(None);
                };
                if !Self::aggregate_fields_compatible(old, &new)? {
                    return Ok(None);
                }
                new_aggregate_expr.push(Arc::new(new));
            }

            let new_raw_agg = AggregateExec::try_new(
                *raw_agg.mode(),
                new_raw_group.clone(),
                new_aggregate_expr,
                raw_agg.filter_expr().to_vec(),
                new_raw_input,
                Arc::clone(&raw_input_schema),
            )?
            .try_optimize_compact_int32_dictionary_group_values()?
            .data;
            let new_raw_agg = Arc::new(new_raw_agg);

            let new_final_agg: Arc<dyn ExecutionPlan> = if partial_agg.is_some() {
                Arc::new(AggregateExec::try_new(
                    *final_agg.mode(),
                    new_raw_group.as_final(),
                    new_raw_agg.aggr_expr().to_vec(),
                    final_agg.filter_expr().to_vec(),
                    new_raw_agg,
                    raw_input_schema,
                )?)
            } else {
                new_raw_agg
            };

            Self::restore_output_schema(
                &final_agg.schema(),
                new_final_agg,
                &aggregate_group_columns,
            )
            .map(Some)
        })();
        match rewrite {
            Ok(plan) => Ok(plan),
            Err(_) => Ok(None),
        }
    }

    fn group_columns_cover_supported_shape(
        group_columns: &[GroupColumn],
        group_expr_count: usize,
        has_skipped_join_key: bool,
    ) -> bool {
        // Direct scans can emit millions of groups, making per-row dictionary
        // restoration more expensive than the subset's cheaper grouping. Keep
        // that path all-or-nothing. Joined payloads are restored after a much
        // smaller aggregate and retain measured wins with mixed group keys.
        let covered_group_indices = group_columns
            .iter()
            .flat_map(|column| column.group_indices.iter().copied())
            .collect::<HashSet<_>>();
        !group_columns.is_empty()
            && (covered_group_indices.len() == group_expr_count
                || (!has_skipped_join_key
                    && group_columns.iter().all(|column| column.has_join_exec)))
    }

    fn group_columns(aggregate: &AggregateExec) -> Result<(Vec<GroupColumn>, bool)> {
        let input_schema = aggregate.input().schema();
        let transformed_group_inputs: HashSet<_> = aggregate
            .group_expr()
            .expr()
            .iter()
            .filter(|(expr, _)| expr.downcast_ref::<Column>().is_none())
            .flat_map(|(expr, _)| collect_columns(expr))
            .map(|column| column.index())
            .collect();
        let mut group_indices_by_input: HashMap<usize, Vec<usize>> = HashMap::new();
        for (group_index, (expr, _)) in aggregate.group_expr().expr().iter().enumerate() {
            if let Some(column) = expr.downcast_ref::<Column>() {
                group_indices_by_input
                    .entry(column.index())
                    .or_default()
                    .push(group_index);
            }
        }
        let mut aggregate_indices_by_input: HashMap<usize, Vec<usize>> = HashMap::new();
        let mut unsupported_aggregate_inputs = HashSet::new();
        for (aggregate_index, aggregate_expr) in aggregate.aggr_expr().iter().enumerate()
        {
            for expr in aggregate_expr.expressions() {
                for column in collect_columns(&expr) {
                    aggregate_indices_by_input
                        .entry(column.index())
                        .or_default()
                        .push(aggregate_index);
                }
            }
            for order_by in aggregate_expr.order_bys() {
                unsupported_aggregate_inputs.extend(
                    collect_columns(&order_by.expr)
                        .into_iter()
                        .map(|column| column.index()),
                );
            }
            if let Some(filter) = &aggregate.filter_expr()[aggregate_index] {
                unsupported_aggregate_inputs.extend(
                    collect_columns(filter)
                        .into_iter()
                        .map(|column| column.index()),
                );
            }
        }

        let candidate_inputs: HashSet<_> = group_indices_by_input
            .keys()
            .chain(aggregate_indices_by_input.keys())
            .copied()
            .collect();
        let mut columns = Vec::with_capacity(candidate_inputs.len());
        let mut has_skipped_join_key = false;
        for &input_index in &transformed_group_inputs {
            has_skipped_join_key |= matches!(
                Self::trace_group_column(aggregate.input(), input_index, false)?,
                Some(GroupColumnLineage::JoinKey)
            );
        }
        for input_index in candidate_inputs {
            let mut group_indices = group_indices_by_input
                .remove(&input_index)
                .unwrap_or_default();
            group_indices.sort_unstable();
            group_indices.dedup();
            let mut aggregate_indices = aggregate_indices_by_input
                .remove(&input_index)
                .unwrap_or_default();
            aggregate_indices.sort_unstable();
            aggregate_indices.dedup();
            // Re-typing below a transformed group expression would invalidate
            // the expression's cached input type. Those expressions are not
            // replanned by this narrow joined-CASE path.
            if transformed_group_inputs.contains(&input_index) {
                continue;
            }

            let Some(lineage) =
                Self::trace_group_column(aggregate.input(), input_index, false)?
            else {
                continue;
            };
            let GroupColumnLineage::Payload(target) = lineage else {
                has_skipped_join_key |= !group_indices.is_empty();
                continue;
            };
            if input_schema
                .fields()
                .get(input_index)
                .is_none_or(|field| field.data_type() != &DataType::Utf8View)
                || (group_indices.is_empty() && aggregate_indices.is_empty())
            {
                continue;
            }
            if unsupported_aggregate_inputs.contains(&input_index) {
                continue;
            }
            let amplified_input_count = target.amplified_join_payload_inputs.len();
            if amplified_input_count > 0
                && amplified_input_count < MIN_AMPLIFIED_JOIN_PRESERVED_INPUTS
                && target.join_payload_input.is_none()
            {
                continue;
            }
            if amplified_input_count >= MIN_AMPLIFIED_JOIN_PRESERVED_INPUTS
                && (aggregate.group_expr().expr().len() != 1
                    || group_indices.len() != 1
                    || !aggregate_indices.is_empty())
            {
                continue;
            }
            if !aggregate_indices.is_empty() {
                if !target.has_join_exec
                    || !aggregate_indices.iter().all(|&index| {
                        aggregate.aggr_expr()[index]
                            .expressions()
                            .iter()
                            .all(|expr| {
                                Self::is_supported_case_aggregate_argument(
                                    expr,
                                    input_index,
                                )
                            })
                    })
                {
                    continue;
                }
                let hypothetical_schema =
                    Self::dictionary_input_schema(input_schema.as_ref(), input_index);
                let changed_input_indices = HashSet::from([input_index]);
                let aggregates_replan = aggregate_indices.iter().all(|&index| {
                    let old = &aggregate.aggr_expr()[index];
                    Self::replan_aggregate_expr(
                        old,
                        Arc::clone(&hypothetical_schema),
                        &changed_input_indices,
                    )
                    .ok()
                    .flatten()
                    .is_some_and(|new| {
                        Self::aggregate_fields_compatible(old, &new).unwrap_or(false)
                    })
                });
                if !aggregates_replan {
                    continue;
                }
            }
            columns.push(GroupColumn {
                group_indices,
                aggregate_input_index: input_index,
                scan: target.scan,
                table_index: target.table_index,
                scan_path: target.scan_path,
                has_filter_exec: target.has_filter_exec,
                has_join_exec: target.has_join_exec,
                join_payload_input: target.join_payload_input,
                amplified_join_payload_inputs: target.amplified_join_payload_inputs,
                restore_before_aggregate: false,
            });
        }
        Ok((columns, has_skipped_join_key))
    }

    fn dictionary_input_schema(schema: &Schema, input_index: usize) -> SchemaRef {
        let fields: Vec<FieldRef> = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                if index == input_index {
                    Arc::new(field.as_ref().clone().with_data_type(DataType::Dictionary(
                        Box::new(DataType::Int32),
                        Box::new(DataType::Utf8),
                    ))) as FieldRef
                } else {
                    Arc::clone(field)
                }
            })
            .collect();
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    }

    /// Return whether `expr` either does not use `candidate_index`, or uses it
    /// only in searched `CASE WHEN` predicates whose result type is independent
    /// of the candidate.
    fn is_supported_case_aggregate_argument(
        expr: &Arc<dyn PhysicalExpr>,
        candidate_index: usize,
    ) -> bool {
        let references_candidate = |expr: &Arc<dyn PhysicalExpr>| {
            Self::expression_references_column(expr, candidate_index)
        };
        if !references_candidate(expr) {
            return true;
        }

        let Some(case) = expr.downcast_ref::<CaseExpr>() else {
            return false;
        };
        if case.expr().is_some() || case.else_expr().is_some_and(references_candidate) {
            return false;
        }
        case.when_then_expr().iter().all(|(when, then)| {
            Self::candidate_filter_use(when, candidate_index)
                == FilterCandidateUse::Supported
                && !references_candidate(then)
        })
    }

    fn replan_dictionary_expr(
        expr: &Arc<dyn PhysicalExpr>,
        input_schema: &Schema,
        changed_input_indices: &HashSet<usize>,
    ) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        let references_candidate = collect_columns(expr)
            .iter()
            .any(|column| changed_input_indices.contains(&column.index()));
        if !references_candidate {
            return Ok(Some(Arc::clone(expr)));
        }
        if let Some(column) = expr.downcast_ref::<Column>() {
            return Ok(changed_input_indices
                .contains(&column.index())
                .then(|| Arc::clone(expr)));
        }
        if expr.downcast_ref::<CastExpr>().is_some() {
            let Some(child) = expr.children().into_iter().next() else {
                return Ok(None);
            };
            let Some(child) =
                Self::replan_dictionary_expr(child, input_schema, changed_input_indices)?
            else {
                return Ok(None);
            };
            return Arc::clone(expr).with_new_children(vec![child]).map(Some);
        }
        if expr.downcast_ref::<BinaryExpr>().is_some()
            || expr.downcast_ref::<InListExpr>().is_some()
        {
            return try_rewrite_dictionary_filter_predicate(
                expr,
                input_schema,
                &changed_input_indices.iter().copied().collect::<Vec<_>>(),
            );
        }
        if expr.downcast_ref::<CaseExpr>().is_some() {
            let mut children = Vec::with_capacity(expr.children().len());
            for child in expr.children() {
                let Some(child) = Self::replan_dictionary_expr(
                    child,
                    input_schema,
                    changed_input_indices,
                )?
                else {
                    return Ok(None);
                };
                children.push(child);
            }
            return Arc::clone(expr).with_new_children(children).map(Some);
        }
        Ok(None)
    }

    fn replan_aggregate_expr(
        aggregate: &AggregateFunctionExpr,
        input_schema: SchemaRef,
        changed_input_indices: &HashSet<usize>,
    ) -> Result<Option<AggregateFunctionExpr>> {
        let mut args = Vec::with_capacity(aggregate.expressions().len());
        for arg in aggregate.expressions() {
            let Some(arg) = Self::replan_dictionary_expr(
                &arg,
                input_schema.as_ref(),
                changed_input_indices,
            )?
            else {
                return Ok(None);
            };
            args.push(arg);
        }
        let current_fields = args
            .iter()
            .map(|arg| arg.return_field(input_schema.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        let coerced_fields = fields_with_udf(&current_fields, aggregate.fun())?;
        let args = args
            .into_iter()
            .zip(coerced_fields)
            .map(|(arg, field)| {
                cast(arg, input_schema.as_ref(), field.data_type().clone())
            })
            .collect::<Result<Vec<_>>>()?;
        let order_by_exprs = aggregate
            .order_bys()
            .iter()
            .map(|order_by| Arc::clone(&order_by.expr))
            .collect();
        aggregate.with_new_expressions_and_schema(args, order_by_exprs, input_schema)
    }

    fn aggregate_fields_compatible(
        old: &AggregateFunctionExpr,
        new: &AggregateFunctionExpr,
    ) -> Result<bool> {
        let old_fields = std::iter::once(old.field())
            .chain(old.state_fields()?)
            .collect::<Vec<_>>();
        let new_fields = std::iter::once(new.field())
            .chain(new.state_fields()?)
            .collect::<Vec<_>>();
        Ok(old_fields == new_fields)
    }

    fn retype_group_by(
        group_by: &datafusion_physical_plan::aggregates::PhysicalGroupBy,
        input_schema: &Schema,
        group_columns: &[GroupColumn],
    ) -> Result<Option<datafusion_physical_plan::aggregates::PhysicalGroupBy>> {
        let encoded_groups: HashSet<_> = group_columns
            .iter()
            .flat_map(|column| column.group_indices.iter().copied())
            .collect();
        if group_by.has_grouping_set()
            && group_by.null_expr().len() != group_by.expr().len()
        {
            return Ok(None);
        }

        let mut null_expr = Vec::with_capacity(group_by.null_expr().len());
        for (index, (expr, alias)) in group_by.null_expr().iter().enumerate() {
            if !encoded_groups.contains(&index) {
                null_expr.push((Arc::clone(expr), alias.clone()));
                continue;
            }
            let Some(literal) = expr.downcast_ref::<Literal>() else {
                return Ok(None);
            };
            if !literal.value().is_null() {
                return Ok(None);
            }
            let data_type = group_by.expr()[index].0.data_type(input_schema)?;
            null_expr.push((
                Arc::new(Literal::new(datafusion_common::ScalarValue::try_new_null(
                    &data_type,
                )?)) as Arc<dyn PhysicalExpr>,
                alias.clone(),
            ));
        }

        Ok(Some(
            datafusion_physical_plan::aggregates::PhysicalGroupBy::new(
                group_by.expr().to_vec(),
                null_expr,
                group_by.groups().to_vec(),
                group_by.has_grouping_set(),
            ),
        ))
    }

    fn has_unique_columns(
        plan: &Arc<dyn ExecutionPlan>,
        column_indices: &[usize],
        null_equality: &NullEquality,
    ) -> bool {
        let mut column_indices = column_indices.to_vec();
        column_indices.sort_unstable();
        if column_indices.is_empty()
            || column_indices
                .windows(2)
                .any(|indices| indices[0] == indices[1])
        {
            return false;
        }
        let nullable_unique_keys_match = null_equality == &NullEquality::NullEqualsNull
            && column_indices.iter().any(|&index| {
                plan.schema()
                    .fields()
                    .get(index)
                    .is_some_and(|field| field.is_nullable())
            });
        if plan
            .properties()
            .equivalence_properties()
            .constraints()
            .iter()
            .any(|constraint| {
                let (mut constraint_indices, unique) = match constraint {
                    Constraint::PrimaryKey(indices) => (indices.clone(), false),
                    Constraint::Unique(indices) => (indices.clone(), true),
                };
                constraint_indices.sort_unstable();
                constraint_indices == column_indices
                    && !(unique && nullable_unique_keys_match)
            })
        {
            return true;
        }

        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            let mut input_indices = Vec::with_capacity(column_indices.len());
            for output_index in column_indices {
                let Some(expr) = projection.expr().get(output_index) else {
                    return false;
                };
                let Some(column) = expr.expr.downcast_ref::<Column>() else {
                    return false;
                };
                input_indices.push(column.index());
            }
            return Self::has_unique_columns(
                projection.input(),
                &input_indices,
                null_equality,
            );
        }

        if let Some(filter) = plan.downcast_ref::<FilterExec>() {
            let input_indices = match filter.projection() {
                Some(projection) => {
                    let mut input_indices = Vec::with_capacity(column_indices.len());
                    for output_index in column_indices {
                        let Some(&input_index) = projection.get(output_index) else {
                            return false;
                        };
                        input_indices.push(input_index);
                    }
                    input_indices
                }
                None => column_indices,
            };
            return Self::has_unique_columns(
                filter.input(),
                &input_indices,
                null_equality,
            );
        }

        if plan.downcast_ref::<CoalescePartitionsExec>().is_some() {
            let children = plan.children();
            let Some(input) = children.first() else {
                return false;
            };
            return Self::has_unique_columns(input, &column_indices, null_equality);
        }

        false
    }

    fn has_unique_left_join_key(join: &HashJoinExec) -> bool {
        if join.partition_mode() != &PartitionMode::CollectLeft || join.on().is_empty() {
            return false;
        }
        let mut join_key_indices = Vec::with_capacity(join.on().len());
        for (left, _) in join.on() {
            let Some(column) = left.downcast_ref::<Column>() else {
                return false;
            };
            join_key_indices.push(column.index());
        }
        Self::has_unique_columns(join.left(), &join_key_indices, &join.null_equality())
    }

    /// Trace a direct grouping column to one file scan while proving every
    /// intervening operator treats it as payload rather than evaluating it.
    fn trace_group_column(
        plan: &Arc<dyn ExecutionPlan>,
        output_index: usize,
        validate_filter_use: bool,
    ) -> Result<Option<GroupColumnLineage>> {
        if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
            let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(None);
            };
            let table_index = match config.file_source.projection() {
                Some(projection) => {
                    // Re-typing below an expression would leave that expression
                    // with the old input type. Ordinary scans have only direct
                    // column projections, so fail closed on any other shape.
                    let mut projected_columns =
                        Vec::with_capacity(projection.as_ref().len());
                    for expr in projection.as_ref() {
                        let Some(column) = expr.expr.downcast_ref::<Column>() else {
                            return Ok(None);
                        };
                        projected_columns.push(column.index());
                    }
                    let Some(&table_index) = projected_columns.get(output_index) else {
                        return Ok(None);
                    };
                    if projected_columns
                        .iter()
                        .filter(|&&index| index == table_index)
                        .count()
                        != 1
                    {
                        return Ok(None);
                    }
                    table_index
                }
                None => output_index,
            };
            return Ok(Some(GroupColumnLineage::Payload(ScanTarget {
                scan: Arc::clone(plan),
                table_index,
                scan_path: vec![],
                has_filter_exec: false,
                has_join_exec: false,
                unique_build_payload: false,
                join_payload_input: None,
                amplified_join_anchor: false,
                amplified_join_payload_inputs: vec![],
            })));
        }

        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            let Some(target) = projection.expr().get(output_index) else {
                return Ok(None);
            };
            let Some(column) = target.expr.downcast_ref::<Column>() else {
                for column in collect_columns(&target.expr) {
                    if matches!(
                        Self::trace_group_column(
                            projection.input(),
                            column.index(),
                            validate_filter_use,
                        )?,
                        Some(GroupColumnLineage::JoinKey)
                    ) {
                        return Ok(Some(GroupColumnLineage::JoinKey));
                    }
                }
                return Ok(None);
            };
            let input_index = column.index();
            // Projection expressions are normally short. Validate them during
            // the cheap lineage pass so an unsafe candidate cannot trigger a
            // scan-wide physical-statistics walk first.
            if projection.expr().iter().enumerate().any(|(index, expr)| {
                index != output_index
                    && Self::expression_references_column(&expr.expr, input_index)
            }) {
                return Ok(None);
            }
            let target = Self::trace_group_column(
                projection.input(),
                input_index,
                validate_filter_use,
            )?;
            return Ok(target.map(|target| target.prepend_child(0)));
        }

        // Coalescing preserves the schema and column order without evaluating
        // the candidate. Repartitioning remains unsupported because rebuilding
        // it generically can discard its per-node batch-size override.
        if plan.downcast_ref::<CoalescePartitionsExec>().is_some() {
            let children = plan.children();
            let Some(input) = children.first() else {
                return Ok(None);
            };
            let target =
                Self::trace_group_column(input, output_index, validate_filter_use)?;
            return Ok(target.map(|target| target.prepend_child(0)));
        }

        if let Some(filter) = plan.downcast_ref::<FilterExec>() {
            if filter.fetch().is_some() {
                return Ok(None);
            }
            let input_index = match filter.projection() {
                Some(projection) => {
                    let Some(&input_index) = projection.get(output_index) else {
                        return Ok(None);
                    };
                    if projection
                        .iter()
                        .filter(|&&index| index == input_index)
                        .count()
                        != 1
                    {
                        return Ok(None);
                    }
                    input_index
                }
                None => output_index,
            };
            if validate_filter_use
                && Self::expression_references_column(filter.predicate(), input_index)
            {
                return Ok(None);
            }
            let target = Self::trace_group_column(
                filter.input(),
                input_index,
                validate_filter_use,
            )?;
            return Ok(target.map(|target| match target {
                GroupColumnLineage::Payload(mut target) => {
                    target.has_filter_exec = true;
                    GroupColumnLineage::Payload(target.prepend_child(0))
                }
                GroupColumnLineage::JoinKey => GroupColumnLineage::JoinKey,
            }));
        }

        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            if !matches!(
                join.join_type(),
                JoinType::Inner
                    | JoinType::LeftSemi
                    | JoinType::RightSemi
                    | JoinType::LeftAnti
                    | JoinType::RightAnti
            ) || join.fetch().is_some()
            {
                return Ok(None);
            }
            let join_output_index = match &join.projection {
                Some(projection) => {
                    let Some(&join_output_index) = projection.get(output_index) else {
                        return Ok(None);
                    };
                    if projection
                        .iter()
                        .filter(|&&index| index == join_output_index)
                        .count()
                        != 1
                    {
                        return Ok(None);
                    }
                    join_output_index
                }
                None => output_index,
            };
            let (_, output_columns) = build_join_schema(
                join.left().schema().as_ref(),
                join.right().schema().as_ref(),
                join.join_type(),
            );
            let Some(output_column) = output_columns.get(join_output_index) else {
                return Ok(None);
            };
            let (input, child_index, input_index, is_join_key) = match output_column.side
            {
                JoinSide::Left => (
                    join.left(),
                    0,
                    output_column.index,
                    join.on().iter().any(|(left, _)| {
                        Self::expression_references_column(left, output_column.index)
                    }),
                ),
                JoinSide::Right => (
                    join.right(),
                    1,
                    output_column.index,
                    join.on().iter().any(|(_, right)| {
                        Self::expression_references_column(right, output_column.index)
                    }),
                ),
                JoinSide::None => return Ok(None),
            };
            if join.filter().is_some_and(|filter| {
                filter.column_indices().iter().any(|filter_column| {
                    filter_column.side == output_column.side
                        && filter_column.index == output_column.index
                })
            }) {
                return Ok(None);
            }
            let is_preserved_semi_payload = matches!(
                (join.join_type(), output_column.side),
                (JoinType::LeftSemi, JoinSide::Left)
                    | (JoinType::RightSemi, JoinSide::Right)
            );
            let is_preserved_amplified_payload = matches!(
                (join.join_type(), output_column.side),
                (JoinType::LeftSemi | JoinType::LeftAnti, JoinSide::Left)
                    | (JoinType::RightSemi | JoinType::RightAnti, JoinSide::Right)
            );
            if join.join_type() != &JoinType::Inner && !is_preserved_amplified_payload {
                return Ok(None);
            }
            if is_join_key {
                return Ok(Some(GroupColumnLineage::JoinKey));
            }
            let target =
                Self::trace_group_column(input, input_index, validate_filter_use)?;
            let Some(GroupColumnLineage::Payload(mut target)) = target else {
                return Ok(target);
            };

            if is_preserved_amplified_payload {
                if !target.amplified_join_anchor {
                    return Ok(None);
                }
                // Preserve the existing low-fanout path for exactly one semi
                // join. The Q21 path may continue through additional semi/anti
                // joins and is costed separately below.
                if is_preserved_semi_payload
                    && join.filter().is_none()
                    && target.unique_build_payload
                    && target.amplified_join_payload_inputs.is_empty()
                    && target.join_payload_input.is_none()
                {
                    target.join_payload_input = Some(Arc::clone(input));
                } else {
                    target.join_payload_input = None;
                }
                target.unique_build_payload = false;
                target.amplified_join_payload_inputs.push(Arc::clone(input));
            } else {
                if join.filter().is_some() {
                    return Ok(None);
                }
                // Keep the Q21 path exact: its unique CollectLeft build must
                // be the first join above the source. An ordinary inner join
                // before any preserved join disables amplified eligibility,
                // but remains valid for the generic joined-aggregate path.
                if !target.amplified_join_payload_inputs.is_empty()
                    || target.join_payload_input.is_some()
                {
                    return Ok(None);
                }
                let is_unique_build_payload = !target.has_join_exec
                    && output_column.side == JoinSide::Left
                    && Self::has_unique_left_join_key(join);
                target.unique_build_payload = is_unique_build_payload;
                target.amplified_join_anchor = is_unique_build_payload;
            }
            target.has_join_exec = true;
            Ok(Some(GroupColumnLineage::Payload(
                target.prepend_child(child_index),
            )))
        } else {
            // Repartitions and every other unrecognized node are rejected until
            // their expression and reconstruction contracts are covered explicitly.
            Ok(None)
        }
    }

    fn scan_rewrites(group_columns: &[GroupColumn]) -> Vec<ScanRewrite> {
        let mut rewrites: Vec<ScanRewrite> = vec![];
        for column in group_columns {
            if let Some(rewrite) = rewrites
                .iter_mut()
                .find(|rewrite| rewrite.scan_path == column.scan_path)
            {
                if !rewrite.table_indices.contains(&column.table_index) {
                    rewrite.table_indices.push(column.table_index);
                }
            } else {
                rewrites.push(ScanRewrite {
                    scan_path: column.scan_path.clone(),
                    table_indices: vec![column.table_index],
                });
            }
        }
        rewrites
    }

    fn rewrite_scans(
        plan: &Arc<dyn ExecutionPlan>,
        rewrites: &[ScanRewrite],
        path: &mut Vec<usize>,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(rewrite) = rewrites.iter().find(|rewrite| rewrite.scan_path == *path)
        {
            let scan = plan
                .downcast_ref::<DataSourceExec>()
                .expect("scan rewrite target is a data source");
            let config = scan
                .data_source()
                .downcast_ref::<FileScanConfig>()
                .expect("scan rewrite target is a file scan");
            let Some(file_source) = config
                .file_source
                .try_pushdown_dictionary_encoding(&rewrite.table_indices)?
            else {
                return Ok(None);
            };
            let statistics =
                Self::retype_statistics(config.statistics(), &rewrite.table_indices);
            let file_groups = config
                .file_groups
                .iter()
                .map(|group| {
                    let files = group
                        .iter()
                        .cloned()
                        .map(|mut file| {
                            if let Some(statistics) = &mut file.statistics {
                                let retyped = Self::retype_statistics(
                                    statistics.as_ref().clone(),
                                    &rewrite.table_indices,
                                );
                                *statistics = Arc::new(retyped);
                            }
                            file
                        })
                        .collect();
                    let mut new_group = FileGroup::new(files);
                    if let Some(statistics) = group.file_statistics(None) {
                        new_group =
                            new_group.with_statistics(Arc::new(Self::retype_statistics(
                                statistics.clone(),
                                &rewrite.table_indices,
                            )));
                    }
                    new_group
                })
                .collect();
            let new_config = FileScanConfigBuilder::from(config.clone())
                .with_source(file_source)
                .with_file_groups(file_groups)
                .with_statistics(statistics)
                .build();
            return Ok(Some(DataSourceExec::from_data_source(new_config)));
        }

        let children = plan.children();
        if children.is_empty() {
            return Ok(Some(Arc::clone(plan)));
        }
        let mut changed = false;
        let mut new_children = Vec::with_capacity(children.len());
        for (child_index, child) in children.into_iter().enumerate() {
            path.push(child_index);
            let new_child = if rewrites
                .iter()
                .any(|rewrite| rewrite.scan_path.starts_with(path.as_slice()))
            {
                let Some(new_child) = Self::rewrite_scans(child, rewrites, path)? else {
                    return Ok(None);
                };
                new_child
            } else {
                Arc::clone(child)
            };
            path.pop();
            changed |= !Arc::ptr_eq(&new_child, child);
            new_children.push(new_child);
        }
        if !changed {
            return Ok(Some(Arc::clone(plan)));
        }

        let rewritten = if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            Arc::new(ProjectionExec::try_new_with_schema_metadata(
                projection.expr().iter().cloned(),
                new_children.swap_remove(0),
                projection.schema().as_ref(),
            )?) as Arc<dyn ExecutionPlan>
        } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
            let new_input = new_children.swap_remove(0);
            let old_schema = filter.input().schema();
            let new_schema = new_input.schema();
            let changed_column_indices = old_schema
                .fields()
                .iter()
                .zip(new_schema.fields())
                .enumerate()
                .filter_map(|(index, (old, new))| {
                    (old.data_type() != new.data_type()).then_some(index)
                })
                .collect::<Vec<_>>();
            let Some(predicate) = try_rewrite_dictionary_filter_predicate(
                filter.predicate(),
                new_schema.as_ref(),
                &changed_column_indices,
            )?
            else {
                return Ok(None);
            };
            Arc::new(
                FilterExecBuilder::from(filter)
                    .with_input(new_input)
                    .with_predicate(predicate)
                    .build()?,
            ) as Arc<dyn ExecutionPlan>
        } else {
            let result = Arc::clone(plan).replace_children(
                new_children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            );
            match result {
                Ok(rewritten) => rewritten,
                // A prepared hash join intentionally rejects replacing its
                // build child. Treat that and any other unsupported hash-join
                // reconstruction as an inapplicable rewrite, not a query error.
                Err(_) if plan.downcast_ref::<HashJoinExec>().is_some() => {
                    return Ok(None);
                }
                Err(error) => return Err(error),
            }
        };
        Ok(Some(rewritten))
    }

    fn retype_statistics(
        mut statistics: Statistics,
        table_indices: &[usize],
    ) -> Statistics {
        statistics.total_byte_size = Precision::Absent;
        for &index in table_indices {
            let Some(column) = statistics.column_statistics.get_mut(index) else {
                continue;
            };
            column.min_value = column
                .min_value
                .cast_to(&DataType::Utf8)
                .unwrap_or(Precision::Absent);
            column.max_value = column
                .max_value
                .cast_to(&DataType::Utf8)
                .unwrap_or(Precision::Absent);
            column.sum_value = Precision::Absent;
            column.byte_size = Precision::Absent;
        }
        statistics
    }

    fn aggregate_references_columns(
        aggregate: &AggregateExec,
        column_indices: &HashSet<usize>,
    ) -> Result<bool> {
        let references_candidate = |expr: &Arc<dyn PhysicalExpr>| {
            Self::expression_references_any_column(expr, column_indices)
        };
        let aggregate_expressions = aggregate_expressions(
            aggregate.aggr_expr(),
            aggregate.mode(),
            aggregate.group_expr().expr().len(),
        )?;
        Ok(aggregate_expressions
            .iter()
            .flatten()
            .any(references_candidate)
            || aggregate
                .filter_expr()
                .iter()
                .flatten()
                .any(references_candidate))
    }

    /// File scan repartitioning splits one Parquet file into byte ranges and
    /// clones the file-level encoding metadata onto every range. Accept those
    /// ranges only when they form one exact, non-overlapping cover of the full
    /// object. This rejects caller-supplied partial or duplicated scans, whose
    /// row count may not match the file-level cost evidence.
    fn ranges_cover_full_files(config: &FileScanConfig) -> bool {
        let mut files_by_path = HashMap::new();
        for file in config.file_groups.iter().flat_map(|group| group.iter()) {
            let Ok(file_size) = i64::try_from(file.object_meta.size) else {
                return false;
            };
            let (object_meta, ranges) = files_by_path
                .entry(file.object_meta.location.to_string())
                .or_insert_with(|| (file.object_meta.clone(), Vec::new()));
            if object_meta != &file.object_meta {
                return false;
            }
            ranges.push(
                file.range
                    .clone()
                    .unwrap_or(datafusion_datasource::FileRange {
                        start: 0,
                        end: file_size,
                    }),
            );
        }

        files_by_path
            .into_values()
            .all(|(object_meta, mut ranges)| {
                let Ok(file_size) = i64::try_from(object_meta.size) else {
                    return false;
                };
                ranges.sort_unstable();
                let mut next_start = 0;
                for range in ranges {
                    if range.start != next_start
                        || range.end <= range.start
                        || range.end > file_size
                    {
                        return false;
                    }
                    next_start = range.end;
                }
                next_start == file_size
            })
    }

    fn unique_physical_file_statistics(
        config: &FileScanConfig,
    ) -> Option<Vec<Arc<PhysicalFileStatistics>>> {
        if config.expr_adapter_factory.is_some() || !Self::ranges_cover_full_files(config)
        {
            return None;
        }
        let mut files_by_path = HashMap::new();
        for file in config.file_groups.iter().flat_map(|group| group.iter()) {
            let expected_extensions =
                1 + usize::from(file.extension::<FileStatisticsCacheRef>().is_some());
            if file.arrow_schema.is_some() || file.extensions.len() != expected_extensions
            {
                return None;
            }
            let physical = file.extensions.get_arc::<PhysicalFileStatistics>()?;
            match files_by_path.entry(file.object_meta.location.clone()) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(physical);
                }
                std::collections::hash_map::Entry::Occupied(entry)
                    if !Arc::ptr_eq(entry.get(), &physical)
                        && entry.get().as_ref() != physical.as_ref() =>
                {
                    return None;
                }
                std::collections::hash_map::Entry::Occupied(_) => {}
            }
        }
        (!files_by_path.is_empty()).then(|| files_by_path.into_values().collect())
    }

    fn filter_rows_can_meet_minimum_work(rows: usize) -> bool {
        rows >= MIN_DICTIONARY_FILTER_ROWS
    }

    fn filter_scan_may_meet_minimum_work(config: &FileScanConfig) -> bool {
        config
            .exact_unfiltered_num_rows()
            .is_none_or(Self::filter_rows_can_meet_minimum_work)
    }

    fn aggregate_has_dictionary_candidate(aggregate: &AggregateExec) -> bool {
        let group_input_schema = aggregate.input().schema();
        let aggregate_input_schema = aggregate.input_schema();
        let group_is_utf8_view = |index: usize| {
            group_input_schema
                .fields()
                .get(index)
                .is_some_and(|field| field.data_type() == &DataType::Utf8View)
        };
        let aggregate_is_utf8_view = |index: usize| {
            aggregate_input_schema
                .fields()
                .get(index)
                .is_some_and(|field| field.data_type() == &DataType::Utf8View)
        };
        aggregate.group_expr().expr().iter().any(|(expr, _)| {
            expr.downcast_ref::<Column>()
                .is_some_and(|column| group_is_utf8_view(column.index()))
        }) || aggregate.aggr_expr().iter().any(|aggregate_expr| {
            aggregate_expr.expressions().iter().any(|expr| {
                collect_columns(expr).iter().any(|column| {
                    aggregate_is_utf8_view(column.index())
                        && Self::is_supported_case_aggregate_argument(
                            expr,
                            column.index(),
                        )
                })
            })
        })
    }

    /// Cheap reject-only gate before validating and deduplicating every file
    /// range. Acceptance still requires the full scan-wide checks below.
    fn first_file_physical_statistics(
        config: &FileScanConfig,
    ) -> Option<&PhysicalFileStatistics> {
        for file in config.file_groups.iter().flat_map(|group| group.iter()) {
            let expected_extensions =
                1 + usize::from(file.extension::<FileStatisticsCacheRef>().is_some());
            if file.arrow_schema.is_some() || file.extensions.len() != expected_extensions
            {
                return None;
            }
            let physical = file.extension::<PhysicalFileStatistics>()?;
            if physical.num_rows != Some(0) {
                return Some(physical);
            }
        }
        None
    }

    fn first_file_may_be_profitable(
        config: &FileScanConfig,
        table_index: usize,
        dictionary_use: DictionaryUse,
        exact_aggregate_input_rows: Option<usize>,
    ) -> bool {
        let Some(physical) = Self::first_file_physical_statistics(config) else {
            return false;
        };
        let Some(column) = physical.column(table_index) else {
            return false;
        };
        let Some(value_bytes_per_row) = column.min_row_group_value_bytes_per_row else {
            return false;
        };
        let strict_aggregate_bound_may_be_profitable = match (
            dictionary_use,
            exact_aggregate_input_rows,
            column.dictionary_distinct_count_source,
        ) {
            (
                DictionaryUse::Aggregate,
                Some(rows),
                Some(
                    DictionaryDistinctCountSource::Footer
                    | DictionaryDistinctCountSource::DictionaryPage,
                ),
            ) if physical.num_rows.is_some_and(|file_rows| file_rows <= rows) => column
                .dictionary_distinct_count_upper_bound
                .is_some_and(|upper_bound| {
                    upper_bound <= rows / MIN_AGGREGATION_ROWS_PER_DISTINCT_VALUE
                }),
            _ => true,
        };
        column.dictionary_distinct_count_upper_bound.is_some()
            && column.native_dictionary_value_type == Some(DataType::Utf8)
            && column
                .min_row_group_value_bytes_per_encoded_byte
                .is_some_and(|ratio| {
                    ratio >= dictionary_use.min_value_bytes_per_parquet_byte()
                })
            && dictionary_use.work_bytes_per_row(value_bytes_per_row) > 0
            && strict_aggregate_bound_may_be_profitable
    }

    fn aggregate_cardinality_evidence(
        physical_files: &[Arc<PhysicalFileStatistics>],
        table_index: usize,
    ) -> Option<AggregateCardinalityEvidence> {
        physical_files.first()?;
        let mut saw_nonempty = false;
        let upper_bound = physical_files.iter().try_fold(0usize, |total, physical| {
            let column = physical.column(table_index)?;
            if column.native_dictionary_value_type != Some(DataType::Utf8) {
                return None;
            }
            if physical.num_rows? == 0 {
                return Some(total);
            }
            saw_nonempty = true;
            matches!(
                column.dictionary_distinct_count_source,
                Some(
                    DictionaryDistinctCountSource::Footer
                        | DictionaryDistinctCountSource::DictionaryPage
                )
            )
            .then_some(())?;
            total.checked_add(column.dictionary_distinct_count_upper_bound?)
        })?;
        saw_nonempty.then_some(AggregateCardinalityEvidence::ProvenNdv { upper_bound })
    }

    fn physical_file_rows(
        physical_files: &[Arc<PhysicalFileStatistics>],
    ) -> Option<usize> {
        physical_files.iter().try_fold(0usize, |total, physical| {
            total.checked_add(physical.num_rows?)
        })
    }

    fn aggregate_input_rows(
        num_rows: Precision<usize>,
        has_source_filter: bool,
        has_filter_exec: bool,
        has_join_exec: bool,
    ) -> Option<usize> {
        match num_rows {
            Precision::Exact(rows) if !has_source_filter || has_filter_exec => Some(rows),
            Precision::Inexact(rows)
                if rows > 0
                    && rows != usize::MAX
                    && has_join_exec
                    && !has_source_filter
                    && !has_filter_exec =>
            {
                Some(rows)
            }
            Precision::Exact(_) | Precision::Inexact(_) | Precision::Absent => None,
        }
    }

    fn aggregate_cost_input_rows(
        input_rows: usize,
        has_inexact_join_rows: bool,
        dictionary_use: DictionaryUse,
    ) -> usize {
        input_rows
            / if has_inexact_join_rows {
                dictionary_use.inexact_join_work_safety_factor()
            } else {
                1
            }
    }

    fn aggregate_candidate_can_meet_cost_with_scan_rows(
        physical_files: &[Arc<PhysicalFileStatistics>],
        table_index: usize,
    ) -> bool {
        let Some(rows) = Self::physical_file_rows(physical_files) else {
            // This is only a reject-only upper-bound check. Missing or
            // overflowing footer row counts do not prove the exact
            // aggregate-input row count is unprofitable.
            return true;
        };
        // Without an intervening join, no filter or projection can increase
        // the scan's row count. Use the most favorable null-group assumption
        // as a reject-only upper bound; the exact aggregate-input statistics
        // remain the acceptance gate below.
        let may_have_null = matches!(
            Self::aggregate_cardinality_evidence(physical_files, table_index),
            Some(AggregateCardinalityEvidence::ProvenNdv { upper_bound: 0 })
        );
        Self::has_sufficient_aggregate_evidence(
            physical_files,
            table_index,
            rows,
            may_have_null,
            false,
        ) && Self::is_profitable_with_physical_files(
            physical_files,
            table_index,
            Some(rows),
            DictionaryUse::Aggregate,
        )
    }

    fn has_sufficient_aggregation_heaviness(
        rows: usize,
        distinct_count: usize,
        may_have_null: bool,
        has_inexact_join_rows: bool,
    ) -> bool {
        if rows == 0 {
            return false;
        }
        if has_inexact_join_rows {
            return distinct_count > 0
                && distinct_count <= MAX_INEXACT_JOIN_DICTIONARY_DISTINCT_VALUES
                && distinct_count
                    .checked_mul(MIN_INEXACT_JOIN_ROWS_PER_DISTINCT_VALUE)
                    .is_some_and(|minimum_rows| rows >= minimum_rows);
        }
        // Distinct-count statistics exclude nulls. Account for a possible null
        // group unless statistics prove there are none.
        let groups = distinct_count
            .saturating_add(usize::from(may_have_null))
            .min(rows);
        groups > 0
            && groups
                .checked_mul(MIN_AGGREGATION_ROWS_PER_DISTINCT_VALUE)
                .is_some_and(|minimum_rows| rows >= minimum_rows)
    }

    fn has_sufficient_aggregate_evidence(
        physical_files: &[Arc<PhysicalFileStatistics>],
        table_index: usize,
        rows: usize,
        may_have_null: bool,
        has_inexact_join_rows: bool,
    ) -> bool {
        match Self::aggregate_cardinality_evidence(physical_files, table_index) {
            Some(AggregateCardinalityEvidence::ProvenNdv { upper_bound }) => {
                Self::has_sufficient_aggregation_heaviness(
                    rows,
                    upper_bound,
                    may_have_null,
                    has_inexact_join_rows,
                )
            }
            None => false,
        }
    }

    #[cfg(test)]
    fn is_profitable(
        config: &FileScanConfig,
        table_index: usize,
        input_rows: Option<usize>,
        dictionary_use: DictionaryUse,
    ) -> bool {
        let Some(physical_files) = Self::unique_physical_file_statistics(config) else {
            return false;
        };
        Self::is_profitable_with_physical_files(
            &physical_files,
            table_index,
            input_rows,
            dictionary_use,
        )
    }

    fn is_profitable_with_physical_files(
        physical_files: &[Arc<PhysicalFileStatistics>],
        table_index: usize,
        input_rows: Option<usize>,
        dictionary_use: DictionaryUse,
    ) -> bool {
        let input_rows = match dictionary_use {
            DictionaryUse::Aggregate
            | DictionaryUse::JoinedAggregate
            | DictionaryUse::JoinedCaseAggregate
            | DictionaryUse::JoinedGroupingSet
            | DictionaryUse::AmplifiedJoinPayload
            | DictionaryUse::JoinPayload => {
                let Some(input_rows) = input_rows else {
                    return false;
                };
                input_rows
            }
            DictionaryUse::Filter => {
                if input_rows.is_some() {
                    return false;
                }
                // Footer rows provide a stable file-size heuristic for the
                // filter-only path, while hosted benchmarks remain the gate.
                let Some(input_rows) = Self::physical_file_rows(physical_files) else {
                    return false;
                };
                input_rows
            }
        };

        let mut saw_nonempty_file = false;
        let mut min_value_bytes_per_row = usize::MAX;
        for physical in physical_files {
            let Some(column) = physical.column(table_index) else {
                return false;
            };
            if column.native_dictionary_value_type != Some(DataType::Utf8) {
                return false;
            }
            let Some(rows) = physical.num_rows else {
                return false;
            };
            if rows == 0 {
                continue;
            }
            saw_nonempty_file = true;
            if column.dictionary_distinct_count_upper_bound.is_none() {
                return false;
            }
            let Some(value_bytes_per_row) = column.min_row_group_value_bytes_per_row
            else {
                return false;
            };
            if column
                .min_row_group_value_bytes_per_encoded_byte
                .is_none_or(|ratio| {
                    ratio < dictionary_use.min_value_bytes_per_parquet_byte()
                })
            {
                return false;
            }
            min_value_bytes_per_row = min_value_bytes_per_row.min(value_bytes_per_row);
        }
        let work_bytes_per_row =
            dictionary_use.work_bytes_per_row(min_value_bytes_per_row);
        let meets_work_gate = saw_nonempty_file
            && work_bytes_per_row > 0
            && input_rows >= dictionary_use.min_work_bytes().div_ceil(work_bytes_per_row);
        if !meets_work_gate {
            return meets_work_gate;
        }

        let Some(source_rows) = Self::physical_file_rows(physical_files) else {
            return false;
        };
        if dictionary_use == DictionaryUse::AmplifiedJoinPayload {
            return source_rows > 0
                && source_rows
                    .checked_mul(MIN_AMPLIFIED_JOIN_ROWS_PER_SOURCE_ROW)
                    .is_some_and(|minimum_rows| input_rows >= minimum_rows);
        }
        if dictionary_use != DictionaryUse::JoinPayload {
            return true;
        }
        source_rows > 0
            && source_rows <= MAX_JOIN_PAYLOAD_SOURCE_ROWS
            && source_rows
                .checked_mul(MIN_JOIN_PAYLOAD_ROWS_PER_SOURCE_ROW)
                .is_some_and(|minimum_rows| input_rows >= minimum_rows)
            && source_rows
                .checked_mul(MAX_JOIN_PAYLOAD_ROWS_PER_SOURCE_ROW)
                .is_some_and(|maximum_rows| input_rows < maximum_rows)
            && input_rows
                .checked_mul(UTF8_VIEW_SLOT_BYTES - size_of::<i32>())
                .is_some_and(|saved_bytes| saved_bytes >= MIN_JOIN_PAYLOAD_SAVED_BYTES)
    }

    fn restore_output_schema(
        output_schema: &SchemaRef,
        input: Arc<dyn ExecutionPlan>,
        group_columns: &[GroupColumn],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let encoded_groups: HashSet<_> = group_columns
            .iter()
            .flat_map(|column| column.group_indices.iter().copied())
            .collect();
        Self::restore_schema_columns(output_schema, input, &encoded_groups)
    }

    fn restore_schema_columns(
        output_schema: &SchemaRef,
        input: Arc<dyn ExecutionPlan>,
        encoded_columns: &HashSet<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let expressions =
            output_schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    let column = Arc::new(Column::new(field.name(), index))
                        as Arc<dyn PhysicalExpr>;
                    let expr = if encoded_columns.contains(&index) {
                        Arc::new(CastExpr::new_with_target_field(
                            column,
                            Arc::clone(field),
                            None,
                        )) as Arc<dyn PhysicalExpr>
                    } else {
                        column
                    };
                    (expr, field.name().clone())
                });
        Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
            expressions,
            input,
            output_schema.as_ref(),
        )?))
    }
}

#[cold]
#[inline(never)]
fn rewrite_dictionary_aggregate_candidate(
    plan: Arc<dyn ExecutionPlan>,
    context: &dyn PhysicalOptimizerContext,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    Ok(
        match DictionaryPreservation::try_rewrite_aggregate(&plan, context)? {
            Some(rewritten) => Transformed::yes(rewritten),
            None => Transformed::no(plan),
        },
    )
}

#[cold]
#[inline(never)]
fn rewrite_dictionary_filter_candidate(
    plan: Arc<dyn ExecutionPlan>,
    context: &dyn PhysicalOptimizerContext,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    Ok(
        match DictionaryPreservation::try_rewrite_filter(&plan, context)? {
            Some(rewritten) => Transformed::yes(rewritten),
            None => Transformed::no(plan),
        },
    )
}

impl PhysicalOptimizerRule for LimitedDistinctAggregationWithDictionaryPreservation {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let config = context.config_options();
        if !config.optimizer.enable_dictionary_preservation
            || !config.execution.collect_statistics
        {
            return LimitedDistinctAggregation::new().optimize(plan, config);
        }
        let optimize_distinct = config.optimizer.enable_distinct_aggregation_soft_limit;

        // Both optimizations target aggregates at this point in the pipeline.
        // Keep them in one traversal so enabling dictionary preservation does
        // not add a whole-plan walk to queries without an eligible column.
        plan.transform_down(|plan| {
            let plan = if optimize_distinct {
                let transformed = LimitedDistinctAggregation::transform_limit(plan)?;
                if transformed.transformed {
                    return Ok(transformed);
                }
                transformed.data
            } else {
                plan
            };

            // Keep scalar, expression, and non-string groups on the existing
            // rule's no-op path instead of entering the cold dictionary
            // analysis for every aggregate stage.
            let Some(aggregate) = plan.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(plan));
            };
            if !DictionaryPreservation::aggregate_has_dictionary_candidate(aggregate) {
                return Ok(Transformed::no(plan));
            }
            rewrite_dictionary_aggregate_candidate(plan, context)
        })
        .data()
    }

    fn name(&self) -> &str {
        "LimitedDistinctAggregation"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl PhysicalOptimizerRule for ProjectionPushdownWithDictionaryPreservation {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let config = context.config_options();
        if !config.optimizer.enable_dictionary_preservation
            || !config.execution.collect_statistics
        {
            return ProjectionPushdown::new().optimize(plan, config);
        }

        let alias_generator = AliasGenerator::new();
        let plan = plan
            .transform_up(|plan| match plan.downcast_ref::<NestedLoopJoinExec>() {
                None => Ok(Transformed::no(plan)),
                Some(join) => {
                    try_push_down_join_filter(Arc::clone(&plan), join, &alias_generator)
                }
            })
            .map(|transformed| transformed.data)?;

        let plan = plan.transform_down(remove_unnecessary_projections).data()?;
        plan.transform_down(|plan| {
            if let Some(new_plan) = try_split_leaf_projection(&plan)? {
                return Ok(Transformed::yes(new_plan));
            }
            if plan.downcast_ref::<FilterExec>().is_none() {
                return Ok(Transformed::no(plan));
            }
            rewrite_dictionary_filter_candidate(plan, context)
        })
        .data()
    }

    fn name(&self) -> &str {
        "ProjectionPushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl PhysicalOptimizerRule for DictionaryPreservation {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !context
            .config_options()
            .optimizer
            .enable_dictionary_preservation
        {
            return Ok(plan);
        }
        // A read-only walk avoids cloning and rebuilding child lists for the
        // common no-op case. Cache the first rewrite so queries with an
        // applicable candidate do not repeat its metadata and cost checks.
        let mut first_rewrite = None;
        plan.apply(|candidate| {
            let Some(rewritten) = self.try_rewrite_plan_node(candidate, context)? else {
                return Ok(TreeNodeRecursion::Continue);
            };
            first_rewrite = Some((Arc::clone(candidate), rewritten));
            Ok(TreeNodeRecursion::Stop)
        })?;
        let Some((first_original, first_rewritten)) = first_rewrite else {
            return Ok(plan);
        };
        let mut first_rewritten = Some(first_rewritten);

        plan.transform_down(|plan| {
            if Arc::ptr_eq(&plan, &first_original)
                && let Some(rewritten) = first_rewritten.take()
            {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(match self.try_rewrite_plan_node(&plan, context)? {
                Some(rewritten) => Transformed::yes(rewritten),
                None => Transformed::no(plan),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        match self.phase {
            DictionaryPhase::Aggregation => "DictionaryPreservation(Aggregation)",
            DictionaryPhase::Filter => "DictionaryPreservation(Filter)",
        }
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::{
        ArrayRef, BooleanArray, DictionaryArray, Int32Array, Int64Array, StringArray,
        StringViewArray,
    };
    use arrow::datatypes::{Field, Int32Type, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion_common::{
        ColumnStatistics, Constraints, JoinSide, NullEquality, PhysicalColumnStatistics,
        ScalarValue, Statistics,
    };
    use datafusion_datasource::PartitionedFile;
    use datafusion_datasource::file::FileSource;
    use datafusion_datasource::file_groups::FileGroup;
    use datafusion_datasource_parquet::source::ParquetSource;
    use datafusion_execution::object_store::ObjectStoreUrl;
    use datafusion_expr::ColumnarValue;
    use datafusion_expr::test::function_stub::count_udaf;
    use datafusion_functions_aggregate::{
        count::count_udaf as real_count_udaf, first_last::first_value_udaf, sum::sum_udaf,
    };
    use datafusion_physical_expr::PhysicalSortExpr;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::{IsNotNullExpr, LikeExpr};
    use datafusion_physical_expr_adapter::DefaultPhysicalExprAdapterFactory;
    use datafusion_physical_plan::aggregates::PhysicalGroupBy;
    use datafusion_physical_plan::filter::FilterExec;
    use datafusion_physical_plan::joins::utils::{ColumnIndex, JoinFilter};
    use datafusion_physical_plan::joins::{HashJoinExec, PartitionMode};

    fn aggregate_plan(
        value_bytes: &[usize],
        parquet_uncompressed_bytes: &[Option<usize>],
        dictionary_distinct_count_upper_bound: Option<usize>,
        include_physical_statistics: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq!(value_bytes.len(), parquet_uncompressed_bytes.len());
        let fields = value_bytes
            .iter()
            .enumerate()
            .map(|(index, _)| {
                Field::new(format!("key_{index}"), DataType::Utf8View, false)
            })
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(fields));
        let physical_statistics = PhysicalFileStatistics {
            num_rows: Some(10_000_000),
            column_statistics: value_bytes
                .iter()
                .zip(parquet_uncompressed_bytes)
                .enumerate()
                .map(|(index, (bytes, parquet_uncompressed_bytes))| {
                    (
                        index,
                        PhysicalColumnStatistics {
                            dictionary_distinct_count_upper_bound,
                            dictionary_distinct_count_source:
                                dictionary_distinct_count_upper_bound
                                    .map(|_| DictionaryDistinctCountSource::Footer),
                            native_dictionary_value_type: Some(DataType::Utf8),
                            min_row_group_value_bytes_per_row: Some(*bytes / 10_000_000),
                            min_row_group_value_bytes_per_encoded_byte:
                                parquet_uncompressed_bytes
                                    .filter(|bytes| *bytes != 0)
                                    .map(|encoded_bytes| *bytes / encoded_bytes),
                        },
                    )
                })
                .collect(),
        };
        let mut file = PartitionedFile::new("data.parquet", 1024);
        if include_physical_statistics {
            file = file.with_extension(physical_statistics);
        }
        let statistics = Statistics {
            num_rows: Precision::Exact(10_000_000),
            total_byte_size: Precision::Absent,
            column_statistics: value_bytes
                .iter()
                .map(|_| ColumnStatistics {
                    null_count: Precision::Exact(0),
                    ..Default::default()
                })
                .collect(),
        };
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file(file)
        .with_statistics(statistics)
        .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        let raw_input_schema = scan.schema();
        let raw_group_by = PhysicalGroupBy::new_single(
            schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    (
                        Arc::new(Column::new(field.name(), index))
                            as Arc<dyn PhysicalExpr>,
                        field.name().clone(),
                    )
                })
                .collect(),
        );
        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            raw_group_by,
            vec![],
            vec![],
            scan,
            Arc::clone(&raw_input_schema),
        )?);
        let final_group_by = PhysicalGroupBy::new_single(
            schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    (
                        Arc::new(Column::new(field.name(), index))
                            as Arc<dyn PhysicalExpr>,
                        field.name().clone(),
                    )
                })
                .collect(),
        );
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            final_group_by,
            vec![],
            vec![],
            partial,
            raw_input_schema,
        )?))
    }

    fn optimize(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        DictionaryPreservation::new().optimize(plan, &config)
    }

    fn optimize_limited_aggregation(
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        LimitedDistinctAggregationWithDictionaryPreservation::new()
            .optimize(plan, &config)
    }

    struct FixedStatisticsContext {
        config: ConfigOptions,
        statistics: Arc<Statistics>,
    }

    struct PanickingStatisticsContext {
        config: ConfigOptions,
    }

    struct CountingStatisticsContext {
        config: ConfigOptions,
        statistics: Arc<Statistics>,
        calls: AtomicUsize,
        fail_first: bool,
    }

    struct MissingPlanStatisticsContext {
        config: ConfigOptions,
        missing_plan: Arc<dyn ExecutionPlan>,
    }

    struct InexactZeroPlanStatisticsContext {
        config: ConfigOptions,
        zero_plan: Arc<dyn ExecutionPlan>,
    }

    impl PhysicalOptimizerContext for FixedStatisticsContext {
        fn config_options(&self) -> &ConfigOptions {
            &self.config
        }

        fn compute_statistics(
            &self,
            _plan: &Arc<dyn ExecutionPlan>,
            _args: &StatisticsArgs,
        ) -> Result<Arc<Statistics>> {
            Ok(Arc::clone(&self.statistics))
        }
    }

    impl PhysicalOptimizerContext for PanickingStatisticsContext {
        fn config_options(&self) -> &ConfigOptions {
            &self.config
        }

        fn compute_statistics(
            &self,
            _plan: &Arc<dyn ExecutionPlan>,
            _args: &StatisticsArgs,
        ) -> Result<Arc<Statistics>> {
            panic!("early cardinality rejection must not compute plan statistics")
        }
    }

    impl PhysicalOptimizerContext for CountingStatisticsContext {
        fn config_options(&self) -> &ConfigOptions {
            &self.config
        }

        fn compute_statistics(
            &self,
            _plan: &Arc<dyn ExecutionPlan>,
            _args: &StatisticsArgs,
        ) -> Result<Arc<Statistics>> {
            let call = self.calls.fetch_add(1, Ordering::Relaxed);
            if self.fail_first && call == 0 {
                return Err(datafusion_common::DataFusionError::Execution(
                    "expected empty-input statistics probe failure".to_string(),
                ));
            }
            Ok(Arc::clone(&self.statistics))
        }
    }

    impl PhysicalOptimizerContext for MissingPlanStatisticsContext {
        fn config_options(&self) -> &ConfigOptions {
            &self.config
        }

        fn compute_statistics(
            &self,
            plan: &Arc<dyn ExecutionPlan>,
            args: &StatisticsArgs,
        ) -> Result<Arc<Statistics>> {
            if Arc::ptr_eq(plan, &self.missing_plan) {
                return Ok(Arc::new(Statistics::new_unknown(plan.schema().as_ref())));
            }
            ConfigOnlyContext::new(&self.config).compute_statistics(plan, args)
        }
    }

    impl PhysicalOptimizerContext for InexactZeroPlanStatisticsContext {
        fn config_options(&self) -> &ConfigOptions {
            &self.config
        }

        fn compute_statistics(
            &self,
            plan: &Arc<dyn ExecutionPlan>,
            args: &StatisticsArgs,
        ) -> Result<Arc<Statistics>> {
            if Arc::ptr_eq(plan, &self.zero_plan) {
                let mut statistics = Statistics::new_unknown(plan.schema().as_ref());
                statistics.num_rows = Precision::Inexact(0);
                return Ok(Arc::new(statistics));
            }
            ConfigOnlyContext::new(&self.config).compute_statistics(plan, args)
        }
    }

    fn optimize_with_statistics(
        plan: Arc<dyn ExecutionPlan>,
        statistics: Statistics,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        let context = FixedStatisticsContext {
            config,
            statistics: Arc::new(statistics),
        };
        DictionaryPreservation::new().optimize_with_context(plan, &context)
    }

    fn optimize_filter(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        DictionaryPreservation::new_filter_pass().optimize(plan, &config)
    }

    fn optimize_with_counted_statistics(
        plan: Arc<dyn ExecutionPlan>,
        statistics: Statistics,
        fail_first: bool,
    ) -> Result<(Arc<dyn ExecutionPlan>, usize)> {
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        let context = CountingStatisticsContext {
            config,
            statistics: Arc::new(statistics),
            calls: AtomicUsize::new(0),
            fail_first,
        };
        let optimized =
            DictionaryPreservation::new().optimize_with_context(plan, &context)?;
        Ok((optimized, context.calls.load(Ordering::Relaxed)))
    }

    fn join_output_statistics(num_rows: Precision<usize>) -> Statistics {
        Statistics {
            num_rows,
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    ..Default::default()
                },
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    ..Default::default()
                },
            ],
        }
    }

    fn candidate_physical_statistics(
        column_count: usize,
        candidate_index: usize,
        native_value_type: DataType,
        value_bytes_per_row: usize,
        value_bytes_per_parquet_byte: usize,
    ) -> PhysicalFileStatistics {
        candidate_physical_statistics_with_distinct_count(
            column_count,
            candidate_index,
            native_value_type,
            value_bytes_per_row,
            value_bytes_per_parquet_byte,
            Some(100),
        )
    }

    fn candidate_physical_statistics_with_distinct_count(
        column_count: usize,
        candidate_index: usize,
        native_value_type: DataType,
        value_bytes_per_row: usize,
        value_bytes_per_parquet_byte: usize,
        dictionary_distinct_count_upper_bound: Option<usize>,
    ) -> PhysicalFileStatistics {
        PhysicalFileStatistics {
            num_rows: Some(10_000_000),
            column_statistics: (0..column_count)
                .map(|index| {
                    let statistics = if index == candidate_index {
                        PhysicalColumnStatistics {
                            dictionary_distinct_count_upper_bound,
                            dictionary_distinct_count_source:
                                dictionary_distinct_count_upper_bound
                                    .map(|_| DictionaryDistinctCountSource::Footer),
                            native_dictionary_value_type: Some(native_value_type.clone()),
                            min_row_group_value_bytes_per_row: Some(value_bytes_per_row),
                            min_row_group_value_bytes_per_encoded_byte: Some(
                                value_bytes_per_parquet_byte,
                            ),
                        }
                    } else {
                        PhysicalColumnStatistics::default()
                    };
                    (index, statistics)
                })
                .collect(),
        }
    }

    fn candidate_file(
        path: &str,
        column_count: usize,
        candidate_index: usize,
        native_value_type: DataType,
        value_bytes_per_row: usize,
        value_bytes_per_parquet_byte: usize,
    ) -> PartitionedFile {
        PartitionedFile::new(path, 1024).with_extension(candidate_physical_statistics(
            column_count,
            candidate_index,
            native_value_type,
            value_bytes_per_row,
            value_bytes_per_parquet_byte,
        ))
    }

    fn candidate_file_with_distinct_count(
        path: &str,
        column_count: usize,
        candidate_index: usize,
        native_value_type: DataType,
        value_bytes_per_row: usize,
        value_bytes_per_parquet_byte: usize,
        dictionary_distinct_count_upper_bound: Option<usize>,
    ) -> PartitionedFile {
        PartitionedFile::new(path, 1024).with_extension(
            candidate_physical_statistics_with_distinct_count(
                column_count,
                candidate_index,
                native_value_type,
                value_bytes_per_row,
                value_bytes_per_parquet_byte,
                dictionary_distinct_count_upper_bound,
            ),
        )
    }

    fn candidate_file_with_dictionary_page_bound(
        path: &str,
        column_count: usize,
        candidate_index: usize,
    ) -> PartitionedFile {
        let mut statistics = candidate_physical_statistics(
            column_count,
            candidate_index,
            DataType::Utf8,
            24,
            6,
        );
        let column = &mut statistics.column_statistics[candidate_index].1;
        column.dictionary_distinct_count_upper_bound = Some(100);
        column.dictionary_distinct_count_source =
            Some(DictionaryDistinctCountSource::DictionaryPage);
        PartitionedFile::new(path, 1024).with_extension(statistics)
    }

    fn scan_plan(
        schema: SchemaRef,
        files: Vec<PartitionedFile>,
        projection: Option<Vec<usize>>,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut source = ParquetSource::new(Arc::clone(&schema));
        if let Some(predicate) = predicate {
            source = source.with_predicate(predicate);
        }
        let statistics = Statistics {
            num_rows: Precision::Exact(10_000_000),
            total_byte_size: Precision::Absent,
            column_statistics: schema
                .fields()
                .iter()
                .map(|_| ColumnStatistics {
                    null_count: Precision::Exact(0),
                    ..Default::default()
                })
                .collect(),
        };
        let mut builder = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(source),
        )
        .with_statistics(statistics)
        .with_limit(limit);
        for file in files {
            builder = builder.with_file(file);
        }
        builder = builder.with_projection_indices(projection)?;
        Ok(DataSourceExec::from_data_source(builder.build()))
    }

    fn equality_filter_plan(
        project_candidate: bool,
        value_bytes_per_parquet_byte: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("measure", DataType::Int64, false),
            Field::new("filter_key", DataType::Utf8View, true),
        ]));
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("filter_key", 1)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                "target".to_string(),
            )))),
        )) as Arc<dyn PhysicalExpr>;
        let file = candidate_file(
            "data.parquet",
            2,
            1,
            DataType::Utf8,
            12,
            value_bytes_per_parquet_byte,
        );
        let scan =
            scan_plan(schema, vec![file], None, Some(Arc::clone(&predicate)), None)?;
        let projection = if project_candidate {
            vec![0, 1]
        } else {
            vec![0]
        };
        Ok(Arc::new(
            FilterExecBuilder::new(predicate, scan)
                .apply_projection(Some(projection))?
                .build()?,
        ))
    }

    fn with_filter_scan_num_rows(
        plan: &Arc<dyn ExecutionPlan>,
        num_rows: Precision<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let filter = plan
            .downcast_ref::<FilterExec>()
            .expect("test plan should be a filter");
        let config = find_scan(plan)
            .expect("test plan should contain a file scan")
            .clone();
        let mut statistics = config.statistics();
        statistics.num_rows = num_rows;
        let scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::from(config)
                .with_statistics(statistics)
                .build(),
        );
        Ok(Arc::new(
            FilterExecBuilder::from(filter).with_input(scan).build()?,
        ))
    }

    fn assert_predicate_result(
        predicate: &Arc<dyn PhysicalExpr>,
        batch: &RecordBatch,
        expected: Vec<Option<bool>>,
    ) -> Result<()> {
        let ColumnarValue::Array(actual) = predicate.evaluate(batch)? else {
            panic!("filter predicate should evaluate to an array");
        };
        let actual = actual
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("filter predicate should return a BooleanArray");
        assert_eq!(actual, &BooleanArray::from(expected));
        Ok(())
    }

    fn q19_filter_predicate(
        schema: &Schema,
        shipmode_index: usize,
        shipinstruct_index: usize,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let literal = |value: Option<&str>| {
            Arc::new(Literal::new(match value {
                Some(value) => ScalarValue::Utf8View(Some(value.to_string())),
                None => ScalarValue::Null,
            })) as Arc<dyn PhysicalExpr>
        };
        let in_list = |values: &[Option<&str>]| -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(InListExpr::try_new(
                Arc::new(Column::new("shipmode", shipmode_index)),
                values.iter().map(|value| literal(*value)).collect(),
                false,
                schema,
            )?))
        };
        let instruct_eq = |value: &str| {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("shipinstruct", shipinstruct_index)),
                Operator::Eq,
                literal(Some(value)),
            )) as Arc<dyn PhysicalExpr>
        };
        let branch = |modes: &[Option<&str>],
                      instruction: &str|
         -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(BinaryExpr::new(
                in_list(modes)?,
                Operator::And,
                instruct_eq(instruction),
            )))
        };
        Ok(Arc::new(BinaryExpr::new(
            branch(&[Some("AIR"), Some("AIR REG")], "DELIVER IN PERSON")?,
            Operator::Or,
            branch(&[Some("SHIP"), None], "TAKE BACK RETURN")?,
        )))
    }

    fn single_group_aggregate(
        input: Arc<dyn ExecutionPlan>,
        group_index: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_schema = input.schema();
        let field = input_schema.field(group_index);
        let group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new(field.name(), group_index)) as Arc<dyn PhysicalExpr>,
            field.name().clone(),
        )]);
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![],
            vec![],
            input,
            input_schema,
        )?))
    }

    fn statistics_scan(
        schema: SchemaRef,
        rows: usize,
        distinct_counts: &[Option<usize>],
        physical_statistics: Option<PhysicalFileStatistics>,
        constraints: Constraints,
    ) -> Arc<dyn ExecutionPlan> {
        assert_eq!(schema.fields().len(), distinct_counts.len());
        let mut file = PartitionedFile::new("data.parquet", 1024);
        if let Some(physical_statistics) = physical_statistics {
            file = file.with_extension(physical_statistics);
        }
        let statistics = Statistics {
            num_rows: Precision::Exact(rows),
            total_byte_size: Precision::Absent,
            column_statistics: distinct_counts
                .iter()
                .map(|distinct_count| ColumnStatistics {
                    null_count: Precision::Exact(0),
                    distinct_count: distinct_count
                        .map(Precision::Exact)
                        .unwrap_or(Precision::Absent),
                    ..Default::default()
                })
                .collect(),
        };
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_file(file)
        .with_statistics(statistics)
        .with_constraints(constraints)
        .build();
        DataSourceExec::from_data_source(config)
    }

    fn join_payload_input(
        source_rows: usize,
        carried_rows: usize,
        unique_build_key: bool,
        anchor_mode: PartitionMode,
        downstream_join_type: JoinType,
        storage_ratio: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let source_schema = Arc::new(Schema::new(vec![
            Field::new("build_key", DataType::Int64, false),
            Field::new("payload", DataType::Utf8View, false),
        ]));
        let physical_statistics = PhysicalFileStatistics {
            num_rows: Some(source_rows),
            column_statistics: vec![
                (0, PhysicalColumnStatistics::default()),
                (
                    1,
                    PhysicalColumnStatistics {
                        dictionary_distinct_count_upper_bound: Some(100),
                        dictionary_distinct_count_source: Some(
                            DictionaryDistinctCountSource::Footer,
                        ),
                        native_dictionary_value_type: Some(DataType::Utf8),
                        min_row_group_value_bytes_per_row: Some(24),
                        min_row_group_value_bytes_per_encoded_byte: Some(storage_ratio),
                    },
                ),
            ],
        };
        let constraints = if unique_build_key {
            Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])])
        } else {
            Constraints::default()
        };
        let source = statistics_scan(
            source_schema,
            source_rows,
            &[Some(source_rows), Some(100)],
            Some(physical_statistics),
            constraints,
        );
        let source =
            Arc::new(CoalescePartitionsExec::new(source)) as Arc<dyn ExecutionPlan>;

        let fact_schema = Arc::new(Schema::new(vec![
            Field::new("fact_key", DataType::Int64, false),
            Field::new("filter_key", DataType::Int64, false),
        ]));
        let fact = statistics_scan(
            fact_schema,
            carried_rows,
            &[Some(source_rows), Some(carried_rows)],
            None,
            Constraints::default(),
        );
        let amplified = Arc::new(HashJoinExec::try_new(
            source,
            fact,
            vec![(
                Arc::new(Column::new("build_key", 0)),
                Arc::new(Column::new("fact_key", 0)),
            )],
            None,
            &JoinType::Inner,
            Some(vec![1, 3]),
            anchor_mode,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        let filter_keys = statistics_scan(
            Arc::new(Schema::new(vec![Field::new(
                "filter_key",
                DataType::Int64,
                false,
            )])),
            source_rows,
            &[Some(source_rows)],
            None,
            Constraints::default(),
        );
        let downstream = match downstream_join_type {
            JoinType::LeftSemi => HashJoinExec::try_new(
                amplified,
                filter_keys,
                vec![(
                    Arc::new(Column::new("filter_key", 1)),
                    Arc::new(Column::new("filter_key", 0)),
                )],
                None,
                &JoinType::LeftSemi,
                Some(vec![0, 1]),
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )?,
            JoinType::RightSemi => HashJoinExec::try_new(
                filter_keys,
                amplified,
                vec![(
                    Arc::new(Column::new("filter_key", 0)),
                    Arc::new(Column::new("filter_key", 1)),
                )],
                None,
                &JoinType::RightSemi,
                Some(vec![0, 1]),
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )?,
            _ => panic!("test helper requires a preserved-side semi join"),
        };
        Ok(Arc::new(downstream))
    }

    fn filtered_join_payload_input(
        source_rows: usize,
        carried_rows: usize,
        storage_ratio: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = join_payload_input(
            source_rows,
            carried_rows,
            true,
            PartitionMode::CollectLeft,
            JoinType::RightSemi,
            storage_ratio,
        )?;
        let join = input
            .downcast_ref::<HashJoinExec>()
            .expect("join payload input should end in a hash join");
        let filter = JoinFilter::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("left_filter_key", 0)),
                Operator::NotEq,
                Arc::new(Column::new("right_filter_key", 1)),
            )),
            vec![
                ColumnIndex {
                    index: 0,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Right,
                },
            ],
            Arc::new(Schema::new(vec![
                Field::new("left_filter_key", DataType::Int64, false),
                Field::new("right_filter_key", DataType::Int64, false),
            ])),
        );
        Ok(Arc::new(join.builder().with_filter(Some(filter)).build()?))
    }

    fn two_inner_join_payload_input() -> Result<Arc<dyn ExecutionPlan>> {
        let downstream = join_payload_input(
            10_000,
            100_000,
            true,
            PartitionMode::CollectLeft,
            JoinType::RightSemi,
            6,
        )?;
        let downstream = downstream
            .downcast_ref::<HashJoinExec>()
            .expect("join payload input should end in a hash join");
        let anchor = Arc::clone(downstream.right());
        let dimension = statistics_scan(
            Arc::new(Schema::new(vec![Field::new(
                "filter_key",
                DataType::Int64,
                false,
            )])),
            10_000,
            &[Some(10_000)],
            None,
            Constraints::default(),
        );
        Ok(Arc::new(HashJoinExec::try_new(
            anchor,
            dimension,
            vec![(
                Arc::new(Column::new("filter_key", 1)),
                Arc::new(Column::new("filter_key", 0)),
            )],
            None,
            &JoinType::Inner,
            Some(vec![0, 1]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    }

    fn q21_join_input(
        carried_rows: usize,
        unique_build_key: bool,
        anchor_mode: PartitionMode,
        final_join_type: JoinType,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut input = join_payload_input(
            10_000,
            carried_rows,
            unique_build_key,
            anchor_mode,
            JoinType::RightSemi,
            0,
        )?;

        // Model the remaining Q21 chain: a second right-semi join followed by
        // left-semi and left-anti existence checks. The final join type is
        // parameterized to exercise an invalid non-preserving near miss.
        let nation = statistics_scan(
            Arc::new(Schema::new(vec![Field::new(
                "filter_key",
                DataType::Int64,
                false,
            )])),
            25,
            &[Some(25)],
            None,
            Constraints::default(),
        );
        input = Arc::new(HashJoinExec::try_new(
            nation,
            input,
            vec![(
                Arc::new(Column::new("filter_key", 0)),
                Arc::new(Column::new("filter_key", 1)),
            )],
            None,
            &JoinType::RightSemi,
            Some(vec![0, 1]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);

        for join_type in [JoinType::LeftSemi, final_join_type] {
            let lineitem = statistics_scan(
                Arc::new(Schema::new(vec![Field::new(
                    "filter_key",
                    DataType::Int64,
                    false,
                )])),
                3_790_000,
                &[Some(1_000_000)],
                None,
                Constraints::default(),
            );
            let join_filter =
                matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti).then(|| {
                    JoinFilter::new(
                        Arc::new(BinaryExpr::new(
                            Arc::new(Column::new("left_filter_key", 0)),
                            Operator::NotEq,
                            Arc::new(Column::new("right_filter_key", 1)),
                        )),
                        vec![
                            ColumnIndex {
                                index: 1,
                                side: JoinSide::Left,
                            },
                            ColumnIndex {
                                index: 0,
                                side: JoinSide::Right,
                            },
                        ],
                        Arc::new(Schema::new(vec![
                            Field::new("left_filter_key", DataType::Int64, false),
                            Field::new("right_filter_key", DataType::Int64, false),
                        ])),
                    )
                });
            input = Arc::new(HashJoinExec::try_new(
                input,
                lineitem,
                vec![(
                    Arc::new(Column::new("filter_key", 1)),
                    Arc::new(Column::new("filter_key", 0)),
                )],
                join_filter,
                &join_type,
                Some(vec![0, 1]),
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )?);
        }
        Ok(input)
    }

    fn join_payload_group_count_aggregate(
        input: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_schema = input.schema();
        let group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new("payload", 0)) as Arc<dyn PhysicalExpr>,
            "payload".to_string(),
        )]);
        let aggregate = Arc::new(
            AggregateExprBuilder::new(
                real_count_udaf(),
                vec![Arc::new(Column::new("filter_key", 1))],
            )
            .schema(Arc::clone(&input_schema))
            .alias("count_rows")
            .build()?,
        );
        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&aggregate)],
            vec![None],
            input,
            Arc::clone(&input_schema),
        )?) as Arc<dyn ExecutionPlan>;
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            partial,
            input_schema,
        )?))
    }

    fn q21_join_aggregate(
        carried_rows: usize,
        unique_build_key: bool,
        anchor_mode: PartitionMode,
        final_join_type: JoinType,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        join_payload_group_count_aggregate(q21_join_input(
            carried_rows,
            unique_build_key,
            anchor_mode,
            final_join_type,
        )?)
    }

    fn join_payload_aggregate(
        source_rows: usize,
        carried_rows: usize,
        unique_build_key: bool,
        anchor_mode: PartitionMode,
        downstream_join_type: JoinType,
        storage_ratio: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        join_payload_group_count_aggregate(join_payload_input(
            source_rows,
            carried_rows,
            unique_build_key,
            anchor_mode,
            downstream_join_type,
            storage_ratio,
        )?)
    }

    fn profitable_scan_with_bound(
        schema: SchemaRef,
        dictionary_distinct_count_upper_bound: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let physical_statistics = PhysicalFileStatistics {
            num_rows: Some(10_000_000),
            column_statistics: schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, _)| {
                    let statistics = if index == 1 {
                        PhysicalColumnStatistics {
                            dictionary_distinct_count_upper_bound: Some(
                                dictionary_distinct_count_upper_bound,
                            ),
                            dictionary_distinct_count_source: Some(
                                DictionaryDistinctCountSource::Footer,
                            ),
                            native_dictionary_value_type: Some(DataType::Utf8),
                            min_row_group_value_bytes_per_row: Some(24),
                            min_row_group_value_bytes_per_encoded_byte: Some(6),
                        }
                    } else {
                        PhysicalColumnStatistics::default()
                    };
                    (index, statistics)
                })
                .collect(),
        };
        let file = PartitionedFile::new("data.parquet", 1024)
            .with_extension(physical_statistics);
        let statistics = Statistics {
            num_rows: Precision::Exact(10_000_000),
            total_byte_size: Precision::Absent,
            column_statistics: schema
                .fields()
                .iter()
                .map(|_| ColumnStatistics {
                    null_count: Precision::Exact(0),
                    ..Default::default()
                })
                .collect(),
        };
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_file(file)
        .with_statistics(statistics)
        .build();
        DataSourceExec::from_data_source(config)
    }

    fn profitable_scan(schema: SchemaRef) -> Arc<dyn ExecutionPlan> {
        profitable_scan_with_bound(schema, 100)
    }

    #[derive(Clone, Copy)]
    enum JoinPlanShape {
        Safe,
        CandidateIsJoinKey,
        InputFilter,
        DuplicateProjection,
        FilteredJoin,
        FetchedJoin,
        LeftJoin,
        DuplicateJoinProjection,
        MixedTypePayloadGroup,
        MixedTypeGroup,
        TransformedJoinKeyGroup,
        ProjectedJoinKeyGroup,
        ProjectedJoinKeyGroupingSet,
        GroupingSet,
    }

    fn join_aggregate_plan(shape: JoinPlanShape) -> Result<Arc<dyn ExecutionPlan>> {
        join_aggregate_plan_with_bound(shape, 100)
    }

    fn join_aggregate_plan_with_bound(
        shape: JoinPlanShape,
        dictionary_distinct_count_upper_bound: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let candidate_is_join_key = matches!(shape, JoinPlanShape::CandidateIsJoinKey);
        let mut left_fields = vec![
            Field::new("join_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ];
        if matches!(
            shape,
            JoinPlanShape::MixedTypePayloadGroup
                | JoinPlanShape::MixedTypeGroup
                | JoinPlanShape::TransformedJoinKeyGroup
                | JoinPlanShape::ProjectedJoinKeyGroup
                | JoinPlanShape::ProjectedJoinKeyGroupingSet
        ) {
            left_fields.push(Field::new(
                "unprofitable_group_key",
                DataType::Utf8View,
                false,
            ));
        }
        let left_schema = Arc::new(Schema::new(left_fields));
        let mut left = profitable_scan_with_bound(
            left_schema,
            dictionary_distinct_count_upper_bound,
        );
        if matches!(shape, JoinPlanShape::InputFilter) {
            let predicate =
                Arc::new(IsNotNullExpr::new(Arc::new(Column::new("group_key", 1))));
            left = Arc::new(FilterExec::try_new(predicate, left)?);
        }

        let right_type = if candidate_is_join_key {
            DataType::Utf8View
        } else {
            DataType::Int64
        };
        let right_schema = Arc::new(Schema::new(vec![Field::new(
            "right_key",
            right_type,
            false,
        )]));
        let right = scan_plan(
            right_schema,
            vec![PartitionedFile::new("right.parquet", 1024)],
            None,
            None,
            None,
        )?;
        let left_join_index = usize::from(candidate_is_join_key);
        let join_filter = matches!(shape, JoinPlanShape::FilteredJoin).then(|| {
            JoinFilter::new(
                Arc::new(IsNotNullExpr::new(Arc::new(Column::new("group_key", 0)))),
                vec![ColumnIndex {
                    index: 1,
                    side: JoinSide::Left,
                }],
                Arc::new(Schema::new(vec![Field::new(
                    "group_key",
                    DataType::Utf8View,
                    false,
                )])),
            )
        });
        let join_type = if matches!(shape, JoinPlanShape::LeftJoin) {
            JoinType::Left
        } else {
            JoinType::Inner
        };
        let join_projection = match shape {
            JoinPlanShape::DuplicateJoinProjection => vec![1, 1],
            JoinPlanShape::MixedTypePayloadGroup => vec![1, 2],
            JoinPlanShape::MixedTypeGroup
            | JoinPlanShape::TransformedJoinKeyGroup
            | JoinPlanShape::ProjectedJoinKeyGroup
            | JoinPlanShape::ProjectedJoinKeyGroupingSet => vec![1, 2, 0],
            _ => vec![1],
        };
        let join = HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new(
                    if candidate_is_join_key {
                        "group_key"
                    } else {
                        "join_key"
                    },
                    left_join_index,
                )),
                Arc::new(Column::new("right_key", 0)),
            )],
            join_filter,
            &join_type,
            Some(join_projection),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?;
        let join = if matches!(shape, JoinPlanShape::FetchedJoin) {
            join.builder().with_fetch(Some(1)).build()?
        } else {
            join
        };
        let join = Arc::new(join) as Arc<dyn ExecutionPlan>;

        let mut projection_expr = vec![(
            Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
            "group_key".to_string(),
        )];
        if matches!(shape, JoinPlanShape::DuplicateProjection) {
            projection_expr.push((
                Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
                "duplicate_group_key".to_string(),
            ));
        } else if matches!(
            shape,
            JoinPlanShape::MixedTypePayloadGroup
                | JoinPlanShape::MixedTypeGroup
                | JoinPlanShape::TransformedJoinKeyGroup
                | JoinPlanShape::ProjectedJoinKeyGroup
                | JoinPlanShape::ProjectedJoinKeyGroupingSet
        ) {
            projection_expr.push((
                Arc::new(Column::new("unprofitable_group_key", 1))
                    as Arc<dyn PhysicalExpr>,
                "unprofitable_group_key".to_string(),
            ));
            if matches!(
                shape,
                JoinPlanShape::MixedTypeGroup
                    | JoinPlanShape::TransformedJoinKeyGroup
                    | JoinPlanShape::ProjectedJoinKeyGroup
                    | JoinPlanShape::ProjectedJoinKeyGroupingSet
            ) {
                let group_id =
                    Arc::new(Column::new("join_key", 2)) as Arc<dyn PhysicalExpr>;
                let group_id = if matches!(
                    shape,
                    JoinPlanShape::ProjectedJoinKeyGroup
                        | JoinPlanShape::ProjectedJoinKeyGroupingSet
                ) {
                    Arc::new(BinaryExpr::new(
                        group_id,
                        Operator::Plus,
                        Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
                    )) as Arc<dyn PhysicalExpr>
                } else {
                    group_id
                };
                projection_expr.push((group_id, "group_id".to_string()));
            }
        }
        let projection = Arc::new(ProjectionExec::try_new(projection_expr, join)?)
            as Arc<dyn ExecutionPlan>;
        let input_schema = projection.schema();
        let mut group_expr = vec![(
            Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
            "group_key".to_string(),
        )];
        if matches!(
            shape,
            JoinPlanShape::MixedTypePayloadGroup
                | JoinPlanShape::MixedTypeGroup
                | JoinPlanShape::TransformedJoinKeyGroup
                | JoinPlanShape::ProjectedJoinKeyGroup
                | JoinPlanShape::ProjectedJoinKeyGroupingSet
        ) {
            group_expr.push((
                Arc::new(Column::new("unprofitable_group_key", 1))
                    as Arc<dyn PhysicalExpr>,
                "unprofitable_group_key".to_string(),
            ));
            if matches!(
                shape,
                JoinPlanShape::MixedTypeGroup
                    | JoinPlanShape::TransformedJoinKeyGroup
                    | JoinPlanShape::ProjectedJoinKeyGroup
                    | JoinPlanShape::ProjectedJoinKeyGroupingSet
            ) {
                let group_id =
                    Arc::new(Column::new("group_id", 2)) as Arc<dyn PhysicalExpr>;
                let group_id = if matches!(shape, JoinPlanShape::TransformedJoinKeyGroup)
                {
                    Arc::new(BinaryExpr::new(
                        group_id,
                        Operator::Plus,
                        Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
                    )) as Arc<dyn PhysicalExpr>
                } else {
                    group_id
                };
                group_expr.push((group_id, "group_id".to_string()));
            }
        }
        let group_by = if matches!(
            shape,
            JoinPlanShape::GroupingSet | JoinPlanShape::ProjectedJoinKeyGroupingSet
        ) {
            let null_expr = group_expr
                .iter()
                .map(|(expr, alias)| {
                    let data_type = expr.data_type(input_schema.as_ref())?;
                    Ok((
                        Arc::new(Literal::new(ScalarValue::try_new_null(&data_type)?))
                            as Arc<dyn PhysicalExpr>,
                        alias.clone(),
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            let all_values = vec![false; group_expr.len()];
            let mut candidate_null = all_values.clone();
            candidate_null[0] = true;
            PhysicalGroupBy::new(
                group_expr,
                null_expr,
                vec![all_values, candidate_null],
                true,
            )
        } else {
            PhysicalGroupBy::new_single(group_expr)
        };
        if matches!(
            shape,
            JoinPlanShape::MixedTypePayloadGroup
                | JoinPlanShape::MixedTypeGroup
                | JoinPlanShape::TransformedJoinKeyGroup
                | JoinPlanShape::ProjectedJoinKeyGroup
                | JoinPlanShape::ProjectedJoinKeyGroupingSet
                | JoinPlanShape::GroupingSet
        ) {
            let final_group_by = group_by.as_final();
            let partial = Arc::new(AggregateExec::try_new(
                AggregateMode::Partial,
                group_by,
                vec![],
                vec![],
                projection,
                Arc::clone(&input_schema),
            )?);
            return Ok(Arc::new(AggregateExec::try_new(
                AggregateMode::FinalPartitioned,
                final_group_by,
                vec![],
                vec![],
                partial,
                input_schema,
            )?));
        }
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![],
            vec![],
            projection,
            input_schema,
        )?))
    }

    fn case_aggregate_plan(
        input: Arc<dyn ExecutionPlan>,
        transformed_candidate_group: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_schema = input.schema();
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("day_name", 1)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                "Sunday".to_string(),
            )))),
        )) as Arc<dyn PhysicalExpr>;
        let case = Arc::new(CaseExpr::try_new(
            None,
            vec![(
                predicate,
                Arc::new(Literal::new(ScalarValue::Int64(Some(1))))
                    as Arc<dyn PhysicalExpr>,
            )],
            Some(Arc::new(Literal::new(ScalarValue::Int64(Some(0))))),
        )?) as Arc<dyn PhysicalExpr>;
        let aggregate = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![case])
                .schema(Arc::clone(&input_schema))
                .alias("sunday_count")
                .build()?,
        );
        let group_by = if transformed_candidate_group {
            PhysicalGroupBy::new_single(vec![(
                Arc::new(CastExpr::new(
                    Arc::new(Column::new("day_name", 1)),
                    DataType::Utf8,
                    None,
                )) as Arc<dyn PhysicalExpr>,
                "day_name".to_string(),
            )])
        } else {
            PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new("group_id", 0)) as Arc<dyn PhysicalExpr>,
                "group_id".to_string(),
            )])
        };
        let final_group_by = group_by.as_final();
        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group_by,
            vec![Arc::clone(&aggregate)],
            vec![None],
            input,
            Arc::clone(&input_schema),
        )?);
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            final_group_by,
            vec![aggregate],
            vec![None],
            partial,
            input_schema,
        )?))
    }

    fn joined_case_input_with_bound(
        dictionary_distinct_count_upper_bound: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("join_key", DataType::Int64, false),
            Field::new("day_name", DataType::Utf8View, false),
            Field::new("group_id", DataType::Int64, false),
        ]));
        let left = profitable_scan_with_bound(
            left_schema,
            dictionary_distinct_count_upper_bound,
        );
        let right_schema = Arc::new(Schema::new(vec![Field::new(
            "right_key",
            DataType::Int64,
            false,
        )]));
        let right = scan_plan(
            right_schema,
            vec![PartitionedFile::new("right.parquet", 1024)],
            None,
            None,
            None,
        )?;
        Ok(Arc::new(HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new("join_key", 0)),
                Arc::new(Column::new("right_key", 0)),
            )],
            None,
            &JoinType::Inner,
            Some(vec![2, 1]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>)
    }

    fn joined_case_input() -> Result<Arc<dyn ExecutionPlan>> {
        joined_case_input_with_bound(100)
    }

    fn joined_case_aggregate_plan_with_bound(
        dictionary_distinct_count_upper_bound: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        case_aggregate_plan(
            joined_case_input_with_bound(dictionary_distinct_count_upper_bound)?,
            false,
        )
    }

    fn joined_case_aggregate_plan() -> Result<Arc<dyn ExecutionPlan>> {
        joined_case_aggregate_plan_with_bound(100)
    }

    fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<&FileScanConfig> {
        if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
            return scan.data_source().downcast_ref::<FileScanConfig>();
        }
        plan.children()
            .into_iter()
            .find_map(|child| find_scan(child))
    }

    fn find_scan_with_field<'a>(
        plan: &'a Arc<dyn ExecutionPlan>,
        field_name: &str,
    ) -> Option<&'a FileScanConfig> {
        if let Some(scan) = plan.downcast_ref::<DataSourceExec>()
            && scan
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == field_name)
        {
            return scan.data_source().downcast_ref::<FileScanConfig>();
        }
        plan.children()
            .into_iter()
            .find_map(|child| find_scan_with_field(child, field_name))
    }

    fn find_hash_join(plan: &Arc<dyn ExecutionPlan>) -> Option<&HashJoinExec> {
        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            return Some(join);
        }
        plan.children()
            .into_iter()
            .find_map(|child| find_hash_join(child))
    }

    fn rewritten_aggregate_chain(
        plan: &Arc<dyn ExecutionPlan>,
    ) -> (&AggregateExec, &AggregateExec) {
        let projection = plan
            .downcast_ref::<ProjectionExec>()
            .expect("eligible aggregation should have a schema-restoring projection");
        let final_agg = projection
            .input()
            .downcast_ref::<AggregateExec>()
            .expect("projection input should be final aggregate");
        let partial_agg = final_agg
            .input()
            .downcast_ref::<AggregateExec>()
            .expect("final aggregate input should be partial aggregate");
        (final_agg, partial_agg)
    }

    fn rewritten_scan(plan: &Arc<dyn ExecutionPlan>) -> &FileScanConfig {
        let (_, partial_agg) = rewritten_aggregate_chain(plan);
        let scan = partial_agg
            .input()
            .downcast_ref::<DataSourceExec>()
            .expect("partial aggregate input should be scan");
        scan.data_source()
            .downcast_ref::<FileScanConfig>()
            .expect("scan should use FileScanConfig")
    }

    #[test]
    fn rewrites_profitable_group_key_and_preserves_output_schema() -> Result<()> {
        let plan = aggregate_plan(&[240_000_000], &[Some(12_000_000)], Some(100), true)?;
        let original_schema = plan.schema();
        let optimized = optimize(plan)?;

        assert_eq!(optimized.schema(), original_schema);
        let (final_agg, partial_agg) = rewritten_aggregate_chain(&optimized);
        assert!(!final_agg.uses_compact_int32_dictionary_group_values());
        assert!(partial_agg.uses_compact_int32_dictionary_group_values());
        let scan = rewritten_scan(&optimized);
        assert_eq!(
            scan.file_schema().field(0).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        let optimized_again = optimize(Arc::clone(&optimized))?;
        assert!(
            Arc::ptr_eq(&optimized_again, &optimized),
            "dictionary rewrite should be idempotent"
        );
        Ok(())
    }

    #[test]
    fn preserves_nonempty_output_metadata() -> Result<()> {
        let field_metadata = HashMap::from([(
            "field-metadata-key".to_string(),
            "field-metadata-value".to_string(),
        )]);
        let schema_metadata = HashMap::from([(
            "schema-metadata-key".to_string(),
            "schema-metadata-value".to_string(),
        )]);
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("measure", DataType::Int64, false),
                Field::new("group_key", DataType::Utf8View, false)
                    .with_metadata(field_metadata.clone()),
            ],
            schema_metadata.clone(),
        ));
        let plan = single_group_aggregate(profitable_scan(schema), 1)?;
        let original_schema = plan.schema();
        assert_eq!(original_schema.field(0).metadata(), &field_metadata);
        assert_eq!(original_schema.metadata(), &schema_metadata);

        let optimized = optimize(plan)?;
        assert_eq!(optimized.schema(), original_schema);
        assert_eq!(optimized.schema().field(0).metadata(), &field_metadata);
        assert_eq!(optimized.schema().metadata(), &schema_metadata);
        Ok(())
    }

    #[test]
    fn rewrites_all_applicable_nodes_after_preflight() -> Result<()> {
        use datafusion_physical_plan::union::UnionExec;

        let candidate =
            aggregate_plan(&[240_000_000], &[Some(12_000_000)], Some(100), true)?;
        let union = UnionExec::try_new(vec![Arc::clone(&candidate), candidate])?;

        let optimized = optimize(union)?;
        let union = optimized
            .downcast_ref::<UnionExec>()
            .expect("optimizer should preserve the union");
        assert_eq!(union.inputs().len(), 2);
        for input in union.inputs() {
            let scan = rewritten_scan(input);
            assert!(matches!(
                scan.file_schema().field(0).data_type(),
                DataType::Dictionary(_, _)
            ));
        }
        Ok(())
    }

    #[test]
    fn skips_partial_multi_key_rewrite_when_scan_preflight_rejects_one_key() -> Result<()>
    {
        let plan = aggregate_plan(
            &[240_000_000, 80_000_000],
            &[Some(12_000_000), Some(40_000_000)],
            Some(100),
            true,
        )?;
        let original_schema = plan.schema();
        let optimized = optimize(Arc::clone(&plan))?;

        assert_eq!(optimized.schema(), original_schema);
        assert!(Arc::ptr_eq(&optimized, &plan));
        let scan = find_scan(&optimized).expect("unchanged plan should retain its scan");
        assert_eq!(scan.file_schema().field(0).data_type(), &DataType::Utf8View);
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        Ok(())
    }

    #[test]
    fn skips_partial_multi_key_rewrite_when_final_cost_gate_rejects_one_key() -> Result<()>
    {
        let final_plan = aggregate_plan(
            &[240_000_000, 80_000_000],
            &[Some(12_000_000), Some(12_000_000)],
            Some(40),
            true,
        )?;
        let final_agg = final_plan
            .downcast_ref::<AggregateExec>()
            .expect("test plan should end in a final aggregate");
        let partial_agg = final_agg
            .input()
            .downcast_ref::<AggregateExec>()
            .expect("final aggregate should contain a partial aggregate");
        let scan = Arc::clone(partial_agg.input());
        let input_schema = scan.schema();
        let single_group_by = PhysicalGroupBy::new_single(
            input_schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    (
                        Arc::new(Column::new(field.name(), index))
                            as Arc<dyn PhysicalExpr>,
                        field.name().clone(),
                    )
                })
                .collect(),
        );
        let single_plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            single_group_by,
            vec![],
            vec![],
            scan,
            input_schema,
        )?) as Arc<dyn ExecutionPlan>;

        // Both columns pass scan-wide preflight at 10M file rows. At 400K
        // aggregate input rows, only the 24-byte key clears the 8MiB work
        // gate; the 8-byte key (costed as a 16-byte view) does not.
        let statistics = || Statistics {
            num_rows: Precision::Exact(400_000),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    ..Default::default()
                },
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    ..Default::default()
                },
            ],
        };
        for plan in [final_plan, single_plan] {
            let optimized = optimize_with_statistics(Arc::clone(&plan), statistics())?;
            assert!(Arc::ptr_eq(&optimized, &plan));
            let scan =
                find_scan(&optimized).expect("unchanged plan should retain its scan");
            assert_eq!(scan.file_schema().field(0).data_type(), &DataType::Utf8View);
            assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        }
        Ok(())
    }

    #[test]
    fn rewrites_multiple_short_group_keys() -> Result<()> {
        let plan = aggregate_plan(
            &[10_000_000, 10_000_000],
            &[Some(2_000_000), Some(2_000_000)],
            Some(100),
            true,
        )?;
        let optimized = optimize(plan)?;
        let (final_agg, partial_agg) = rewritten_aggregate_chain(&optimized);
        assert!(!final_agg.uses_compact_int32_dictionary_group_values());
        assert!(!partial_agg.uses_compact_int32_dictionary_group_values());
        let scan = rewritten_scan(&optimized);
        for index in 0..2 {
            assert!(matches!(
                scan.file_schema().field(index).data_type(),
                DataType::Dictionary(_, _)
            ));
        }
        Ok(())
    }

    #[test]
    fn skips_partial_direct_scan_mixed_type_group() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_key", DataType::Utf8View, false),
            Field::new("group_id", DataType::Int32, false),
        ]));
        let file = candidate_file("data.parquet", 2, 0, DataType::Utf8, 24, 6);
        let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
        let raw_input_schema = scan.schema();
        let raw_group_by = PhysicalGroupBy::new_single(vec![
            (
                Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
                "group_key".to_string(),
            ),
            (
                Arc::new(Column::new("group_id", 1)) as Arc<dyn PhysicalExpr>,
                "group_id".to_string(),
            ),
        ]);
        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            raw_group_by,
            vec![],
            vec![],
            scan,
            Arc::clone(&raw_input_schema),
        )?);
        let final_group_by = PhysicalGroupBy::new_single(vec![
            (
                Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
                "group_key".to_string(),
            ),
            (
                Arc::new(Column::new("group_id", 1)) as Arc<dyn PhysicalExpr>,
                "group_id".to_string(),
            ),
        ]);
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            final_group_by,
            vec![],
            vec![],
            partial,
            raw_input_schema,
        )?) as Arc<dyn ExecutionPlan>;
        let output_schema = plan.schema();

        let optimized = optimize(Arc::clone(&plan))?;
        assert_eq!(optimized.schema(), output_schema);
        assert!(Arc::ptr_eq(&optimized, &plan));
        let scan = find_scan(&optimized).expect("unchanged plan should retain its scan");
        assert_eq!(scan.file_schema().field(0).data_type(), &DataType::Utf8View);
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Int32);
        Ok(())
    }

    #[test]
    fn final_state_columns_do_not_alias_raw_aggregate_arguments() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let file = candidate_file("data.parquet", 2, 1, DataType::Utf8, 24, 6);
        let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
        let raw_input_schema = scan.schema();
        let aggregate = Arc::new(
            AggregateExprBuilder::new(
                real_count_udaf(),
                vec![Arc::new(Column::new("value", 0))],
            )
            .schema(Arc::clone(&raw_input_schema))
            .alias("count_value")
            .build()?,
        );
        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new("group_key", 1)) as Arc<dyn PhysicalExpr>,
                "group_key".to_string(),
            )]),
            vec![Arc::clone(&aggregate)],
            vec![None],
            scan,
            Arc::clone(&raw_input_schema),
        )?) as Arc<dyn ExecutionPlan>;
        let final_aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
                "group_key".to_string(),
            )]),
            vec![aggregate],
            vec![None],
            partial,
            raw_input_schema,
        )?) as Arc<dyn ExecutionPlan>;

        let optimized = optimize(final_aggregate)?;
        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        Ok(())
    }

    #[test]
    fn skips_when_cost_or_storage_evidence_is_incomplete() -> Result<()> {
        let cases = [
            // The dictionary representation does not avoid enough value bytes.
            (240_000_000, Some(80_000_000), Some(100), true),
            // The writer did not report decoded byte-array sizes.
            (240_000_000, None, Some(100), true),
            // At least one data page is not dictionary encoded.
            (240_000_000, Some(12_000_000), None, true),
            // The file format supplied no physical encoding metadata.
            (240_000_000, Some(12_000_000), Some(100), false),
        ];
        for (bytes, parquet_bytes, distinct_count, include_physical) in cases {
            let plan = aggregate_plan(
                &[bytes],
                &[parquet_bytes],
                distinct_count,
                include_physical,
            )?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert!(
                Arc::ptr_eq(&optimized, &plan),
                "ineligible plan should be returned unchanged"
            );
        }
        Ok(())
    }

    #[test]
    fn disabled_rule_returns_plan_unchanged() -> Result<()> {
        let plan = aggregate_plan(&[240_000_000], &[Some(12_000_000)], Some(100), true)?;
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = false;
        let optimized =
            DictionaryPreservation::new().optimize(Arc::clone(&plan), &config)?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn built_in_aggregation_wrapper_preserves_public_rule_behavior() -> Result<()> {
        use crate::limited_distinct_aggregation::LimitedDistinctAggregation;

        let plan = aggregate_plan(&[240_000_000], &[Some(12_000_000)], Some(100), true)?;
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        config.optimizer.enable_distinct_aggregation_soft_limit = false;

        let public =
            LimitedDistinctAggregation::new().optimize(Arc::clone(&plan), &config)?;
        assert!(Arc::ptr_eq(&public, &plan));

        let optimized = LimitedDistinctAggregationWithDictionaryPreservation::new()
            .optimize(Arc::clone(&plan), &config)?;
        let scan = rewritten_scan(&optimized);
        assert!(matches!(
            scan.file_schema().field(0).data_type(),
            DataType::Dictionary(_, _)
        ));

        config.optimizer.enable_dictionary_preservation = false;
        let disabled = LimitedDistinctAggregationWithDictionaryPreservation::new()
            .optimize(Arc::clone(&plan), &config)?;
        assert!(Arc::ptr_eq(&disabled, &plan));

        config.optimizer.enable_dictionary_preservation = true;
        config.execution.collect_statistics = false;
        let no_statistics = LimitedDistinctAggregationWithDictionaryPreservation::new()
            .optimize(Arc::clone(&plan), &config)?;
        assert!(Arc::ptr_eq(&no_statistics, &plan));
        Ok(())
    }

    #[test]
    fn built_in_projection_wrapper_preserves_public_rule_behavior() -> Result<()> {
        use crate::projection_pushdown::ProjectionPushdown;

        let plan = equality_filter_plan(false, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE)?;
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;

        let public = ProjectionPushdown::new().optimize(Arc::clone(&plan), &config)?;
        let public_scan = find_scan(&public).expect("public rule should retain the scan");
        assert_eq!(
            public_scan.file_schema().field(1).data_type(),
            &DataType::Utf8View
        );

        let optimized = ProjectionPushdownWithDictionaryPreservation::new()
            .optimize(Arc::clone(&plan), &config)?;
        let scan =
            find_scan(&optimized).expect("built-in wrapper should retain the scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));

        config.optimizer.enable_dictionary_preservation = false;
        let disabled = ProjectionPushdownWithDictionaryPreservation::new()
            .optimize(Arc::clone(&plan), &config)?;
        let disabled_scan =
            find_scan(&disabled).expect("disabled wrapper should retain the scan");
        assert_eq!(
            disabled_scan.file_schema().field(1).data_type(),
            &DataType::Utf8View
        );

        config.optimizer.enable_dictionary_preservation = true;
        config.execution.collect_statistics = false;
        let no_statistics = ProjectionPushdownWithDictionaryPreservation::new()
            .optimize(Arc::clone(&plan), &config)?;
        let scan = find_scan(&no_statistics)
            .expect("no-statistics wrapper should retain the scan");
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);

        config.execution.collect_statistics = true;
        let work_bytes_per_row = UTF8_VIEW_SLOT_BYTES - size_of::<i32>();
        let rows_at_threshold =
            MIN_DICTIONARY_FILTER_VALUE_WORK_BYTES.div_ceil(work_bytes_per_row);
        let small =
            with_filter_scan_num_rows(&plan, Precision::Exact(rows_at_threshold - 1))?;
        let small = ProjectionPushdownWithDictionaryPreservation::new()
            .optimize(small, &config)?;
        let scan = find_scan(&small).expect("small plan should retain the scan");
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        Ok(())
    }

    #[test]
    fn default_optimizer_runs_fused_filter_pass() -> Result<()> {
        use crate::optimizer::PhysicalOptimizer;

        let optimize = |mut plan: Arc<dyn ExecutionPlan>,
                        config: &ConfigOptions|
         -> Result<Arc<dyn ExecutionPlan>> {
            for rule in PhysicalOptimizer::new().rules {
                plan = rule.optimize(plan, config)?;
            }
            Ok(plan)
        };

        let plan = equality_filter_plan(false, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE)?;
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        // Keep the direct FilterExec -> DataSourceExec shape produced when a
        // scan already has the requested partition count.
        config.execution.target_partitions = 1;
        let optimized = optimize(Arc::clone(&plan), &config)?;
        let scan =
            find_scan(&optimized).expect("default optimizer should retain the scan");
        let formatted =
            datafusion_physical_plan::displayable(optimized.as_ref()).indent(false);
        assert!(
            matches!(
                scan.file_schema().field(1).data_type(),
                DataType::Dictionary(_, _)
            ),
            "expected default optimizer to preserve the dictionary:\n{formatted}"
        );

        config.optimizer.enable_dictionary_preservation = false;
        let disabled = optimize(plan, &config)?;
        let scan =
            find_scan(&disabled).expect("default optimizer should retain the scan");
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        Ok(())
    }

    #[test]
    fn aggregate_workload_cost_gate_boundaries() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 16, 4);
        let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
        let config = find_scan(&scan).expect("test scan should use FileScanConfig");
        let rows_at_threshold = MIN_AGGREGATE_VALUE_BYTES / UTF8_VIEW_SLOT_BYTES;
        let joined_rows_at_threshold =
            MIN_JOINED_AGGREGATE_VALUE_BYTES / UTF8_VIEW_SLOT_BYTES;

        assert!(!DictionaryPreservation::is_profitable(
            config,
            0,
            Some(rows_at_threshold - 1),
            DictionaryUse::Aggregate,
        ));
        assert!(DictionaryPreservation::is_profitable(
            config,
            0,
            Some(rows_at_threshold),
            DictionaryUse::Aggregate,
        ));
        assert!(DictionaryPreservation::is_profitable(
            config,
            0,
            Some(usize::MAX),
            DictionaryUse::Aggregate,
        ));
        assert!(!DictionaryPreservation::is_profitable(
            config,
            0,
            Some(joined_rows_at_threshold - 1),
            DictionaryUse::JoinedAggregate,
        ));
        assert!(DictionaryPreservation::is_profitable(
            config,
            0,
            Some(joined_rows_at_threshold),
            DictionaryUse::JoinedAggregate,
        ));

        let narrow = candidate_file(
            "narrow.parquet",
            1,
            0,
            DataType::Utf8,
            1,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        let scan = scan_plan(schema, vec![narrow], None, None, None)?;
        let config = find_scan(&scan).expect("test scan should use FileScanConfig");
        assert!(!DictionaryPreservation::is_profitable(
            config,
            0,
            Some(rows_at_threshold - 1),
            DictionaryUse::Aggregate,
        ));
        assert!(DictionaryPreservation::is_profitable(
            config,
            0,
            Some(rows_at_threshold),
            DictionaryUse::Aggregate,
        ));
        assert!(!DictionaryPreservation::is_profitable(
            config,
            0,
            Some(usize::MAX),
            DictionaryUse::JoinedAggregate,
        ));
        assert!(!DictionaryPreservation::is_profitable(
            config,
            0,
            Some(joined_rows_at_threshold - 1),
            DictionaryUse::JoinedGroupingSet,
        ));
        assert!(DictionaryPreservation::is_profitable(
            config,
            0,
            Some(joined_rows_at_threshold),
            DictionaryUse::JoinedGroupingSet,
        ));
        Ok(())
    }

    #[test]
    fn aggregate_scan_row_precheck_preserves_unknown_upper_bounds() {
        let mut missing_rows = candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            16,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        missing_rows.num_rows = None;
        assert!(
            DictionaryPreservation::aggregate_candidate_can_meet_cost_with_scan_rows(
                &[Arc::new(missing_rows)],
                0,
            )
        );

        let mut overflowing_rows = candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            16,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        overflowing_rows.num_rows = Some(usize::MAX);
        let mut extra_row = overflowing_rows.clone();
        extra_row.num_rows = Some(1);
        assert!(
            DictionaryPreservation::aggregate_candidate_can_meet_cost_with_scan_rows(
                &[Arc::new(overflowing_rows), Arc::new(extra_row)],
                0,
            )
        );
    }

    #[test]
    fn aggregate_cardinality_evidence_boundaries() {
        let with_source = |source, upper_bound| {
            let mut statistics = candidate_physical_statistics(
                1,
                0,
                DataType::Utf8,
                16,
                MIN_VALUE_BYTES_PER_PARQUET_BYTE,
            );
            let column = &mut statistics.column_statistics[0].1;
            column.dictionary_distinct_count_upper_bound = upper_bound;
            column.dictionary_distinct_count_source = Some(source);
            statistics
        };

        assert!(
            !DictionaryPreservation::aggregate_candidate_can_meet_cost_with_scan_rows(
                &[Arc::new(with_source(
                    DictionaryDistinctCountSource::RowCountFallback,
                    Some(100),
                ))],
                0,
            ),
            "a row-count fallback is not cardinality evidence"
        );
        assert!(
            DictionaryPreservation::aggregate_candidate_can_meet_cost_with_scan_rows(
                &[Arc::new(with_source(
                    DictionaryDistinctCountSource::DictionaryPage,
                    Some(100),
                ))],
                0,
            ),
            "decoded dictionary pages provide a valid NDV upper bound"
        );

        let known_high_ndv =
            with_source(DictionaryDistinctCountSource::Footer, Some(1_001));
        assert!(
            !DictionaryPreservation::aggregate_candidate_can_meet_cost_with_scan_rows(
                &[Arc::new(known_high_ndv)],
                0,
            ),
            "a high-NDV footer signal must fail the cardinality gate"
        );

        let mixed = with_source(DictionaryDistinctCountSource::Mixed, Some(100));
        assert!(
            !DictionaryPreservation::aggregate_candidate_can_meet_cost_with_scan_rows(
                &[Arc::new(mixed)],
                0,
            )
        );

        let missing_bound =
            with_source(DictionaryDistinctCountSource::DictionaryPage, None);
        assert!(
            !DictionaryPreservation::aggregate_candidate_can_meet_cost_with_scan_rows(
                &[Arc::new(missing_bound)],
                0,
            )
        );

        let footer = with_source(DictionaryDistinctCountSource::Footer, Some(100));
        let dictionary_page =
            with_source(DictionaryDistinctCountSource::DictionaryPage, Some(100));
        assert!(
            DictionaryPreservation::aggregate_candidate_can_meet_cost_with_scan_rows(
                &[Arc::new(footer), Arc::new(dictionary_page)],
                0,
            ),
            "footer and decoded dictionary-page bounds can be safely summed"
        );
    }

    #[test]
    fn first_file_aggregate_bound_gate_uses_exact_scan_rows() {
        const ROWS: usize = 10_000_000;
        const BOUNDARY: usize = ROWS / MIN_AGGREGATION_ROWS_PER_DISTINCT_VALUE;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let may_be_profitable =
            |num_rows, source, upper_bound, use_scan_row_bound: bool| {
                let mut physical = candidate_physical_statistics(
                    1,
                    0,
                    DataType::Utf8,
                    16,
                    MIN_VALUE_BYTES_PER_PARQUET_BYTE,
                );
                let column = &mut physical.column_statistics[0].1;
                column.dictionary_distinct_count_upper_bound = Some(upper_bound);
                column.dictionary_distinct_count_source = Some(source);
                let file =
                    PartitionedFile::new("data.parquet", 1024).with_extension(physical);
                let statistics =
                    Statistics::new_unknown(schema.as_ref()).with_num_rows(num_rows);
                let config = FileScanConfigBuilder::new(
                    ObjectStoreUrl::local_filesystem(),
                    Arc::new(ParquetSource::new(Arc::clone(&schema))),
                )
                .with_file(file)
                .with_statistics(statistics)
                .build();
                let exact_aggregate_input_rows = use_scan_row_bound
                    .then(|| match config.statistics().num_rows {
                        Precision::Exact(rows) => Some(rows),
                        Precision::Inexact(_) | Precision::Absent => None,
                    })
                    .flatten();
                DictionaryPreservation::first_file_may_be_profitable(
                    &config,
                    0,
                    DictionaryUse::Aggregate,
                    exact_aggregate_input_rows,
                )
            };

        assert!(may_be_profitable(
            Precision::Exact(ROWS),
            DictionaryDistinctCountSource::Footer,
            BOUNDARY,
            true,
        ));
        assert!(may_be_profitable(
            Precision::Exact(ROWS),
            DictionaryDistinctCountSource::DictionaryPage,
            BOUNDARY,
            true,
        ));
        assert!(!may_be_profitable(
            Precision::Exact(ROWS),
            DictionaryDistinctCountSource::Footer,
            BOUNDARY + 1,
            true,
        ));
        assert!(!may_be_profitable(
            Precision::Exact(ROWS),
            DictionaryDistinctCountSource::DictionaryPage,
            BOUNDARY + 1,
            true,
        ));
        assert!(may_be_profitable(
            Precision::Exact(ROWS),
            DictionaryDistinctCountSource::RowCountFallback,
            BOUNDARY + 1,
            true,
        ));
        assert!(may_be_profitable(
            Precision::Exact(ROWS),
            DictionaryDistinctCountSource::Mixed,
            BOUNDARY + 1,
            true,
        ));
        assert!(may_be_profitable(
            Precision::Inexact(ROWS),
            DictionaryDistinctCountSource::Footer,
            BOUNDARY + 1,
            true,
        ));
        assert!(may_be_profitable(
            Precision::Exact(ROWS),
            DictionaryDistinctCountSource::Footer,
            BOUNDARY + 1,
            false,
        ));
        assert!(may_be_profitable(
            Precision::Exact(ROWS - 1),
            DictionaryDistinctCountSource::Footer,
            BOUNDARY + 1,
            true,
        ));

        let mut empty = candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            16,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        empty.num_rows = Some(0);
        let empty = PartitionedFile::new("empty.parquet", 0).with_extension(empty);
        let mut strict = candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            16,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        strict.column_statistics[0]
            .1
            .dictionary_distinct_count_upper_bound = Some(BOUNDARY + 1);
        let strict = PartitionedFile::new("strict.parquet", 1024).with_extension(strict);
        let statistics = Statistics::new_unknown(schema.as_ref())
            .with_num_rows(Precision::Exact(ROWS));
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_file(empty)
        .with_file(strict)
        .with_statistics(statistics)
        .build();
        assert!(!DictionaryPreservation::first_file_may_be_profitable(
            &config,
            0,
            DictionaryUse::Aggregate,
            Some(ROWS),
        ));
    }

    #[test]
    fn strict_scan_bound_rejects_before_plan_statistics() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let file = candidate_file_with_distinct_count(
            "data.parquet",
            1,
            0,
            DataType::Utf8,
            16,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
            Some(1_001),
        );
        let scan = scan_plan(schema, vec![file], None, None, None)?;
        let plan = single_group_aggregate(scan, 0)?;
        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        let context = PanickingStatisticsContext { config };

        let optimized = DictionaryPreservation::new()
            .optimize_with_context(Arc::clone(&plan), &context)?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn exact_empty_files_are_neutral_for_aggregate_gates() {
        let profitable = Arc::new(candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            16,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        ));
        let mut empty = candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            16,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        empty.num_rows = Some(0);
        let empty_column = &mut empty.column_statistics[0].1;
        empty_column.dictionary_distinct_count_upper_bound = None;
        empty_column.dictionary_distinct_count_source = None;
        empty_column.min_row_group_value_bytes_per_row = None;
        empty_column.min_row_group_value_bytes_per_encoded_byte = None;
        let empty = Arc::new(empty);

        for physical_files in [
            vec![Arc::clone(&empty), Arc::clone(&profitable)],
            vec![Arc::clone(&profitable), Arc::clone(&empty)],
        ] {
            assert_eq!(
                DictionaryPreservation::aggregate_cardinality_evidence(
                    &physical_files,
                    0,
                ),
                Some(AggregateCardinalityEvidence::ProvenNdv { upper_bound: 100 })
            );
            assert!(DictionaryPreservation::is_profitable_with_physical_files(
                &physical_files,
                0,
                Some(10_000_000),
                DictionaryUse::Aggregate,
            ));
            assert!(
                DictionaryPreservation::aggregate_candidate_can_meet_cost_with_scan_rows(
                    &physical_files,
                    0,
                )
            );
        }
    }

    #[test]
    fn aggregate_gates_reject_non_neutral_empty_file_statistics() {
        let mut empty = candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            16,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        empty.num_rows = Some(0);
        let empty = Arc::new(empty);
        let all_empty = vec![Arc::clone(&empty), Arc::clone(&empty)];
        assert_eq!(
            DictionaryPreservation::aggregate_cardinality_evidence(&all_empty, 0),
            None
        );
        assert!(!DictionaryPreservation::is_profitable_with_physical_files(
            &all_empty,
            0,
            Some(0),
            DictionaryUse::Aggregate,
        ));

        let profitable = Arc::new(candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            16,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        ));
        let mut missing_rows = empty.as_ref().clone();
        missing_rows.num_rows = None;
        let missing_rows = vec![Arc::clone(&profitable), Arc::new(missing_rows)];
        assert_eq!(
            DictionaryPreservation::aggregate_cardinality_evidence(&missing_rows, 0),
            None
        );
        assert!(!DictionaryPreservation::is_profitable_with_physical_files(
            &missing_rows,
            0,
            Some(10_000_000),
            DictionaryUse::Aggregate,
        ));

        let mut incompatible_empty = empty.as_ref().clone();
        incompatible_empty.column_statistics[0]
            .1
            .native_dictionary_value_type = Some(DataType::Binary);
        let incompatible_empty = vec![profitable, Arc::new(incompatible_empty)];
        assert_eq!(
            DictionaryPreservation::aggregate_cardinality_evidence(
                &incompatible_empty,
                0,
            ),
            None
        );
        assert!(!DictionaryPreservation::is_profitable_with_physical_files(
            &incompatible_empty,
            0,
            Some(10_000_000),
            DictionaryUse::Aggregate,
        ));
    }

    #[test]
    fn aggregate_input_row_precision_boundaries() {
        assert_eq!(
            DictionaryPreservation::aggregate_input_rows(
                Precision::Exact(10),
                false,
                false,
                false,
            ),
            Some(10)
        );
        assert_eq!(
            DictionaryPreservation::aggregate_input_rows(
                Precision::Exact(10),
                true,
                true,
                false,
            ),
            Some(10)
        );
        assert_eq!(
            DictionaryPreservation::aggregate_input_rows(
                Precision::Exact(10),
                true,
                false,
                false,
            ),
            None
        );
        assert_eq!(
            DictionaryPreservation::aggregate_input_rows(
                Precision::Inexact(95),
                true,
                true,
                true,
            ),
            None
        );
        assert_eq!(
            DictionaryPreservation::aggregate_input_rows(
                Precision::Inexact(95),
                false,
                false,
                true,
            ),
            Some(95)
        );
        assert_eq!(
            DictionaryPreservation::aggregate_input_rows(
                Precision::Inexact(95),
                false,
                true,
                true,
            ),
            None
        );
        assert_eq!(
            DictionaryPreservation::aggregate_input_rows(
                Precision::Inexact(95),
                true,
                false,
                true,
            ),
            None
        );
        assert_eq!(
            DictionaryPreservation::aggregate_input_rows(
                Precision::Inexact(0),
                false,
                false,
                true,
            ),
            None
        );
        assert_eq!(
            DictionaryPreservation::aggregate_input_rows(
                Precision::Inexact(95),
                false,
                false,
                false,
            ),
            None
        );
        assert_eq!(
            DictionaryPreservation::aggregate_input_rows(
                Precision::Absent,
                false,
                true,
                true,
            ),
            None
        );
    }

    #[test]
    fn inexact_join_cost_requires_repetition_and_confidence_margin() {
        let rows_at_repetition_threshold =
            1_000 * MIN_INEXACT_JOIN_ROWS_PER_DISTINCT_VALUE;
        assert!(
            !DictionaryPreservation::has_sufficient_aggregation_heaviness(
                rows_at_repetition_threshold - 1,
                1_000,
                false,
                true,
            )
        );
        assert!(
            DictionaryPreservation::has_sufficient_aggregation_heaviness(
                rows_at_repetition_threshold,
                1_000,
                false,
                true,
            )
        );
        assert!(
            !DictionaryPreservation::has_sufficient_aggregation_heaviness(
                rows_at_repetition_threshold * 2,
                1_001,
                false,
                true,
            )
        );

        assert_eq!(
            DictionaryPreservation::aggregate_cost_input_rows(
                1_000,
                true,
                DictionaryUse::JoinedAggregate,
            ),
            1_000
        );
        for dictionary_use in [
            DictionaryUse::JoinedCaseAggregate,
            DictionaryUse::JoinedGroupingSet,
        ] {
            assert_eq!(
                DictionaryPreservation::aggregate_cost_input_rows(
                    1_000,
                    true,
                    dictionary_use,
                ),
                500
            );
            assert_eq!(
                DictionaryPreservation::aggregate_cost_input_rows(
                    1_000,
                    false,
                    dictionary_use,
                ),
                1_000
            );
        }
    }

    #[test]
    fn inexact_join_work_safety_margin_is_wired_into_rewrites() -> Result<()> {
        let exact_rows_at_work_threshold = MIN_JOINED_AGGREGATE_VALUE_BYTES
            .div_ceil(DictionaryUse::JoinedCaseAggregate.work_bytes_per_row(24));
        let inexact_rows_at_work_threshold =
            exact_rows_at_work_threshold * INEXACT_JOIN_SYNTHETIC_WORK_SAFETY_FACTOR;

        for (label, plan) in [
            (
                "joined CASE aggregate",
                joined_case_aggregate_plan_with_bound(1)?,
            ),
            (
                "joined grouping set",
                join_aggregate_plan_with_bound(JoinPlanShape::GroupingSet, 1)?,
            ),
        ] {
            for (num_rows, expected_rewrite) in [
                (
                    Precision::Inexact(inexact_rows_at_work_threshold - 1),
                    false,
                ),
                (Precision::Inexact(inexact_rows_at_work_threshold), true),
                (Precision::Inexact(usize::MAX), false),
                (Precision::Exact(exact_rows_at_work_threshold), true),
            ] {
                let statistics = Statistics::new_unknown(plan.schema().as_ref())
                    .with_num_rows(num_rows);
                let optimized = optimize_with_statistics(Arc::clone(&plan), statistics)?;
                assert_eq!(
                    !Arc::ptr_eq(&optimized, &plan),
                    expected_rewrite,
                    "unexpected {label} rewrite at {num_rows:?} rows"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn skips_missing_physical_row_count() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let mut physical_statistics = candidate_physical_statistics(
            1,
            0,
            DataType::Utf8,
            24,
            MIN_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        physical_statistics.num_rows = None;
        let file = PartitionedFile::new("data.parquet", 1024)
            .with_extension(physical_statistics);
        let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
        let plan = single_group_aggregate(scan, 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn filter_workload_cost_gate_boundaries() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "filter_key",
            DataType::Utf8View,
            false,
        )]));
        let work_bytes_per_row = UTF8_VIEW_SLOT_BYTES - size_of::<i32>();
        let rows_at_threshold =
            MIN_DICTIONARY_FILTER_VALUE_WORK_BYTES.div_ceil(work_bytes_per_row);
        assert_eq!(rows_at_threshold, 2_796_203);
        assert!(!DictionaryPreservation::filter_rows_can_meet_minimum_work(
            rows_at_threshold - 1
        ));
        assert!(DictionaryPreservation::filter_rows_can_meet_minimum_work(
            rows_at_threshold
        ));
        for (rows, expected) in [
            (Some(rows_at_threshold - 1), false),
            (Some(rows_at_threshold), true),
            (None, false),
        ] {
            let physical_statistics = PhysicalFileStatistics {
                num_rows: rows,
                column_statistics: vec![(
                    0,
                    PhysicalColumnStatistics {
                        dictionary_distinct_count_upper_bound: Some(100),
                        dictionary_distinct_count_source: Some(
                            DictionaryDistinctCountSource::Footer,
                        ),
                        native_dictionary_value_type: Some(DataType::Utf8),
                        min_row_group_value_bytes_per_row: Some(16),
                        min_row_group_value_bytes_per_encoded_byte: Some(
                            MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
                        ),
                    },
                )],
            };
            let file = PartitionedFile::new("data.parquet", 1024)
                .with_extension(physical_statistics);
            let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
            let config = find_scan(&scan).expect("test scan should use FileScanConfig");
            assert_eq!(
                DictionaryPreservation::is_profitable(
                    config,
                    0,
                    None,
                    DictionaryUse::Filter,
                ),
                expected
            );
        }

        assert_eq!(DictionaryUse::Filter.work_bytes_per_row(3), 0);
        assert_eq!(DictionaryUse::Filter.work_bytes_per_row(4), 0);
        assert_eq!(DictionaryUse::Filter.work_bytes_per_row(5), 1);
        assert_eq!(DictionaryUse::Filter.work_bytes_per_row(16), 12);
        assert_eq!(DictionaryUse::Filter.work_bytes_per_row(32), 12);

        let short_values = PhysicalFileStatistics {
            num_rows: Some(usize::MAX),
            column_statistics: vec![(
                0,
                PhysicalColumnStatistics {
                    dictionary_distinct_count_upper_bound: Some(100),
                    dictionary_distinct_count_source: Some(
                        DictionaryDistinctCountSource::Footer,
                    ),
                    native_dictionary_value_type: Some(DataType::Utf8),
                    min_row_group_value_bytes_per_row: Some(size_of::<i32>()),
                    min_row_group_value_bytes_per_encoded_byte: Some(
                        MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
                    ),
                },
            )],
        };
        let file =
            PartitionedFile::new("short.parquet", 1024).with_extension(short_values);
        let scan = scan_plan(schema, vec![file], None, None, None)?;
        let config = find_scan(&scan).expect("test scan should use FileScanConfig");
        assert!(!DictionaryPreservation::is_profitable(
            config,
            0,
            None,
            DictionaryUse::Filter,
        ));
        Ok(())
    }

    #[test]
    fn filter_scan_row_count_gate_boundaries() -> Result<()> {
        let work_bytes_per_row = UTF8_VIEW_SLOT_BYTES - size_of::<i32>();
        let rows_at_threshold =
            MIN_DICTIONARY_FILTER_VALUE_WORK_BYTES.div_ceil(work_bytes_per_row);
        for (num_rows, expected_rewrite) in [
            (Precision::Exact(rows_at_threshold - 1), false),
            (Precision::Exact(rows_at_threshold), true),
            (Precision::Inexact(rows_at_threshold - 1), true),
            (Precision::Absent, true),
        ] {
            let plan =
                equality_filter_plan(false, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE)?;
            let plan = with_filter_scan_num_rows(&plan, num_rows)?;
            let optimized = optimize_filter(Arc::clone(&plan))?;
            if expected_rewrite {
                let scan =
                    find_scan(&optimized).expect("rewritten plan should retain the scan");
                assert!(matches!(
                    scan.file_schema().field(1).data_type(),
                    DataType::Dictionary(_, _)
                ));
            } else {
                assert!(Arc::ptr_eq(&optimized, &plan));
            }
        }
        Ok(())
    }

    #[test]
    fn skips_missing_aggregate_input_rows() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 24, 6);
        let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
        let config = find_scan(&scan)
            .expect("test scan should use FileScanConfig")
            .clone();
        let config = FileScanConfigBuilder::from(config)
            .with_statistics(Statistics::new_unknown(schema.as_ref()))
            .build();
        let plan = single_group_aggregate(DataSourceExec::from_data_source(config), 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn aggregation_heaviness_requires_nonzero_bounded_ndv() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        for (distinct_count, expected_rewrite) in [
            (Some(1_000), true),
            (Some(1_001), false),
            (Some(0), false),
            (None, false),
        ] {
            let file = candidate_file_with_distinct_count(
                "data.parquet",
                1,
                0,
                DataType::Utf8,
                24,
                6,
                distinct_count,
            );
            let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
            let plan = single_group_aggregate(scan, 0)?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert_eq!(
                !Arc::ptr_eq(&optimized, &plan),
                expected_rewrite,
                "unexpected rewrite for physical NDV bound {distinct_count:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn aggregation_heaviness_sums_ndv_across_files() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        for (second_file_distinct_count, expected_rewrite) in [(500, true), (501, false)]
        {
            let files = [
                ("first.parquet", 500),
                ("second.parquet", second_file_distinct_count),
            ]
            .into_iter()
            .map(|(path, distinct_count)| {
                candidate_file_with_distinct_count(
                    path,
                    1,
                    0,
                    DataType::Utf8,
                    24,
                    6,
                    Some(distinct_count),
                )
            })
            .collect();
            let scan = scan_plan(Arc::clone(&schema), files, None, None, None)?;
            let plan = single_group_aggregate(scan, 0)?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert_eq!(
                !Arc::ptr_eq(&optimized, &plan),
                expected_rewrite,
                "dictionary NDV bounds must be summed across files"
            );
        }
        Ok(())
    }

    #[test]
    fn skips_if_any_file_fails_the_cost_gate() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let good = candidate_file("good.parquet", 1, 0, DataType::Utf8, 24, 6);
        let bad = candidate_file("bad.parquet", 1, 0, DataType::Utf8, 8, 2);
        let scan = scan_plan(Arc::clone(&schema), vec![good, bad], None, None, None)?;
        let plan = single_group_aggregate(scan, 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(
            Arc::ptr_eq(&optimized, &plan),
            "a profitable first file must not mask an unprofitable later file"
        );
        Ok(())
    }

    #[test]
    fn skips_logical_utf8_view_backed_by_native_binary() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let file = candidate_file("data.parquet", 1, 0, DataType::Binary, 24, 6);
        let scan = scan_plan(schema, vec![file], None, None, None)?;
        let plan = single_group_aggregate(scan, 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn handles_file_ranges_and_skips_reader_overrides() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let with_extra_extension =
            candidate_file("extra-extension.parquet", 1, 0, DataType::Utf8, 24, 6)
                .with_extension(String::from("reader-specific metadata"));
        let with_arrow_schema =
            candidate_file("arrow-schema.parquet", 1, 0, DataType::Utf8, 24, 6)
                .with_arrow_schema(Arc::clone(&schema));

        for file in [with_extra_extension, with_arrow_schema] {
            let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
            let plan = single_group_aggregate(scan, 0)?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert!(
                Arc::ptr_eq(&optimized, &plan),
                "reader-specific file behavior must fail closed"
            );
        }

        for files in [
            vec![
                candidate_file("range.parquet", 1, 0, DataType::Utf8, 24, 6)
                    .with_range(0, 1024),
            ],
            vec![
                candidate_file("split.parquet", 1, 0, DataType::Utf8, 24, 6)
                    .with_range(0, 512),
                candidate_file("split.parquet", 1, 0, DataType::Utf8, 24, 6)
                    .with_range(512, 1024),
            ],
        ] {
            let scan = scan_plan(Arc::clone(&schema), files, None, None, None)?;
            let optimized = optimize(single_group_aggregate(scan, 0)?)?;
            let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
            assert!(matches!(
                scan.file_schema().field(0).data_type(),
                DataType::Dictionary(_, _)
            ));
        }

        let partial_range =
            candidate_file("partial.parquet", 1, 0, DataType::Utf8, 24, 6)
                .with_range(0, 512);
        let scan = scan_plan(schema, vec![partial_range], None, None, None)?;
        let plan = single_group_aggregate(scan, 0)?;
        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_custom_expression_adapter() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 24, 6);
        let scan = scan_plan(Arc::clone(&schema), vec![file], None, None, None)?;
        let config = find_scan(&scan)
            .expect("test scan should use FileScanConfig")
            .clone();
        let config = FileScanConfigBuilder::from(config)
            .with_expr_adapter(Some(Arc::new(DefaultPhysicalExprAdapterFactory)))
            .build();
        let plan = single_group_aggregate(DataSourceExec::from_data_source(config), 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn retypes_scan_group_and_file_statistics() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("untouched", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let untouched = ColumnStatistics {
            null_count: Precision::Exact(0),
            min_value: Precision::Exact(ScalarValue::Int64(Some(1))),
            max_value: Precision::Exact(ScalarValue::Int64(Some(9))),
            sum_value: Precision::Exact(ScalarValue::Int64(Some(10))),
            distinct_count: Precision::Exact(9),
            byte_size: Precision::Exact(80_000_000),
        };
        let statistics = Statistics {
            num_rows: Precision::Exact(10_000_000),
            total_byte_size: Precision::Exact(320_000_000),
            column_statistics: vec![
                untouched.clone(),
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    min_value: Precision::Exact(ScalarValue::Utf8View(Some(
                        "alpha".to_string(),
                    ))),
                    max_value: Precision::Exact(ScalarValue::Utf8View(Some(
                        "omega".to_string(),
                    ))),
                    sum_value: Precision::Exact(ScalarValue::Utf8View(Some(
                        "not meaningful".to_string(),
                    ))),
                    distinct_count: Precision::Inexact(10),
                    byte_size: Precision::Exact(240_000_000),
                },
            ],
        };
        let file = candidate_file("data.parquet", 2, 1, DataType::Utf8, 24, 6)
            .with_statistics(Arc::new(statistics.clone()));
        let group =
            FileGroup::new(vec![file]).with_statistics(Arc::new(statistics.clone()));
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file_group(group)
        .with_statistics(statistics)
        .with_projection_indices(Some(vec![1, 0]))?
        .build();
        let plan = single_group_aggregate(DataSourceExec::from_data_source(config), 0)?;

        let optimized = optimize(plan)?;
        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        let assert_retyped = |statistics: &Statistics| {
            assert_eq!(statistics.total_byte_size, Precision::Absent);
            assert_eq!(statistics.column_statistics[0], untouched);
            let column = &statistics.column_statistics[1];
            assert_eq!(
                column.min_value,
                Precision::Exact(ScalarValue::Utf8(Some("alpha".to_string())))
            );
            assert_eq!(
                column.max_value,
                Precision::Exact(ScalarValue::Utf8(Some("omega".to_string())))
            );
            assert_eq!(column.sum_value, Precision::Absent);
            assert_eq!(column.byte_size, Precision::Absent);
            assert_eq!(column.distinct_count, Precision::Inexact(10));
        };
        assert_retyped(&scan.statistics());
        let group = &scan.file_groups[0];
        assert_retyped(
            group
                .file_statistics(None)
                .expect("group statistics should be retained"),
        );
        assert_retyped(
            group
                .iter()
                .next()
                .and_then(|file| file.statistics.as_deref())
                .expect("file statistics should be retained"),
        );
        Ok(())
    }

    #[test]
    fn skips_source_predicate_without_filter_exec() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("filter_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let predicate =
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("filter_key", 0))))
                as Arc<dyn PhysicalExpr>;
        let file = candidate_file("data.parquet", 2, 1, DataType::Utf8, 24, 6);
        let scan = scan_plan(schema, vec![file], None, Some(predicate), None)?;
        let plan = single_group_aggregate(scan, 1)?;
        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_source_filtered_aggregate_with_inexact_rows() -> Result<()> {
        for (input_rows, pushdown_filters) in
            [(10_000_000, false), (100_000, false), (10_000_000, true)]
        {
            let schema = Arc::new(Schema::new(vec![
                Field::new("filter_key", DataType::Int64, false),
                Field::new("group_key", DataType::Utf8View, false),
            ]));
            let predicate = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("filter_key", 0)),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Int64(Some(96)))),
            )) as Arc<dyn PhysicalExpr>;
            let source = ParquetSource::new(Arc::clone(&schema))
                .with_predicate(Arc::clone(&predicate))
                .with_pushdown_filters(pushdown_filters);
            let statistics = Statistics {
                num_rows: Precision::Exact(input_rows),
                total_byte_size: Precision::Absent,
                column_statistics: vec![
                    ColumnStatistics {
                        null_count: Precision::Exact(0),
                        min_value: Precision::Exact(ScalarValue::Int64(Some(0))),
                        max_value: Precision::Exact(ScalarValue::Int64(Some(99))),
                        ..Default::default()
                    },
                    ColumnStatistics {
                        null_count: Precision::Exact(0),
                        ..Default::default()
                    },
                ],
            };
            let scan = DataSourceExec::from_data_source(
                FileScanConfigBuilder::new(
                    ObjectStoreUrl::local_filesystem(),
                    Arc::new(source),
                )
                .with_file(candidate_file_with_dictionary_page_bound(
                    "data.parquet",
                    2,
                    1,
                ))
                .with_statistics(statistics)
                .build(),
            );
            let filter =
                Arc::new(FilterExec::try_new(predicate, scan)?) as Arc<dyn ExecutionPlan>;
            let config = ConfigOptions::new();
            let context = ConfigOnlyContext::new(&config);
            let filtered_rows = context
                .compute_statistics(&filter, &StatisticsArgs::new())?
                .num_rows;
            assert!(matches!(filtered_rows, Precision::Inexact(_)));

            let plan = single_group_aggregate(filter, 1)?;
            let optimized = optimize(plan)?;
            let scan = find_scan(&optimized).expect("optimized plan should retain scan");
            assert!(
                !matches!(
                    scan.file_schema().field(1).data_type(),
                    DataType::Dictionary(_, _)
                ),
                "input_rows={input_rows}, pushdown_filters={pushdown_filters}"
            );
        }
        Ok(())
    }

    #[test]
    fn skips_scan_predicate_on_candidate_and_limit() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let candidate_predicate =
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("group_key", 0))))
                as Arc<dyn PhysicalExpr>;
        let cases = [(Some(candidate_predicate), None), (None, Some(100))];

        for (predicate, limit) in cases {
            let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 24, 6);
            let scan =
                scan_plan(Arc::clone(&schema), vec![file], None, predicate, limit)?;
            let plan = single_group_aggregate(scan, 0)?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
        }
        Ok(())
    }

    #[test]
    fn traverses_filter_that_does_not_reference_candidate() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("filter_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let scan = profitable_scan(schema);
        let predicate =
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("filter_key", 0))));
        let filter =
            Arc::new(FilterExec::try_new(predicate, scan)?) as Arc<dyn ExecutionPlan>;
        let optimized = optimize(single_group_aggregate(filter, 1)?)?;
        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        Ok(())
    }

    #[test]
    fn rewrites_equality_filter_only_column() -> Result<()> {
        let plan = equality_filter_plan(false, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE)?;
        let output_schema = plan.schema();
        let optimized = optimize_filter(plan)?;
        assert_eq!(optimized.schema(), output_schema);
        let filter = optimized
            .downcast_ref::<FilterExec>()
            .expect("optimized plan should remain a filter");
        let arrays = vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(DictionaryArray::<Int32Type>::from_iter([
                Some("target"),
                Some("other"),
                None,
            ])) as ArrayRef,
        ];
        let batch = RecordBatch::try_new(filter.input().schema(), arrays.clone())?;
        assert_predicate_result(
            filter.predicate(),
            &batch,
            vec![Some(true), Some(false), None],
        )?;

        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        let source_predicate = scan
            .file_source
            .filter()
            .expect("rewritten Parquet source should retain its predicate");
        let batch = RecordBatch::try_new(
            Arc::clone(scan.file_source.table_schema().table_schema()),
            arrays,
        )?;
        assert_predicate_result(
            &source_predicate,
            &batch,
            vec![Some(true), Some(false), None],
        )?;
        let optimized_again = optimize_filter(Arc::clone(&optimized))?;
        assert!(
            Arc::ptr_eq(&optimized_again, &optimized),
            "filter-only dictionary rewrite should be idempotent"
        );
        Ok(())
    }

    #[test]
    fn rewrites_q19_filter_with_reordered_scan_projection() -> Result<()> {
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("measure", DataType::Int64, false),
            Field::new("shipmode", DataType::Utf8View, true),
            Field::new("shipinstruct", DataType::Utf8View, true),
        ]));
        let source_predicate = q19_filter_predicate(&table_schema, 1, 2)?;
        let source = ParquetSource::new(Arc::clone(&table_schema))
            .with_predicate(source_predicate);
        let candidate = || PhysicalColumnStatistics {
            dictionary_distinct_count_upper_bound: Some(100),
            dictionary_distinct_count_source: Some(DictionaryDistinctCountSource::Footer),
            native_dictionary_value_type: Some(DataType::Utf8),
            min_row_group_value_bytes_per_row: Some(12),
            min_row_group_value_bytes_per_encoded_byte: Some(
                MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
            ),
        };
        let file = PartitionedFile::new("lineitem.parquet", 1024).with_extension(
            PhysicalFileStatistics {
                num_rows: Some(10_000_000),
                column_statistics: vec![
                    (0, PhysicalColumnStatistics::default()),
                    (1, candidate()),
                    (2, candidate()),
                ],
            },
        );
        let statistics = Statistics {
            num_rows: Precision::Exact(10_000_000),
            total_byte_size: Precision::Absent,
            column_statistics: table_schema
                .fields()
                .iter()
                .map(|_| ColumnStatistics::default())
                .collect(),
        };
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(source),
        )
        .with_file(file)
        .with_statistics(statistics)
        .with_projection_indices(Some(vec![2, 0, 1]))?
        .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        let scan_predicate = q19_filter_predicate(scan.schema().as_ref(), 2, 0)?;
        let plan = Arc::new(
            FilterExecBuilder::new(scan_predicate, scan)
                .apply_projection(Some(vec![1]))?
                .build()?,
        ) as Arc<dyn ExecutionPlan>;
        let output_schema = plan.schema();

        let optimized = optimize_filter(plan)?;
        assert_eq!(optimized.schema(), output_schema);
        let filter = optimized
            .downcast_ref::<FilterExec>()
            .expect("optimized plan should remain a filter");
        let measure = Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])) as ArrayRef;
        let shipmode = Arc::new(DictionaryArray::<Int32Type>::from_iter([
            Some("AIR"),
            Some("SHIP"),
            Some("SHIP"),
            Some("AIR"),
            None,
            Some("TRUCK"),
        ])) as ArrayRef;
        let shipinstruct = Arc::new(DictionaryArray::<Int32Type>::from_iter([
            Some("DELIVER IN PERSON"),
            Some("DELIVER IN PERSON"),
            Some("TAKE BACK RETURN"),
            None,
            Some("OTHER"),
            Some("TAKE BACK RETURN"),
        ])) as ArrayRef;
        let expected = vec![Some(true), Some(false), Some(true), None, Some(false), None];
        let batch = RecordBatch::try_new(
            filter.input().schema(),
            vec![
                Arc::clone(&shipinstruct),
                Arc::clone(&measure),
                Arc::clone(&shipmode),
            ],
        )?;
        assert_predicate_result(filter.predicate(), &batch, expected.clone())?;

        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert!(matches!(
            scan.file_schema().field(2).data_type(),
            DataType::Dictionary(_, _)
        ));
        let source_predicate = scan
            .file_source
            .filter()
            .expect("rewritten Parquet source should retain its predicate");
        let batch = RecordBatch::try_new(
            Arc::clone(scan.file_source.table_schema().table_schema()),
            vec![measure, shipmode, shipinstruct],
        )?;
        assert_predicate_result(&source_predicate, &batch, expected)?;
        Ok(())
    }

    #[test]
    fn skips_group_key_rewrite_when_filter_has_fetch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_key", DataType::Utf8View, false),
            Field::new("filter_key", DataType::Int64, false),
        ]));
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("filter_key", 1)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
        )) as Arc<dyn PhysicalExpr>;
        let file = candidate_file("data.parquet", 2, 0, DataType::Utf8, 24, 6);
        let scan =
            scan_plan(schema, vec![file], None, Some(Arc::clone(&predicate)), None)?;
        let filtered = Arc::new(
            FilterExecBuilder::new(predicate, scan)
                .with_fetch(Some(1))
                .build()?,
        ) as Arc<dyn ExecutionPlan>;
        let plan = single_group_aggregate(filtered, 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_filter_on_group_key() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        // This is the filter shape from TPC-H Q16. It regressed in the hosted
        // benchmark and must not opt a surviving grouping column into a dictionary.
        let predicate = Arc::new(LikeExpr::new(
            true,
            false,
            Arc::new(Column::new("group_key", 0)),
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                "MEDIUM POLISHED%".to_string(),
            )))),
        )) as Arc<dyn PhysicalExpr>;
        let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 16, 8);
        let scan = scan_plan(
            Arc::clone(&schema),
            vec![file],
            None,
            Some(Arc::clone(&predicate)),
            None,
        )?;
        let filtered =
            Arc::new(FilterExec::try_new(predicate, scan)?) as Arc<dyn ExecutionPlan>;
        let plan = single_group_aggregate(filtered, 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_filter_column_that_survives_or_misses_cost_gate() -> Result<()> {
        let cases = [
            equality_filter_plan(true, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE)?,
            equality_filter_plan(false, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE - 1)?,
        ];
        for plan in cases {
            let optimized = optimize_filter(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
        }
        Ok(())
    }

    #[test]
    fn skips_unreferenced_filter_candidate() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("candidate", DataType::Utf8View, false),
            Field::new("filter_key", DataType::Utf8View, false),
        ]));
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("filter_key", 1)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                "target".to_string(),
            )))),
        )) as Arc<dyn PhysicalExpr>;
        let file = candidate_file(
            "data.parquet",
            2,
            0,
            DataType::Utf8,
            12,
            MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
        );
        let scan =
            scan_plan(schema, vec![file], None, Some(Arc::clone(&predicate)), None)?;
        let plan = Arc::new(
            FilterExecBuilder::new(predicate, scan)
                .apply_projection(Some(vec![1]))?
                .build()?,
        ) as Arc<dyn ExecutionPlan>;

        let optimized = optimize_filter(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn classifies_mixed_filter_uses_as_unsupported() {
        let equality = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("candidate", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                "target".to_string(),
            )))),
        )) as Arc<dyn PhysicalExpr>;
        let unsupported =
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("candidate", 0))))
                as Arc<dyn PhysicalExpr>;
        let mixed = Arc::new(BinaryExpr::new(equality, Operator::And, unsupported))
            as Arc<dyn PhysicalExpr>;

        assert_eq!(
            DictionaryPreservation::candidate_filter_use(&mixed, 0),
            FilterCandidateUse::Unsupported
        );
        assert_eq!(
            DictionaryPreservation::candidate_filter_use(&mixed, 1),
            FilterCandidateUse::Unreferenced
        );
    }

    #[test]
    fn skips_filter_rewrite_with_fetch_scan_limit_or_exact_filter() -> Result<()> {
        let base = equality_filter_plan(false, MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE)?;
        let filter = base
            .downcast_ref::<FilterExec>()
            .expect("test plan should be a filter");
        let fetched = Arc::new(
            FilterExecBuilder::from(filter)
                .with_fetch(Some(1))
                .build()?,
        ) as Arc<dyn ExecutionPlan>;

        let config = find_scan(&base)
            .expect("test plan should contain a file scan")
            .clone();
        let limited_scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::from(config.clone())
                .with_limit(Some(1))
                .build(),
        );
        let limited = Arc::new(
            FilterExecBuilder::from(filter)
                .with_input(limited_scan)
                .build()?,
        ) as Arc<dyn ExecutionPlan>;

        let parquet = config
            .file_source
            .downcast_ref::<ParquetSource>()
            .expect("test scan should use ParquetSource")
            .clone()
            .with_pushdown_filters(true);
        assert!(parquet.exact_filter().is_some());
        let exact_scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::from(config)
                .with_source(Arc::new(parquet))
                .build(),
        );
        let exact = Arc::new(
            FilterExecBuilder::from(filter)
                .with_input(exact_scan)
                .build()?,
        ) as Arc<dyn ExecutionPlan>;

        for plan in [fetched, limited, exact] {
            let optimized = optimize_filter(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
        }
        Ok(())
    }

    #[test]
    fn skips_non_equality_filter_use() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "filter_key",
            DataType::Utf8View,
            false,
        )]));
        let predicates = [
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("filter_key", 0))))
                as Arc<dyn PhysicalExpr>,
            Arc::new(LikeExpr::new(
                false,
                false,
                Arc::new(Column::new("filter_key", 0)),
                Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                    "prefix%".to_string(),
                )))),
            )) as Arc<dyn PhysicalExpr>,
        ];
        for predicate in predicates {
            let file = candidate_file(
                "data.parquet",
                1,
                0,
                DataType::Utf8,
                12,
                MIN_FILTER_VALUE_BYTES_PER_PARQUET_BYTE,
            );
            let scan = scan_plan(
                Arc::clone(&schema),
                vec![file],
                None,
                Some(Arc::clone(&predicate)),
                None,
            )?;
            let plan = Arc::new(
                FilterExecBuilder::new(predicate, scan)
                    .apply_projection(Some(vec![]))?
                    .build()?,
            ) as Arc<dyn ExecutionPlan>;

            let optimized = optimize_filter(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
        }
        Ok(())
    }

    #[test]
    fn skips_when_aggregate_reads_candidate_column() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group_key",
            DataType::Utf8View,
            false,
        )]));
        let file = candidate_file("data.parquet", 1, 0, DataType::Utf8, 24, 6);
        let scan = scan_plan(schema, vec![file], None, None, None)?;
        let input_schema = scan.schema();
        let group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
            "group_key".to_string(),
        )]);
        let count = AggregateExprBuilder::new(
            count_udaf(),
            vec![Arc::new(Column::new("group_key", 0))],
        )
        .schema(Arc::clone(&input_schema))
        .alias("count_group_key")
        .build()?;
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![Arc::new(count)],
            vec![None],
            scan,
            input_schema,
        )?) as Arc<dyn ExecutionPlan>;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn skips_group_key_used_by_aggregate_filter_or_order_by() -> Result<()> {
        let make_plan = |candidate_in_filter: bool| {
            let schema = Arc::new(Schema::new(vec![
                Field::new("value", DataType::Int64, false),
                Field::new("group_key", DataType::Utf8View, false),
            ]));
            let scan = profitable_scan(schema);
            let input_schema = scan.schema();
            let group_by = PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new("group_key", 1)) as Arc<dyn PhysicalExpr>,
                "group_key".to_string(),
            )]);
            let mut builder = AggregateExprBuilder::new(
                if candidate_in_filter {
                    sum_udaf()
                } else {
                    first_value_udaf()
                },
                vec![Arc::new(Column::new("value", 0))],
            )
            .schema(Arc::clone(&input_schema))
            .alias("aggregate_value");
            if !candidate_in_filter {
                builder = builder.order_by(vec![PhysicalSortExpr::new_default(
                    Arc::new(Column::new("group_key", 1)),
                )]);
            }
            let aggregate = Arc::new(builder.build()?);
            let filter = candidate_in_filter.then(|| {
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("group_key", 1)),
                    Operator::Eq,
                    Arc::new(Literal::new(ScalarValue::Utf8View(Some(
                        "target".to_string(),
                    )))),
                )) as Arc<dyn PhysicalExpr>
            });
            Ok::<_, datafusion_common::DataFusionError>(Arc::new(AggregateExec::try_new(
                AggregateMode::Single,
                group_by,
                vec![aggregate],
                vec![filter],
                scan,
                input_schema,
            )?)
                as Arc<dyn ExecutionPlan>)
        };

        for (label, plan) in [
            ("FILTER", make_plan(true)?),
            ("ORDER BY", make_plan(false)?),
        ] {
            let aggregate = plan
                .downcast_ref::<AggregateExec>()
                .expect("test plan should be an aggregate");
            let (group_columns, _) = DictionaryPreservation::group_columns(aggregate)?;
            assert!(
                group_columns.is_empty(),
                "aggregate {label} should make its group key ineligible"
            );

            let optimized = optimize(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
            let scan = find_scan(&optimized).expect("unchanged plan should retain scan");
            assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        }
        Ok(())
    }

    #[test]
    fn rewrites_reordered_scan_projection() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("unused", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let file = candidate_file("data.parquet", 2, 1, DataType::Utf8, 24, 6);
        let scan = scan_plan(
            Arc::clone(&schema),
            vec![file],
            Some(vec![1, 0]),
            None,
            None,
        )?;
        let plan = single_group_aggregate(scan, 0)?;
        let optimized = optimize(plan)?;

        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert_eq!(
            scan.file_schema().field(1).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        assert_eq!(
            scan.projected_schema()?.field(0).data_type(),
            scan.file_schema().field(1).data_type()
        );
        Ok(())
    }

    #[test]
    fn rewrites_group_key_through_coalesce_partitions() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("unused", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let scan = profitable_scan(schema);
        let coalesce = Arc::new(CoalescePartitionsExec::new(scan));
        let plan = single_group_aggregate(coalesce, 1)?;

        let optimized = optimize(plan)?;
        let scan = find_scan(&optimized).expect("rewritten plan should contain scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        Ok(())
    }

    #[test]
    fn restores_unique_build_payload_before_aggregate() -> Result<()> {
        for downstream_join_type in [JoinType::LeftSemi, JoinType::RightSemi] {
            let plan = join_payload_aggregate(
                10_000,
                100_000,
                true,
                PartitionMode::CollectLeft,
                downstream_join_type,
                6,
            )?;
            let original_schema = plan.schema();
            let optimized = optimize(Arc::clone(&plan))?;

            assert!(!Arc::ptr_eq(&optimized, &plan));
            assert_eq!(optimized.schema(), original_schema);
            let (_, partial) = rewritten_aggregate_chain(&optimized);
            let restoration = partial
                .input()
                .downcast_ref::<ProjectionExec>()
                .expect("join payload should decode immediately before aggregation");
            assert_eq!(
                restoration.schema().field(0).data_type(),
                &DataType::Utf8View
            );
            assert_eq!(
                partial.input_schema().field(0).data_type(),
                &DataType::Utf8View
            );
            let semi = restoration
                .input()
                .downcast_ref::<HashJoinExec>()
                .expect("restoration should consume the downstream semi join");
            assert_eq!(semi.join_type(), &downstream_join_type);
            let anchor = match downstream_join_type {
                JoinType::LeftSemi => semi.left(),
                JoinType::RightSemi => semi.right(),
                _ => unreachable!(),
            }
            .downcast_ref::<HashJoinExec>()
            .expect("semi join should preserve the unique-build anchor");
            let dictionary_type =
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
            assert_eq!(anchor.schema().field(0).data_type(), &dictionary_type);
            assert_eq!(semi.schema().field(0).data_type(), &dictionary_type);
            let scan = find_scan_with_field(&optimized, "payload")
                .expect("rewritten plan should retain the payload scan");
            assert_eq!(scan.file_schema().field(1).data_type(), &dictionary_type);
        }
        Ok(())
    }

    #[test]
    fn join_payload_requires_unique_collect_left_anchor() -> Result<()> {
        for (unique_build_key, anchor_mode) in [
            (false, PartitionMode::CollectLeft),
            (true, PartitionMode::Partitioned),
        ] {
            let plan = join_payload_aggregate(
                10_000,
                100_000,
                unique_build_key,
                anchor_mode,
                JoinType::RightSemi,
                6,
            )?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
        }
        Ok(())
    }

    #[test]
    fn join_payload_cost_gate_bounds_source_and_amplification() -> Result<()> {
        for (source_rows, payload_rows, storage_ratio, expected) in [
            (10_000, 100_000, 6, true),
            (65_537, 300_000, 6, false),
            (10_000, 39_999, 6, false),
            (10_000, 80_000, 6, false),
            (10_000, 640_000, 6, false),
            (10_000, 100_000, 3, false),
        ] {
            let input = join_payload_input(
                source_rows,
                payload_rows,
                true,
                PartitionMode::CollectLeft,
                JoinType::RightSemi,
                storage_ratio,
            )?;
            let config = find_scan_with_field(&input, "payload")
                .expect("test input should contain its payload scan");
            assert_eq!(
                DictionaryPreservation::is_profitable(
                    config,
                    1,
                    Some(payload_rows),
                    DictionaryUse::JoinPayload,
                ),
                expected,
                "unexpected result for source={source_rows}, payload={payload_rows}, ratio={storage_ratio}"
            );
        }
        Ok(())
    }

    #[test]
    fn rewrites_q21_amplified_build_payload_through_filtered_join_chain() -> Result<()> {
        let plan = q21_join_aggregate(
            3_790_000,
            true,
            PartitionMode::CollectLeft,
            JoinType::LeftAnti,
        )?;
        let original_schema = plan.schema();
        let optimized = optimize(Arc::clone(&plan))?;

        assert!(!Arc::ptr_eq(&optimized, &plan));
        assert_eq!(optimized.schema(), original_schema);
        let (_, partial) = rewritten_aggregate_chain(&optimized);
        assert!(partial.input().downcast_ref::<HashJoinExec>().is_some());
        let dictionary_type =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        assert_eq!(
            partial.input_schema().field(0).data_type(),
            &dictionary_type
        );
        let scan = find_scan_with_field(&optimized, "payload")
            .expect("rewritten Q21 plan should retain the supplier payload scan");
        assert_eq!(scan.file_schema().field(1).data_type(), &dictionary_type);
        Ok(())
    }

    #[test]
    fn q21_amplified_payload_requires_unique_collect_left_anchor() -> Result<()> {
        for (unique_build_key, anchor_mode) in [
            (false, PartitionMode::CollectLeft),
            (true, PartitionMode::Partitioned),
        ] {
            let plan = q21_join_aggregate(
                3_790_000,
                unique_build_key,
                anchor_mode,
                JoinType::LeftAnti,
            )?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert!(Arc::ptr_eq(&optimized, &plan));
        }
        Ok(())
    }

    #[test]
    fn q21_amplified_payload_rejects_non_preserving_downstream_join() -> Result<()> {
        let plan = q21_join_aggregate(
            3_790_000,
            true,
            PartitionMode::CollectLeft,
            JoinType::Inner,
        )?;
        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn multi_join_payload_does_not_fall_back_to_low_fanout_gate() -> Result<()> {
        let plan = q21_join_aggregate(
            100_000,
            true,
            PartitionMode::CollectLeft,
            JoinType::LeftAnti,
        )?;
        let optimized = optimize_with_statistics(
            Arc::clone(&plan),
            join_output_statistics(Precision::Exact(100_000)),
        )?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn filtered_single_join_payload_does_not_use_low_fanout_gate() -> Result<()> {
        let plan = join_payload_group_count_aggregate(filtered_join_payload_input(
            10_000, 100_000, 6,
        )?)?;
        let optimized = optimize_with_statistics(
            Arc::clone(&plan),
            join_output_statistics(Precision::Exact(100_000)),
        )?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn single_join_payload_does_not_use_amplified_high_fanout_gate() -> Result<()> {
        let plan = join_payload_aggregate(
            10_000,
            3_790_000,
            true,
            PartitionMode::CollectLeft,
            JoinType::RightSemi,
            6,
        )?;
        let optimized = optimize_with_statistics(
            Arc::clone(&plan),
            join_output_statistics(Precision::Exact(3_790_000)),
        )?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn second_inner_join_after_unique_anchor_uses_generic_joined_aggregate() -> Result<()>
    {
        let plan = join_payload_group_count_aggregate(two_inner_join_payload_input()?)?;
        let optimized = optimize_with_statistics(
            Arc::clone(&plan),
            join_output_statistics(Precision::Exact(3_790_000)),
        )?;
        assert!(!Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn inexact_zero_rows_are_scoped_to_multi_join_amplified_payload() -> Result<()> {
        let cases = [
            (
                join_payload_aggregate(
                    10_000,
                    100_000,
                    true,
                    PartitionMode::CollectLeft,
                    JoinType::RightSemi,
                    6,
                )?,
                false,
            ),
            (
                q21_join_aggregate(
                    3_790_000,
                    true,
                    PartitionMode::CollectLeft,
                    JoinType::LeftAnti,
                )?,
                true,
            ),
        ];

        for (plan, expected_rewrite) in cases {
            let final_aggregate = plan
                .downcast_ref::<AggregateExec>()
                .expect("test plan should end in a final aggregate");
            let partial_aggregate = final_aggregate
                .input()
                .downcast_ref::<AggregateExec>()
                .expect("final aggregate should consume a partial aggregate");
            let mut config = ConfigOptions::new();
            config.optimizer.enable_dictionary_preservation = true;
            let context = InexactZeroPlanStatisticsContext {
                config,
                zero_plan: Arc::clone(partial_aggregate.input()),
            };
            let optimized = DictionaryPreservation::new()
                .optimize_with_context(Arc::clone(&plan), &context)?;
            assert_eq!(!Arc::ptr_eq(&optimized, &plan), expected_rewrite);
        }
        Ok(())
    }

    #[test]
    fn q21_amplified_payload_requires_statistics_for_every_preserved_input() -> Result<()>
    {
        let plan = q21_join_aggregate(
            3_790_000,
            true,
            PartitionMode::CollectLeft,
            JoinType::LeftAnti,
        )?;
        let final_aggregate = plan
            .downcast_ref::<AggregateExec>()
            .expect("test plan should end in a final aggregate");
        let partial_aggregate = final_aggregate
            .input()
            .downcast_ref::<AggregateExec>()
            .expect("final aggregate should consume a partial aggregate");
        let final_join = partial_aggregate
            .input()
            .downcast_ref::<HashJoinExec>()
            .expect("partial aggregate should consume the final Q21 join");

        let mut config = ConfigOptions::new();
        config.optimizer.enable_dictionary_preservation = true;
        let context = MissingPlanStatisticsContext {
            config,
            missing_plan: Arc::clone(final_join.left()),
        };
        let optimized = DictionaryPreservation::new()
            .optimize_with_context(Arc::clone(&plan), &context)?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn amplified_join_payload_cost_gate_requires_fanout_and_saved_bytes() -> Result<()> {
        let input = join_payload_input(
            10_000,
            3_790_000,
            true,
            PartitionMode::CollectLeft,
            JoinType::RightSemi,
            0,
        )?;
        let config = find_scan_with_field(&input, "payload")
            .expect("test input should contain its payload scan");
        let saved_bytes_rows = MIN_AMPLIFIED_JOIN_SAVED_BYTES
            .div_ceil(UTF8_VIEW_SLOT_BYTES - size_of::<i32>());
        for (payload_rows, expected) in [
            (10_000 * MIN_AMPLIFIED_JOIN_ROWS_PER_SOURCE_ROW - 1, false),
            (saved_bytes_rows - 1, false),
            (saved_bytes_rows, true),
        ] {
            assert_eq!(
                DictionaryPreservation::is_profitable(
                    config,
                    1,
                    Some(payload_rows),
                    DictionaryUse::AmplifiedJoinPayload,
                ),
                expected,
                "unexpected amplified-payload result for rows={payload_rows}",
            );
        }
        Ok(())
    }

    #[test]
    fn skips_duplicated_scan_projection() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("unused", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let file = candidate_file("data.parquet", 2, 1, DataType::Utf8, 24, 6);
        let scan = scan_plan(schema, vec![file], Some(vec![1, 1]), None, None)?;
        let plan = single_group_aggregate(scan, 0)?;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn rewrites_unfiltered_inexact_join_payload_through_projection() -> Result<()> {
        let plan = join_aggregate_plan(JoinPlanShape::Safe)?;
        let optimized = optimize(Arc::clone(&plan))?;
        assert!(!Arc::ptr_eq(&optimized, &plan));
        let join = find_hash_join(&optimized).expect("rewritten plan should retain join");
        let left = find_scan(join.left()).expect("left input should retain scan");
        let right = find_scan(join.right()).expect("right input should retain scan");
        assert!(matches!(
            left.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert!(
            right
                .file_schema()
                .fields()
                .iter()
                .all(|field| !matches!(field.data_type(), DataType::Dictionary(_, _)))
        );
        Ok(())
    }

    #[test]
    fn rewrites_joined_searched_case_aggregate() -> Result<()> {
        let plan = joined_case_aggregate_plan()?;
        let output_schema = plan.schema();
        let original_partial = plan
            .downcast_ref::<AggregateExec>()
            .expect("test plan should end in a final aggregate")
            .input()
            .downcast_ref::<AggregateExec>()
            .expect("final aggregate input should be partial aggregate");
        let original_argument =
            Arc::clone(&original_partial.aggr_expr()[0].expressions()[0]);

        let optimized = optimize_limited_aggregation(Arc::clone(&plan))?;

        assert!(!Arc::ptr_eq(&optimized, &plan));
        assert_eq!(optimized.schema(), output_schema);
        let (_, rewritten_partial) = rewritten_aggregate_chain(&optimized);
        let rewritten_argument =
            Arc::clone(&rewritten_partial.aggr_expr()[0].expressions()[0]);
        let join = find_hash_join(rewritten_partial.input())
            .expect("rewritten partial aggregate should retain join");
        let left = find_scan(join.left()).expect("left join input should retain scan");
        assert_eq!(
            left.file_schema().field(1).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );

        let group_ids = Arc::new(Int64Array::from(vec![1, 1, 2, 2])) as ArrayRef;
        let original_batch = RecordBatch::try_new(
            original_partial.input().schema(),
            vec![
                Arc::clone(&group_ids),
                Arc::new(StringViewArray::from(vec![
                    Some("Sunday"),
                    Some("Monday"),
                    Some("Sunday"),
                    Some("Friday"),
                ])),
            ],
        )?;
        let dictionary = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), Some(1), Some(0), Some(2)]),
            Arc::new(StringArray::from(vec!["Sunday", "Monday", "Friday"])),
        )?;
        let rewritten_batch = RecordBatch::try_new(
            rewritten_partial.input().schema(),
            vec![group_ids, Arc::new(dictionary)],
        )?;
        let original_result = original_argument
            .evaluate(&original_batch)?
            .into_array(original_batch.num_rows())?;
        let rewritten_result = rewritten_argument
            .evaluate(&rewritten_batch)?
            .into_array(rewritten_batch.num_rows())?;
        assert_eq!(original_result.to_data(), rewritten_result.to_data());
        Ok(())
    }

    #[test]
    fn skips_direct_scan_searched_case_aggregate() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_id", DataType::Int64, false),
            Field::new("day_name", DataType::Utf8View, false),
        ]));
        let plan = case_aggregate_plan(profitable_scan(schema), false)?;

        let optimized = optimize_limited_aggregation(Arc::clone(&plan))?;

        assert!(Arc::ptr_eq(&optimized, &plan));
        let scan = find_scan(&optimized).expect("unchanged plan should retain its scan");
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        Ok(())
    }

    #[test]
    fn skips_case_candidate_used_by_transformed_group() -> Result<()> {
        let plan = case_aggregate_plan(joined_case_input()?, true)?;

        let optimized = optimize_limited_aggregation(Arc::clone(&plan))?;

        assert!(Arc::ptr_eq(&optimized, &plan));
        let scan = find_scan(&optimized).expect("unchanged plan should retain its scan");
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        Ok(())
    }

    #[test]
    fn searched_case_candidate_must_only_appear_in_when_predicate() -> Result<()> {
        let candidate = Arc::new(Column::new("day_name", 0)) as Arc<dyn PhysicalExpr>;
        let literal = Arc::new(Literal::new(ScalarValue::Utf8View(Some(
            "Sunday".to_string(),
        )))) as Arc<dyn PhysicalExpr>;
        let predicate = Arc::new(BinaryExpr::new(
            Arc::clone(&candidate),
            Operator::Eq,
            Arc::clone(&literal),
        )) as Arc<dyn PhysicalExpr>;
        let one =
            Arc::new(Literal::new(ScalarValue::Int64(Some(1)))) as Arc<dyn PhysicalExpr>;

        let supported = Arc::new(CaseExpr::try_new(
            None,
            vec![(Arc::clone(&predicate), Arc::clone(&one))],
            None,
        )?) as Arc<dyn PhysicalExpr>;
        assert!(
            DictionaryPreservation::is_supported_case_aggregate_argument(&supported, 0)
        );

        let simple = Arc::new(CaseExpr::try_new(
            Some(Arc::clone(&candidate)),
            vec![(Arc::clone(&literal), Arc::clone(&one))],
            None,
        )?) as Arc<dyn PhysicalExpr>;
        let in_then = Arc::new(CaseExpr::try_new(
            None,
            vec![(Arc::clone(&predicate), Arc::clone(&candidate))],
            None,
        )?) as Arc<dyn PhysicalExpr>;
        let in_else = Arc::new(CaseExpr::try_new(
            None,
            vec![(predicate, one)],
            Some(candidate),
        )?) as Arc<dyn PhysicalExpr>;
        for unsupported in [simple, in_then, in_else] {
            assert!(
                !DictionaryPreservation::is_supported_case_aggregate_argument(
                    &unsupported,
                    0,
                )
            );
        }
        Ok(())
    }

    #[test]
    fn rewrites_join_payload_in_partial_mixed_type_group() -> Result<()> {
        let plan = join_aggregate_plan(JoinPlanShape::MixedTypePayloadGroup)?;
        let output_schema = plan.schema();
        let optimized = optimize(Arc::clone(&plan))?;

        assert!(!Arc::ptr_eq(&optimized, &plan));
        assert_eq!(optimized.schema(), output_schema);
        let join = find_hash_join(&optimized).expect("rewritten plan should retain join");
        let left = find_scan(join.left()).expect("left input should retain scan");
        let right = find_scan(join.right()).expect("right input should retain scan");
        assert!(matches!(
            left.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert_eq!(left.file_schema().field(2).data_type(), &DataType::Utf8View);
        assert!(
            right
                .file_schema()
                .fields()
                .iter()
                .all(|field| !matches!(field.data_type(), DataType::Dictionary(_, _)))
        );
        Ok(())
    }

    #[test]
    fn skips_partial_join_payload_when_grouping_uses_join_key() -> Result<()> {
        let plan = join_aggregate_plan(JoinPlanShape::MixedTypeGroup)?;
        let optimized = optimize(Arc::clone(&plan))?;

        assert!(Arc::ptr_eq(&optimized, &plan));
        let scan = find_scan(&optimized).expect("unchanged plan should retain its scan");
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        Ok(())
    }

    #[test]
    fn skips_partial_join_payload_when_transformed_group_uses_join_key() -> Result<()> {
        let plan = join_aggregate_plan(JoinPlanShape::TransformedJoinKeyGroup)?;
        let optimized = optimize(Arc::clone(&plan))?;

        assert!(Arc::ptr_eq(&optimized, &plan));
        let scan = find_scan(&optimized).expect("unchanged plan should retain its scan");
        assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        Ok(())
    }

    #[test]
    fn skips_partial_join_payload_when_projected_group_uses_join_key() -> Result<()> {
        for shape in [
            JoinPlanShape::ProjectedJoinKeyGroup,
            JoinPlanShape::ProjectedJoinKeyGroupingSet,
        ] {
            let plan = join_aggregate_plan(shape)?;
            let optimized = optimize(Arc::clone(&plan))?;

            assert!(Arc::ptr_eq(&optimized, &plan));
            let scan = find_scan(&optimized).expect("unchanged plan should retain scan");
            assert_eq!(scan.file_schema().field(1).data_type(), &DataType::Utf8View);
        }
        Ok(())
    }

    #[test]
    fn rewrites_join_payload_grouping_set_with_typed_null() -> Result<()> {
        let plan = join_aggregate_plan(JoinPlanShape::GroupingSet)?;
        let output_schema = plan.schema();
        let optimized = optimize(Arc::clone(&plan))?;

        assert!(!Arc::ptr_eq(&optimized, &plan));
        assert_eq!(optimized.schema(), output_schema);
        let (final_agg, partial_agg) = rewritten_aggregate_chain(&optimized);
        assert!(!final_agg.group_expr().has_grouping_set());
        assert!(partial_agg.group_expr().has_grouping_set());
        let null = partial_agg.group_expr().null_expr()[0]
            .0
            .downcast_ref::<Literal>()
            .expect("rewritten grouping-set null should remain a literal");
        assert!(matches!(
            null.value().data_type(),
            DataType::Dictionary(key, value)
                if key.as_ref() == &DataType::Int32
                    && value.as_ref() == &DataType::Utf8
        ));
        let scan = find_scan(partial_agg.input())
            .expect("rewritten grouping set should retain its source scan");
        assert!(matches!(
            scan.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        Ok(())
    }

    #[test]
    fn inexact_join_payload_uses_bounded_dictionary_cardinality() -> Result<()> {
        for (upper_bound, expected_rewrite) in [(1_000, true), (1_001, false)] {
            let plan = join_aggregate_plan_with_bound(JoinPlanShape::Safe, upper_bound)?;
            let optimized = optimize(Arc::clone(&plan))?;
            assert_eq!(
                !Arc::ptr_eq(&optimized, &plan),
                expected_rewrite,
                "unexpected inexact joined-payload rewrite for NDV bound {upper_bound}"
            );
        }
        Ok(())
    }

    #[test]
    fn rewrites_exact_heavy_join_despite_scan_row_bound() -> Result<()> {
        // This bound is too high for the 10M-row scan alone, but the join
        // produces enough exact aggregate input rows to amortize it.
        let plan = join_aggregate_plan_with_bound(JoinPlanShape::Safe, 1_001)?;
        let statistics = Statistics::new_unknown(plan.schema().as_ref())
            .with_num_rows(Precision::Exact(20_000_000));
        let optimized = optimize_with_statistics(Arc::clone(&plan), statistics)?;
        assert!(!Arc::ptr_eq(&optimized, &plan));
        Ok(())
    }

    #[test]
    fn rewrites_small_dictionary_page_source_after_join_amplification() -> Result<()> {
        const SOURCE_ROWS: usize = 18_000;
        const JOINED_ROWS: usize = 20_000_000;

        let source_schema = Arc::new(Schema::new(vec![
            Field::new("join_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let mut physical_statistics =
            candidate_physical_statistics(2, 1, DataType::Utf8, 24, 6);
        physical_statistics.num_rows = Some(SOURCE_ROWS);
        physical_statistics.column_statistics[1]
            .1
            .dictionary_distinct_count_source =
            Some(DictionaryDistinctCountSource::DictionaryPage);
        let source = statistics_scan(
            source_schema,
            SOURCE_ROWS,
            &[Some(SOURCE_ROWS), Some(100)],
            Some(physical_statistics),
            Constraints::default(),
        );

        let direct = single_group_aggregate(Arc::clone(&source), 1)?;
        let optimized_direct = optimize(Arc::clone(&direct))?;
        assert!(Arc::ptr_eq(&optimized_direct, &direct));
        let direct_scan = find_scan(&optimized_direct)
            .expect("unchanged direct aggregate should retain its scan");
        assert_eq!(
            direct_scan.file_schema().field(1).data_type(),
            &DataType::Utf8View
        );

        let fact = statistics_scan(
            Arc::new(Schema::new(vec![Field::new(
                "right_key",
                DataType::Int64,
                false,
            )])),
            JOINED_ROWS,
            &[Some(SOURCE_ROWS)],
            None,
            Constraints::default(),
        );
        let join = Arc::new(HashJoinExec::try_new(
            source,
            fact,
            vec![(
                Arc::new(Column::new("join_key", 0)),
                Arc::new(Column::new("right_key", 0)),
            )],
            None,
            &JoinType::Inner,
            Some(vec![1]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let plan = single_group_aggregate(join, 0)?;
        let statistics = Statistics::new_unknown(plan.schema().as_ref())
            .with_num_rows(Precision::Exact(JOINED_ROWS));
        let optimized = optimize_with_statistics(Arc::clone(&plan), statistics)?;

        assert!(!Arc::ptr_eq(&optimized, &plan));
        let rewritten_scan =
            find_scan(&optimized).expect("rewritten aggregate should retain its scan");
        assert_eq!(
            rewritten_scan.file_schema().field(1).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        Ok(())
    }

    #[test]
    fn rewrites_unfiltered_inexact_right_join_payload() -> Result<()> {
        let left_schema = Arc::new(Schema::new(vec![Field::new(
            "join_key",
            DataType::Int64,
            false,
        )]));
        let left = scan_plan(
            left_schema,
            vec![PartitionedFile::new("left.parquet", 1024)],
            None,
            None,
            None,
        )?;
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("join_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let right = profitable_scan(right_schema);
        let join = Arc::new(HashJoinExec::try_new(
            left,
            Arc::clone(&right),
            vec![(
                Arc::new(Column::new("join_key", 0)),
                Arc::new(Column::new("join_key", 0)),
            )],
            None,
            &JoinType::Inner,
            Some(vec![2]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let GroupColumnLineage::Payload(target) =
            DictionaryPreservation::trace_group_column(&join, 0, false)?
                .expect("projected right payload should trace to its scan")
        else {
            panic!("projected right payload should not trace as a join key");
        };
        assert!(Arc::ptr_eq(&target.scan, &right));
        assert_eq!(target.table_index, 1);
        assert_eq!(target.scan_path, vec![1]);
        assert!(target.has_join_exec);
        let plan = single_group_aggregate(join, 0)?;
        let optimized = optimize(Arc::clone(&plan))?;
        assert!(!Arc::ptr_eq(&optimized, &plan));
        let join = find_hash_join(&optimized).expect("rewritten plan should retain join");
        let left = find_scan(join.left()).expect("left input should retain scan");
        let right = find_scan(join.right()).expect("right input should retain scan");
        assert!(
            left.file_schema()
                .fields()
                .iter()
                .all(|field| !matches!(field.data_type(), DataType::Dictionary(_, _)))
        );
        assert!(matches!(
            right.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        Ok(())
    }

    fn empty_build_join_aggregate() -> Result<Arc<dyn ExecutionPlan>> {
        let left_schema = Arc::new(Schema::new(vec![Field::new(
            "join_key",
            DataType::Int64,
            false,
        )]));
        let left: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(left_schema));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("join_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let right = profitable_scan(right_schema);
        let join = Arc::new(HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new("join_key", 0)),
                Arc::new(Column::new("join_key", 0)),
            )],
            None,
            &JoinType::Inner,
            Some(vec![2]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        single_group_aggregate(join, 0)
    }

    #[test]
    fn skips_proven_empty_aggregate_before_group_analysis() -> Result<()> {
        let plan = empty_build_join_aggregate()?;
        let statistics = Statistics::new_unknown(plan.schema().as_ref())
            .with_num_rows(Precision::Exact(0));
        let (optimized, calls) =
            optimize_with_counted_statistics(Arc::clone(&plan), statistics, false)?;

        // The source is otherwise profitable, but the empty build side proves
        // that no rows reach the aggregate. The precheck should stop after its
        // one statistics probe instead of retracing all group expressions.
        assert!(Arc::ptr_eq(&optimized, &plan));
        assert_eq!(calls, 1);
        Ok(())
    }

    #[test]
    fn empty_exec_precheck_falls_through_unless_exact_zero() -> Result<()> {
        for fail_first in [false, true] {
            let plan = empty_build_join_aggregate()?;
            let statistics = Statistics::new_unknown(plan.schema().as_ref())
                .with_num_rows(Precision::Exact(20_000_000));
            let (optimized, calls) = optimize_with_counted_statistics(
                Arc::clone(&plan),
                statistics,
                fail_first,
            )?;

            assert!(
                !Arc::ptr_eq(&optimized, &plan),
                "a nonzero or failed probe must fall through to the existing rewrite"
            );
            assert!(calls >= 2, "fallthrough should continue statistics checks");
        }
        Ok(())
    }

    #[test]
    fn skips_unsafe_join_lineage() -> Result<()> {
        for plan in [
            join_aggregate_plan(JoinPlanShape::CandidateIsJoinKey)?,
            join_aggregate_plan(JoinPlanShape::InputFilter)?,
            join_aggregate_plan(JoinPlanShape::DuplicateProjection)?,
            join_aggregate_plan(JoinPlanShape::FilteredJoin)?,
            join_aggregate_plan(JoinPlanShape::FetchedJoin)?,
            join_aggregate_plan(JoinPlanShape::LeftJoin)?,
            join_aggregate_plan(JoinPlanShape::DuplicateJoinProjection)?,
        ] {
            let optimized = optimize(Arc::clone(&plan))?;
            assert!(
                Arc::ptr_eq(&optimized, &plan),
                "unsafe lineage should be returned unchanged"
            );
        }
        Ok(())
    }

    #[test]
    fn rewrites_unfiltered_inexact_shared_scan() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("join_key", DataType::Int64, false),
            Field::new("group_key", DataType::Utf8View, false),
        ]));
        let shared_scan = profitable_scan(schema);
        let join = Arc::new(HashJoinExec::try_new(
            Arc::clone(&shared_scan),
            shared_scan,
            vec![(
                Arc::new(Column::new("join_key", 0)),
                Arc::new(Column::new("join_key", 0)),
            )],
            None,
            &JoinType::Inner,
            Some(vec![1]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let input_schema = join.schema();
        let group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new("group_key", 0)) as Arc<dyn PhysicalExpr>,
            "group_key".to_string(),
        )]);
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![],
            vec![],
            join,
            input_schema,
        )?) as Arc<dyn ExecutionPlan>;

        let optimized = optimize(Arc::clone(&plan))?;
        assert!(!Arc::ptr_eq(&optimized, &plan));
        let join = find_hash_join(&optimized).expect("rewritten plan should retain join");
        let left = find_scan(join.left()).expect("left input should retain scan");
        let right = find_scan(join.right()).expect("right input should retain scan");
        assert!(matches!(
            left.file_schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert_eq!(
            right.file_schema().field(1).data_type(),
            &DataType::Utf8View
        );
        Ok(())
    }
}
