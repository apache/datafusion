// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`RequestDictionaryStatistics`] requests distinct-count statistics for
//! query-relevant `Utf8View` columns.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::stats::{MIN_DICTIONARY_FILTER_ROWS, Precision};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result};
use datafusion_expr::expr::AggregateFunction;
use datafusion_expr::statistics::StatisticsRequest;
use datafusion_expr::{Expr, JoinType, LogicalPlan, Operator};

use crate::replace_filter_top1::ReplaceFilterTop1;
use crate::{ApplyOrder, OptimizerConfig, OptimizerRule};

/// Requests distinct-count statistics for `Utf8View` columns that can benefit
/// dictionary-preserving execution.
///
/// The rule requests `DistinctCount` for bare aggregate group keys that have
/// direct column lineage through projections, filters, subquery aliases, and
/// supported joins. Direct-scan aggregates require every group key to remain
/// eligible; joined aggregates may request only the eligible payload keys.
/// Joined aggregates may also request predicate columns used only by supported
/// searched `CASE` aggregate arguments.
/// It requests `ByteSize` for supported equality and `IN` predicates when the
/// filtered string is discarded by the scan. It deliberately ignores ordinary
/// projected columns so plain scans do not pay the cost of collecting
/// dictionary metadata. For aggregate requests, the data source skips optional
/// header I/O when a remaining data filter references the requested column.
#[derive(Debug, Default)]
pub struct RequestDictionaryStatistics;

#[derive(Debug)]
pub(crate) struct ReplaceFilterTop1WithDictionaryStatistics;

impl RequestDictionaryStatistics {
    /// Create a new [`RequestDictionaryStatistics`] rule.
    pub fn new() -> Self {
        Self
    }

    /// Create the built-in final logical pass, which also requests statistics
    /// without adding another plan traversal.
    pub(crate) fn new_with_replace_filter_top1()
    -> ReplaceFilterTop1WithDictionaryStatistics {
        ReplaceFilterTop1WithDictionaryStatistics
    }

    /// Check whether an already-visited plan node can attach dictionary
    /// statistics. Keep common no-op shapes out of the cold rewrite path.
    fn has_untransformed_candidate(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::Aggregate(aggregate) => {
                let Some(group_exprs) = distinct_group_exprs(&aggregate.group_expr)
                else {
                    return false;
                };
                let input_schema = aggregate.input.schema();
                let transformed_group_inputs =
                    transformed_group_input_indices(&group_exprs, input_schema);
                let eligible_count = group_exprs
                    .iter()
                    .filter(|expr| {
                        let Expr::Column(column) = *expr else {
                            return false;
                        };
                        unique_column_index(input_schema, column).is_some_and(|index| {
                            input_schema.field(index).data_type() == &DataType::Utf8View
                                && !transformed_group_inputs.contains(&index)
                                && !aggregate.aggr_expr.iter().any(|expr| {
                                    expression_references_column(
                                        expr,
                                        input_schema,
                                        index,
                                    )
                                })
                        })
                    })
                    .count();
                let reaches_join = group_request_reaches_join(aggregate.input.as_ref());
                let has_case_candidate = reaches_join
                    && aggregate_case_candidate_columns(
                        &aggregate.aggr_expr,
                        input_schema,
                    )
                    .iter()
                    .any(|column| {
                        unique_column_index(input_schema, column).is_some_and(|index| {
                            !transformed_group_inputs.contains(&index)
                        })
                    });
                (eligible_count > 0 || has_case_candidate)
                    && (eligible_count == group_exprs.len() || reaches_join)
                    && group_request_reaches_scan(aggregate.input.as_ref())
            }
            LogicalPlan::Projection(projection) => {
                let LogicalPlan::Filter(filter) = projection.input.as_ref() else {
                    return false;
                };
                let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
                    return false;
                };
                if matches!(
                    scan.source.unfiltered_num_rows(),
                    Precision::Exact(rows) if rows < MIN_DICTIONARY_FILTER_ROWS
                ) {
                    return false;
                }
                filter
                    .input
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| field.data_type() == &DataType::Utf8View)
            }
            _ => false,
        }
    }

    /// Rewrite one plan node after the caller has checked the feature gates.
    pub(crate) fn rewrite_enabled(
        &self,
        plan: LogicalPlan,
    ) -> Result<Transformed<LogicalPlan>> {
        match plan {
            LogicalPlan::Aggregate(mut aggregate) => {
                let Some(group_exprs) = distinct_group_exprs(&aggregate.group_expr)
                else {
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                };
                let group_expr_count = group_exprs.len();
                let group_columns = group_exprs
                    .into_iter()
                    .filter_map(|expr| match expr {
                        Expr::Column(column) => Some(column.clone()),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                let input_schema = aggregate.input.schema();
                let group_exprs = distinct_group_exprs(&aggregate.group_expr)
                    .expect("group expressions were already validated");
                let transformed_group_inputs =
                    transformed_group_input_indices(&group_exprs, input_schema);
                let group_columns = group_columns
                    .into_iter()
                    .filter(|column| {
                        let Some(index) = unique_column_index(input_schema, column)
                        else {
                            return false;
                        };
                        input_schema.field(index).data_type() == &DataType::Utf8View
                            && !transformed_group_inputs.contains(&index)
                            && !aggregate.aggr_expr.iter().any(|expr| {
                                expression_references_column(expr, input_schema, index)
                            })
                    })
                    .collect::<Vec<_>>();
                let allow_partial = group_request_reaches_join(aggregate.input.as_ref());
                if group_columns.len() != group_expr_count && !allow_partial {
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                }
                let case_columns = if allow_partial {
                    aggregate_case_candidate_columns(&aggregate.aggr_expr, input_schema)
                        .into_iter()
                        .filter(|column| {
                            unique_column_index(input_schema, column).is_some_and(
                                |index| !transformed_group_inputs.contains(&index),
                            )
                        })
                        .collect::<Vec<_>>()
                } else {
                    vec![]
                };
                let columns = canonical_candidate_columns(
                    input_schema,
                    group_columns.into_iter().chain(case_columns),
                );
                if columns.is_empty() {
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                }

                let (input, changed) = request_group_columns(
                    Arc::unwrap_or_clone(aggregate.input),
                    &columns,
                    allow_partial,
                );
                aggregate.input = Arc::new(input);
                Ok(Transformed::new_transformed(
                    LogicalPlan::Aggregate(aggregate),
                    changed,
                ))
            }
            LogicalPlan::Projection(mut projection) => {
                // The filter-only rewrite requires this exact logical shape.
                // Reject other projections before taking ownership of their
                // inputs so the fused built-in pass is effectively free.
                let LogicalPlan::Filter(filter) = projection.input.as_ref() else {
                    return Ok(Transformed::no(LogicalPlan::Projection(projection)));
                };
                if !filter
                    .input
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| field.data_type() == &DataType::Utf8View)
                {
                    return Ok(Transformed::no(LogicalPlan::Projection(projection)));
                }
                let (input, changed) = request_discarded_filter_columns(
                    Arc::unwrap_or_clone(projection.input),
                    &projection.expr,
                );
                projection.input = Arc::new(input);
                Ok(Transformed::new_transformed(
                    LogicalPlan::Projection(projection),
                    changed,
                ))
            }
            _ => Ok(Transformed::no(plan)),
        }
    }

    #[cold]
    #[inline(never)]
    fn rewrite_after_top1(
        top1: Transformed<LogicalPlan>,
    ) -> Result<Transformed<LogicalPlan>> {
        let top1_transformed = top1.transformed;
        let requests = if top1_transformed {
            // A Top1 rewrite creates a new aggregate after the bottom-up walk
            // has visited its children. Cover that rare subtree immediately so
            // max_passes=1 retains the standalone rule's behavior.
            top1.data.transform_down(|plan| {
                RequestDictionaryStatistics::new().rewrite_enabled(plan)
            })?
        } else {
            RequestDictionaryStatistics::new().rewrite_enabled(top1.data)?
        };
        Ok(Transformed::new_transformed(
            requests.data,
            top1_transformed || requests.transformed,
        ))
    }
}

impl OptimizerRule for ReplaceFilterTop1WithDictionaryStatistics {
    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let top1 = ReplaceFilterTop1::new().rewrite(plan, config)?;
        if !top1.transformed
            && !matches!(
                &top1.data,
                LogicalPlan::Aggregate(_) | LogicalPlan::Projection(_)
            )
        {
            return Ok(top1);
        }
        let options = config.options();
        if !options.optimizer.enable_dictionary_preservation
            || !options.execution.collect_statistics
        {
            return Ok(top1);
        }
        if !top1.transformed
            && !RequestDictionaryStatistics::has_untransformed_candidate(&top1.data)
        {
            return Ok(top1);
        }
        RequestDictionaryStatistics::rewrite_after_top1(top1)
    }

    fn name(&self) -> &str {
        "replace_filter_top1"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }
}

/// Return the distinct grouping expressions, flattening the single logical
/// grouping-set wrapper used for `ROLLUP`, `CUBE`, and `GROUPING SETS`.
fn distinct_group_exprs(group_expr: &[Expr]) -> Option<Vec<&Expr>> {
    match group_expr {
        [] => None,
        [Expr::GroupingSet(grouping_set)] => Some(grouping_set.distinct_expr()),
        exprs
            if exprs
                .iter()
                .all(|expr| !matches!(expr, Expr::GroupingSet(_))) =>
        {
            Some(exprs.iter().collect())
        }
        _ => None,
    }
}

fn transformed_group_input_indices(
    group_exprs: &[&Expr],
    input_schema: &DFSchema,
) -> HashSet<usize> {
    group_exprs
        .iter()
        .filter(|expr| !matches!(expr, Expr::Column(_)))
        .flat_map(|expr| expr.column_refs())
        .filter_map(|column| unique_column_index(input_schema, column))
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CaseCandidateUse {
    Unreferenced,
    Supported,
    Unsupported,
}

impl CaseCandidateUse {
    fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Unsupported, _) | (_, Self::Unsupported) => Self::Unsupported,
            (Self::Supported, _) | (_, Self::Supported) => Self::Supported,
            (Self::Unreferenced, Self::Unreferenced) => Self::Unreferenced,
        }
    }
}

/// Find `Utf8View` columns used only by supported searched `CASE WHEN`
/// predicates in aggregate arguments. The caller keeps these candidates
/// joined-only because changing the representation for a direct scan has not
/// shown the same aggregate benefit.
fn aggregate_case_candidate_columns(
    aggregate_exprs: &[Expr],
    input_schema: &DFSchema,
) -> Vec<Column> {
    let mut candidate_indices = HashSet::new();
    for expr in aggregate_exprs {
        let Some(aggregate) = logical_aggregate_function(expr) else {
            continue;
        };
        for arg in &aggregate.params.args {
            let Expr::Case(case) = arg else {
                continue;
            };
            if case.expr.is_some() {
                continue;
            }
            for (when, _) in &case.when_then_expr {
                candidate_indices.extend(
                    supported_filter_columns(when)
                        .into_iter()
                        .filter_map(|column| unique_column_index(input_schema, &column)),
                );
            }
        }
    }

    let mut candidate_indices = candidate_indices.into_iter().collect::<Vec<_>>();
    candidate_indices.sort_unstable();
    candidate_indices
        .into_iter()
        .filter(|&index| {
            input_schema.field(index).data_type() == &DataType::Utf8View
                && aggregate_exprs.iter().all(|expr| {
                    aggregate_expression_supports_case_candidate(
                        expr,
                        input_schema,
                        index,
                    )
                })
        })
        .map(|index| Column::from(input_schema.qualified_field(index)))
        .collect()
}

fn logical_aggregate_function(expr: &Expr) -> Option<&AggregateFunction> {
    match expr {
        Expr::AggregateFunction(aggregate) => Some(aggregate),
        Expr::Alias(alias) => logical_aggregate_function(alias.expr.as_ref()),
        _ => None,
    }
}

fn aggregate_expression_supports_case_candidate(
    expr: &Expr,
    input_schema: &DFSchema,
    candidate_index: usize,
) -> bool {
    if !expression_references_column(expr, input_schema, candidate_index) {
        return true;
    }
    let Some(aggregate) = logical_aggregate_function(expr) else {
        return false;
    };
    if aggregate.params.filter.as_ref().is_some_and(|filter| {
        expression_references_column(filter, input_schema, candidate_index)
    }) || aggregate.params.order_by.iter().any(|sort| {
        expression_references_column(&sort.expr, input_schema, candidate_index)
    }) {
        return false;
    }
    aggregate.params.args.iter().all(|arg| {
        case_aggregate_argument_supports_candidate(arg, input_schema, candidate_index)
    })
}

fn case_aggregate_argument_supports_candidate(
    expr: &Expr,
    input_schema: &DFSchema,
    candidate_index: usize,
) -> bool {
    if !expression_references_column(expr, input_schema, candidate_index) {
        return true;
    }
    let Expr::Case(case) = expr else {
        return false;
    };
    if case.expr.is_some()
        || case.else_expr.as_ref().is_some_and(|expr| {
            expression_references_column(expr, input_schema, candidate_index)
        })
    {
        return false;
    }
    case.when_then_expr.iter().all(|(when, then)| {
        case_predicate_candidate_use(when, input_schema, candidate_index)
            == CaseCandidateUse::Supported
            && !expression_references_column(then, input_schema, candidate_index)
    })
}

fn case_predicate_candidate_use(
    expr: &Expr,
    input_schema: &DFSchema,
    candidate_index: usize,
) -> CaseCandidateUse {
    match expr {
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
            case_predicate_candidate_use(
                binary.left.as_ref(),
                input_schema,
                candidate_index,
            )
            .combine(case_predicate_candidate_use(
                binary.right.as_ref(),
                input_schema,
                candidate_index,
            ))
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            let is_candidate = |expr: &Expr| {
                matches!(
                    expr,
                    Expr::Column(column)
                        if unique_column_index(input_schema, column)
                            == Some(candidate_index)
                )
            };
            if (is_candidate(binary.left.as_ref())
                && matches!(binary.right.as_ref(), Expr::Literal(_, _)))
                || (is_candidate(binary.right.as_ref())
                    && matches!(binary.left.as_ref(), Expr::Literal(_, _)))
            {
                CaseCandidateUse::Supported
            } else if expression_references_column(expr, input_schema, candidate_index) {
                CaseCandidateUse::Unsupported
            } else {
                CaseCandidateUse::Unreferenced
            }
        }
        Expr::InList(in_list)
            if !in_list.negated
                && !in_list.list.is_empty()
                && matches!(
                    in_list.expr.as_ref(),
                    Expr::Column(column)
                        if unique_column_index(input_schema, column)
                            == Some(candidate_index)
                )
                && in_list
                    .list
                    .iter()
                    .all(|expr| matches!(expr, Expr::Literal(_, _))) =>
        {
            CaseCandidateUse::Supported
        }
        _ if expression_references_column(expr, input_schema, candidate_index) => {
            CaseCandidateUse::Unsupported
        }
        _ => CaseCandidateUse::Unreferenced,
    }
}

fn canonical_candidate_columns(
    schema: &DFSchema,
    columns: impl IntoIterator<Item = Column>,
) -> Vec<Column> {
    let mut indices = columns
        .into_iter()
        .filter_map(|column| unique_column_index(schema, &column))
        .collect::<Vec<_>>();
    indices.sort_unstable();
    indices.dedup();
    indices
        .into_iter()
        .map(|index| Column::from(schema.qualified_field(index)))
        .collect()
}

/// Dictionary group statistics require direct lineage through this deliberately
/// small set of nodes. Borrow the plan first so failed lineage does not rebuild
/// every wrapper on the way to an unsupported node.
fn group_request_join_is_supported(join: &datafusion_expr::logical_plan::Join) -> bool {
    match join.join_type {
        JoinType::Inner => join.filter.is_none(),
        JoinType::LeftSemi | JoinType::LeftAnti => {
            group_request_reaches_join(join.left.as_ref())
        }
        JoinType::RightSemi | JoinType::RightAnti => {
            group_request_reaches_join(join.right.as_ref())
        }
        _ => false,
    }
}

fn group_request_reaches_scan(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Projection(projection) => {
            group_request_reaches_scan(projection.input.as_ref())
        }
        LogicalPlan::Filter(filter) => group_request_reaches_scan(filter.input.as_ref()),
        LogicalPlan::SubqueryAlias(alias) => {
            group_request_reaches_scan(alias.input.as_ref())
        }
        LogicalPlan::Join(join) if group_request_join_is_supported(join) => {
            match join.join_type {
                JoinType::Inner => {
                    group_request_reaches_scan(join.left.as_ref())
                        || group_request_reaches_scan(join.right.as_ref())
                }
                JoinType::LeftSemi | JoinType::LeftAnti => {
                    group_request_reaches_scan(join.left.as_ref())
                }
                JoinType::RightSemi | JoinType::RightAnti => {
                    group_request_reaches_scan(join.right.as_ref())
                }
                _ => false,
            }
        }
        LogicalPlan::TableScan(_) => true,
        _ => false,
    }
}

fn group_request_reaches_join(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Projection(projection) => {
            group_request_reaches_join(projection.input.as_ref())
        }
        LogicalPlan::Filter(filter) => group_request_reaches_join(filter.input.as_ref()),
        LogicalPlan::SubqueryAlias(alias) => {
            group_request_reaches_join(alias.input.as_ref())
        }
        LogicalPlan::Join(join) => group_request_join_is_supported(join),
        _ => false,
    }
}

impl OptimizerRule for RequestDictionaryStatistics {
    fn name(&self) -> &str {
        "request_dictionary_statistics"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let options = config.options();
        if !options.optimizer.enable_dictionary_preservation
            || !options.execution.collect_statistics
        {
            return Ok(Transformed::new(plan, false, TreeNodeRecursion::Stop));
        }
        self.rewrite_enabled(plan)
    }
}

/// Trace group columns through the intentionally small set of plan nodes that
/// preserve direct column lineage, and attach requests at the leaf scan. Keep
/// direct-scan groups all-or-nothing while allowing joined payload candidates
/// to proceed independently.
fn request_group_columns(
    plan: LogicalPlan,
    columns: &[Column],
    allow_partial: bool,
) -> (LogicalPlan, bool) {
    match plan {
        LogicalPlan::Projection(mut projection) => {
            let expected_columns = columns.len();
            let input_schema = projection.input.schema();
            let columns: Vec<_> = columns
                .iter()
                .filter_map(|column| {
                    let output_index = unique_column_index(&projection.schema, column)?;
                    let input_column = direct_column(&projection.expr[output_index])?;
                    let input_index = unique_column_index(input_schema, &input_column)?;
                    (!projection.expr.iter().enumerate().any(|(index, expr)| {
                        index != output_index
                            && expression_references_column(
                                expr,
                                input_schema,
                                input_index,
                            )
                    }))
                    .then_some(input_column)
                })
                .collect();
            if columns.is_empty() || (!allow_partial && columns.len() != expected_columns)
            {
                return (LogicalPlan::Projection(projection), false);
            }
            let (input, changed) = request_group_columns(
                Arc::unwrap_or_clone(projection.input),
                &columns,
                allow_partial,
            );
            projection.input = Arc::new(input);
            (LogicalPlan::Projection(projection), changed)
        }
        LogicalPlan::Filter(mut filter) => {
            let schema = filter.input.schema();
            let expected_columns = columns.len();
            let columns = canonical_columns(schema, columns)
                .into_iter()
                .filter(|column| {
                    let Some(index) = unique_column_index(schema, column) else {
                        return false;
                    };
                    !expression_references_column(&filter.predicate, schema, index)
                })
                .collect::<Vec<_>>();
            if columns.is_empty() || (!allow_partial && columns.len() != expected_columns)
            {
                return (LogicalPlan::Filter(filter), false);
            }
            let (input, changed) = request_group_columns(
                Arc::unwrap_or_clone(filter.input),
                &columns,
                allow_partial,
            );
            filter.input = Arc::new(input);
            (LogicalPlan::Filter(filter), changed)
        }
        LogicalPlan::SubqueryAlias(mut alias) => {
            let expected_columns = columns.len();
            let columns: Vec<_> = columns
                .iter()
                .filter_map(|column| {
                    let index = unique_column_index(&alias.schema, column)?;
                    Some(Column::from(alias.input.schema().qualified_field(index)))
                })
                .collect();
            if columns.is_empty() || (!allow_partial && columns.len() != expected_columns)
            {
                return (LogicalPlan::SubqueryAlias(alias), false);
            }
            let (input, changed) = request_group_columns(
                Arc::unwrap_or_clone(alias.input),
                &columns,
                allow_partial,
            );
            alias.input = Arc::new(input);
            (LogicalPlan::SubqueryAlias(alias), changed)
        }
        LogicalPlan::Join(mut join) if group_request_join_is_supported(&join) => {
            let left_schema = join.left.schema();
            let right_schema = join.right.schema();
            let preserves_left = matches!(
                join.join_type,
                JoinType::Inner | JoinType::LeftSemi | JoinType::LeftAnti
            );
            let preserves_right = matches!(
                join.join_type,
                JoinType::Inner | JoinType::RightSemi | JoinType::RightAnti
            );
            let mut left_columns = Vec::new();
            let mut right_columns = Vec::new();
            for column in columns {
                match (
                    unique_column_index(left_schema, column),
                    unique_column_index(right_schema, column),
                ) {
                    (Some(index), None)
                        if preserves_left
                            && !join.on.iter().any(|(left, _)| {
                                expression_references_column(left, left_schema, index)
                            })
                            && join.filter.as_ref().is_none_or(|filter| {
                                !expression_references_column(filter, left_schema, index)
                            }) =>
                    {
                        left_columns
                            .push(Column::from(left_schema.qualified_field(index)));
                    }
                    (None, Some(index))
                        if preserves_right
                            && !join.on.iter().any(|(_, right)| {
                                expression_references_column(right, right_schema, index)
                            })
                            && join.filter.as_ref().is_none_or(|filter| {
                                !expression_references_column(filter, right_schema, index)
                            }) =>
                    {
                        right_columns
                            .push(Column::from(right_schema.qualified_field(index)));
                    }
                    _ => {}
                }
            }

            let mut changed = false;
            if !left_columns.is_empty() {
                let (left, left_changed) = request_group_columns(
                    Arc::unwrap_or_clone(join.left),
                    &left_columns,
                    true,
                );
                join.left = Arc::new(left);
                changed |= left_changed;
            }
            if !right_columns.is_empty() {
                let (right, right_changed) = request_group_columns(
                    Arc::unwrap_or_clone(join.right),
                    &right_columns,
                    true,
                );
                join.right = Arc::new(right);
                changed |= right_changed;
            }
            (LogicalPlan::Join(join), changed)
        }
        LogicalPlan::TableScan(mut scan) => {
            let changed =
                insert_projected_scan_requests(&mut scan, columns, allow_partial);
            (LogicalPlan::TableScan(scan), changed)
        }
        _ => (plan, false),
    }
}

/// Request filter statistics only when an immediately enclosing projection
/// proves that the filtered string is discarded. This is the logical shape
/// that becomes a `FilterExec` with an embedded projection, which is the only
/// filter shape the physical dictionary rewrite accepts.
fn request_discarded_filter_columns(
    plan: LogicalPlan,
    projection_exprs: &[Expr],
) -> (LogicalPlan, bool) {
    let LogicalPlan::Filter(mut filter) = plan else {
        return (plan, false);
    };
    let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
        return (LogicalPlan::Filter(filter), false);
    };
    let input_schema = filter.input.schema();
    // Supported dictionary filters always target an Utf8View input column.
    // Reject numeric-only filters before walking and allocating their predicate
    // columns; TPC-DS Q28 has six large predicates of this shape.
    if !input_schema
        .fields()
        .iter()
        .any(|field| field.data_type() == &DataType::Utf8View)
    {
        return (LogicalPlan::Filter(filter), false);
    }
    let columns = supported_filter_columns(&filter.predicate)
        .into_iter()
        .filter(|column| {
            let Some(index) = unique_column_index(input_schema, column) else {
                return false;
            };
            !projection_exprs
                .iter()
                .any(|expr| expression_references_column(expr, input_schema, index))
        })
        .collect::<Vec<_>>();
    if columns.is_empty() {
        return (LogicalPlan::Filter(filter), false);
    }
    if matches!(
        scan.source.unfiltered_num_rows(),
        Precision::Exact(rows) if rows < MIN_DICTIONARY_FILTER_ROWS
    ) {
        return (LogicalPlan::Filter(filter), false);
    }
    let mut scan = scan.clone();
    let source_indices = columns
        .iter()
        .filter_map(|column| {
            let projected_index = unique_column_index(&scan.projected_schema, column)?;
            Some(
                scan.projection
                    .as_ref()
                    .and_then(|projection| projection.get(projected_index).copied())
                    .unwrap_or(projected_index),
            )
        })
        .collect::<Vec<_>>();
    let changed = insert_source_requests(
        &mut scan,
        source_indices.into_iter(),
        StatisticsRequest::ByteSize,
    );
    filter.input = Arc::new(LogicalPlan::TableScan(scan));
    (LogicalPlan::Filter(filter), changed)
}

fn expression_references_column(expr: &Expr, schema: &DFSchema, index: usize) -> bool {
    expr.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::Column(column) if unique_column_index(schema, column) == Some(index)
        ))
    })
    .expect("logical expression column search is infallible")
}

fn direct_column(expr: &Expr) -> Option<Column> {
    match expr {
        Expr::Column(column) => Some(column.clone()),
        Expr::Alias(alias) => match alias.expr.as_ref() {
            Expr::Column(column) => Some(column.clone()),
            _ => None,
        },
        _ => None,
    }
}

fn canonical_columns(schema: &DFSchema, columns: &[Column]) -> Vec<Column> {
    columns
        .iter()
        .filter_map(|column| {
            let index = unique_column_index(schema, column)?;
            Some(Column::from(schema.qualified_field(index)))
        })
        .collect()
}

/// Resolve a column only when its name and optional qualifier identify exactly
/// one field. Unlike `DFSchema::index_of_column`, this deliberately rejects an
/// unqualified name that appears more than once.
fn unique_column_index(schema: &DFSchema, column: &Column) -> Option<usize> {
    let mut matches = schema
        .iter()
        .enumerate()
        .filter(|(_, (qualifier, field))| {
            field.name() == &column.name
                && match (&column.relation, qualifier) {
                    (Some(expected), Some(actual)) => expected.resolved_eq(actual),
                    (Some(_), None) => false,
                    (None, _) => true,
                }
        })
        .map(|(index, _)| index);
    let index = matches.next()?;
    matches.next().is_none().then_some(index)
}

fn insert_projected_scan_requests(
    scan: &mut datafusion_expr::TableScan,
    columns: &[Column],
    allow_partial: bool,
) -> bool {
    // Partition-only filters preserve exact scan cardinality. A remaining data
    // filter is also safe when it does not reference the requested column; the
    // data source repeats this check before optional dictionary-header I/O.
    let source_schema = scan.source.schema();
    let source_columns = columns
        .iter()
        .filter_map(|column| {
            let projected_index = unique_column_index(&scan.projected_schema, column)?;
            let source_index = scan
                .projection
                .as_ref()
                .and_then(|projection| projection.get(projected_index).copied())
                .unwrap_or(projected_index);
            if scan_filters_reference_source_index(scan, source_index) {
                return None;
            }
            let field = source_schema.fields().get(source_index)?;
            let unique_name = source_schema
                .fields()
                .iter()
                .filter(|candidate| candidate.name() == field.name())
                .count()
                == 1;
            (unique_name && field.data_type() == &DataType::Utf8View)
                .then(|| field.name().clone())
        })
        .collect::<Vec<_>>();
    if !allow_partial && source_columns.len() != columns.len() {
        return false;
    }
    source_columns.into_iter().fold(false, |changed, column| {
        let request =
            StatisticsRequest::DistinctCount(Arc::new(Column::new_unqualified(column)));
        scan.statistics_requests.insert(request) || changed
    })
}

fn scan_filters_reference_source_index(
    scan: &datafusion_expr::TableScan,
    source_index: usize,
) -> bool {
    let source_schema = scan.source.schema();
    let Some(field) = source_schema.fields().get(source_index) else {
        return true;
    };
    scan.filters.iter().any(|filter| {
        filter.column_refs().iter().any(|column| {
            column.name == field.name().as_str()
                && column
                    .relation
                    .as_ref()
                    .is_none_or(|relation| relation.resolved_eq(&scan.table_name))
        })
    })
}

fn insert_source_requests(
    scan: &mut datafusion_expr::TableScan,
    source_indices: impl Iterator<Item = usize>,
    make_request: impl Fn(Arc<Column>) -> StatisticsRequest,
) -> bool {
    let source_schema = scan.source.schema();
    let columns: Vec<_> = source_indices
        .filter_map(|source_index| {
            let field = source_schema.fields().get(source_index)?;
            let unique_name = source_schema
                .fields()
                .iter()
                .filter(|candidate| candidate.name() == field.name())
                .count()
                == 1;
            (unique_name && field.data_type() == &DataType::Utf8View)
                .then(|| field.name().clone())
        })
        .collect();
    columns.into_iter().fold(false, |changed, column| {
        let request = make_request(Arc::new(Column::new_unqualified(column)));
        scan.statistics_requests.insert(request) || changed
    })
}

fn supported_filter_columns(expr: &Expr) -> HashSet<Column> {
    let mut columns = HashSet::new();
    collect_supported_filter_columns(expr, &mut columns);
    columns
}

fn collect_supported_filter_columns(expr: &Expr, columns: &mut HashSet<Column>) {
    match expr {
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
            collect_supported_filter_columns(binary.left.as_ref(), columns);
            collect_supported_filter_columns(binary.right.as_ref(), columns);
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            match (binary.left.as_ref(), binary.right.as_ref()) {
                (Expr::Column(column), Expr::Literal(_, _))
                | (Expr::Literal(_, _), Expr::Column(column)) => {
                    columns.insert(column.clone());
                }
                _ => {}
            }
        }
        Expr::InList(in_list)
            if !in_list.negated
                && !in_list.list.is_empty()
                && in_list
                    .list
                    .iter()
                    .all(|expr| matches!(expr, Expr::Literal(_, _))) =>
        {
            if let Expr::Column(column) = in_list.expr.as_ref() {
                columns.insert(column.clone());
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_expr::expr_fn::{case, cast, rollup, when};
    use datafusion_expr::logical_plan::table_scan;
    use datafusion_expr::{JoinType, LogicalPlanBuilder, TableSource, col, lit};
    use datafusion_functions_aggregate::expr_fn::{min, sum};

    use crate::{Optimizer, OptimizerContext};

    use super::*;

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("key", DataType::Utf8View, false),
            Field::new("other", DataType::Utf8View, true),
            Field::new("value", DataType::Int64, false),
        ])
    }

    fn duplicate_name_schema() -> Schema {
        Schema::new(vec![
            Field::new("key", DataType::Utf8View, false),
            Field::new("key", DataType::Utf8View, false),
            Field::new("value", DataType::Int64, false),
        ])
    }

    #[derive(Debug)]
    struct StatisticsTableSource {
        schema: SchemaRef,
        rows: Precision<usize>,
    }

    impl TableSource for StatisticsTableSource {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }

        fn unfiltered_num_rows(&self) -> Precision<usize> {
            self.rows
        }
    }

    fn scan_with_filters(filters: Vec<Expr>) -> Result<LogicalPlan> {
        scan_with_projection_and_filters(None, filters)
    }

    fn scan_with_projection_and_filters(
        projection: Option<Vec<usize>>,
        filters: Vec<Expr>,
    ) -> Result<LogicalPlan> {
        let plan = table_scan(Some("t"), &schema(), projection)?.build()?;
        let LogicalPlan::TableScan(mut scan) = plan else {
            unreachable!()
        };
        scan.filters = filters;
        Ok(LogicalPlan::TableScan(scan))
    }

    fn optimize(plan: LogicalPlan, enabled: bool) -> Result<LogicalPlan> {
        let mut options = ConfigOptions::default();
        options.optimizer.enable_dictionary_preservation = enabled;
        Optimizer::with_rules(vec![Arc::new(RequestDictionaryStatistics::new())])
            .optimize(
                plan,
                &OptimizerContext::new_with_config_options(Arc::new(options)),
                |_, _| {},
            )
    }

    fn optimize_with_built_in_rules(plan: LogicalPlan) -> Result<LogicalPlan> {
        Optimizer::new().optimize(plan, &OptimizerContext::new(), |_, _| {})
    }

    fn optimize_with_built_in_final_pass(plan: LogicalPlan) -> Result<LogicalPlan> {
        Optimizer::with_rules(vec![Arc::new(
            RequestDictionaryStatistics::new_with_replace_filter_top1(),
        )])
        .optimize(plan, &OptimizerContext::new(), |_, _| {})
    }

    fn requests(plan: &LogicalPlan) -> BTreeSet<StatisticsRequest> {
        let mut requests = None;
        plan.apply(|plan| {
            if let LogicalPlan::TableScan(scan) = plan {
                requests = Some((*scan.statistics_requests).clone());
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })
        .unwrap();
        requests.expect("plan contains a table scan")
    }

    fn requests_by_table(
        plan: &LogicalPlan,
    ) -> BTreeMap<String, BTreeSet<StatisticsRequest>> {
        let mut requests = BTreeMap::new();
        plan.apply(|plan| {
            if let LogicalPlan::TableScan(scan) = plan {
                requests.insert(
                    scan.table_name.to_string(),
                    (*scan.statistics_requests).clone(),
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        requests
    }

    fn distinct_count(column: &str) -> StatisticsRequest {
        StatisticsRequest::DistinctCount(Arc::new(Column::new_unqualified(column)))
    }

    fn byte_size(column: &str) -> StatisticsRequest {
        StatisticsRequest::ByteSize(Arc::new(Column::new_unqualified(column)))
    }

    fn q21_group_request_plan(
        candidate_in_join_key: bool,
        candidate_in_join_filter: bool,
    ) -> Result<LogicalPlan> {
        let supplier = table_scan(Some("supplier"), &schema(), None)?.build()?;
        let l1 = table_scan(Some("l1"), &schema(), None)?.build()?;
        let anchor = LogicalPlanBuilder::from(supplier)
            .join(
                l1,
                JoinType::Inner,
                (
                    vec![Column::from_qualified_name("supplier.value")],
                    vec![Column::from_qualified_name("l1.value")],
                ),
                None,
            )?
            .build()?;

        let orders = table_scan(Some("orders"), &schema(), None)?.build()?;
        let after_orders = LogicalPlanBuilder::from(orders)
            .join(
                anchor,
                JoinType::RightSemi,
                (
                    vec![Column::from_qualified_name("orders.value")],
                    vec![Column::from_qualified_name("l1.value")],
                ),
                None,
            )?
            .build()?;

        let nation = table_scan(Some("nation"), &schema(), None)?.build()?;
        let after_nation = LogicalPlanBuilder::from(nation)
            .join(
                after_orders,
                JoinType::RightSemi,
                (
                    vec![Column::from_qualified_name("nation.value")],
                    vec![Column::from_qualified_name("supplier.value")],
                ),
                None,
            )?
            .build()?;

        let l2 = table_scan(Some("l2"), &schema(), None)?.build()?;
        let after_semi = LogicalPlanBuilder::from(after_nation)
            .join(
                l2,
                JoinType::LeftSemi,
                (
                    vec![Column::from_qualified_name("l1.value")],
                    vec![Column::from_qualified_name("l2.value")],
                ),
                Some(col("l1.other").not_eq(col("l2.other"))),
            )?
            .build()?;

        let (left_key, right_key) = if candidate_in_join_key {
            ("supplier.key", "l3.key")
        } else {
            ("l1.value", "l3.value")
        };
        let filter = if candidate_in_join_filter {
            col("supplier.key").not_eq(col("l3.key"))
        } else {
            col("l1.other").not_eq(col("l3.other"))
        };
        let l3 = table_scan(Some("l3"), &schema(), None)?.build()?;
        LogicalPlanBuilder::from(after_semi)
            .join(
                l3,
                JoinType::LeftAnti,
                (
                    vec![Column::from_qualified_name(left_key)],
                    vec![Column::from_qualified_name(right_key)],
                ),
                Some(filter),
            )?
            .aggregate(vec![col("supplier.key")], Vec::<Expr>::new())?
            .build()
    }

    #[test]
    fn aggregate_group_key_requests_distinct_count() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .project(vec![col("key").alias("group_key"), col("value")])?
            .alias("q")?
            .aggregate(vec![col("q.group_key")], Vec::<Expr>::new())?
            .build()?;

        let optimized = optimize(plan, true)?;
        assert_eq!(
            requests(&optimized),
            BTreeSet::from([distinct_count("key")])
        );
        Ok(())
    }

    #[test]
    fn aggregate_above_unrelated_filter_requests_distinct_count() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .filter(col("value").gt(lit(0_i64)))?
            .aggregate(vec![col("key")], Vec::<Expr>::new())?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert_eq!(
            requests(&optimized),
            BTreeSet::from([distinct_count("key")])
        );
        Ok(())
    }

    #[test]
    fn multi_key_aggregate_requests_all_distinct_counts() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .project(vec![
                col("key").alias("group_key"),
                col("other").alias("other_key"),
                col("value"),
            ])?
            .filter(col("value").gt(lit(0_i64)))?
            .alias("q")?
            .aggregate(
                vec![col("q.group_key"), col("q.other_key")],
                Vec::<Expr>::new(),
            )?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert_eq!(
            requests(&optimized),
            BTreeSet::from([distinct_count("key"), distinct_count("other")])
        );
        Ok(())
    }

    #[test]
    fn rollup_group_keys_request_distinct_counts() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(
                vec![rollup(vec![col("key"), col("other")])],
                Vec::<Expr>::new(),
            )?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert_eq!(
            requests(&optimized),
            BTreeSet::from([distinct_count("key"), distinct_count("other")])
        );
        Ok(())
    }

    #[test]
    fn filter_on_one_direct_group_key_suppresses_all_requests() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .filter(col("key").eq(lit("x")))?
            .aggregate(vec![col("key")], Vec::<Expr>::new())?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());

        let plan = LogicalPlanBuilder::from(scan_with_projection_and_filters(
            Some(vec![0, 2]),
            vec![col("key").eq(lit("x"))],
        )?)
        .aggregate(vec![col("key")], Vec::<Expr>::new())?
        .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());

        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .filter(col("other").eq(lit("x")))?
            .aggregate(vec![col("key"), col("other")], Vec::<Expr>::new())?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());

        let plan = LogicalPlanBuilder::from(scan_with_projection_and_filters(
            None,
            vec![col("other").eq(lit("x"))],
        )?)
        .aggregate(vec![col("key"), col("other")], Vec::<Expr>::new())?
        .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());
        Ok(())
    }

    #[test]
    fn scan_filter_without_discarding_projection_does_not_request() -> Result<()> {
        let filter = col("key")
            .eq(lit("x"))
            .or(col("other").in_list(vec![lit("a"), lit("b")], false))
            .and(col("value").eq(lit(1_i64)));
        let optimized = optimize(
            scan_with_projection_and_filters(Some(vec![2]), vec![filter])?,
            true,
        )?;

        assert!(requests(&optimized).is_empty());
        Ok(())
    }

    #[test]
    fn discarded_filter_column_requests_byte_size() -> Result<()> {
        let filter = col("key").eq(lit("x"));
        let scan =
            scan_with_projection_and_filters(Some(vec![0, 2]), vec![filter.clone()])?;
        let plan = LogicalPlanBuilder::from(scan)
            .filter(filter.clone())?
            .project(vec![col("value")])?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert_eq!(requests(&optimized), BTreeSet::from([byte_size("key")]));

        let scan =
            scan_with_projection_and_filters(Some(vec![0, 2]), vec![filter.clone()])?;
        let plan = LogicalPlanBuilder::from(scan)
            .filter(filter)?
            .project(vec![col("key"), col("value")])?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());
        Ok(())
    }

    #[test]
    fn small_table_does_not_request_filter_statistics() -> Result<()> {
        let plan = |rows| {
            let source = Arc::new(StatisticsTableSource {
                schema: Arc::new(schema()),
                rows,
            });
            LogicalPlanBuilder::scan("t", source, None)?
                .filter(col("key").eq(lit("x")))?
                .project(vec![col("value")])?
                .build()
        };

        let small_plan = plan(Precision::Exact(MIN_DICTIONARY_FILTER_ROWS - 1))?;
        assert!(!RequestDictionaryStatistics::has_untransformed_candidate(
            &small_plan
        ));
        let optimized = optimize(small_plan, true)?;
        assert!(requests(&optimized).is_empty());
        let optimized = optimize_with_built_in_final_pass(plan(Precision::Exact(
            MIN_DICTIONARY_FILTER_ROWS - 1,
        ))?)?;
        assert!(requests(&optimized).is_empty());

        for rows in [
            Precision::Exact(MIN_DICTIONARY_FILTER_ROWS),
            Precision::Inexact(MIN_DICTIONARY_FILTER_ROWS - 1),
        ] {
            let optimized = optimize(plan(rows)?, true)?;
            assert_eq!(requests(&optimized), BTreeSet::from([byte_size("key")]));
        }
        Ok(())
    }

    #[test]
    fn projected_filter_columns_do_not_request_byte_size() -> Result<()> {
        let filter = col("key").eq(lit("x")).and(col("other").eq(lit("y")));
        let optimized = optimize(
            scan_with_projection_and_filters(Some(vec![0, 2]), vec![filter])?,
            true,
        )?;

        assert!(requests(&optimized).is_empty());

        let optimized = optimize(
            scan_with_projection_and_filters(None, vec![col("key").eq(lit("x"))])?,
            true,
        )?;
        assert!(requests(&optimized).is_empty());
        Ok(())
    }

    #[test]
    fn pushed_down_filter_only_requests_byte_size() -> Result<()> {
        let filter = col("other").eq(lit("x"));
        let scan =
            scan_with_projection_and_filters(Some(vec![0, 1, 2]), vec![filter.clone()])?;
        let plan = LogicalPlanBuilder::from(scan)
            .filter(filter)?
            .project(vec![col("key"), col("value")])?
            .aggregate(vec![col("key")], Vec::<Expr>::new())?
            .build()?;
        let optimized = optimize(plan, true)?;

        assert_eq!(
            requests(&optimized),
            BTreeSet::from([distinct_count("key"), byte_size("other")])
        );
        Ok(())
    }

    #[test]
    fn join_payload_group_keys_request_distinct_counts() -> Result<()> {
        let left = table_scan(Some("l"), &schema(), None)?.build()?;
        let right = table_scan(Some("r"), &schema(), None)?.build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (
                    vec![Column::from_qualified_name("l.other")],
                    vec![Column::from_qualified_name("r.other")],
                ),
                None,
            )?
            .aggregate(
                vec![
                    Expr::Column(Column::from_qualified_name("l.key")),
                    Expr::Column(Column::from_qualified_name("r.key")),
                    Expr::Column(Column::from_qualified_name("l.value")),
                ],
                Vec::<Expr>::new(),
            )?
            .build()?;
        assert!(RequestDictionaryStatistics::has_untransformed_candidate(
            &plan
        ));

        for optimized in [
            optimize(plan.clone(), true)?,
            optimize_with_built_in_final_pass(plan)?,
        ] {
            assert_eq!(
                requests_by_table(&optimized),
                BTreeMap::from([
                    ("l".to_string(), BTreeSet::from([distinct_count("key")]),),
                    ("r".to_string(), BTreeSet::from([distinct_count("key")]),),
                ])
            );
        }
        Ok(())
    }

    #[test]
    fn filtered_inner_join_does_not_request_distinct_count() -> Result<()> {
        let left = table_scan(Some("l"), &schema(), None)?.build()?;
        let right = table_scan(Some("r"), &schema(), None)?.build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (
                    vec![Column::from_qualified_name("l.other")],
                    vec![Column::from_qualified_name("r.other")],
                ),
                Some(col("l.value").not_eq(col("r.value"))),
            )?
            .aggregate(vec![col("l.key")], Vec::<Expr>::new())?
            .build()?;
        let optimized = optimize(plan, true)?;

        assert!(
            requests_by_table(&optimized)
                .values()
                .all(BTreeSet::is_empty)
        );
        Ok(())
    }

    #[test]
    fn semi_join_without_inner_anchor_does_not_request_distinct_count() -> Result<()> {
        let left = table_scan(Some("l"), &schema(), None)?.build()?;
        let right = table_scan(Some("r"), &schema(), None)?.build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::LeftSemi,
                (
                    vec![Column::from_qualified_name("l.value")],
                    vec![Column::from_qualified_name("r.value")],
                ),
                None,
            )?
            .aggregate(vec![col("l.key")], Vec::<Expr>::new())?
            .build()?;
        assert!(!RequestDictionaryStatistics::has_untransformed_candidate(
            &plan
        ));
        let optimized = optimize(plan, true)?;

        assert!(
            requests_by_table(&optimized)
                .values()
                .all(BTreeSet::is_empty)
        );
        Ok(())
    }

    #[test]
    fn q21_join_payload_requests_distinct_count() -> Result<()> {
        let plan = q21_group_request_plan(false, false)?;
        assert!(RequestDictionaryStatistics::has_untransformed_candidate(
            &plan
        ));

        for optimized in [
            optimize(plan.clone(), true)?,
            optimize_with_built_in_final_pass(plan)?,
        ] {
            let requests = requests_by_table(&optimized);
            assert_eq!(
                requests.get("supplier"),
                Some(&BTreeSet::from([distinct_count("key")]))
            );
            assert!(
                requests
                    .iter()
                    .filter(|(table, _)| table.as_str() != "supplier")
                    .all(|(_, requests)| requests.is_empty())
            );
        }
        Ok(())
    }

    #[test]
    fn q21_join_payload_rejects_candidate_join_key() -> Result<()> {
        let optimized = optimize(q21_group_request_plan(true, false)?, true)?;
        assert!(
            requests_by_table(&optimized)
                .values()
                .all(BTreeSet::is_empty)
        );
        Ok(())
    }

    #[test]
    fn q21_join_payload_rejects_candidate_join_filter() -> Result<()> {
        let optimized = optimize(q21_group_request_plan(false, true)?, true)?;
        assert!(
            requests_by_table(&optimized)
                .values()
                .all(BTreeSet::is_empty)
        );
        Ok(())
    }

    #[test]
    fn joined_rollup_requests_only_payload_group_keys() -> Result<()> {
        let left = table_scan(Some("l"), &schema(), None)?.build()?;
        let right = table_scan(Some("r"), &schema(), None)?.build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (
                    vec![Column::from_qualified_name("l.other")],
                    vec![Column::from_qualified_name("r.other")],
                ),
                None,
            )?
            .aggregate(
                vec![rollup(vec![col("l.key"), col("r.key"), col("l.value")])],
                Vec::<Expr>::new(),
            )?
            .build()?;
        assert!(RequestDictionaryStatistics::has_untransformed_candidate(
            &plan
        ));

        for optimized in [
            optimize(plan.clone(), true)?,
            optimize_with_built_in_final_pass(plan)?,
        ] {
            assert_eq!(
                requests_by_table(&optimized),
                BTreeMap::from([
                    ("l".to_string(), BTreeSet::from([distinct_count("key")]),),
                    ("r".to_string(), BTreeSet::from([distinct_count("key")]),),
                ])
            );
        }
        Ok(())
    }

    #[test]
    fn joined_transformed_group_keeps_independent_payload_requests() -> Result<()> {
        let left = table_scan(Some("l"), &schema(), None)?.build()?;
        let right = table_scan(Some("r"), &schema(), None)?.build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (
                    vec![Column::from_qualified_name("l.other")],
                    vec![Column::from_qualified_name("r.other")],
                ),
                None,
            )?
            .aggregate(
                vec![
                    col("l.key"),
                    col("r.key"),
                    cast(col("l.value"), DataType::Utf8View),
                ],
                Vec::<Expr>::new(),
            )?
            .build()?;

        let optimized = optimize(plan, true)?;
        assert_eq!(
            requests_by_table(&optimized),
            BTreeMap::from([
                ("l".to_string(), BTreeSet::from([distinct_count("key")]),),
                ("r".to_string(), BTreeSet::from([distinct_count("key")]),),
            ])
        );
        Ok(())
    }

    #[test]
    fn join_key_does_not_request_distinct_count() -> Result<()> {
        let left = table_scan(Some("l"), &schema(), None)?.build()?;
        let right = table_scan(Some("r"), &schema(), None)?.build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (
                    vec![Column::from_qualified_name("l.other")],
                    vec![Column::from_qualified_name("r.other")],
                ),
                None,
            )?
            .aggregate(
                vec![Expr::Column(Column::from_qualified_name("l.other"))],
                Vec::<Expr>::new(),
            )?
            .build()?;
        let optimized = optimize(plan, true)?;

        assert!(
            requests_by_table(&optimized)
                .values()
                .all(BTreeSet::is_empty)
        );
        Ok(())
    }

    #[test]
    fn joined_searched_case_requests_distinct_count_once() -> Result<()> {
        let left = table_scan(Some("l"), &schema(), None)?.build()?;
        let right = table_scan(Some("r"), &schema(), None)?.build()?;
        let sunday =
            when(col("r.key").eq(lit("Sunday")), col("l.value")).otherwise(lit(0_i64))?;
        let weekdays = when(
            col("r.key").in_list(vec![lit("Monday"), lit("Tuesday")], false),
            col("l.value"),
        )
        .otherwise(lit(0_i64))?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (
                    vec![Column::from_qualified_name("l.other")],
                    vec![Column::from_qualified_name("r.other")],
                ),
                None,
            )?
            .aggregate(
                vec![col("l.value")],
                vec![sum(sunday).alias("sun"), sum(weekdays).alias("weekdays")],
            )?
            .build()?;
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            unreachable!()
        };
        assert_eq!(
            aggregate_case_candidate_columns(
                &aggregate.aggr_expr,
                aggregate.input.schema(),
            ),
            vec![Column::from_qualified_name("r.key")]
        );
        assert!(RequestDictionaryStatistics::has_untransformed_candidate(
            &plan
        ));

        for optimized in [
            optimize(plan.clone(), true)?,
            optimize_with_built_in_final_pass(plan)?,
        ] {
            assert_eq!(
                requests_by_table(&optimized),
                BTreeMap::from([
                    ("l".to_string(), BTreeSet::new()),
                    ("r".to_string(), BTreeSet::from([distinct_count("key")])),
                ])
            );
        }
        Ok(())
    }

    #[test]
    fn direct_searched_case_does_not_request_distinct_count() -> Result<()> {
        let aggregate =
            sum(when(col("key").eq(lit("Sunday")), col("value")).otherwise(lit(0_i64))?);
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(vec![col("value")], vec![aggregate])?
            .build()?;
        assert!(!RequestDictionaryStatistics::has_untransformed_candidate(
            &plan
        ));

        for optimized in [
            optimize(plan.clone(), true)?,
            optimize_with_built_in_final_pass(plan)?,
        ] {
            assert!(requests(&optimized).is_empty());
        }
        Ok(())
    }

    #[test]
    fn unsupported_case_candidate_uses_do_not_request_distinct_count() -> Result<()> {
        let simple = sum(case(col("r.key"))
            .when(lit("Sunday"), col("l.value"))
            .otherwise(lit(0_i64))?);
        let then_use =
            min(when(col("r.key").eq(lit("Sunday")), col("r.key"))
                .otherwise(lit("other"))?);
        let else_use =
            min(when(col("r.key").eq(lit("Sunday")), lit("other"))
                .otherwise(col("r.key"))?);

        for aggregate in [simple, then_use, else_use] {
            let left = table_scan(Some("l"), &schema(), None)?.build()?;
            let right = table_scan(Some("r"), &schema(), None)?.build()?;
            let plan = LogicalPlanBuilder::from(left)
                .join(
                    right,
                    JoinType::Inner,
                    (
                        vec![Column::from_qualified_name("l.other")],
                        vec![Column::from_qualified_name("r.other")],
                    ),
                    None,
                )?
                .aggregate(vec![col("l.value")], vec![aggregate])?
                .build()?;
            let optimized = optimize(plan, true)?;
            assert!(
                requests_by_table(&optimized)
                    .values()
                    .all(BTreeSet::is_empty)
            );
        }
        Ok(())
    }

    #[test]
    fn built_in_final_pass_skips_scalar_aggregate_candidate() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(Vec::<Expr>::new(), vec![min(col("value"))])?
            .build()?;
        assert!(!RequestDictionaryStatistics::has_untransformed_candidate(
            &plan
        ));

        let mut options = ConfigOptions::default();
        options.optimizer.enable_dictionary_preservation = true;
        let context = OptimizerContext::new_with_config_options(Arc::new(options));
        let rewritten = RequestDictionaryStatistics::new_with_replace_filter_top1()
            .rewrite(plan, &context)?;
        assert!(!rewritten.transformed);
        assert!(requests(&rewritten.data).is_empty());
        Ok(())
    }

    #[test]
    fn built_in_final_pass_skips_non_string_aggregate_candidate() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(vec![col("value")], Vec::<Expr>::new())?
            .build()?;
        assert!(!RequestDictionaryStatistics::has_untransformed_candidate(
            &plan
        ));

        let mut options = ConfigOptions::default();
        options.optimizer.enable_dictionary_preservation = true;
        let context = OptimizerContext::new_with_config_options(Arc::new(options));
        let rewritten = RequestDictionaryStatistics::new_with_replace_filter_top1()
            .rewrite(plan, &context)?;
        assert!(!rewritten.transformed);
        assert!(requests(&rewritten.data).is_empty());
        Ok(())
    }

    #[test]
    fn built_in_final_pass_skips_direct_mixed_group() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(vec![col("key"), col("value")], Vec::<Expr>::new())?
            .build()?;
        assert!(!RequestDictionaryStatistics::has_untransformed_candidate(
            &plan
        ));

        let optimized = optimize_with_built_in_final_pass(plan)?;
        assert!(requests(&optimized).is_empty());
        Ok(())
    }

    #[test]
    fn plain_scan_does_not_request_statistics() -> Result<()> {
        let optimized = optimize(scan_with_filters(vec![])?, true)?;
        assert!(requests(&optimized).is_empty());
        Ok(())
    }

    #[test]
    fn disabled_rule_does_not_request_statistics() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(vec![col("key")], Vec::<Expr>::new())?
            .build()?;
        for (enable_dictionary_preservation, collect_statistics) in
            [(false, true), (true, false)]
        {
            let mut options = ConfigOptions::default();
            options.optimizer.enable_dictionary_preservation =
                enable_dictionary_preservation;
            options.execution.collect_statistics = collect_statistics;
            let context = OptimizerContext::new_with_config_options(Arc::new(options));
            let rewritten =
                RequestDictionaryStatistics::new().rewrite(plan.clone(), &context)?;

            assert!(!rewritten.transformed);
            assert_eq!(rewritten.tnr, TreeNodeRecursion::Stop);
            assert!(requests(&rewritten.data).is_empty());
        }
        Ok(())
    }

    #[test]
    fn built_in_final_pass_requests_dictionary_statistics() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(vec![col("key")], Vec::<Expr>::new())?
            .build()?;

        let optimized = optimize_with_built_in_rules(plan)?;
        assert_eq!(
            requests(&optimized),
            BTreeSet::from([distinct_count("key")])
        );

        let filter = col("key").eq(lit("x"));
        let scan = scan_with_projection_and_filters(Some(vec![0, 2]), vec![])?;
        let plan = LogicalPlanBuilder::from(scan)
            .filter(filter)?
            .project(vec![col("value")])?
            .build()?;
        let optimized = optimize_with_built_in_final_pass(plan)?;
        assert_eq!(requests(&optimized), BTreeSet::from([byte_size("key")]));

        let numeric_schema = Schema::new(vec![
            Field::new("quantity", DataType::Int64, false),
            Field::new("price", DataType::Int64, false),
        ]);
        let numeric_scan = table_scan(Some("n"), &numeric_schema, None)?.build()?;
        let numeric_plan = LogicalPlanBuilder::from(numeric_scan)
            .filter(
                col("quantity")
                    .gt_eq(lit(0_i64))
                    .and(col("price").lt_eq(lit(10_i64))),
            )?
            .project(vec![col("price")])?
            .aggregate(Vec::<Expr>::new(), vec![min(col("price"))])?
            .build()?;
        let optimized = optimize_with_built_in_final_pass(numeric_plan)?;
        assert!(requests(&optimized).is_empty());

        let optimizer = Optimizer::new();
        assert!(
            optimizer
                .rules
                .iter()
                .all(|rule| rule.name() != "request_dictionary_statistics")
        );
        Ok(())
    }

    #[test]
    fn unsupported_direct_group_candidates_suppress_all_requests() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(vec![lit("constant")], Vec::<Expr>::new())?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());

        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(vec![col("key"), lit("constant")], Vec::<Expr>::new())?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());

        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(vec![col("key")], vec![min(col("key"))])?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());

        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(vec![col("key"), col("other")], vec![min(col("key"))])?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());

        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(vec![col("key"), col("value")], Vec::<Expr>::new())?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());

        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .project(vec![
                col("key"),
                cast(col("other"), DataType::Utf8View).alias("computed"),
            ])?
            .alias("q")?
            .aggregate(vec![col("q.key"), col("q.computed")], Vec::<Expr>::new())?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());

        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .project(vec![
                col("key").alias("group_key"),
                col("key").alias("key_copy"),
            ])?
            .aggregate(vec![col("group_key")], vec![min(col("key_copy"))])?
            .build()?;
        let optimized = optimize(plan, true)?;
        assert!(requests(&optimized).is_empty());

        let optimized = optimize(
            scan_with_filters(vec![col("key").gt(lit("constant"))])?,
            true,
        )?;
        assert!(requests(&optimized).is_empty());
        Ok(())
    }

    #[test]
    fn duplicate_source_name_does_not_request_statistics() -> Result<()> {
        let scan =
            table_scan(Some("t"), &duplicate_name_schema(), Some(vec![1]))?.build()?;
        let plan = LogicalPlanBuilder::from(scan)
            .aggregate(vec![col("key")], Vec::<Expr>::new())?
            .build()?;
        let optimized = optimize(plan, true)?;

        assert!(requests(&optimized).is_empty());
        Ok(())
    }

    #[test]
    fn requests_are_idempotent() -> Result<()> {
        let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
            .aggregate(vec![col("key")], Vec::<Expr>::new())?
            .build()?;
        let mut options = ConfigOptions::default();
        options.optimizer.enable_dictionary_preservation = true;
        let context = OptimizerContext::new_with_config_options(Arc::new(options));
        let rule = RequestDictionaryStatistics::new();
        let first = rule.rewrite(plan, &context)?;
        assert!(first.transformed);
        let second = rule.rewrite(first.data, &context)?;
        assert!(!second.transformed);

        assert_eq!(
            requests(&second.data),
            BTreeSet::from([distinct_count("key")])
        );
        Ok(())
    }
}
