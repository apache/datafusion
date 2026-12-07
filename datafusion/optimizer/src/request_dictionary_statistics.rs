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
use datafusion_expr::statistics::StatisticsRequest;
use datafusion_expr::{Expr, LogicalPlan, Operator};

use crate::replace_filter_top1::ReplaceFilterTop1;
use crate::{ApplyOrder, OptimizerConfig, OptimizerRule};

/// Requests distinct-count statistics for `Utf8View` columns that can benefit
/// dictionary-preserving execution.
///
/// The rule requests `DistinctCount` for bare aggregate group keys that have
/// direct column lineage through projections, filters, and subquery aliases.
/// It requests `ByteSize` for supported equality and `IN` predicates when the
/// filtered string is discarded by the scan. It deliberately ignores ordinary
/// projected columns so plain scans do not pay the cost of collecting
/// dictionary metadata. The data source rejects aggregate requests that still
/// have non-partition filters before any optional header I/O.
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
                let input_schema = aggregate.input.schema();
                !aggregate.group_expr.is_empty()
                    && aggregate.group_expr.iter().all(|expr| {
                        let Expr::Column(column) = expr else {
                            return false;
                        };
                        unique_column_index(input_schema, column).is_some_and(|index| {
                            input_schema.field(index).data_type() == &DataType::Utf8View
                        })
                    })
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
                let Some(columns): Option<Vec<_>> = aggregate
                    .group_expr
                    .iter()
                    .map(|expr| match expr {
                        Expr::Column(column) => Some(column.clone()),
                        _ => None,
                    })
                    .collect()
                else {
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                };
                if columns.is_empty() {
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                }
                let input_schema = aggregate.input.schema();
                let all_columns_eligible = columns.iter().all(|column| {
                    let Some(index) = unique_column_index(input_schema, column) else {
                        return false;
                    };
                    input_schema.field(index).data_type() == &DataType::Utf8View
                        && !aggregate.aggr_expr.iter().any(|expr| {
                            expression_references_column(expr, input_schema, index)
                        })
                });
                if !all_columns_eligible {
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                }

                let (input, changed) = request_group_columns(
                    Arc::unwrap_or_clone(aggregate.input),
                    &columns,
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

/// Dictionary group statistics require direct lineage through this deliberately
/// small set of nodes. Borrow the plan first so failed lineage does not rebuild
/// every wrapper on the way to an unsupported node such as a join.
fn group_request_reaches_scan(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Projection(projection) => {
            group_request_reaches_scan(projection.input.as_ref())
        }
        LogicalPlan::Filter(filter) => group_request_reaches_scan(filter.input.as_ref()),
        LogicalPlan::SubqueryAlias(alias) => {
            group_request_reaches_scan(alias.input.as_ref())
        }
        LogicalPlan::TableScan(_) => true,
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
/// preserve both direct column lineage and exact row counts, and attach
/// requests at the leaf scan.
fn request_group_columns(plan: LogicalPlan, columns: &[Column]) -> (LogicalPlan, bool) {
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
            if columns.len() != expected_columns {
                return (LogicalPlan::Projection(projection), false);
            }
            let (input, changed) =
                request_group_columns(Arc::unwrap_or_clone(projection.input), &columns);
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
            if columns.len() != expected_columns {
                return (LogicalPlan::Filter(filter), false);
            }
            let (input, changed) =
                request_group_columns(Arc::unwrap_or_clone(filter.input), &columns);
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
            if columns.len() != expected_columns {
                return (LogicalPlan::SubqueryAlias(alias), false);
            }
            let (input, changed) =
                request_group_columns(Arc::unwrap_or_clone(alias.input), &columns);
            alias.input = Arc::new(input);
            (LogicalPlan::SubqueryAlias(alias), changed)
        }
        LogicalPlan::TableScan(mut scan) => {
            let changed = insert_projected_scan_requests(&mut scan, columns);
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
) -> bool {
    // The data source distinguishes partition-only filters, which preserve
    // exact scan cardinality, from remaining data filters and rejects the
    // latter before optional dictionary-header I/O.
    let Some(source_indices): Option<Vec<_>> = columns
        .iter()
        .map(|column| {
            let projected_index = unique_column_index(&scan.projected_schema, column)?;
            let source_index = scan
                .projection
                .as_ref()
                .and_then(|projection| projection.get(projected_index).copied())
                .unwrap_or(projected_index);
            (!scan_filters_reference_source_index(scan, source_index))
                .then_some(source_index)
        })
        .collect()
    else {
        return false;
    };
    let source_schema = scan.source.schema();
    let Some(source_columns): Option<Vec<_>> = source_indices
        .into_iter()
        .map(|source_index| {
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
        .collect()
    else {
        return false;
    };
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
    use datafusion_expr::expr_fn::cast;
    use datafusion_expr::logical_plan::table_scan;
    use datafusion_expr::{JoinType, LogicalPlanBuilder, TableSource, col, lit};
    use datafusion_functions_aggregate::expr_fn::min;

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
    fn group_key_used_by_filter_does_not_request_distinct_count() -> Result<()> {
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
    fn join_group_key_does_not_request_unusable_statistics() -> Result<()> {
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
                vec![Expr::Column(Column::from_qualified_name("l.key"))],
                Vec::<Expr>::new(),
            )?
            .build()?;
        let optimized = optimize(plan.clone(), true)?;

        assert!(
            requests_by_table(&optimized)
                .values()
                .all(BTreeSet::is_empty)
        );

        let LogicalPlan::Aggregate(aggregate) = &plan else {
            unreachable!()
        };
        let original_input = Arc::clone(&aggregate.input);
        let mut options = ConfigOptions::default();
        options.optimizer.enable_dictionary_preservation = true;
        let context = OptimizerContext::new_with_config_options(Arc::new(options));
        let rewritten = RequestDictionaryStatistics::new_with_replace_filter_top1()
            .rewrite(plan, &context)?;
        assert!(!rewritten.transformed);
        let LogicalPlan::Aggregate(aggregate) = &rewritten.data else {
            unreachable!()
        };
        assert!(Arc::ptr_eq(&original_input, &aggregate.input));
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
        for group_expr in [vec![col("value")], vec![col("key"), col("value")]] {
            let plan = LogicalPlanBuilder::from(scan_with_filters(vec![])?)
                .aggregate(group_expr, Vec::<Expr>::new())?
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
        }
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
    fn unsupported_expression_does_not_request_statistics() -> Result<()> {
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
