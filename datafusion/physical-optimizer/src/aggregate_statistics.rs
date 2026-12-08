// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Utilizing exact statistics from sources to avoid scanning data
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::aggregates::{
    AggregateExec, AggregateMode, aggregate_expressions,
};
use datafusion_physical_plan::expressions::{Column, Literal};
use datafusion_physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion_physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_physical_plan::statistics::StatisticsArgs;
use datafusion_physical_plan::udaf::{
    AggregateFunctionExpr, StatisticsArgs as PlanStatisticsArgs,
};
use itertools::Itertools;
use std::sync::Arc;

use crate::PhysicalOptimizerRule;
use crate::optimizer::{ConfigOnlyContext, PhysicalOptimizerContext};

/// Optimizer that uses available statistics for aggregate functions
#[derive(Default, Debug)]
pub struct AggregateStatistics {}

impl AggregateStatistics {
    #[expect(missing_docs)]
    pub fn new() -> Self {
        Self {}
    }
}

impl PhysicalOptimizerRule for AggregateStatistics {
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
        plan.transform_down(|plan| optimize_aggregate(plan, context))
            .data()
    }

    fn name(&self) -> &str {
        "aggregate_statistics"
    }

    /// This rule will change the nullable properties of the schema, disable the schema check.
    fn schema_check(&self) -> bool {
        false
    }
}

fn optimize_aggregate(
    plan: Arc<dyn ExecutionPlan>,
    context: &dyn PhysicalOptimizerContext,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(agg) = plan.downcast_ref::<AggregateExec>() else {
        return Ok(Transformed::no(plan));
    };
    let Some(raw) = take_optimizable(agg) else {
        return Ok(Transformed::no(plan));
    };
    let schema = plan.schema();
    if raw.aggr_expr().len() != schema.fields().len() {
        return Ok(Transformed::no(plan));
    }
    let stats = context.compute_statistics(raw.input(), &StatisticsArgs::new())?;
    let mut remaining = Vec::new();
    let mut values = Vec::with_capacity(raw.aggr_expr().len());
    for expr in raw.aggr_expr() {
        let value = expr.fun().value_from_stats(&PlanStatisticsArgs {
            statistics: &stats,
            return_type: expr.field().data_type(),
            is_distinct: expr.is_distinct(),
            exprs: &expr.expressions(),
        });
        if value.is_none() {
            remaining.push(Arc::clone(expr));
        }
        values.push(value);
    }
    if remaining.len() == values.len() {
        return Ok(Transformed::no(plan));
    }
    if remaining.is_empty() {
        let input = Arc::new(PlaceholderRowExec::new(Arc::clone(&schema)));
        let projections =
            values
                .into_iter()
                .flatten()
                .zip(schema.fields())
                .map(|(value, field)| {
                    let metadata = FieldMetadata::from(field.as_ref());
                    let literal = Literal::new_with_metadata(value, Some(metadata));
                    ProjectionExpr::new(Arc::new(literal), field.name())
                });
        let projection = ProjectionExec::try_new(projections, input)?;
        return Ok(Transformed::yes(Arc::new(projection)));
    }

    // Intervening operators may reference partial state fields by index.
    if *raw.mode() == AggregateMode::Partial
        && (!agg.input().is::<AggregateExec>()
            || !agg
                .aggr_expr()
                .iter()
                .map(Arc::as_ptr)
                .eq(raw.aggr_expr().iter().map(Arc::as_ptr)))
    {
        return Ok(Transformed::no(plan));
    }
    let input = Arc::clone(raw.input())
        .transform_down(|plan| optimize_aggregate(plan, context))
        .data()?;
    let num_remaining = remaining.len();
    let Ok(input) = build_remaining_aggregate(agg, raw, input, remaining) else {
        return Ok(Transformed::no(plan));
    };
    let input_schema = input.schema();
    if input_schema.fields().len() != num_remaining {
        return Ok(Transformed::no(plan));
    }

    let mut next_column = 0;
    let projections = values
        .into_iter()
        .zip(schema.fields())
        .map(|(value, field)| {
            let expr: Arc<dyn PhysicalExpr> = match value {
                Some(value) => Arc::new(Literal::new(value)),
                None => {
                    let col =
                        Column::new(input_schema.field(next_column).name(), next_column);
                    next_column += 1;
                    Arc::new(col)
                }
            };
            ProjectionExpr::new(expr, field.name())
        });

    let Ok(projection) =
        ProjectionExec::try_new_with_schema_metadata(projections, input, &schema)
    else {
        return Ok(Transformed::no(plan));
    };
    if projection
        .schema()
        .fields()
        .iter()
        .zip(schema.fields())
        .any(|(new, original)| {
            new.data_type() != original.data_type()
                || (new.is_nullable() && !original.is_nullable())
        })
    {
        return Ok(Transformed::no(plan));
    }

    Ok(Transformed::new(
        Arc::new(projection),
        true,
        TreeNodeRecursion::Jump,
    ))
}

fn build_remaining_aggregate(
    agg: &AggregateExec,
    raw: &AggregateExec,
    mut input: Arc<dyn ExecutionPlan>,
    mut remaining: Vec<Arc<AggregateFunctionExpr>>,
) -> Result<Arc<AggregateExec>> {
    let columns = aggregate_expressions(&remaining, raw.mode(), 0)?
        .iter()
        .flatten()
        .flat_map(collect_columns)
        .map(|col| col.index())
        .sorted_unstable()
        .dedup()
        .collect_vec();
    if columns.len() < input.schema().fields().len() {
        let projection = ProjectionExprs::from_indices(&columns, &input.schema());
        input = Arc::new(ProjectionExec::try_new(projection.iter().cloned(), input)?);
        let schema = input.schema();
        for expr in &mut remaining {
            *expr = Arc::new(expr.with_input_projection(&projection, &schema)?);
        }
    }

    let schema = input.schema();
    let build = |stage: &AggregateExec, exprs: Vec<_>, input| {
        let filters = vec![None; exprs.len()];
        AggregateExec::try_new(
            *stage.mode(),
            stage.group_expr().clone(),
            exprs,
            filters,
            input,
            Arc::clone(&schema),
        )
        .map(Arc::new)
    };
    let residual = build(raw, remaining, input)?;
    if *raw.mode() == AggregateMode::Partial {
        build(agg, residual.aggr_expr().to_vec(), residual)
    } else {
        Ok(residual)
    }
}

/// Returns an `AggregateExec` whose statistics can replace the aggregate with
/// literal values: either a `Single`/`SinglePartitioned` aggregate, or a
/// `Final` aggregate wrapping a `Partial`. Must have no GROUP BY and no
/// filters.
fn take_optimizable(agg: &AggregateExec) -> Option<&AggregateExec> {
    let unfiltered_global = |agg: &AggregateExec| {
        agg.group_expr().is_true_no_grouping()
            && agg.filter_expr().iter().all(Option::is_none)
    };
    if !unfiltered_global(agg) {
        return None;
    }
    match agg.mode() {
        AggregateMode::Single | AggregateMode::SinglePartitioned => Some(agg),
        AggregateMode::Final | AggregateMode::FinalPartitioned => {
            let mut child = agg.input();
            loop {
                if let Some(raw) = child.downcast_ref::<AggregateExec>() {
                    return (*raw.mode() == AggregateMode::Partial
                        && unfiltered_global(raw))
                    .then_some(raw);
                }
                child = child.children().into_iter().exactly_one().ok()?;
            }
        }
        _ => None,
    }
}

// See tests in datafusion/core/tests/physical_optimizer
