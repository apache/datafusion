// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Remove the inputs of a union that provably produce no rows.

use std::sync::Arc;

use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::aggregates::AggregateExec;
use datafusion_physical_plan::empty::EmptyExec;
use datafusion_physical_plan::execution_plan::CardinalityEffect;
use datafusion_physical_plan::union::UnionExec;

use crate::PhysicalOptimizerRule;

/// Removes the inputs of a [`UnionExec`] that provably produce no rows.
///
/// The logical optimizer removes empty relations with `PropagateEmptyRelation`,
/// but some inputs are only known to be empty once the physical plan exists.
/// For example, a listing table lists its files when its scan is created, and
/// returns an [`EmptyExec`] when the partition filters match no file:
///
/// ```sql
/// SELECT * FROM events_2024 WHERE day = '2025-01-01'
/// UNION ALL
/// SELECT * FROM events_2025 WHERE day = '2025-01-01'
/// ```
///
/// ```text
/// UnionExec
///   EmptyExec
///   DataSourceExec: events_2025/day=2025-01-01/...
/// ```
///
/// The union only concatenates partitions, so the empty input adds nothing to
/// the result, but it does hide the properties of the other input: a union
/// reports unknown partitioning, and only the ordering that all of its inputs
/// share. With the empty input removed, the plan above is the scan alone.
///
/// A union with no remaining input is replaced by an [`EmptyExec`], and a
/// union with one remaining input by that input. Every input of a union
/// already has the schema of the union, so the schema does not change.
#[derive(Debug, Default)]
pub struct EliminateEmptyUnionChild {}

impl EliminateEmptyUnionChild {
    #[expect(missing_docs)]
    pub fn new() -> Self {
        Self {}
    }
}

impl PhysicalOptimizerRule for EliminateEmptyUnionChild {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Bottom up, so that a nested union with only empty inputs is already
        // an `EmptyExec` when the union above it is visited.
        plan.transform_up(|plan| {
            let Some(union) = plan.downcast_ref::<UnionExec>() else {
                return Ok(Transformed::no(plan));
            };
            let inputs = union.inputs();
            let kept = inputs
                .iter()
                .filter(|input| !produces_no_rows(input.as_ref()))
                .cloned()
                .collect::<Vec<_>>();
            if kept.len() == inputs.len() {
                return Ok(Transformed::no(plan));
            }
            if kept.is_empty() {
                return Ok(Transformed::yes(Arc::new(EmptyExec::new(plan.schema()))));
            }
            Ok(Transformed::yes(UnionExec::try_new(kept)?))
        })
        .data()
    }

    fn name(&self) -> &str {
        "EliminateEmptyUnionChild"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Returns true if `plan` is an [`EmptyExec`], possibly under operators that
/// produce no rows when their input has none.
///
/// An operator with one input that reports [`CardinalityEffect::Equal`] or
/// [`CardinalityEffect::LowerEqual`] is taken to be such an operator: it has
/// at most as many rows as its input. Operators that report nothing are kept.
fn produces_no_rows(plan: &dyn ExecutionPlan) -> bool {
    if plan.is::<EmptyExec>() {
        return true;
    }
    let [input] = plan.children()[..] else {
        return false;
    };
    let keeps_empty = if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        // An aggregate reports `LowerEqual`, but a grouping set with no
        // expression is one group even when the input is empty: `count(*)`
        // without `GROUP BY` returns one row.
        let group_by = aggregate.group_expr();
        !group_by.is_empty()
            && group_by.groups().iter().all(|group| group.contains(&false))
    } else {
        matches!(
            plan.cardinality_effect(),
            CardinalityEffect::Equal | CardinalityEffect::LowerEqual
        )
    };
    keeps_empty && produces_no_rows(input.as_ref())
}
