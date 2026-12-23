// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`DecorrelateDependentJoins`] decorrelates subqueries through dependent
//! joins.

mod from_subqueries;
mod node;
mod to_joins;

use datafusion_common::config::DependentJoinDecorrelation;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, internal_err};
use datafusion_expr::LogicalPlan;
use log::debug;

use crate::optimizer::ApplyOrder;
use crate::{OptimizerConfig, OptimizerRule};

use from_subqueries::create_dependent_joins;
use node::DependentJoin;
use to_joins::remove_dependent_join;

/// Decorrelates subqueries by replacing each with a [`DependentJoin`], then
/// removing all dependent joins.
///
/// If any dependent join cannot be removed, the rule returns its input plan
/// unchanged.
///
/// The rule creates dependent joins for `EXISTS` and `NOT EXISTS` in a `WHERE`
/// conjunct, and removes those whose right input reads no binding.
#[derive(Default, Debug)]
pub(crate) struct DecorrelateDependentJoins {}

impl DecorrelateDependentJoins {
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

impl OptimizerRule for DecorrelateDependentJoins {
    fn name(&self) -> &str {
        "decorrelate_dependent_joins"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if config.options().optimizer.dependent_join_decorrelation
            == DependentJoinDecorrelation::Off
        {
            return Ok(Transformed::no(plan));
        }

        // Replace each supported subquery with a dependent join.
        let with_joins = plan.clone().transform_up(create_dependent_joins)?;
        if !with_joins.transformed {
            return Ok(Transformed::no(plan));
        }

        // Remove the dependent joins from the top down, and stop at the first
        // one that cannot be removed.
        let mut declined = None;
        let removed = with_joins.data.transform_down(|plan| {
            let Some(join) = DependentJoin::from_plan(&plan) else {
                return Ok(Transformed::no(plan));
            };
            match remove_dependent_join(join, config.alias_generator())? {
                Removal::Removed(new_plan) => Ok(Transformed::yes(new_plan)),
                Removal::Declined(reason) => {
                    declined = Some(reason);
                    Ok(Transformed::new(plan, false, TreeNodeRecursion::Stop))
                }
            }
        })?;
        if let Some(reason) = declined {
            debug!("decorrelate_dependent_joins left the plan unchanged: {reason}");
            return Ok(Transformed::no(plan));
        }

        let mut remaining = None;
        removed.data.apply_with_subqueries(|plan| {
            if DependentJoin::from_plan(plan).is_some() {
                remaining = Some(plan.display().to_string());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if let Some(remaining) = remaining {
            return internal_err!(
                "decorrelate_dependent_joins returned a plan that contains a dependent join: {remaining}"
            );
        }
        Ok(Transformed::yes(removed.data))
    }
}

/// The result of trying to remove one dependent join.
enum Removal {
    /// The plan that replaces the dependent join.
    Removed(LogicalPlan),
    /// The dependent join cannot be removed, for the given reason.
    Declined(String),
}
