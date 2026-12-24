// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`DecorrelateDependentJoins`] decorrelates subqueries through dependent
//! joins.

mod from_subqueries;
mod node;
mod pull_up;
mod push_down;
mod to_joins;

use datafusion_common::alias::AliasGenerator;
use datafusion_common::config::DependentJoinDecorrelation;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, internal_err};
use datafusion_expr::{LogicalPlan, MaterializedCtePlan};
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
/// conjunct. It removes a dependent join whose right input reads bindings only
/// through `Filter`, `Projection` and `Union`.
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
        let names = Names::for_plan(&plan)?;
        let with_joins = plan
            .clone()
            .transform_up(|plan| create_dependent_joins(plan, &names))?;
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
            match remove_dependent_join(join, &names)? {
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

/// The start of every name that the rule gives a column, an alias or a CTE.
const NAME_PREFIX: &str = "__dj_";

/// Generates the names that the rule gives columns, aliases and CTEs, such as
/// `__dj_binding_3`.
///
/// The rule doesn't use the optimizer's shared [`AliasGenerator`]. It takes
/// names before it knows whether it will decline, and names taken from the
/// shared generator would change the names that later rules give, even when
/// this rule leaves the plan unchanged.
struct Names(AliasGenerator);

impl Names {
    /// Returns a generator whose names differ from every name that an earlier
    /// run of the rule left in `plan`.
    fn for_plan(plan: &LogicalPlan) -> Result<Self> {
        let generator = AliasGenerator::new();
        let note = |name: &str| {
            if let Some(id) = name
                .strip_prefix(NAME_PREFIX)
                .and_then(|rest| rest.rsplit_once('_'))
                .and_then(|(_, id)| id.parse::<usize>().ok())
            {
                generator.update_min_id(id);
            }
        };
        plan.apply_with_subqueries(|node| {
            for (qualifier, field) in node.schema().iter() {
                note(field.name());
                if let Some(qualifier) = qualifier {
                    note(qualifier.table());
                }
            }
            if let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = node {
                note(cte.name());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(Self(generator))
    }

    /// Returns a new name for the given role, such as `binding`.
    fn next(&self, role: &str) -> String {
        self.0.next(&format!("{NAME_PREFIX}{role}"))
    }
}
