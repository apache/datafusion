// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Optimize independent grouped inputs of a top-level UNION ALL.
use super::SessionState;
use crate::common::{
    Result,
    runtime::SpawnedTask,
    tree_node::{TreeNode, TreeNodeRecursion},
};
use crate::datasource::source_as_provider;
use crate::logical_expr::LogicalPlan;
use std::{collections::HashSet, sync::Arc};

fn independent(inputs: &[Arc<LogicalPlan>], limit: usize) -> Result<bool> {
    if !(2..=limit).contains(&inputs.len()) {
        return Ok(false);
    }
    let mut seen = HashSet::new();
    for input in inputs {
        let mut grouped = false;
        let mut joined = false;
        let mut sources = HashSet::new();
        if input.exists(|node| {
            match node {
                LogicalPlan::TableScan(scan) => {
                    let Ok(provider) = source_as_provider(&scan.source) else {
                        return Ok(true);
                    };
                    sources.insert(Arc::as_ptr(&provider).cast::<()>());
                }
                LogicalPlan::Join(_) => joined = true,
                LogicalPlan::Aggregate(a) => grouped |= !a.group_expr.is_empty(),
                LogicalPlan::Filter(_)
                | LogicalPlan::Projection(_)
                | LogicalPlan::SubqueryAlias(_) => {}
                _ => return Ok(true),
            }
            Ok(node.expressions().iter().any(|e| e.is_volatile())
                || node.apply_subqueries(|_| Ok(TreeNodeRecursion::Stop))?
                    == TreeNodeRecursion::Stop)
        })? || !joined
            || !grouped
            || !seen.is_disjoint(&sources)
        {
            return Ok(false);
        }
        seen.extend(sources);
    }
    Ok(true)
}

pub(super) async fn optimize(
    plan: LogicalPlan,
    state: &SessionState,
) -> Result<LogicalPlan> {
    let exec = &state.config_options().execution;
    let limit = exec.planning_concurrency.min(exec.target_partitions);
    let mut union = match plan {
        LogicalPlan::Union(union) if independent(&union.inputs, limit)? => union,
        other => return state.optimizer().optimize(other, state, |_, _| {}),
    };
    // Analysis has already coerced the inputs to a common schema. Keep
    // their order and plan the complete physical tree in one context.
    let tasks: Vec<_> = union
        .inputs
        .into_iter()
        .map(|input| {
            let state = state.clone();
            SpawnedTask::spawn(async move {
                // UNION coercion can strip qualifiers from the input schema.
                // Restore them before checking standalone optimizer invariants.
                let input = Arc::unwrap_or_clone(input).recompute_schema()?;
                state.optimizer().optimize(input, &state, |_, _| {})
            })
        })
        .collect();
    union.inputs = Vec::with_capacity(tasks.len());
    for task in tasks {
        let branch = task
            .join_unwind()
            .await
            .map_err(|e| crate::error::DataFusionError::Execution(e.to_string()))??;
        union.inputs.push(Arc::new(branch));
    }
    Ok(LogicalPlan::Union(union))
}

#[cfg(all(test, feature = "sql"))]
mod tests {
    use super::*;
    use crate::common::assert_batches_sorted_eq;
    use crate::prelude::*;

    #[tokio::test]
    async fn parallel_union_checks_sources_and_budget() -> Result<()> {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(2)
                .set_usize("datafusion.execution.planning_concurrency", 2),
        );
        for t in ["a", "b", "c", "d"] {
            ctx.sql(&format!(
                "CREATE TABLE {t} AS SELECT * FROM (VALUES (1), (1), (2)) t(k)"
            ))
            .await?
            .collect()
            .await?;
        }
        let query = "SELECT a.k AS k, count(*) AS n FROM a JOIN b ON a.k=b.k GROUP BY a.k
            UNION ALL SELECT c.k, count(*) FROM c JOIN d ON c.k=d.k GROUP BY c.k";
        for (sql, eligible) in [
            (query.to_owned(), true),
            (
                query
                    .replace("a.k AS k", "a.k")
                    .replace("count(*) FROM", "count(*) AS n FROM"),
                true,
            ),
            (query.replace("JOIN d ON", "JOIN b d ON"), false),
        ] {
            let df = ctx.sql(&sql).await?;
            let LogicalPlan::Union(union) = df.logical_plan() else {
                panic!("expected union")
            };
            assert!(!independent(&union.inputs, 1)?);
            assert_eq!(independent(&union.inputs, 2)?, eligible);
            assert_batches_sorted_eq!(
                [
                    "+---+---+",
                    "| k | n |",
                    "+---+---+",
                    "| 1 | 4 |",
                    "| 1 | 4 |",
                    "| 2 | 1 |",
                    "| 2 | 1 |",
                    "+---+---+"
                ],
                &df.collect().await?
            );
        }
        Ok(())
    }
}
