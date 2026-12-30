// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`MaterializeVolatileKeys`] evaluates volatile sort and window keys once per
//! row in a [`Projection`] below the operator so downstream steps all observe
//! the same value.

use std::sync::Arc;

use datafusion_common::tree_node::Transformed;
use datafusion_common::{HashSet, Result};
use datafusion_expr::expr::WindowFunction;
use datafusion_expr::logical_plan::{LogicalPlan, Projection, Sort, Window};
use datafusion_expr::{Expr, col};
use indexmap::IndexMap;

use crate::optimizer::ApplyOrder;
use crate::utils::{NamePreserver, next_unique_alias, strip_outer_aliases};
use crate::{OptimizerConfig, OptimizerRule};

const SORT_KEY_PREFIX: &str = "__sort_key";
const WINDOW_KEY_PREFIX: &str = "__window_key";

/// Optimizer rule that materializes volatile sort keys and window
/// `PARTITION BY` / `ORDER BY` keys in a [`Projection`] below the [`Sort`] or
/// [`Window`] node.
///
/// Without this, multiple execution steps evaluate the volatile expression
/// independently for the same row:
/// - `TopK::insert_batch` evaluates sort keys for the dynamic threshold filter,
///   again for heap insertion, and again when computing threshold values;
///   `SortPreservingMergeExec` evaluates them again while merging partitions.
/// - For window functions, repartitioning, sorting, and partition-bound /
///   order-based evaluation each evaluate the key separately.
#[derive(Default, Debug)]
pub struct MaterializeVolatileKeys {}

impl MaterializeVolatileKeys {
    #[expect(missing_docs)]
    pub fn new() -> Self {
        Self {}
    }
}

impl OptimizerRule for MaterializeVolatileKeys {
    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        match plan {
            LogicalPlan::Sort(sort) => rewrite_sort(sort, config),
            LogicalPlan::Window(window) => rewrite_window(window, config),
            other => Ok(Transformed::no(other)),
        }
    }

    fn name(&self) -> &str {
        "materialize_volatile_keys"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }
}

fn rewrite_sort(
    mut sort: Sort,
    config: &dyn OptimizerConfig,
) -> Result<Transformed<LogicalPlan>> {
    if !sort.expr.iter().any(|s| s.expr.is_volatile()) {
        return Ok(Transformed::no(LogicalPlan::Sort(sort)));
    }

    let alias_generator = config.alias_generator();
    let original_schema = Arc::clone(sort.input.schema());
    let mut proj_exprs: Vec<Expr> = original_schema.iter().map(Expr::from).collect();
    let mut used_aliases = HashSet::new();

    for sort_expr in &mut sort.expr {
        if sort_expr.expr.is_volatile() {
            let alias = next_unique_alias(
                alias_generator,
                SORT_KEY_PREFIX,
                &original_schema,
                &mut used_aliases,
            );
            let orig = std::mem::replace(&mut sort_expr.expr, col(&alias));
            proj_exprs.push(strip_outer_aliases(orig).alias(&alias));
        }
    }

    sort.input = Arc::new(LogicalPlan::Projection(Projection::try_new(
        proj_exprs, sort.input,
    )?));

    let recover_exprs = original_schema.iter().map(Expr::from).collect();
    let recover_proj = Projection::try_new_with_schema(
        recover_exprs,
        Arc::new(LogicalPlan::Sort(sort)),
        original_schema,
    )?;

    Ok(Transformed::yes(LogicalPlan::Projection(recover_proj)))
}

fn rewrite_window(
    mut window: Window,
    config: &dyn OptimizerConfig,
) -> Result<Transformed<LogicalPlan>> {
    let has_volatile_key = window.window_expr.iter().any(|expr| {
        unwrap_window_function(expr).is_some_and(|wf| {
            wf.params.partition_by.iter().any(Expr::is_volatile)
                || wf.params.order_by.iter().any(|s| s.expr.is_volatile())
        })
    });
    if !has_volatile_key {
        return Ok(Transformed::no(LogicalPlan::Window(window)));
    }

    let alias_generator = config.alias_generator();
    let original_schema = Arc::clone(&window.schema);
    let input_schema = Arc::clone(window.input.schema());
    let name_preserver = NamePreserver::new_for_projection();
    let mut used_aliases = HashSet::new();
    // Map structurally equal volatile key expressions within this Window node
    // to a single alias so multiple window expressions sharing a sort key keep
    // identical sort keys (and matching partition_by/order_by keys remain equal
    // for `generate_sort_key`).
    let mut hoisted: IndexMap<Expr, String> = IndexMap::new();

    let saved_names: Vec<_> = window
        .window_expr
        .iter()
        .map(|expr| name_preserver.save(expr))
        .collect();

    for expr in &mut window.window_expr {
        let Some(wf) = unwrap_window_function_mut(expr) else {
            continue;
        };
        for key in &mut wf.params.partition_by {
            hoist_key(
                key,
                &mut hoisted,
                alias_generator,
                &input_schema,
                &mut used_aliases,
            );
        }
        for sort in &mut wf.params.order_by {
            hoist_key(
                &mut sort.expr,
                &mut hoisted,
                alias_generator,
                &input_schema,
                &mut used_aliases,
            );
        }
    }

    let new_window_expr: Vec<Expr> = window
        .window_expr
        .into_iter()
        .zip(saved_names)
        .map(|(expr, saved_name)| saved_name.restore(expr))
        .collect();

    let mut proj_exprs: Vec<Expr> = input_schema.iter().map(Expr::from).collect();
    for (expr, alias) in hoisted {
        proj_exprs.push(strip_outer_aliases(expr).alias(&alias));
    }

    let new_input = Arc::new(LogicalPlan::Projection(Projection::try_new(
        proj_exprs,
        window.input,
    )?));
    let new_window = Window::try_new(new_window_expr, new_input)?;

    let recover_exprs = original_schema.iter().map(Expr::from).collect();
    let recover_proj = Projection::try_new_with_schema(
        recover_exprs,
        Arc::new(LogicalPlan::Window(new_window)),
        original_schema,
    )?;

    Ok(Transformed::yes(LogicalPlan::Projection(recover_proj)))
}

fn hoist_key(
    key: &mut Expr,
    hoisted: &mut IndexMap<Expr, String>,
    alias_generator: &datafusion_common::alias::AliasGenerator,
    input_schema: &datafusion_common::DFSchema,
    used_aliases: &mut HashSet<String>,
) {
    if !key.is_volatile() {
        return;
    }
    let normalized = strip_outer_aliases(key.clone());
    let alias = if let Some(existing) = hoisted.get(&normalized) {
        existing.clone()
    } else {
        let alias = next_unique_alias(
            alias_generator,
            WINDOW_KEY_PREFIX,
            input_schema,
            used_aliases,
        );
        hoisted.insert(normalized, alias.clone());
        alias
    };
    *key = col(&alias);
}

fn unwrap_window_function(mut expr: &Expr) -> Option<&WindowFunction> {
    while let Expr::Alias(alias) = expr {
        expr = alias.expr.as_ref();
    }
    match expr {
        Expr::WindowFunction(wf) => Some(wf.as_ref()),
        _ => None,
    }
}

fn unwrap_window_function_mut(mut expr: &mut Expr) -> Option<&mut WindowFunction> {
    while let Expr::Alias(alias) = expr {
        expr = alias.expr.as_mut();
    }
    match expr {
        Expr::WindowFunction(wf) => Some(wf.as_mut()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::Result;
    use datafusion_expr::expr::WindowFunction;
    use datafusion_expr::logical_plan::{LogicalPlanBuilder, table_scan};
    use datafusion_expr::{
        ColumnarValue, Expr, ExprFunctionExt, ScalarUDF, Volatility,
        WindowFunctionDefinition, col, create_udf, lit,
    };

    use crate::materialize_volatile_keys::MaterializeVolatileKeys;
    use crate::test::test_table_scan;
    use crate::{OptimizerContext, OptimizerRule, assert_optimized_plan_eq_snapshot};

    fn volatile_udf(name: &str) -> ScalarUDF {
        let fun = Arc::new(|_args: &[ColumnarValue]| {
            unimplemented!("not executed in optimizer test")
        });
        create_udf(
            name,
            vec![DataType::UInt32],
            DataType::UInt32,
            Volatility::Volatile,
            fun,
        )
    }

    fn count_window(
        partition_by: Vec<Expr>,
        order_by: Vec<datafusion_expr::SortExpr>,
    ) -> Expr {
        Expr::from(WindowFunction::new(
            WindowFunctionDefinition::AggregateUDF(
                datafusion_functions_aggregate::count::count_udaf(),
            ),
            vec![lit(1i64)],
        ))
        .partition_by(partition_by)
        .order_by(order_by)
        .build()
        .unwrap()
    }

    macro_rules! assert_optimized_plan_equal {
        (
            $plan:expr,
            @ $expected:literal $(,)?
        ) => {{
            let optimizer_ctx = OptimizerContext::new().with_max_passes(1);
            let rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> =
                vec![Arc::new(MaterializeVolatileKeys::new())];
            assert_optimized_plan_eq_snapshot!(
                optimizer_ctx,
                rules,
                $plan,
                @ $expected,
            )
        }};
    }

    #[test]
    fn sort_materializes_volatile_key_only() -> Result<()> {
        let table_scan = test_table_scan()?;
        let rand = volatile_udf("rand_u32");
        let plan = LogicalPlanBuilder::from(table_scan)
            .sort_with_limit(
                vec![
                    col("a").sort(true, false),
                    rand.call(vec![col("b")]).sort(false, true),
                ],
                Some(10),
            )?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Projection: test.a, test.b, test.c
          Sort: test.a ASC NULLS LAST, __sort_key_1 DESC NULLS FIRST, fetch=10
            Projection: test.a, test.b, test.c, rand_u32(test.b) AS __sort_key_1
              TableScan: test
        ")
    }

    #[test]
    fn sort_non_volatile_column_from_projection_unchanged() -> Result<()> {
        let table_scan = test_table_scan()?;
        let rand = volatile_udf("rand_u32");
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), rand.call(vec![col("b")]).alias("r")])?
            .sort(vec![col("r").sort(true, false)])?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Sort: r ASC NULLS LAST
          Projection: test.a, rand_u32(test.b) AS r
            TableScan: test
        ")
    }

    #[test]
    fn window_materializes_volatile_partition_by() -> Result<()> {
        let table_scan = test_table_scan()?;
        let rand = volatile_udf("rand_u32");
        let win = count_window(vec![rand.call(vec![col("a")])], vec![]);
        let plan = LogicalPlanBuilder::from(table_scan)
            .window(vec![win])?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Projection: test.a, test.b, test.c, count(Int64(1)) PARTITION BY [rand_u32(test.a)] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          WindowAggr: windowExpr=[[count(Int64(1)) PARTITION BY [__window_key_1] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW AS count(Int64(1)) PARTITION BY [rand_u32(test.a)] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
            Projection: test.a, test.b, test.c, rand_u32(test.a) AS __window_key_1
              TableScan: test
        ")
    }

    #[test]
    fn window_shares_alias_for_equal_partition_and_order_key() -> Result<()> {
        let table_scan = test_table_scan()?;
        let rand = volatile_udf("rand_u32");
        let key = rand.call(vec![col("a")]);
        let win = count_window(vec![key.clone()], vec![key.sort(true, false)]);
        let plan = LogicalPlanBuilder::from(table_scan)
            .window(vec![win])?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Projection: test.a, test.b, test.c, count(Int64(1)) PARTITION BY [rand_u32(test.a)] ORDER BY [rand_u32(test.a) ASC NULLS LAST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          WindowAggr: windowExpr=[[count(Int64(1)) PARTITION BY [__window_key_1] ORDER BY [__window_key_1 ASC NULLS LAST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW AS count(Int64(1)) PARTITION BY [rand_u32(test.a)] ORDER BY [rand_u32(test.a) ASC NULLS LAST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
            Projection: test.a, test.b, test.c, rand_u32(test.a) AS __window_key_1
              TableScan: test
        ")
    }

    #[test]
    fn window_shares_alias_across_multiple_window_exprs() -> Result<()> {
        let table_scan = test_table_scan()?;
        let rand = volatile_udf("rand_u32");
        let key = rand.call(vec![col("a")]);
        let win1 = count_window(vec![key.clone()], vec![]).alias("w1");
        let win2 = count_window(vec![key], vec![]).alias("w2");
        let plan = LogicalPlanBuilder::from(table_scan)
            .window(vec![win1, win2])?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Projection: test.a, test.b, test.c, w1, w2
          WindowAggr: windowExpr=[[count(Int64(1)) PARTITION BY [__window_key_1] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW AS w1, count(Int64(1)) PARTITION BY [__window_key_1] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW AS w2]]
            Projection: test.a, test.b, test.c, rand_u32(test.a) AS __window_key_1
              TableScan: test
        ")
    }

    #[test]
    fn sort_avoids_alias_collision() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("__sort_key_1", DataType::UInt32, false),
            Field::new("b", DataType::UInt32, false),
        ]);
        let scan = table_scan(Some("test"), &schema, None)?.build()?;
        let rand = volatile_udf("rand_u32");
        let plan = LogicalPlanBuilder::from(scan)
            .sort(vec![rand.call(vec![col("b")]).sort(true, false)])?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Projection: test.__sort_key_1, test.b
          Sort: __sort_key_2 ASC NULLS LAST
            Projection: test.__sort_key_1, test.b, rand_u32(test.b) AS __sort_key_2
              TableScan: test
        ")
    }

    #[test]
    fn consecutive_windows_referencing_lower_output() -> Result<()> {
        let table_scan = test_table_scan()?;
        let rand = volatile_udf("rand_u32");
        let lower_win = count_window(vec![col("a")], vec![]).alias("c_a");
        let plan =
            LogicalPlanBuilder::from(table_scan)
                .window(vec![lower_win])?
                .window(vec![
                    count_window(
                        vec![rand.call(vec![datafusion_expr::cast(
                            col("c_a"),
                            DataType::UInt32,
                        )])],
                        vec![],
                    )
                    .alias("w_top"),
                ])?
                .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Projection: test.a, test.b, test.c, c_a, w_top
          WindowAggr: windowExpr=[[count(Int64(1)) PARTITION BY [__window_key_1] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW AS w_top]]
            Projection: test.a, test.b, test.c, c_a, rand_u32(CAST(c_a AS UInt32)) AS __window_key_1
              WindowAggr: windowExpr=[[count(Int64(1)) PARTITION BY [test.a] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW AS c_a]]
                TableScan: test
        ")
    }

    #[test]
    fn rewrite_is_idempotent() -> Result<()> {
        let table_scan = test_table_scan()?;
        let rand = volatile_udf("rand_u32");
        let plan = LogicalPlanBuilder::from(table_scan)
            .sort(vec![rand.call(vec![col("a")]).sort(true, false)])?
            .build()?;

        let rule = MaterializeVolatileKeys::new();
        let ctx = OptimizerContext::new();
        let pass1 = datafusion_common::tree_node::TreeNode::transform_up(plan, |p| {
            rule.rewrite(p, &ctx)
        })?;
        assert!(pass1.transformed);
        let pass2 =
            datafusion_common::tree_node::TreeNode::transform_up(pass1.data, |p| {
                rule.rewrite(p, &ctx)
            })?;
        assert!(!pass2.transformed);
        Ok(())
    }
}
