// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`SingleDistinctToGroupBy`] replaces `AGG(DISTINCT ..)` with `AGG(..) GROUP BY ..`

use std::sync::Arc;

use crate::optimizer::ApplyOrder;
use crate::utils::is_repeatable;
use crate::{OptimizerConfig, OptimizerRule};

use datafusion_common::{
    DFSchema, DataFusionError, HashSet, Result, internal_err, tree_node::Transformed,
};
use datafusion_expr::builder::project;
use datafusion_expr::expr::AggregateFunctionParams;
use datafusion_expr::expr_schema::ExprSchemable;
use datafusion_expr::utils::passthrough_field_index;
use datafusion_expr::{
    AggregateUDF, DistinctHandling, Expr, cast, col,
    expr::AggregateFunction,
    lit,
    logical_plan::{Aggregate, LogicalPlan},
    when,
};

/// single distinct to group by optimizer rule
///  ```text
///    Before:
///    SELECT a, count(DISTINCT b), sum(c)
///    FROM t
///    GROUP BY a
///
///    After:
///    SELECT a, count(alias1), sum(alias2)
///    FROM (
///      SELECT a, b as alias1, sum(c) as alias2
///      FROM t
///      GROUP BY a, b
///    )
///    GROUP BY a
///  ```
///
/// A non-distinct `count` may also appear alongside the distinct aggregate. It
/// is the one supported function whose outer phase is a different function: the
/// inner group-by counts rows per `(group, distinct value)` pair, and the outer
/// phase sums those partial counts.
///
///  ```text
///    Before:
///    SELECT a, count(*), count(DISTINCT b)
///    FROM t
///    GROUP BY a
///
///    After:
///    SELECT a,
///           CASE WHEN sum(alias2) IS NOT NULL THEN sum(alias2) ELSE 0 END,
///           count(alias1)
///    FROM (
///      SELECT a, b as alias1, count(*) as alias2
///      FROM t
///      GROUP BY a, b
///    )
///    GROUP BY a
///  ```
///
/// The `CASE` restores the 0 that `count` reports over an empty input, where a
/// `sum` of no rows is NULL.
///
/// See `rewrite_pays_for_count` for when the `count` is allowed.
/// With `single_distinct_prefer_native` enabled and one target partition, grouped
/// all-DISTINCT aggregates stay native if every function explicitly supports a
/// specialized `GroupsAccumulator` for its argument types.
#[derive(Default, Debug)]
pub struct SingleDistinctToGroupBy {}

impl SingleDistinctToGroupBy {
    #[expect(missing_docs)]
    pub fn new() -> Self {
        Self {}
    }
}

/// The pair of functions used to compute a non-distinct `count` in two phases:
/// `count` identifies the aggregates that need the treatment, `sum` combines
/// the partial counts the inner group-by produces.
///
/// Both are resolved from the session's function registry, so a plan built
/// without one keeps the previous behaviour of bailing out on `count`.
struct CountRollup {
    count: Arc<AggregateUDF>,
    sum: Arc<AggregateUDF>,
}

impl CountRollup {
    fn try_new(config: &dyn OptimizerConfig) -> Option<Self> {
        let registry = config.function_registry()?;
        Some(Self {
            count: registry.udaf("count").ok()?,
            sum: registry.udaf("sum").ok()?,
        })
    }

    /// Whether `func` is the registry's `count`, and so decomposes into
    /// `sum` over per-partition counts.
    fn is_count(&self, func: &AggregateUDF) -> bool {
        self.count.as_ref() == func
    }
}

/// The shared DISTINCT argument if this aggregate can use a two-stage GROUP BY.
fn single_distinct_argument(
    aggr_expr: &[Expr],
    input_schema: &DFSchema,
    count_rollup: Option<&CountRollup>,
    use_native_grouped_distinct: bool,
) -> Result<Option<Expr>> {
    let mut argument = None;
    let mut argument_occurrences = 0;
    let mut distinct_aggs = vec![];
    let mut has_count_rollup = false;
    for expr in aggr_expr {
        if let Expr::AggregateFunction(AggregateFunction {
            func,
            params:
                AggregateFunctionParams {
                    distinct,
                    args,
                    filter,
                    order_by,
                    null_treatment: _,
                },
        }) = expr
        {
            if filter.is_some() || !order_by.is_empty() {
                return Ok(None);
            }
            if *distinct {
                let Some(first) = args.first() else {
                    return Ok(None);
                };
                let shared = *argument.get_or_insert(first);
                if args.iter().any(|arg| arg != shared) {
                    return Ok(None);
                }
                argument_occurrences += args.len();
                distinct_aggs.push((func, args.as_slice()));
            } else if count_rollup.is_some_and(|rollup| rollup.is_count(func)) {
                has_count_rollup = true;
            } else if func.name() != "sum"
                && func.name().to_lowercase() != "min"
                && func.name().to_lowercase() != "max"
            {
                return Ok(None);
            }
        } else {
            return Ok(None);
        }
    }
    let Some(argument) = argument else {
        return Ok(None);
    };
    // One inner key would merge independent calls, even within one aggregate.
    if argument_occurrences > 1 && !is_repeatable(argument) {
        return Ok(None);
    }
    // Aggregates with DistinctHandling::Unsupported (e.g. stddev, approx_median) cannot
    // run natively with DISTINCT; they must always be rewritten.
    if distinct_aggs
        .iter()
        .any(|(func, _)| func.distinct_handling() == DistinctHandling::Unsupported)
    {
        return Ok(Some(argument.clone()));
    }
    // With one target partition, a native GroupsAccumulator avoids building an
    // extra aggregate with a row per (group, distinct value) pair. With multiple
    // partitions, the rewrite also distributes deduplication by both keys;
    // keeping DISTINCT instead repartitions lists of values by group and merges
    // them in the final accumulator. That can concentrate work on a few groups.
    // Even one target partition can have multiple input partitions (e.g. UNION
    // ALL or an existing partitioned table), requiring Partial/Final state merging.
    // This is opt-in: the rule cannot see memory limits or cost the input, and
    // native DISTINCT must fit each group's distinct values in memory.
    if use_native_grouped_distinct
        && distinct_aggs.len() == aggr_expr.len()
        // An unknown answer must preserve the existing rewrite.
        && distinct_groups_support(&distinct_aggs, input_schema)?
            .iter()
            .all(|support| *support == Some(true))
    {
        return Ok(None);
    }
    if has_count_rollup && !rewrite_pays_for_count(&distinct_aggs, input_schema)? {
        return Ok(None);
    }
    Ok(Some(argument.clone()))
}

/// Each distinct aggregate's specialized GroupsAccumulator support for its types.
fn distinct_groups_support(
    distinct_aggs: &[(&Arc<AggregateUDF>, &[Expr])],
    input_schema: &DFSchema,
) -> Result<Vec<Option<bool>>> {
    distinct_aggs
        .iter()
        .map(|(func, args)| {
            let arg_types = args
                .iter()
                .map(|arg| arg.get_type(input_schema))
                .collect::<Result<Vec<_>>>()?;
            Ok(func.groups_accumulator_supported_for_types(&arg_types, true))
        })
        .collect()
}

/// Whether the rewrite is worth extending to a plan that only qualifies because
/// of the non-distinct `count`.
///
/// The rewrite is not free: every other aggregate moves down to the inner group
/// by, which has a row per `(group, distinct value)` pair rather than per group,
/// and keeps its state at that finer grain. What pays for that is taking the
/// distinct aggregate off `GroupsAccumulatorAdapter` and its one boxed
/// accumulator per group. An aggregate that already has a specialized
/// `GroupsAccumulator` never went near the adapter, so there is nothing to buy
/// and only the inner group by to pay for.
///
/// `Some(false)` is therefore the only answer that permits the rewrite. `None`,
/// the default for almost every function, is not evidence that it pays.
///
/// This is a proxy: what actually decides the outcome is the cost per distinct
/// value on each side, which this rule cannot see. It is deliberately
/// conservative in the direction that leaves a plan alone. The pre-existing
/// tolerance of a non-distinct `sum`, `min` or `max` is not gated, since
/// narrowing it would change plans that have always been rewritten.
///
/// Measured in <https://github.com/apache/datafusion/pull/24859>.
fn rewrite_pays_for_count(
    distinct_aggs: &[(&Arc<AggregateUDF>, &[Expr])],
    input_schema: &DFSchema,
) -> Result<bool> {
    Ok(distinct_groups_support(distinct_aggs, input_schema)?.contains(&Some(false)))
}

/// Check if the first expr is [Expr::GroupingSet].
fn contains_grouping_set(expr: &[Expr]) -> bool {
    matches!(expr.first(), Some(Expr::GroupingSet(_)))
}

impl OptimizerRule for SingleDistinctToGroupBy {
    fn name(&self) -> &str {
        "single_distinct_aggregation_to_group_by"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>, DataFusionError> {
        let LogicalPlan::Aggregate(aggregate) = plan else {
            return Ok(Transformed::no(plan));
        };
        if contains_grouping_set(&aggregate.group_expr) {
            return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
        }
        let count_rollup = CountRollup::try_new(config);
        let Some(argument) = single_distinct_argument(
            &aggregate.aggr_expr,
            aggregate.input.schema(),
            count_rollup.as_ref(),
            !aggregate.group_expr.is_empty()
                && config.options().execution.target_partitions == 1
                && config.options().optimizer.single_distinct_prefer_native,
        )?
        else {
            return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
        };

        let explicit = aggregate.explicit_group_exprs()?.len();
        let Aggregate {
            input,
            aggr_expr,
            schema,
            group_expr,
            implicit_group_expr_count,
            ..
        } = aggregate;
        let group_size = group_expr.len();
        // Each generated name ends in a different number or has a
        // different prefix. A suffix keeps it distinct from user columns.
        let fresh_alias = |mut name: String| {
            while schema.has_column_with_unqualified_name(&name) {
                name.push('_');
            }
            name
        };
        let (mut inner_group_exprs, outer_group_exprs): (Vec<_>, Vec<_>) = group_expr
            .into_iter()
            .enumerate()
            .map(|(i, group_expr)| {
                if let Expr::Column(_) = group_expr {
                    (group_expr.clone(), group_expr)
                } else {
                    // The outer aggregate sees the result of a computed
                    // key, but may no longer see its input columns.
                    let alias = fresh_alias(format!("group_alias_{i}"));
                    (group_expr.alias(&alias), col(alias))
                }
            })
            .unzip();

        // A DISTINCT argument that also occurs among the inferred columns
        // already has a name in the inner aggregate.
        let distinct_column = if implicit_group_expr_count > 0
            && let Some(index) = passthrough_field_index(&argument, input.schema())
            && let Some(group) = inner_group_exprs[explicit..]
                .iter()
                .find(|expr| passthrough_field_index(expr, input.schema()) == Some(index))
        {
            group.clone()
        } else {
            // Keep inferred fields at the end of both grouping lists.
            let alias = fresh_alias("alias1".to_owned());
            inner_group_exprs
                .insert(explicit, argument.unalias_nested().data.alias(&alias));
            col(alias)
        };

        let mut inner_aggr_exprs = vec![];
        let mut outer_aggr_exprs = Vec::with_capacity(aggr_expr.len());
        let mut count_outputs = HashSet::new();
        for (i, expr) in aggr_expr.into_iter().enumerate() {
            let Expr::AggregateFunction(mut agg) = expr else {
                return internal_err!("Expected an aggregate function, got {expr}");
            };
            let mut outer = if agg.params.distinct {
                // corr(DISTINCT x, x) uses the same column twice.
                agg.params.args.fill(distinct_column.clone());
                agg.params.distinct = false;
                Expr::AggregateFunction(agg)
            } else {
                let alias = fresh_alias(format!("alias{}", inner_aggr_exprs.len() + 2));
                let outer_func = if let Some(rollup) = count_rollup
                    .as_ref()
                    .filter(|rollup| rollup.is_count(&agg.func))
                {
                    count_outputs.insert(group_size + i);
                    Arc::clone(&rollup.sum)
                } else {
                    Arc::clone(&agg.func)
                };
                agg.params.args = agg
                    .params
                    .args
                    .into_iter()
                    .map(|arg| arg.unalias_nested().data)
                    .collect();
                inner_aggr_exprs.push(Expr::AggregateFunction(agg).alias(&alias));
                Expr::AggregateFunction(AggregateFunction::new_udf(
                    outer_func,
                    vec![col(alias)],
                    false,
                    None,
                    vec![],
                    None,
                ))
            };
            // A grouping column can itself be named "count(alias1)".
            if schema.has_column_with_unqualified_name(&outer.schema_name().to_string()) {
                outer = outer.alias(fresh_alias(format!("agg_alias_{i}")));
            }
            outer_aggr_exprs.push(outer);
        }

        let new_aggregate = |input, groups, aggr| -> Result<_> {
            let mut agg = Aggregate::try_new(input, groups, aggr)?;
            agg.implicit_group_expr_count = implicit_group_expr_count;
            Ok(LogicalPlan::Aggregate(agg))
        };
        let inner_agg = new_aggregate(input, inner_group_exprs, inner_aggr_exprs)?;

        let outer_aggr =
            new_aggregate(Arc::new(inner_agg), outer_group_exprs, outer_aggr_exprs)?;

        let mut projection = Vec::with_capacity(schema.fields().len());
        for (i, (qualifier, field)) in schema.iter().enumerate() {
            let (source_qualifier, source_field) = outer_aggr.schema().qualified_field(i);
            let mut expr = Expr::from((source_qualifier, source_field));
            if count_outputs.contains(&i) {
                // SUM of no rows is NULL, while COUNT must return zero.
                expr = when(expr.clone().is_not_null(), expr).otherwise(lit(0_i64))?;
            }
            if source_field.data_type() != field.data_type() {
                expr = cast(expr, field.data_type().clone());
            }
            if i >= group_size
                || source_qualifier != qualifier
                || source_field.name() != field.name()
            {
                expr = expr.alias_qualified(qualifier.cloned(), field.name());
            }
            projection.push(expr);
        }
        Ok(Transformed::yes(project(outer_aggr, projection)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assert_optimized_plan_eq_display_indent_snapshot;
    use crate::test::*;
    use crate::{Optimizer, OptimizerContext};
    use arrow::datatypes::{DataType, Field, Schema};
    use chrono::{DateTime, Utc};
    use datafusion_common::alias::AliasGenerator;
    use datafusion_common::config::ConfigOptions;
    use datafusion_expr::ExprFunctionExt;
    use datafusion_expr::expr::GroupingSet;
    use datafusion_expr::function::AccumulatorArgs;
    use datafusion_expr::registry::{FunctionRegistry, MemoryFunctionRegistry};
    use datafusion_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};
    use datafusion_expr::{
        lit,
        logical_plan::builder::{LogicalPlanBuilder, table_scan},
    };
    use datafusion_functions_aggregate::correlation::corr_udaf;
    use datafusion_functions_aggregate::count::count_udaf;
    use datafusion_functions_aggregate::expr_fn::{count, count_distinct, max, min, sum};
    use datafusion_functions_aggregate::min_max::max_udaf;
    use datafusion_functions_aggregate::sum::sum_udaf;

    fn max_distinct(expr: Expr) -> Expr {
        Expr::AggregateFunction(AggregateFunction::new_udf(
            max_udaf(),
            vec![expr],
            true,
            None,
            vec![],
            None,
        ))
    }

    fn corr_distinct(y: Expr, x: Expr) -> Expr {
        Expr::AggregateFunction(AggregateFunction::new_udf(
            corr_udaf(),
            vec![y, x],
            true,
            None,
            vec![],
            None,
        ))
    }

    fn sum_distinct(expr: Expr) -> Expr {
        Expr::AggregateFunction(AggregateFunction::new_udf(
            sum_udaf(),
            vec![expr],
            true,
            None,
            vec![],
            None,
        ))
    }

    /// An aggregate that leaves
    /// [`AggregateUDFImpl::groups_accumulator_supported_for_types`] at its
    /// default, which is what almost every function in the wild does.
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct SilentUdaf {
        signature: Signature,
    }

    impl SilentUdaf {
        fn new() -> Self {
            Self {
                signature: Signature::any(1, Volatility::Immutable),
            }
        }
    }

    impl AggregateUDFImpl for SilentUdaf {
        fn name(&self) -> &str {
            "silent"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::UInt32)
        }

        fn accumulator(
            &self,
            _acc_args: AccumulatorArgs,
        ) -> Result<Box<dyn Accumulator>> {
            unimplemented!("not needed for this test")
        }
    }

    fn silent_distinct(expr: Expr) -> Expr {
        Expr::AggregateFunction(AggregateFunction::new_udf(
            Arc::new(AggregateUDF::from(SilentUdaf::new())),
            vec![expr],
            true,
            None,
            vec![],
            None,
        ))
    }

    fn count_star() -> Expr {
        Expr::AggregateFunction(AggregateFunction::new_udf(
            count_udaf(),
            vec![lit(1_i64)],
            false,
            None,
            vec![],
            None,
        ))
    }

    /// `test` with a `Utf8` `b`, the column the distinct aggregate reads.
    ///
    /// `count(DISTINCT b)` over a string has no specialized
    /// `GroupsAccumulator`, so it is the case a non-distinct `count` may join.
    /// The `UInt32` `b` of [`test_table_scan`] is the case it may not.
    fn test_table_scan_utf8_b() -> Result<LogicalPlan> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::Utf8, false),
            Field::new("c", DataType::UInt32, false),
        ]);
        table_scan(Some("test"), &schema, None)?.build()
    }

    /// An [`OptimizerConfig`] that resolves functions the way a session does.
    /// The rule needs `count` and `sum` from the registry to rewrite a
    /// non-distinct `count`.
    #[derive(Debug)]
    struct RegistryOptimizerContext {
        inner: OptimizerContext,
        registry: MemoryFunctionRegistry,
    }

    impl RegistryOptimizerContext {
        fn new() -> Self {
            let mut registry = MemoryFunctionRegistry::new();
            registry.register_udaf(count_udaf()).unwrap();
            registry.register_udaf(sum_udaf()).unwrap();
            // Keep logical-plan snapshots independent of the available CPUs.
            let mut options = OptimizerContext::new().options();
            Arc::make_mut(&mut options).execution.target_partitions = 4;
            Self {
                inner: OptimizerContext::new_with_config_options(options),
                registry,
            }
        }
    }

    impl OptimizerConfig for RegistryOptimizerContext {
        fn query_execution_start_time(&self) -> Option<DateTime<Utc>> {
            self.inner.query_execution_start_time()
        }

        fn alias_generator(&self) -> &Arc<AliasGenerator> {
            self.inner.alias_generator()
        }

        fn options(&self) -> Arc<ConfigOptions> {
            self.inner.options()
        }

        fn function_registry(&self) -> Option<&dyn FunctionRegistry> {
            Some(&self.registry)
        }
    }

    macro_rules! assert_optimized_plan_equal {
        (
            $plan:expr,
            @ $expected:literal $(,)?
        ) => {{
            let rule: Arc<dyn crate::OptimizerRule + Send + Sync> =
                Arc::new(SingleDistinctToGroupBy::new());
            let optimizer = Optimizer::with_rules(vec![rule]);
            let optimized_plan = optimizer
                .optimize($plan, &RegistryOptimizerContext::new(), |_, _| {})
                .expect("failed to optimize plan");
            insta::assert_snapshot!(optimized_plan.display_indent_schema(), @ $expected);

            Ok::<(), DataFusionError>(())
        }};
    }

    #[test]
    fn not_exist_distinct() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(Vec::<Expr>::new(), vec![max(col("b"))])?
            .build()?;

        // Do nothing
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[]], aggr=[[max(test.b)]] [max(test.b):UInt32;N]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn single_distinct() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(Vec::<Expr>::new(), vec![count_distinct(col("b"))])?
            .build()?;

        // Should work
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: count(alias1) AS count(DISTINCT test.b) [count(DISTINCT test.b):Int64]
          Aggregate: groupBy=[[]], aggr=[[count(alias1)]] [count(alias1):Int64]
            Aggregate: groupBy=[[test.b AS alias1]], aggr=[[]] [alias1:UInt32]
              TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    // Currently this optimization is disabled for CUBE/ROLLUP/GROUPING SET
    #[test]
    fn single_distinct_and_grouping_set() -> Result<()> {
        let table_scan = test_table_scan()?;

        let grouping_set = Expr::GroupingSet(GroupingSet::GroupingSets(vec![
            vec![col("a")],
            vec![col("b")],
        ]));

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![grouping_set], vec![count_distinct(col("c"))])?
            .build()?;

        // Should not be optimized
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[GROUPING SETS ((test.a), (test.b))]], aggr=[[count(DISTINCT test.c)]] [a:UInt32;N, b:UInt32;N, __grouping_id:UInt8, count(DISTINCT test.c):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    // Currently this optimization is disabled for CUBE/ROLLUP/GROUPING SET
    #[test]
    fn single_distinct_and_cube() -> Result<()> {
        let table_scan = test_table_scan()?;

        let grouping_set = Expr::GroupingSet(GroupingSet::Cube(vec![col("a"), col("b")]));

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![grouping_set], vec![count_distinct(col("c"))])?
            .build()?;

        // Should not be optimized
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[CUBE (test.a, test.b)]], aggr=[[count(DISTINCT test.c)]] [a:UInt32;N, b:UInt32;N, __grouping_id:UInt8, count(DISTINCT test.c):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    // Currently this optimization is disabled for CUBE/ROLLUP/GROUPING SET
    #[test]
    fn single_distinct_and_rollup() -> Result<()> {
        let table_scan = test_table_scan()?;

        let grouping_set =
            Expr::GroupingSet(GroupingSet::Rollup(vec![col("a"), col("b")]));

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![grouping_set], vec![count_distinct(col("c"))])?
            .build()?;

        // Should not be optimized
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[ROLLUP (test.a, test.b)]], aggr=[[count(DISTINCT test.c)]] [a:UInt32;N, b:UInt32;N, __grouping_id:UInt8, count(DISTINCT test.c):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn single_distinct_expr() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(Vec::<Expr>::new(), vec![count_distinct(lit(2) * col("b"))])?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: count(alias1) AS count(DISTINCT Int32(2) * test.b) [count(DISTINCT Int32(2) * test.b):Int64]
          Aggregate: groupBy=[[]], aggr=[[count(alias1)]] [count(alias1):Int64]
            Aggregate: groupBy=[[Int32(2) * test.b AS alias1]], aggr=[[]] [alias1:Int64]
              TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn single_distinct_and_groupby() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("a")], vec![count_distinct(col("b"))])?
            .build()?;

        // Multiple target partitions keep deduplication distributed by both keys.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, count(alias1) AS count(DISTINCT test.b) [a:UInt32, count(DISTINCT test.b):Int64]
          Aggregate: groupBy=[[test.a]], aggr=[[count(alias1)]] [a:UInt32, count(alias1):Int64]
            Aggregate: groupBy=[[test.a, test.b AS alias1]], aggr=[[]] [a:UInt32, alias1:UInt32]
              TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn two_distinct_and_groupby() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("a")],
                vec![count_distinct(col("b")), count_distinct(col("c"))],
            )?
            .build()?;

        // Do nothing
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.a]], aggr=[[count(DISTINCT test.b), count(DISTINCT test.c)]] [a:UInt32, count(DISTINCT test.b):Int64, count(DISTINCT test.c):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn single_distinct_repeated_arg_and_groupby() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("a")], vec![corr_distinct(col("b"), col("b"))])?
            .build()?;

        // Should work: the call takes the distinct argument twice, so it keeps
        // both arguments after the rewrite.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, corr(alias1,alias1) AS corr(DISTINCT test.b,test.b) [a:UInt32, corr(DISTINCT test.b,test.b):Float64;N]
          Aggregate: groupBy=[[test.a]], aggr=[[corr(alias1, alias1)]] [a:UInt32, corr(alias1,alias1):Float64;N]
            Aggregate: groupBy=[[test.a, test.b AS alias1]], aggr=[[]] [a:UInt32, alias1:UInt32]
              TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn single_distinct_two_args_and_groupby() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("a")], vec![corr_distinct(col("b"), col("c"))])?
            .build()?;

        // Do nothing: the arguments are different expressions, so there is no
        // single field to group by.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.a]], aggr=[[corr(DISTINCT test.b, test.c)]] [a:UInt32, corr(DISTINCT test.b,test.c):Float64;N]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn one_field_two_distinct_and_groupby() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("a")],
                vec![count_distinct(col("b")), max_distinct(col("b"))],
            )?
            .build()?;

        // Should work
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, count(alias1) AS count(DISTINCT test.b), max(alias1) AS max(DISTINCT test.b) [a:UInt32, count(DISTINCT test.b):Int64, max(DISTINCT test.b):UInt32;N]
          Aggregate: groupBy=[[test.a]], aggr=[[count(alias1), max(alias1)]] [a:UInt32, count(alias1):Int64, max(alias1):UInt32;N]
            Aggregate: groupBy=[[test.a, test.b AS alias1]], aggr=[[]] [a:UInt32, alias1:UInt32]
              TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn distinct_and_common() -> Result<()> {
        let table_scan = test_table_scan_utf8_b()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("a")],
                vec![count_distinct(col("b")), count(col("c"))],
            )?
            .build()?;

        // Should work: the non-distinct count becomes a sum of the counts the
        // inner group-by produces per (test.a, test.b) pair
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, count(alias1) AS count(DISTINCT test.b), CASE WHEN sum(alias2) IS NOT NULL THEN sum(alias2) ELSE Int64(0) END AS count(test.c) [a:UInt32, count(DISTINCT test.b):Int64, count(test.c):Int64]
          Aggregate: groupBy=[[test.a]], aggr=[[count(alias1), sum(alias2)]] [a:UInt32, count(alias1):Int64, sum(alias2):Int64;N]
            Aggregate: groupBy=[[test.a, test.b AS alias1]], aggr=[[count(test.c) AS alias2]] [a:UInt32, alias1:Utf8, alias2:Int64]
              TableScan: test [a:UInt32, b:Utf8, c:UInt32]
        "
        )
    }

    #[test]
    fn distinct_and_common_over_a_natively_supported_type() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("a")],
                vec![count_distinct(col("b")), count(col("c"))],
            )?
            .build()?;

        // Should not work: `count(DISTINCT b)` over a `UInt32` has its own
        // `GroupsAccumulator`, so the rewrite would add an inner group-by
        // without taking anything off `GroupsAccumulatorAdapter`
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.a]], aggr=[[count(DISTINCT test.b), count(test.c)]] [a:UInt32, count(DISTINCT test.b):Int64, count(test.c):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn distinct_over_a_natively_supported_type_without_a_count() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("a")],
                vec![count_distinct(col("b")), sum(col("c"))],
            )?
            .build()?;

        // Should work: the gate covers only the `count` this change added, so a
        // plan that already qualified through `sum`, `min` or `max` is rewritten
        // exactly as before
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, count(alias1) AS count(DISTINCT test.b), sum(alias2) AS sum(test.c) [a:UInt32, count(DISTINCT test.b):Int64, sum(test.c):UInt64;N]
          Aggregate: groupBy=[[test.a]], aggr=[[count(alias1), sum(alias2)]] [a:UInt32, count(alias1):Int64, sum(alias2):UInt64;N]
            Aggregate: groupBy=[[test.a, test.b AS alias1]], aggr=[[sum(test.c) AS alias2]] [a:UInt32, alias1:UInt32, alias2:UInt64;N]
              TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn distinct_over_a_function_with_no_opinion_is_not_rewritten() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("a")],
                vec![silent_distinct(col("b")), count(col("c"))],
            )?
            .build()?;

        // Should not work: `silent` leaves
        // `groups_accumulator_supported_for_types` at its default, so it
        // reports nothing about `GroupsAccumulatorAdapter`. Silence is not
        // evidence that the rewrite pays, and the rule must not read it as
        // permission
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.a]], aggr=[[silent(DISTINCT test.b), count(test.c)]] [a:UInt32, silent(DISTINCT test.b):UInt32;N, count(test.c):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn distinct_sum_and_count_is_not_rewritten() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("a")],
                vec![sum_distinct(col("b")), count(col("c"))],
            )?
            .build()?;

        // Should not work: `sum` reports nothing about
        // `GroupsAccumulatorAdapter` either, so the rewrite is not known to pay
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.a]], aggr=[[sum(DISTINCT test.b), count(test.c)]] [a:UInt32, sum(DISTINCT test.b):UInt64;N, count(test.c):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn group_by_with_expr() -> Result<()> {
        let table_scan = test_table_scan().unwrap();

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("a") + lit(1)], vec![count_distinct(col("c"))])?
            .build()?;

        // Should work
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: group_alias_0 AS test.a + Int32(1), count(alias1) AS count(DISTINCT test.c) [test.a + Int32(1):Int64, count(DISTINCT test.c):Int64]
          Aggregate: groupBy=[[group_alias_0]], aggr=[[count(alias1)]] [group_alias_0:Int64, count(alias1):Int64]
            Aggregate: groupBy=[[test.a + Int32(1) AS group_alias_0, test.c AS alias1]], aggr=[[]] [group_alias_0:Int64, alias1:UInt32]
              TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn two_distinct_and_one_common() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("a")],
                vec![
                    sum(col("c")),
                    count_distinct(col("b")),
                    max_distinct(col("b")),
                ],
            )?
            .build()?;

        // Should work
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, sum(alias2) AS sum(test.c), count(alias1) AS count(DISTINCT test.b), max(alias1) AS max(DISTINCT test.b) [a:UInt32, sum(test.c):UInt64;N, count(DISTINCT test.b):Int64, max(DISTINCT test.b):UInt32;N]
          Aggregate: groupBy=[[test.a]], aggr=[[sum(alias2), count(alias1), max(alias1)]] [a:UInt32, sum(alias2):UInt64;N, count(alias1):Int64, max(alias1):UInt32;N]
            Aggregate: groupBy=[[test.a, test.b AS alias1]], aggr=[[sum(test.c) AS alias2]] [a:UInt32, alias1:UInt32, alias2:UInt64;N]
              TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn one_distinct_and_two_common() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("a")],
                vec![sum(col("c")), max(col("c")), count_distinct(col("b"))],
            )?
            .build()?;

        // Should work
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, sum(alias2) AS sum(test.c), max(alias3) AS max(test.c), count(alias1) AS count(DISTINCT test.b) [a:UInt32, sum(test.c):UInt64;N, max(test.c):UInt32;N, count(DISTINCT test.b):Int64]
          Aggregate: groupBy=[[test.a]], aggr=[[sum(alias2), max(alias3), count(alias1)]] [a:UInt32, sum(alias2):UInt64;N, max(alias3):UInt32;N, count(alias1):Int64]
            Aggregate: groupBy=[[test.a, test.b AS alias1]], aggr=[[sum(test.c) AS alias2, max(test.c) AS alias3]] [a:UInt32, alias1:UInt32, alias2:UInt64;N, alias3:UInt32;N]
              TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn one_distinct_and_one_common() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("c")],
                vec![min(col("a")), count_distinct(col("b"))],
            )?
            .build()?;

        // Should work
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.c, min(alias2) AS min(test.a), count(alias1) AS count(DISTINCT test.b) [c:UInt32, min(test.a):UInt32;N, count(DISTINCT test.b):Int64]
          Aggregate: groupBy=[[test.c]], aggr=[[min(alias2), count(alias1)]] [c:UInt32, min(alias2):UInt32;N, count(alias1):Int64]
            Aggregate: groupBy=[[test.c, test.b AS alias1]], aggr=[[min(test.a) AS alias2]] [c:UInt32, alias1:UInt32, alias2:UInt32;N]
              TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn common_with_filter() -> Result<()> {
        let table_scan = test_table_scan()?;

        // sum(a) FILTER (WHERE a > 5)
        let expr = Expr::AggregateFunction(AggregateFunction::new_udf(
            sum_udaf(),
            vec![col("a")],
            false,
            Some(Box::new(col("a").gt(lit(5)))),
            vec![],
            None,
        ));
        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("c")], vec![expr, count_distinct(col("b"))])?
            .build()?;

        // Do nothing
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.c]], aggr=[[sum(test.a) FILTER (WHERE test.a > Int32(5)), count(DISTINCT test.b)]] [c:UInt32, sum(test.a) FILTER (WHERE test.a > Int32(5)):UInt64;N, count(DISTINCT test.b):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn distinct_with_filter() -> Result<()> {
        let table_scan = test_table_scan()?;

        // count(DISTINCT a) FILTER (WHERE a > 5)
        let expr = count_udaf()
            .call(vec![col("a")])
            .distinct()
            .filter(col("a").gt(lit(5)))
            .build()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("c")], vec![sum(col("a")), expr])?
            .build()?;

        // Do nothing
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.c]], aggr=[[sum(test.a), count(DISTINCT test.a) FILTER (WHERE test.a > Int32(5))]] [c:UInt32, sum(test.a):UInt64;N, count(DISTINCT test.a) FILTER (WHERE test.a > Int32(5)):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn common_with_order_by() -> Result<()> {
        let table_scan = test_table_scan()?;

        // SUM(a ORDER BY a)
        let expr = Expr::AggregateFunction(AggregateFunction::new_udf(
            sum_udaf(),
            vec![col("a")],
            false,
            None,
            vec![col("a").sort(true, false)],
            None,
        ));
        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("c")], vec![expr, count_distinct(col("b"))])?
            .build()?;

        // Do nothing
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.c]], aggr=[[sum(test.a) ORDER BY [test.a ASC NULLS LAST], count(DISTINCT test.b)]] [c:UInt32, sum(test.a) ORDER BY [test.a ASC NULLS LAST]:UInt64;N, count(DISTINCT test.b):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn distinct_with_order_by() -> Result<()> {
        let table_scan = test_table_scan()?;

        // count(DISTINCT a ORDER BY a)
        let expr = count_udaf()
            .call(vec![col("a")])
            .distinct()
            .order_by(vec![col("a").sort(true, false)])
            .build()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("c")], vec![sum(col("a")), expr])?
            .build()?;

        // Do nothing
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.c]], aggr=[[sum(test.a), count(DISTINCT test.a) ORDER BY [test.a ASC NULLS LAST]]] [c:UInt32, sum(test.a):UInt64;N, count(DISTINCT test.a) ORDER BY [test.a ASC NULLS LAST]:Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn aggregate_with_filter_and_order_by() -> Result<()> {
        let table_scan = test_table_scan()?;

        // count(DISTINCT a ORDER BY a) FILTER (WHERE a > 5)
        let expr = count_udaf()
            .call(vec![col("a")])
            .distinct()
            .filter(col("a").gt(lit(5)))
            .order_by(vec![col("a").sort(true, false)])
            .build()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("c")], vec![sum(col("a")), expr])?
            .build()?;

        // Do nothing
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.c]], aggr=[[sum(test.a), count(DISTINCT test.a) FILTER (WHERE test.a > Int32(5)) ORDER BY [test.a ASC NULLS LAST]]] [c:UInt32, sum(test.a):UInt64;N, count(DISTINCT test.a) FILTER (WHERE test.a > Int32(5)) ORDER BY [test.a ASC NULLS LAST]:Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn count_star_and_distinct_without_groupby() -> Result<()> {
        let table_scan = test_table_scan_utf8_b()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                Vec::<Expr>::new(),
                vec![count_star(), count_distinct(col("b"))],
            )?
            .build()?;

        // Should work. Without a group by the outer aggregate sees no rows at
        // all for an empty input, so the projection has to turn the NULL that
        // `sum` reports there back into the 0 `count` reports.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: CASE WHEN sum(alias2) IS NOT NULL THEN sum(alias2) ELSE Int64(0) END AS count(Int64(1)), count(alias1) AS count(DISTINCT test.b) [count(Int64(1)):Int64, count(DISTINCT test.b):Int64]
          Aggregate: groupBy=[[]], aggr=[[sum(alias2), count(alias1)]] [sum(alias2):Int64;N, count(alias1):Int64]
            Aggregate: groupBy=[[test.b AS alias1]], aggr=[[count(Int64(1)) AS alias2]] [alias1:Utf8, alias2:Int64]
              TableScan: test [a:UInt32, b:Utf8, c:UInt32]
        "
        )
    }

    #[test]
    fn count_star_min_max_sum_and_distinct_with_groupby() -> Result<()> {
        let table_scan = test_table_scan_utf8_b()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("a")],
                vec![
                    count_star(),
                    count_distinct(col("b")),
                    min(col("c")),
                    max(col("c")),
                    sum(col("c")),
                ],
            )?
            .build()?;

        // Should work: this is the shape a `count(*)` alongside a
        // `count(DISTINCT ..)`, a min, a max and a sum produces
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, CASE WHEN sum(alias2) IS NOT NULL THEN sum(alias2) ELSE Int64(0) END AS count(Int64(1)), count(alias1) AS count(DISTINCT test.b), min(alias3) AS min(test.c), max(alias4) AS max(test.c), sum(alias5) AS sum(test.c) [a:UInt32, count(Int64(1)):Int64, count(DISTINCT test.b):Int64, min(test.c):UInt32;N, max(test.c):UInt32;N, sum(test.c):UInt64;N]
          Aggregate: groupBy=[[test.a]], aggr=[[sum(alias2), count(alias1), min(alias3), max(alias4), sum(alias5)]] [a:UInt32, sum(alias2):Int64;N, count(alias1):Int64, min(alias3):UInt32;N, max(alias4):UInt32;N, sum(alias5):UInt64;N]
            Aggregate: groupBy=[[test.a, test.b AS alias1]], aggr=[[count(Int64(1)) AS alias2, min(test.c) AS alias3, max(test.c) AS alias4, sum(test.c) AS alias5]] [a:UInt32, alias1:Utf8, alias2:Int64, alias3:UInt32;N, alias4:UInt32;N, alias5:UInt64;N]
              TableScan: test [a:UInt32, b:Utf8, c:UInt32]
        "
        )
    }

    #[test]
    fn count_with_filter_is_not_rewritten() -> Result<()> {
        let table_scan = test_table_scan()?;

        // count(a) FILTER (WHERE a > 5)
        let expr = count_udaf()
            .call(vec![col("a")])
            .filter(col("a").gt(lit(5)))
            .build()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("c")], vec![expr, count_distinct(col("b"))])?
            .build()?;

        // Do nothing: the filter would have to be applied per input row, but
        // the inner aggregate has already collapsed them
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.c]], aggr=[[count(test.a) FILTER (WHERE test.a > Int32(5)), count(DISTINCT test.b)]] [c:UInt32, count(test.a) FILTER (WHERE test.a > Int32(5)):Int64, count(DISTINCT test.b):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn count_with_order_by_is_not_rewritten() -> Result<()> {
        let table_scan = test_table_scan()?;

        // count(a ORDER BY a)
        let expr = count_udaf()
            .call(vec![col("a")])
            .order_by(vec![col("a").sort(true, false)])
            .build()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("c")], vec![expr, count_distinct(col("b"))])?
            .build()?;

        // Do nothing
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.c]], aggr=[[count(test.a) ORDER BY [test.a ASC NULLS LAST], count(DISTINCT test.b)]] [c:UInt32, count(test.a) ORDER BY [test.a ASC NULLS LAST]:Int64, count(DISTINCT test.b):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }

    #[test]
    fn count_without_function_registry_is_not_rewritten() -> Result<()> {
        let table_scan = test_table_scan()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("a")], vec![count_star(), count_distinct(col("b"))])?
            .build()?;

        // Do nothing: without a registry the rule cannot resolve the `sum` the
        // outer phase needs
        let rule: Arc<dyn OptimizerRule + Send + Sync> =
            Arc::new(SingleDistinctToGroupBy::new());
        assert_optimized_plan_eq_display_indent_snapshot!(
            rule,
            plan,
            @r"
        Aggregate: groupBy=[[test.a]], aggr=[[count(Int64(1)), count(DISTINCT test.b)]] [a:UInt32, count(Int64(1)):Int64, count(DISTINCT test.b):Int64]
          TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        ",
        )
    }

    #[test]
    fn sum_decimal_with_distinct_preserves_declared_type() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("d", DataType::Decimal128(5, 2), false),
            Field::new("x", DataType::Int32, false),
        ]);
        let table_scan = table_scan(Some("test"), &schema, None)?.build()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                Vec::<Expr>::new(),
                vec![sum(col("d")), count_distinct(col("x"))],
            )?
            .build()?;

        let rule: Arc<dyn OptimizerRule + Send + Sync> =
            Arc::new(SingleDistinctToGroupBy::new());
        let optimizer = Optimizer::with_rules(vec![rule]);
        let optimized_plan = optimizer
            .optimize(plan.clone(), &RegistryOptimizerContext::new(), |_, _| {})
            .expect("failed to optimize plan");

        assert_eq!(plan.schema().as_ref(), optimized_plan.schema().as_ref());
        Ok(())
    }

    #[test]
    fn unsupported_distinct_handling_is_rewritten() -> Result<()> {
        let table_scan = test_table_scan()?;
        let udf = udfs::DistinctHandlingTestUDAF::new(
            "unsupported",
            DistinctHandling::Unsupported,
        );
        let func = Arc::new(AggregateUDF::from(udf));
        let distinct_expr = Expr::AggregateFunction(AggregateFunction::new_udf(
            func,
            vec![col("b")],
            true,
            None,
            vec![],
            None,
        ));
        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("a")], vec![count_star(), distinct_expr])?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, CASE WHEN sum(alias2) IS NOT NULL THEN sum(alias2) ELSE Int64(0) END AS count(Int64(1)), unsupported(alias1) AS unsupported(DISTINCT test.b) [a:UInt32, count(Int64(1)):Int64, unsupported(DISTINCT test.b):UInt32;N]
          Aggregate: groupBy=[[test.a]], aggr=[[sum(alias2), unsupported(alias1)]] [a:UInt32, sum(alias2):Int64;N, unsupported(alias1):UInt32;N]
            Aggregate: groupBy=[[test.a, test.b AS alias1]], aggr=[[count(Int64(1)) AS alias2]] [a:UInt32, alias1:UInt32, alias2:Int64]
              TableScan: test [a:UInt32, b:UInt32, c:UInt32]
        "
        )
    }
}
