// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Moves probe-side aggregate outputs out of [`HashJoinExec`] equi-join keys
//! into the join filter so dynamic filters can push through the aggregation
//! and redundant hash repartitioning can be avoided.

use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{
    HashMap, HashSet, JoinSide, NullEquality, Result, internal_datafusion_err,
};
use datafusion_expr::{Operator, Volatility};
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::expressions::{BinaryExpr, Column, LambdaExpr};
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr_common::physical_expr::is_volatile;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::aggregates::{AggregateExec, AggregateMode};
#[expect(deprecated)]
use datafusion_physical_plan::coalesce_batches::CoalesceBatchesExec;
use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_physical_plan::empty::EmptyExec;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::joins::HashJoinExec;
use datafusion_physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::sorts::sort::SortExec;

use crate::PhysicalOptimizerRule;

/// Defers probe-side aggregate output columns from a [`HashJoinExec`]'s `on`
/// keys into its [`JoinFilter`].
///
/// Consider a correlated scalar-aggregate join such as TPC-H Q2:
///
/// ```sql
/// ... JOIN (
///     SELECT ps_partkey, min(ps_supplycost) AS min_cost
///     FROM partsupp ... GROUP BY ps_partkey
/// ) sq ON p.p_partkey = sq.ps_partkey AND ps.ps_supplycost = sq.min_cost
/// ```
///
/// Keeping `min_cost` in `HashJoinExec::on` prevents [`HashJoinExec`]'s dynamic
/// filter from passing through [`AggregateExec`] (which can only push filters
/// referencing grouping columns) and forces [`EnsureRequirements`] to
/// repartition the aggregate output on `(ps_partkey, min_cost)` even though
/// `AggregateExec(FinalPartitioned)` is already hash-partitioned on
/// `ps_partkey`.
///
/// Because this rule runs after [`JoinSelection`] (so the probe side is final)
/// and before [`EnsureRequirements`] and [`FilterPushdown`] (post-optimization),
/// moving the aggregate output key to [`JoinFilter`] both eliminates the extra
/// shuffle and lets the dynamic filter on the grouping keys push below the
/// aggregation.
///
/// The rule fires only when the retained plain-column equi-join keys cover
/// **every** grouping column of a single-grouping-set final or single
/// [`AggregateExec`]. When grouping and retained-key equality agree under the
/// aggregate's group-key distribution, each build row can match at most one
/// probe row on the retained keys, bounding total candidate pairs by `|left|`.
///
/// [`JoinSelection`]: crate::join_selection::JoinSelection
/// [`EnsureRequirements`]: crate::ensure_requirements::EnsureRequirements
/// [`FilterPushdown`]: crate::filter_pushdown::FilterPushdown
#[derive(Debug, Default)]
pub struct DeferAggregateJoinKeys {}

impl DeferAggregateJoinKeys {
    /// Create a new [`DeferAggregateJoinKeys`] rule.
    pub fn new() -> Self {
        Self {}
    }
}

impl PhysicalOptimizerRule for DeferAggregateJoinKeys {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.enable_join_dynamic_filter_pushdown {
            return Ok(plan);
        }

        plan.transform_up(|plan| {
            let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(plan));
            };
            match defer_hash_join_keys(join)? {
                Some(rewritten) => Ok(Transformed::yes(rewritten)),
                None => Ok(Transformed::no(plan)),
            }
        })
        .data()
    }

    fn name(&self) -> &str {
        "DeferAggregateJoinKeys"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

enum ProbeStep<'a> {
    Projection(&'a ProjectionExprs),
    FilterProjection(&'a [usize], SchemaRef),
}

struct ProbeAggregate<'a> {
    group_len: usize,
    steps: Vec<ProbeStep<'a>>,
}

fn defer_hash_join_keys(join: &HashJoinExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if join.on().len() < 2
        || join.filter().is_some()
        || join.null_equality() != NullEquality::NullEqualsNothing
        || join.null_aware
        || !join.join_type().on_lr_is_preserved().1
        || !join.dynamic_expressions_produced().is_empty()
    {
        return Ok(None);
    }

    let Some(probe_agg) = find_probe_aggregate(join.right()) else {
        return Ok(None);
    };

    let left_schema = join.left().schema();
    let right_schema = join.right().schema();
    let mut kept = Vec::with_capacity(join.on().len());
    let mut deferred = Vec::new();
    let mut covered_groups = HashSet::new();

    for (left_key, right_key) in join.on() {
        // Restrict both kept and deferred keys to plain input columns so
        // dynamic bounds evaluation cannot re-run volatile build expressions
        // and deferred comparisons cannot change expression evaluation scope.
        let (Some(left_col), Some(right_col)) = (
            left_key.downcast_ref::<Column>(),
            right_key.downcast_ref::<Column>(),
        ) else {
            return Ok(None);
        };

        let agg_expr = unproject_through_steps(right_key, &probe_agg.steps)?;
        if agg_expr.exists(|node| Ok(node.is::<LambdaExpr>()))? {
            return Ok(None);
        }

        if let Some(col) = agg_expr.downcast_ref::<Column>()
            && col.index() < probe_agg.group_len
        {
            covered_groups.insert(col.index());
            kept.push((Arc::clone(left_key), Arc::clone(right_key)));
        } else if collect_columns(&agg_expr)
            .iter()
            .any(|col| col.index() >= probe_agg.group_len)
        {
            let left_ty = left_schema
                .fields()
                .get(left_col.index())
                .ok_or_else(|| {
                    internal_datafusion_err!("Left join key column out of range")
                })?
                .data_type();
            let right_ty = right_schema
                .fields()
                .get(right_col.index())
                .ok_or_else(|| {
                    internal_datafusion_err!("Right join key column out of range")
                })?
                .data_type();
            if left_ty != right_ty || !is_supported_deferred_type(left_ty) {
                return Ok(None);
            }
            deferred.push((left_col.index(), right_col.index()));
        } else {
            return Ok(None);
        }
    }

    // Require every grouping column to be covered by a kept plain column key
    // so each build row matches at most one probe group on the retained keys.
    if deferred.is_empty()
        || kept.is_empty()
        || covered_groups.len() != probe_agg.group_len
    {
        return Ok(None);
    }

    // Do not shorten `on` when a prepared build is attached to this join, or
    // when any operator on the probe side (above, inside, or below the
    // aggregate) holds a volatile expression whose evaluation sequence could
    // change under dynamic pruning.
    if has_prepared_build(join) || subtree_has_volatile_expr(join.right())? {
        return Ok(None);
    }

    let new_filter = build_join_filter(&deferred, &left_schema, &right_schema)?;
    let rewritten = join
        .builder()
        .with_on(kept)
        .with_filter(Some(new_filter))
        .build_exec()?;
    Ok(Some(rewritten))
}

/// Checks whether `join` has an attached prepared build without altering it.
fn has_prepared_build(join: &HashJoinExec) -> bool {
    let dummy_left: Arc<dyn ExecutionPlan> =
        Arc::new(EmptyExec::new(join.left().schema()));
    join.builder()
        .with_new_children(vec![dummy_left, Arc::clone(join.right())])
        .is_err()
}

/// Returns `true` if any operator in `plan`'s subtree holds a volatile
/// expression or a volatile aggregate UDF.
fn subtree_has_volatile_expr(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut found = false;
    plan.apply(|node| {
        if let Some(agg) = node.downcast_ref::<AggregateExec>()
            && (agg
                .aggr_expr()
                .iter()
                .any(|e| e.fun().signature().volatility == Volatility::Volatile)
                || agg
                    .group_expr()
                    .null_expr()
                    .iter()
                    .any(|(e, _)| is_volatile(e)))
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        node.apply_expressions(&mut |expr| {
            if is_volatile(expr) {
                found = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

/// Exact-parity Arrow types where `BinaryExpr(Operator::Eq)` matches
/// `HashJoinExec`'s key equality and logical-null rejection semantics.
fn is_supported_deferred_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Duration(_)
            | DataType::Interval(_)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

/// Walks down non-fetching, non-volatile, filter-transparent operators on the
/// probe side to locate a final/single [`AggregateExec`] whose grouping keys
/// are all plain columns.
fn find_probe_aggregate(plan: &Arc<dyn ExecutionPlan>) -> Option<ProbeAggregate<'_>> {
    let mut current = plan;
    let mut steps = Vec::new();

    let top_agg = loop {
        // Row-limiting operators (`fetch`) cannot sit above pushed dynamic
        // pruning because pruning changes which rows consume the fetch budget.
        if current.fetch().is_some() {
            return None;
        }
        if let Some(agg) = current.downcast_ref::<AggregateExec>() {
            break agg;
        } else if let Some(proj) = current.downcast_ref::<ProjectionExec>() {
            steps.push(ProbeStep::Projection(proj.projection_expr()));
            current = proj.input();
        } else if let Some(filter) = current.downcast_ref::<FilterExec>() {
            if let Some(proj) = filter.projection() {
                steps.push(ProbeStep::FilterProjection(
                    proj.as_ref(),
                    filter.input().schema(),
                ));
            }
            current = filter.input();
        } else if let Some(sort) = current.downcast_ref::<SortExec>() {
            current = sort.input();
        } else if let Some(repart) = current.downcast_ref::<RepartitionExec>() {
            current = repart.input();
        } else if let Some(coalesce) = current.downcast_ref::<CoalescePartitionsExec>() {
            current = coalesce.input();
        } else {
            #[expect(deprecated)]
            if let Some(cb) = current.downcast_ref::<CoalesceBatchesExec>() {
                current = cb.input();
                continue;
            }
            return None;
        }
    };

    if top_agg.aggr_expr().is_empty() {
        return None;
    }

    let leaf_agg = match top_agg.mode() {
        AggregateMode::Single | AggregateMode::SinglePartitioned => top_agg,
        AggregateMode::Final | AggregateMode::FinalPartitioned => {
            find_partial_aggregate(top_agg.input())?
        }
        AggregateMode::Partial | AggregateMode::PartialReduce => return None,
    };

    let top_group_len = simple_column_group_len(top_agg)?;
    let leaf_group_len = simple_column_group_len(leaf_agg)?;
    if top_group_len != leaf_group_len {
        return None;
    }

    Some(ProbeAggregate {
        group_len: top_group_len,
        steps,
    })
}

fn find_partial_aggregate(mut plan: &Arc<dyn ExecutionPlan>) -> Option<&AggregateExec> {
    loop {
        if plan.fetch().is_some() {
            return None;
        }
        if let Some(agg) = plan.downcast_ref::<AggregateExec>() {
            return matches!(agg.mode(), AggregateMode::Partial).then_some(agg);
        } else if let Some(repart) = plan.downcast_ref::<RepartitionExec>() {
            plan = repart.input();
        } else if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>() {
            plan = coalesce.input();
        } else {
            #[expect(deprecated)]
            if let Some(cb) = plan.downcast_ref::<CoalesceBatchesExec>() {
                plan = cb.input();
                continue;
            }
            return None;
        }
    }
}

/// Returns the grouping key count if `agg` is an unlimited, single-grouping-set
/// aggregation whose every grouping expression is a plain [`Column`].
fn simple_column_group_len(agg: &AggregateExec) -> Option<usize> {
    if agg.limit_options().is_some() {
        return None;
    }
    let group_by = agg.group_expr();
    if group_by.is_true_no_grouping() || group_by.has_grouping_set() {
        return None;
    }
    let groups = group_by.groups();
    if groups.len() != 1 || groups[0].iter().any(|&is_null| is_null) {
        return None;
    }
    let exprs = group_by.expr();
    if exprs.is_empty() || !exprs.iter().all(|(expr, _)| expr.is::<Column>()) {
        return None;
    }
    Some(exprs.len())
}

fn unproject_through_steps(
    expr: &PhysicalExprRef,
    steps: &[ProbeStep<'_>],
) -> Result<PhysicalExprRef> {
    let mut current = Arc::clone(expr);
    for step in steps {
        current = match step {
            ProbeStep::Projection(proj) => proj.unproject_expr(&current)?,
            ProbeStep::FilterProjection(indices, child_schema) => current
                .transform_up(|node| {
                    let Some(col) = node.downcast_ref::<Column>() else {
                        return Ok(Transformed::no(node));
                    };
                    let mapped_idx = *indices.get(col.index()).ok_or_else(|| {
                        internal_datafusion_err!("Filter projection column out of range")
                    })?;
                    let field =
                        child_schema.fields().get(mapped_idx).ok_or_else(|| {
                            internal_datafusion_err!("Filter child column out of range")
                        })?;
                    Ok(Transformed::yes(Arc::new(Column::new(
                        field.name(),
                        mapped_idx,
                    ))))
                })
                .data()?,
        };
    }
    Ok(current)
}

fn build_join_filter(
    deferred: &[(usize, usize)],
    left_schema: &Schema,
    right_schema: &Schema,
) -> Result<JoinFilter> {
    let mut column_indices: Vec<ColumnIndex> = Vec::new();
    let mut fields: Vec<FieldRef> = Vec::new();
    let mut left_map: HashMap<usize, usize> = HashMap::new();
    let mut right_map: HashMap<usize, usize> = HashMap::new();

    let mut add_col =
        |side: JoinSide, index: usize, schema: &Schema| -> Result<PhysicalExprRef> {
            let map = match side {
                JoinSide::Left => &mut left_map,
                JoinSide::Right => &mut right_map,
                JoinSide::None => unreachable!(),
            };
            let compact_idx = match map.get(&index) {
                Some(&idx) => idx,
                None => {
                    let field = schema.fields().get(index).ok_or_else(|| {
                        internal_datafusion_err!("Join key column out of range")
                    })?;
                    let idx = column_indices.len();
                    column_indices.push(ColumnIndex { index, side });
                    fields.push(Arc::clone(field));
                    map.insert(index, idx);
                    idx
                }
            };
            Ok(Arc::new(Column::new(
                fields[compact_idx].name(),
                compact_idx,
            )))
        };

    let mut predicates: Vec<PhysicalExprRef> = Vec::with_capacity(deferred.len());
    for &(left_idx, right_idx) in deferred {
        let lhs = add_col(JoinSide::Left, left_idx, left_schema)?;
        let rhs = add_col(JoinSide::Right, right_idx, right_schema)?;
        predicates.push(Arc::new(BinaryExpr::new(lhs, Operator::Eq, rhs)));
    }

    let combined = predicates
        .into_iter()
        .reduce(|acc, pred| Arc::new(BinaryExpr::new(acc, Operator::And, pred)))
        .ok_or_else(|| internal_datafusion_err!("Deferred join keys cannot be empty"))?;

    Ok(JoinFilter::new(
        combined,
        column_indices,
        Arc::new(Schema::new(fields)),
    ))
}

#[cfg(test)]
mod tests {
    use std::fmt;

    use super::*;
    use arrow::array::{ArrayRef, Int32Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, UnionFields, UnionMode};
    use datafusion_common::{JoinType, ScalarValue, not_impl_err};
    use datafusion_execution::memory_pool::UnboundedMemoryPool;
    use datafusion_execution::{SendableRecordBatchStream, TaskContext};
    use datafusion_expr::{
        Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs,
        ScalarUDF, ScalarUDFImpl, Signature, function::AccumulatorArgs,
    };
    use datafusion_physical_expr::aggregate::{
        AggregateExprBuilder, AggregateFunctionExpr,
    };
    use datafusion_physical_expr::expressions::{CastExpr, Literal, binary, col, lit};
    use datafusion_physical_expr::{
        EquivalenceProperties, PhysicalExpr, ScalarFunctionExpr,
    };
    use datafusion_physical_expr_common::sort_expr::PhysicalSortExpr;
    use datafusion_physical_plan::aggregates::PhysicalGroupBy;
    use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion_physical_plan::joins::PartitionMode;
    use datafusion_physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
    use datafusion_physical_plan::memory::MemoryStream;
    use datafusion_physical_plan::projection::ProjectionExpr;
    use datafusion_physical_plan::{
        DisplayAs, DisplayFormatType, Partitioning, PlanProperties, collect,
    };

    #[derive(Debug)]
    struct TestMinAccumulator(Option<i32>);

    impl Accumulator for TestMinAccumulator {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
            let arr = values[0].as_any().downcast_ref::<Int32Array>().unwrap();
            for v in arr.iter().flatten() {
                self.0 = Some(self.0.map_or(v, |cur| cur.min(v)));
            }
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int32(self.0))
        }

        fn size(&self) -> usize {
            size_of_val(self)
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            Ok(vec![ScalarValue::Int32(self.0)])
        }

        fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
            self.update_batch(states)
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TestMinUdaf(Signature);

    impl AggregateUDFImpl for TestMinUdaf {
        fn name(&self) -> &str {
            "min"
        }
        fn signature(&self) -> &Signature {
            &self.0
        }
        fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
            Ok(arg_types[0].clone())
        }
        fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
            Ok(Box::new(TestMinAccumulator(None)))
        }
        fn is_descending(&self) -> Option<bool> {
            Some(false)
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TestVolatileUdf(Signature);

    impl ScalarUDFImpl for TestVolatileUdf {
        fn name(&self) -> &str {
            "volatile_fn"
        }
        fn signature(&self) -> &Signature {
            &self.0
        }
        fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
            Ok(arg_types[0].clone())
        }
        fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
            not_impl_err!("test volatile udf")
        }
    }

    #[derive(Debug)]
    struct VecExec {
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        properties: Arc<PlanProperties>,
    }

    impl VecExec {
        fn plan(schema: SchemaRef, batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::clone(&schema)),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Arc::new(Self {
                schema,
                batches,
                properties,
            })
        }
    }

    impl DisplayAs for VecExec {
        fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "VecExec")
        }
    }

    impl ExecutionPlan for VecExec {
        fn name(&self) -> &str {
            "VecExec"
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }
        fn apply_expressions(
            &self,
            _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }
        fn with_new_children(
            self: Arc<Self>,
            _: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }
        fn execute(
            &self,
            _: usize,
            _: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            Ok(Box::pin(MemoryStream::try_new(
                self.batches.clone(),
                Arc::clone(&self.schema),
                None,
            )?))
        }
    }

    fn min_expr(schema: &SchemaRef, name: &str) -> Arc<AggregateFunctionExpr> {
        let udaf = Arc::new(AggregateUDF::from(TestMinUdaf(Signature::any(
            1,
            Volatility::Immutable,
        ))));
        Arc::new(
            AggregateExprBuilder::new(udaf, vec![col(name, schema).unwrap()])
                .schema(Arc::clone(schema))
                .alias(format!("min({name})"))
                .build()
                .unwrap(),
        )
    }

    fn left_plan() -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("lk", DataType::Int32, false),
            Field::new("lk2", DataType::Int32, false),
            Field::new("lv", DataType::Int32, true),
            Field::new("lv_i64", DataType::Int64, true),
        ]))))
    }

    fn right_input() -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("rk", DataType::Int32, false),
            Field::new("rk2", DataType::Int32, false),
            Field::new("rv", DataType::Int32, true),
        ]))))
    }

    fn two_stage_agg_over(
        input: Arc<dyn ExecutionPlan>,
        group_cols: &[&str],
        mode: AggregateMode,
    ) -> Arc<dyn ExecutionPlan> {
        let schema = input.schema();
        let gby = PhysicalGroupBy::new_single(
            group_cols
                .iter()
                .map(|c| (col(c, &schema).unwrap(), (*c).to_string()))
                .collect(),
        );
        let aggr = vec![min_expr(&schema, "rv")];
        let partial = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                gby.clone(),
                aggr.clone(),
                vec![None],
                input,
                Arc::clone(&schema),
            )
            .unwrap(),
        );
        Arc::new(
            AggregateExec::try_new(
                mode,
                gby.as_final(),
                aggr,
                vec![None],
                partial,
                schema,
            )
            .unwrap(),
        )
    }

    fn two_stage_agg(group_cols: &[&str], mode: AggregateMode) -> Arc<dyn ExecutionPlan> {
        two_stage_agg_over(right_input(), group_cols, mode)
    }

    fn make_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: Vec<(PhysicalExprRef, PhysicalExprRef)>,
        filter: Option<JoinFilter>,
        join_type: JoinType,
        null_equality: NullEquality,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                on,
                filter,
                &join_type,
                None,
                PartitionMode::CollectLeft,
                null_equality,
                false,
            )
            .unwrap(),
        )
    }

    fn default_on(
        left: &Arc<dyn ExecutionPlan>,
        right: &Arc<dyn ExecutionPlan>,
    ) -> Vec<(PhysicalExprRef, PhysicalExprRef)> {
        vec![
            (
                col("lk", &left.schema()).unwrap(),
                col("rk", &right.schema()).unwrap(),
            ),
            (
                col("lv", &left.schema()).unwrap(),
                col("min(rv)", &right.schema()).unwrap(),
            ),
        ]
    }

    fn run(plan: Arc<dyn ExecutionPlan>, enabled: bool) -> HashJoinExec {
        let mut config = ConfigOptions::new();
        config.optimizer.enable_join_dynamic_filter_pushdown = enabled;
        let out = DeferAggregateJoinKeys::new()
            .optimize(plan, &config)
            .unwrap();
        out.downcast_ref::<HashJoinExec>()
            .unwrap()
            .builder()
            .build()
            .unwrap()
    }

    fn sorted_rows(batches: &[RecordBatch]) -> Vec<String> {
        let mut rows = Vec::new();
        for batch in batches {
            for row in 0..batch.num_rows() {
                let cols: Vec<String> = batch
                    .columns()
                    .iter()
                    .map(|c| {
                        ScalarValue::try_from_array(c.as_ref(), row)
                            .unwrap()
                            .to_string()
                    })
                    .collect();
                rows.push(cols.join("|"));
            }
        }
        rows.sort();
        rows
    }

    /// Executes both original and rewritten joins across all 6 preserved-probe
    /// join types with duplicated build keys (chunk-spanning candidate chains
    /// under `batch_size = 4`), NULL keys/values, and unmatched rows.
    #[tokio::test]
    async fn executes_equivalently_across_preserved_join_types_and_chunks() {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("lk", DataType::Int32, true),
            Field::new("lv", DataType::Int32, true),
            Field::new("lid", DataType::Int32, false),
        ]));
        // 10 rows sharing hot key `lk = 1` with mixed costs to span multiple
        // probe-filter chunks when batch_size = 4, plus NULLs and mismatches.
        let left_batch = RecordBatch::try_new(
            Arc::clone(&left_schema),
            vec![
                Arc::new(Int32Array::from(vec![
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(2),
                    Some(3),
                    None,
                    Some(99),
                ])),
                Arc::new(Int32Array::from(vec![
                    Some(999),
                    Some(10),
                    Some(20),
                    Some(30),
                    Some(40),
                    Some(10),
                    Some(50),
                    Some(60),
                    Some(70),
                    Some(10),
                    Some(25),
                    None,
                    Some(5),
                    Some(1),
                ])),
                Arc::new(Int32Array::from((0..14).collect::<Vec<i32>>())),
            ],
        )
        .unwrap();

        let right_schema = Arc::new(Schema::new(vec![
            Field::new("rk", DataType::Int32, true),
            Field::new("rv", DataType::Int32, true),
        ]));
        let right_batch = RecordBatch::try_new(
            Arc::clone(&right_schema),
            vec![
                Arc::new(Int32Array::from(vec![
                    Some(1),
                    Some(1),
                    Some(2),
                    Some(3),
                    None,
                    Some(4),
                ])),
                Arc::new(Int32Array::from(vec![
                    Some(50),
                    Some(10),
                    Some(20),
                    None,
                    Some(5),
                    Some(1),
                ])),
            ],
        )
        .unwrap();

        let mut cfg = ConfigOptions::new();
        cfg.set("datafusion.execution.batch_size", "4").unwrap();
        let ctx =
            Arc::new(TaskContext::default().with_session_config(cfg.clone().into()));

        for jt in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::LeftSemi,
            JoinType::RightSemi,
            JoinType::LeftAnti,
            JoinType::LeftMark,
        ] {
            let build_plan = || {
                let left =
                    VecExec::plan(Arc::clone(&left_schema), vec![left_batch.clone()]);
                let right = two_stage_agg_over(
                    VecExec::plan(Arc::clone(&right_schema), vec![right_batch.clone()]),
                    &["rk"],
                    AggregateMode::Final,
                );
                let on = default_on(&left, &right);
                make_join(left, right, on, None, jt, NullEquality::NullEqualsNothing)
            };

            let original = build_plan();
            let rewritten = DeferAggregateJoinKeys::new()
                .optimize(build_plan(), &cfg)
                .unwrap();
            let hj = rewritten.downcast_ref::<HashJoinExec>().unwrap();
            assert_eq!(hj.on().len(), 1, "join_type={jt}");
            assert!(hj.filter().is_some(), "join_type={jt}");

            let orig_rows =
                sorted_rows(&collect(original, Arc::clone(&ctx)).await.unwrap());
            let new_rows =
                sorted_rows(&collect(rewritten, Arc::clone(&ctx)).await.unwrap());
            assert_eq!(new_rows, orig_rows, "join_type={jt}");
        }
    }

    #[tokio::test]
    async fn skips_fetching_filter_exec_and_preserves_results() {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("lk", DataType::Int32, false),
            Field::new("lv", DataType::Int32, false),
        ]));
        let left_batch = RecordBatch::try_new(
            Arc::clone(&left_schema),
            vec![
                Arc::new(Int32Array::from(vec![2])),
                Arc::new(Int32Array::from(vec![20])),
            ],
        )
        .unwrap();

        let right_schema = Arc::new(Schema::new(vec![
            Field::new("rk", DataType::Int32, false),
            Field::new("rv", DataType::Int32, false),
        ]));
        let right_batch = RecordBatch::try_new(
            Arc::clone(&right_schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
        )
        .unwrap();

        let build_plan = || {
            let left = VecExec::plan(Arc::clone(&left_schema), vec![left_batch.clone()]);
            let agg = two_stage_agg_over(
                VecExec::plan(Arc::clone(&right_schema), vec![right_batch.clone()]),
                &["rk"],
                AggregateMode::Final,
            );
            let pred = binary(
                col("min(rv)", &agg.schema()).unwrap(),
                Operator::Gt,
                lit(0_i32),
                &agg.schema(),
            )
            .unwrap();
            let fetching_filter = Arc::new(FilterExec::try_new(pred, agg).unwrap())
                .with_fetch(Some(1))
                .unwrap();
            let on = default_on(&left, &fetching_filter);
            make_join(
                left,
                fetching_filter,
                on,
                None,
                JoinType::Inner,
                NullEquality::NullEqualsNothing,
            )
        };

        let cfg = ConfigOptions::new();
        let ctx = Arc::new(TaskContext::default());
        let original = build_plan();
        let optimized = DeferAggregateJoinKeys::new()
            .optimize(build_plan(), &cfg)
            .unwrap();
        assert_eq!(
            optimized.downcast_ref::<HashJoinExec>().unwrap().on().len(),
            2
        );
        assert_eq!(
            sorted_rows(&collect(optimized, Arc::clone(&ctx)).await.unwrap()),
            sorted_rows(&collect(original, ctx).await.unwrap())
        );
    }

    #[tokio::test]
    async fn skips_existing_join_filter_avoiding_div_by_zero_on_non_matches() {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("lk", DataType::Int32, false),
            Field::new("lv", DataType::Int32, false),
            Field::new("den", DataType::Int32, false),
        ]));
        let left_batch = RecordBatch::try_new(
            Arc::clone(&left_schema),
            vec![
                Arc::new(Int32Array::from(vec![7, 7])),
                Arc::new(Int32Array::from(vec![11, 10])),
                Arc::new(Int32Array::from(vec![0, 1])),
            ],
        )
        .unwrap();

        let right_schema = Arc::new(Schema::new(vec![
            Field::new("rk", DataType::Int32, false),
            Field::new("rv", DataType::Int32, false),
        ]));
        let right_batch = RecordBatch::try_new(
            Arc::clone(&right_schema),
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(Int32Array::from(vec![10])),
            ],
        )
        .unwrap();

        let left = VecExec::plan(Arc::clone(&left_schema), vec![left_batch]);
        let right = two_stage_agg_over(
            VecExec::plan(Arc::clone(&right_schema), vec![right_batch]),
            &["rk"],
            AggregateMode::Final,
        );
        let filter_schema =
            Arc::new(Schema::new(vec![Field::new("den", DataType::Int32, false)]));
        let div_expr = binary(
            binary(
                lit(100_i32),
                Operator::Divide,
                col("den", &filter_schema).unwrap(),
                &filter_schema,
            )
            .unwrap(),
            Operator::Gt,
            lit(0_i32),
            &filter_schema,
        )
        .unwrap();
        let existing_filter = JoinFilter::new(
            div_expr,
            vec![ColumnIndex {
                index: 2,
                side: JoinSide::Left,
            }],
            filter_schema,
        );
        let on = default_on(&left, &right);
        let join = make_join(
            left,
            right,
            on,
            Some(existing_filter),
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        );

        let optimized = DeferAggregateJoinKeys::new()
            .optimize(join, &ConfigOptions::new())
            .unwrap();
        assert_eq!(
            optimized.downcast_ref::<HashJoinExec>().unwrap().on().len(),
            2
        );
        let batches = collect(optimized, Arc::new(TaskContext::default()))
            .await
            .unwrap();
        assert_eq!(sorted_rows(&batches), vec!["7|10|1|7|10"]);
    }

    #[tokio::test]
    async fn skips_join_with_prepared_build() {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("lk", DataType::Int32, false),
            Field::new("lv", DataType::Int32, false),
        ]));
        let left_batch = RecordBatch::try_new(
            Arc::clone(&left_schema),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
            ],
        )
        .unwrap();
        let left = VecExec::plan(Arc::clone(&left_schema), vec![left_batch.clone()]);
        let right = two_stage_agg(&["rk"], AggregateMode::Final);
        let on = default_on(&left, &right);
        let base = HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap();
        let stream: SendableRecordBatchStream =
            Box::pin(MemoryStream::try_new(vec![left_batch], left_schema, None).unwrap());
        let prepared = base
            .prepare_build(
                stream,
                Arc::new(UnboundedMemoryPool::default()),
                Arc::new(ConfigOptions::new()),
            )
            .await
            .unwrap();
        let attached: Arc<dyn ExecutionPlan> = base
            .builder()
            .with_prepared_build(prepared)
            .build_exec()
            .unwrap();

        let optimized = DeferAggregateJoinKeys::new()
            .optimize(attached, &ConfigOptions::new())
            .unwrap();
        let hj = optimized.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(hj.on().len(), 2);
        assert!(hj.filter().is_none());
    }

    #[test]
    fn supports_composite_keys_projection_having_and_coalesce_partitions() {
        let left = left_plan();
        let agg = two_stage_agg(&["rk", "rk2"], AggregateMode::FinalPartitioned);
        let agg_schema = agg.schema();
        let having = binary(
            col("min(rv)", &agg_schema).unwrap(),
            Operator::Gt,
            lit(0_i32),
            &agg_schema,
        )
        .unwrap();
        let filtered = Arc::new(FilterExec::try_new(having, agg).unwrap());
        let projected: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![
                    ProjectionExpr::new(
                        Arc::new(CastExpr::new(
                            col("min(rv)", &agg_schema).unwrap(),
                            DataType::Int64,
                            None,
                        )),
                        "min_i64",
                    ),
                    ProjectionExpr::new(col("rk2", &agg_schema).unwrap(), "g2"),
                    ProjectionExpr::new(col("rk", &agg_schema).unwrap(), "g1"),
                ],
                filtered,
            )
            .unwrap(),
        );
        let on = vec![
            (
                col("lk", &left.schema()).unwrap(),
                col("g1", &projected.schema()).unwrap(),
            ),
            (
                col("lk2", &left.schema()).unwrap(),
                col("g2", &projected.schema()).unwrap(),
            ),
            (
                col("lv_i64", &left.schema()).unwrap(),
                col("min_i64", &projected.schema()).unwrap(),
            ),
        ];
        let hj = run(
            make_join(
                left,
                projected,
                on,
                None,
                JoinType::Inner,
                NullEquality::NullEqualsNothing,
            ),
            true,
        );
        assert_eq!(hj.on().len(), 2);
        assert_eq!(
            hj.filter().unwrap().expression().to_string(),
            "lv_i64@0 = min_i64@1"
        );

        // Also verify walk through CoalescePartitionsExec and RepartitionExec
        let left = left_plan();
        let input = right_input();
        let schema = input.schema();
        let gby =
            PhysicalGroupBy::new_single(vec![(col("rk", &schema).unwrap(), "rk".into())]);
        let aggr = vec![min_expr(&schema, "rv")];
        let partial = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                gby.clone(),
                aggr.clone(),
                vec![None],
                input,
                Arc::clone(&schema),
            )
            .unwrap(),
        );
        let final_agg = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Final,
                gby.as_final(),
                aggr,
                vec![None],
                Arc::new(CoalescePartitionsExec::new(partial)),
                schema,
            )
            .unwrap(),
        );
        let repart: Arc<dyn ExecutionPlan> = Arc::new(
            RepartitionExec::try_new(final_agg, Partitioning::RoundRobinBatch(4))
                .unwrap(),
        );
        let on = default_on(&left, &repart);
        let hj = run(
            make_join(
                left,
                repart,
                on,
                None,
                JoinType::Inner,
                NullEquality::NullEqualsNothing,
            ),
            true,
        );
        assert_eq!(hj.on().len(), 1);
        assert!(hj.filter().is_some());
    }

    #[test]
    fn skips_unsupported_deferred_types_and_volatile_operators() {
        // 1. Nested Dictionary<Int8, Dictionary<Int16, Utf8>> and Union types
        let nested_dict = DataType::Dictionary(
            Box::new(DataType::Int8),
            Box::new(DataType::Dictionary(
                Box::new(DataType::Int16),
                Box::new(DataType::Utf8),
            )),
        );
        let union_ty = DataType::Union(
            UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("b", DataType::Utf8, true),
                ],
            )
            .unwrap(),
            UnionMode::Sparse,
        );
        for bad_ty in [nested_dict, union_ty] {
            let l_schema = Arc::new(Schema::new(vec![
                Field::new("lk", DataType::Int32, false),
                Field::new("lv", bad_ty.clone(), true),
            ]));
            let r_schema = Arc::new(Schema::new(vec![
                Field::new("rk", DataType::Int32, false),
                Field::new("rv", bad_ty, true),
            ]));
            let left: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(l_schema));
            let right = two_stage_agg_over(
                Arc::new(EmptyExec::new(r_schema)),
                &["rk"],
                AggregateMode::Final,
            );
            let on = default_on(&left, &right);
            let hj = run(
                make_join(
                    left,
                    right,
                    on,
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            );
            assert_eq!(hj.on().len(), 2);
            assert!(hj.filter().is_none());
        }

        // 2. Volatile build-side kept key, volatile probe FilterExec, volatile ProjectionExec
        let volatile_udf = Arc::new(ScalarUDF::from(TestVolatileUdf(Signature::any(
            1,
            Volatility::Volatile,
        ))));
        let left = left_plan();
        let agg = two_stage_agg(&["rk"], AggregateMode::FinalPartitioned);

        let volatile_build_key: PhysicalExprRef = Arc::new(ScalarFunctionExpr::new(
            "volatile_fn",
            Arc::clone(&volatile_udf),
            vec![col("lk", &left.schema()).unwrap()],
            Arc::new(Field::new("vk", DataType::Int32, false)),
            Arc::new(ConfigOptions::new()),
        ));
        let hj = run(
            make_join(
                Arc::clone(&left),
                Arc::clone(&agg),
                vec![
                    (volatile_build_key, col("rk", &agg.schema()).unwrap()),
                    (
                        col("lv", &left.schema()).unwrap(),
                        col("min(rv)", &agg.schema()).unwrap(),
                    ),
                ],
                None,
                JoinType::Inner,
                NullEquality::NullEqualsNothing,
            ),
            true,
        );
        assert_eq!(hj.on().len(), 2);

        let volatile_pred = binary(
            Arc::new(ScalarFunctionExpr::new(
                "volatile_fn",
                Arc::clone(&volatile_udf),
                vec![col("min(rv)", &agg.schema()).unwrap()],
                Arc::new(Field::new("vp", DataType::Int32, true)),
                Arc::new(ConfigOptions::new()),
            )),
            Operator::Gt,
            lit(0_i32),
            &agg.schema(),
        )
        .unwrap();
        let volatile_filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(volatile_pred, Arc::clone(&agg)).unwrap());
        let on = default_on(&left, &volatile_filter);
        assert_eq!(
            run(
                make_join(
                    Arc::clone(&left),
                    volatile_filter,
                    on,
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            )
            .on()
            .len(),
            2
        );

        let volatile_proj: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![
                    ProjectionExpr::new(col("rk", &agg.schema()).unwrap(), "rk"),
                    ProjectionExpr::new(
                        Arc::new(ScalarFunctionExpr::new(
                            "volatile_fn",
                            Arc::clone(&volatile_udf),
                            vec![col("min(rv)", &agg.schema()).unwrap()],
                            Arc::new(Field::new("min(rv)", DataType::Int32, true)),
                            Arc::new(ConfigOptions::new()),
                        )),
                        "min(rv)",
                    ),
                ],
                Arc::clone(&agg),
            )
            .unwrap(),
        );
        let on = default_on(&left, &volatile_proj);
        assert_eq!(
            run(
                make_join(
                    Arc::clone(&left),
                    volatile_proj,
                    on,
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            )
            .on()
            .len(),
            2
        );

        // 3. Volatile SortExec above AggregateExec
        let volatile_sort: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(
            [PhysicalSortExpr::new_default(Arc::new(
                ScalarFunctionExpr::new(
                    "volatile_fn",
                    Arc::clone(&volatile_udf),
                    vec![col("min(rv)", &agg.schema()).unwrap()],
                    Arc::new(Field::new("vs", DataType::Int32, true)),
                    Arc::new(ConfigOptions::new()),
                ),
            ))]
            .into(),
            agg,
        ));
        let on = default_on(&left, &volatile_sort);
        assert_eq!(
            run(
                make_join(
                    Arc::clone(&left),
                    volatile_sort,
                    on,
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            )
            .on()
            .len(),
            2
        );

        // 4. Volatile FilterExec below AggregateExec(Single)
        let input = right_input();
        let in_schema = input.schema();
        let below_filter_pred = binary(
            Arc::new(ScalarFunctionExpr::new(
                "volatile_fn",
                Arc::clone(&volatile_udf),
                vec![col("rv", &in_schema).unwrap()],
                Arc::new(Field::new("vf", DataType::Int32, true)),
                Arc::new(ConfigOptions::new()),
            )),
            Operator::Gt,
            lit(0_i32),
            &in_schema,
        )
        .unwrap();
        let below_filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(below_filter_pred, Arc::clone(&input)).unwrap());
        let gby = PhysicalGroupBy::new_single(vec![(
            col("rk", &in_schema).unwrap(),
            "rk".into(),
        )]);
        let agg_over_volatile_filter: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                gby.clone(),
                vec![min_expr(&in_schema, "rv")],
                vec![None],
                below_filter,
                Arc::clone(&in_schema),
            )
            .unwrap(),
        );
        let on = default_on(&left, &agg_over_volatile_filter);
        assert_eq!(
            run(
                make_join(
                    Arc::clone(&left),
                    agg_over_volatile_filter,
                    on,
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            )
            .on()
            .len(),
            2
        );

        // 5. Volatile ProjectionExec below AggregateExec(Single)
        let below_proj: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![
                    ProjectionExpr::new(col("rk", &in_schema).unwrap(), "rk"),
                    ProjectionExpr::new(
                        Arc::new(ScalarFunctionExpr::new(
                            "volatile_fn",
                            Arc::clone(&volatile_udf),
                            vec![col("rv", &in_schema).unwrap()],
                            Arc::new(Field::new("rv", DataType::Int32, true)),
                            Arc::new(ConfigOptions::new()),
                        )),
                        "rv",
                    ),
                ],
                Arc::clone(&input),
            )
            .unwrap(),
        );
        let bp_schema = below_proj.schema();
        let agg_over_volatile_proj: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(vec![(
                    col("rk", &bp_schema).unwrap(),
                    "rk".into(),
                )]),
                vec![min_expr(&bp_schema, "rv")],
                vec![None],
                below_proj,
                bp_schema,
            )
            .unwrap(),
        );
        let on = default_on(&left, &agg_over_volatile_proj);
        assert_eq!(
            run(
                make_join(
                    Arc::clone(&left),
                    agg_over_volatile_proj,
                    on,
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            )
            .on()
            .len(),
            2
        );

        // 6. Volatile expression inside AggregateExec argument (`min(volatile_fn(rv))`)
        let udaf = Arc::new(AggregateUDF::from(TestMinUdaf(Signature::any(
            1,
            Volatility::Immutable,
        ))));
        let volatile_aggr = Arc::new(
            AggregateExprBuilder::new(
                udaf,
                vec![Arc::new(ScalarFunctionExpr::new(
                    "volatile_fn",
                    Arc::clone(&volatile_udf),
                    vec![col("rv", &in_schema).unwrap()],
                    Arc::new(Field::new("vr", DataType::Int32, true)),
                    Arc::new(ConfigOptions::new()),
                ))],
            )
            .schema(Arc::clone(&in_schema))
            .alias("min(rv)")
            .build()
            .unwrap(),
        );
        let agg_with_volatile_arg: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                gby,
                vec![volatile_aggr],
                vec![None],
                Arc::clone(&input),
                Arc::clone(&in_schema),
            )
            .unwrap(),
        );
        let on = default_on(&left, &agg_with_volatile_arg);
        assert_eq!(
            run(
                make_join(
                    Arc::clone(&left),
                    agg_with_volatile_arg,
                    on,
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            )
            .on()
            .len(),
            2
        );

        // 7. Nested AggregateExec with volatile grouping-set `null_expr` placeholder
        let volatile_null: PhysicalExprRef = Arc::new(ScalarFunctionExpr::new(
            "volatile_fn",
            volatile_udf,
            vec![Arc::new(Literal::new(ScalarValue::Int32(None)))],
            Arc::new(Field::new("vn", DataType::Int32, true)),
            Arc::new(ConfigOptions::new()),
        ));
        let inner_gs = PhysicalGroupBy::new(
            vec![
                (col("rk", &in_schema).unwrap(), "rk".into()),
                (col("rk2", &in_schema).unwrap(), "rk2".into()),
            ],
            vec![
                (
                    Arc::new(Literal::new(ScalarValue::Int32(None))),
                    "rk".into(),
                ),
                (volatile_null, "rk2".into()),
            ],
            vec![vec![false, false], vec![false, true]],
            true,
        );
        let inner_agg: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                inner_gs,
                vec![min_expr(&in_schema, "rv")],
                vec![None],
                input,
                in_schema,
            )
            .unwrap(),
        );
        let inner_schema = inner_agg.schema();
        let outer_agg: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(vec![(
                    col("rk", &inner_schema).unwrap(),
                    "rk".into(),
                )]),
                vec![min_expr(&inner_schema, "min(rv)")],
                vec![None],
                inner_agg,
                inner_schema,
            )
            .unwrap(),
        );
        let on = vec![
            (
                col("lk", &left.schema()).unwrap(),
                col("rk", &outer_agg.schema()).unwrap(),
            ),
            (
                col("lv", &left.schema()).unwrap(),
                col("min(min(rv))", &outer_agg.schema()).unwrap(),
            ),
        ];
        assert_eq!(
            run(
                make_join(
                    left,
                    outer_agg,
                    on,
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            )
            .on()
            .len(),
            2
        );
    }

    #[test]
    fn skips_unpreserved_joins_config_null_semantics_and_ineligible_plans() {
        let left = left_plan();
        let base_agg = two_stage_agg(&["rk"], AggregateMode::FinalPartitioned);
        let on = default_on(&left, &base_agg);

        for jt in [
            JoinType::Right,
            JoinType::Full,
            JoinType::RightAnti,
            JoinType::RightMark,
        ] {
            let hj = run(
                make_join(
                    Arc::clone(&left),
                    Arc::clone(&base_agg),
                    on.clone(),
                    None,
                    jt,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            );
            assert_eq!(hj.on().len(), 2, "join_type={jt}");
        }

        // Disabled config and NullEqualsNull
        assert_eq!(
            run(
                make_join(
                    Arc::clone(&left),
                    Arc::clone(&base_agg),
                    on.clone(),
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                false,
            )
            .on()
            .len(),
            2
        );
        assert_eq!(
            run(
                make_join(
                    Arc::clone(&left),
                    Arc::clone(&base_agg),
                    on.clone(),
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNull,
                ),
                true,
            )
            .on()
            .len(),
            2
        );

        // null_aware = true
        let na = HashJoinExec::try_new(
            Arc::clone(&left),
            Arc::clone(&base_agg),
            on,
            None,
            &JoinType::LeftAnti,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap()
        .builder()
        .with_null_aware(true)
        .with_null_aware_value_keys(1)
        .build_exec()
        .unwrap();
        assert_eq!(run(na, true).on().len(), 2);

        // Partial group key coverage
        let composite = two_stage_agg(&["rk", "rk2"], AggregateMode::FinalPartitioned);
        let partial_on = default_on(&left, &composite);
        assert_eq!(
            run(
                make_join(
                    Arc::clone(&left),
                    composite,
                    partial_on,
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            )
            .on()
            .len(),
            2
        );

        // Ineligible aggregates and blocking operators
        let input = right_input();
        let schema = input.schema();
        let aggr = vec![min_expr(&schema, "rv")];
        let gs = PhysicalGroupBy::new(
            vec![(col("rk", &schema).unwrap(), "rk".into())],
            vec![(
                Arc::new(Literal::new(ScalarValue::Int32(None))),
                "rk".into(),
            )],
            vec![vec![false], vec![true]],
            true,
        );
        let gs_agg: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                gs,
                aggr.clone(),
                vec![None],
                Arc::clone(&input),
                Arc::clone(&schema),
            )
            .unwrap(),
        );
        let expr_gby = PhysicalGroupBy::new_single(vec![(
            binary(
                col("rk", &schema).unwrap(),
                Operator::Plus,
                lit(1_i32),
                &schema,
            )
            .unwrap(),
            "rk".into(),
        )]);
        let partial_expr = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                expr_gby.clone(),
                aggr.clone(),
                vec![None],
                Arc::clone(&input),
                Arc::clone(&schema),
            )
            .unwrap(),
        );
        let final_expr: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::FinalPartitioned,
                expr_gby.as_final(),
                aggr.clone(),
                vec![None],
                partial_expr,
                Arc::clone(&schema),
            )
            .unwrap(),
        );
        let simple_gby =
            PhysicalGroupBy::new_single(vec![(col("rk", &schema).unwrap(), "rk".into())]);
        let topk_agg: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                simple_gby.clone(),
                aggr.clone(),
                vec![None],
                Arc::clone(&input),
                Arc::clone(&schema),
            )
            .unwrap()
            .try_optimize_topk(
                10,
                "min(rv)",
                arrow::compute::SortOptions::new(false, false),
            )
            .unwrap()
            .data,
        );
        let partial_only: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                simple_gby,
                aggr,
                vec![None],
                Arc::clone(&input),
                Arc::clone(&schema),
            )
            .unwrap(),
        );
        let global_lim: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(Arc::clone(&base_agg), 0, Some(5)));
        let local_lim: Arc<dyn ExecutionPlan> =
            Arc::new(LocalLimitExec::new(Arc::clone(&base_agg), 5));
        let topk_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(
                    col("rk", &base_agg.schema()).unwrap(),
                )]
                .into(),
                Arc::clone(&base_agg),
            )
            .with_fetch(Some(5)),
        );

        for right in [
            gs_agg,
            final_expr,
            topk_agg,
            partial_only,
            global_lim,
            local_lim,
            topk_sort,
        ] {
            let on = vec![
                (
                    col("lk", &left.schema()).unwrap(),
                    Arc::new(Column::new("rk", 0)) as PhysicalExprRef,
                ),
                (
                    col("lv", &left.schema()).unwrap(),
                    Arc::new(Column::new(right.schema().field(1).name(), 1)),
                ),
            ];
            assert_eq!(
                run(
                    make_join(
                        Arc::clone(&left),
                        right,
                        on,
                        None,
                        JoinType::Inner,
                        NullEquality::NullEqualsNothing,
                    ),
                    true,
                )
                .on()
                .len(),
                2
            );
        }

        // Global aggregate, build-side aggregate, and single-key join
        let global_agg: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::default(),
                vec![min_expr(&schema, "rk"), min_expr(&schema, "rv")],
                vec![None, None],
                input,
                schema,
            )
            .unwrap(),
        );
        assert_eq!(
            run(
                make_join(
                    Arc::clone(&left),
                    Arc::clone(&global_agg),
                    vec![
                        (
                            col("lk", &left.schema()).unwrap(),
                            col("min(rk)", &global_agg.schema()).unwrap(),
                        ),
                        (
                            col("lv", &left.schema()).unwrap(),
                            col("min(rv)", &global_agg.schema()).unwrap(),
                        ),
                    ],
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            )
            .on()
            .len(),
            2
        );
        assert_eq!(
            run(
                make_join(
                    Arc::clone(&base_agg),
                    Arc::clone(&left),
                    vec![
                        (
                            col("rk", &base_agg.schema()).unwrap(),
                            col("lk", &left.schema()).unwrap(),
                        ),
                        (
                            col("min(rv)", &base_agg.schema()).unwrap(),
                            col("lv", &left.schema()).unwrap(),
                        ),
                    ],
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            )
            .on()
            .len(),
            2
        );
        assert_eq!(
            run(
                make_join(
                    left,
                    Arc::clone(&base_agg),
                    vec![(
                        col("lv", &left_plan().schema()).unwrap(),
                        col("min(rv)", &base_agg.schema()).unwrap(),
                    )],
                    None,
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ),
                true,
            )
            .on()
            .len(),
            1
        );
    }
}
