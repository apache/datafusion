// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`ExistenceJoinToAggregate`] rewrites a semi, anti or mark join decided by a
//! range comparison into a filter against the `min` or `max` of the inner input.
use std::sync::Arc;

use crate::{OptimizerConfig, OptimizerRule};

use datafusion_common::alias::AliasGenerator;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result, internal_err};
use datafusion_expr::expr::{Alias, Cast, InList};
use datafusion_expr::expr_fn::{is_not_true, is_true, scalar_subquery};
use datafusion_expr::registry::FunctionRegistry;
use datafusion_expr::utils::{conjunction, split_conjunction};
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, Filter, JoinType, LogicalPlan, LogicalPlanBuilder,
    Operator, Projection, RecursiveQuery,
};
use datafusion_physical_expr::expressions::CastExpr;

/// Rewrites a `LeftSemi`, `LeftAnti` or `LeftMark` join whose filter compares
/// the two inputs with a single range predicate into a filter over the left
/// input against a scalar subquery.
///
/// For one comparison, whether some row of `r` matches a row of `l` depends on
/// a single value of `r`:
///
/// ```text
/// ∃r: l.a <  r.b  ⟺  l.a <  max(r.b)        ∃r: l.a >  r.b  ⟺  l.a >  min(r.b)
/// ∃r: l.a <= r.b  ⟺  l.a <= max(r.b)        ∃r: l.a >= r.b  ⟺  l.a >= min(r.b)
/// ```
///
/// So the decorrelated plan of `SELECT * FROM l WHERE EXISTS (SELECT 1 FROM r WHERE l.a < r.b)`
///
/// ```text
/// LeftSemi Join: Filter: l.a < __correlated_sq_1.b
///   TableScan: l
///   Subquery: __correlated_sq_1
///     TableScan: r
/// ```
///
/// becomes
///
/// ```text
/// Filter: l.a < (<subquery>)
///   Subquery:
///     Subquery: __existence_sq_2
///       Aggregate: groupBy=[[]], aggr=[[max(__correlated_sq_1.b)]]
///         Subquery: __correlated_sq_1
///           TableScan: r
///   TableScan: l
/// ```
///
/// which aggregates `r` instead of joining it and needs no sort. For a semi join,
/// `l` can also prune on the comparison when the subquery runs as a
/// `ScalarSubqueryExec` (`enable_physical_uncorrelated_scalar_subquery`). The
/// anti and mark predicates, under `IS NOT TRUE` and `IS TRUE`, do not prune.
///
/// The join may stop reading `r` once every row of `l` has a match, and may
/// skip a side when the other is empty, while the rewrite reads all of `r` and
/// evaluates the predicate on every row of `l`. An expression that fails on some
/// row (`10 / r.b` with a zero `b`) would then fail a query the join completes,
/// so the filter and the plan of `r` may only use expressions that cannot fail
/// (columns, literals, comparisons, `IN` lists, `AND`/`OR`/`NOT`, `IS` tests
/// and widening casts), and `r` only scans, filters, projections and aliases.
/// This covers the expressions the rewrite evaluates, not reading `r` itself: a
/// scan that fails on a row the join never reached, such as a malformed line in
/// a file, still fails the rewritten query.
/// Likewise, when later rules prove that `r` is always empty, they remove the join
/// and never read `l`, while the rewritten query still reads all of `l`, and
/// fails if the plan of `l` does.
///
/// Joins in the recursive term of a recursive CTE are not rewritten. The term
/// reads the work table, which changes on every iteration, while the rewrite
/// evaluates `r` once. The work table is recognized by where it is read rather
/// than by its source, which a `ContextProvider` may implement any way.
///
/// The join filter is split on `AND`:
/// - Conjuncts that reference no column of `r` decide nothing about `r`, so
///   they stay in the predicate.
/// - Conjuncts that reference only the right input decide which rows of `r`
///   may be the match, so they filter the input of the aggregate. They are
///   handled here rather than left for `PushDownFilter`, which runs later and
///   would only let this rule fire on a later pass.
/// - Exactly one conjunct must reference both inputs, and it must be a single
///   `<`, `<=`, `>` or `>=` comparison whose operands each read one input. Two
///   such conjuncts are not rewritten: both must hold for the same row of `r`,
///   while their extremes can come from different rows. Nor are `<>` and an
///   `OR` of comparisons: they need more than one scalar subquery over `r`
///   (`min` and `max` for `<>`, one per comparison for an `OR`), each
///   evaluating `r` separately, which is wrong when `r` is volatile or
///   nondeterministic.
///
/// Keys that `min`/`max` order differently from the comparison (nested types),
/// that would coerce to another type (Dictionary, RunEndEncoded), or that can
/// hold NaN (floats) are not rewritten.
///
/// `min`/`max` may be answered from statistics, so the rewrite is only as right
/// as they are. The statistics of a Hive partition column still count a
/// partition whose files are empty, which can make `EXISTS` return rows the
/// join would not (<https://github.com/apache/datafusion/issues/27456>). The
/// rule cannot tell a partition column from any other.
///
/// The rule also cannot tell whether `r` is bounded
/// (<https://github.com/apache/datafusion/issues/28622>). An anti or mark join
/// over an unbounded `r` can finish once every row of `l` has a match, and so
/// can a semi join with `enable_piecewise_merge_join`, while the aggregate needs
/// all of `r`, so the physical planner rejects the rewritten plan as pipeline
/// breaking.
///
/// With `P` the rewritten predicate, the join becomes:
/// - `LeftSemi`: `Filter(P)`
/// - `LeftAnti`: `Filter(P IS NOT TRUE)`
/// - `LeftMark`: `Projection(<left columns>, P IS TRUE AS mark)`
///
/// Gated behind `datafusion.optimizer.enable_existence_join_to_aggregate`.
#[derive(Default, Debug)]
pub struct ExistenceJoinToAggregate {}

impl ExistenceJoinToAggregate {
    #[expect(missing_docs)]
    pub fn new() -> Self {
        Self {}
    }
}

impl OptimizerRule for ExistenceJoinToAggregate {
    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // Checked once for the whole plan, so a session with the rule off does
        // not traverse it.
        if !config
            .options()
            .optimizer
            .enable_existence_join_to_aggregate
        {
            return Ok(Transformed::no(plan));
        }
        // A session without `min` or `max` keeps the join rather than failing.
        let Some(registry) = config.function_registry() else {
            return Ok(Transformed::no(plan));
        };
        Self::rewrite_up(plan, registry, config.alias_generator())
    }

    fn name(&self) -> &str {
        "existence_join_to_aggregate"
    }
}

impl ExistenceJoinToAggregate {
    /// Rewrites the existence joins in `plan` and its subqueries, bottom up, except
    /// in the recursive term of a recursive CTE (see [`ExistenceJoinToAggregate`]).
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn rewrite_up(
        plan: LogicalPlan,
        registry: &dyn FunctionRegistry,
        alias_generator: &AliasGenerator,
    ) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::RecursiveQuery(query) = plan {
            let static_term = Arc::unwrap_or_clone(query.static_term);
            return Self::rewrite_up(static_term, registry, alias_generator)?.map_data(
                |static_term| {
                    Ok(LogicalPlan::RecursiveQuery(RecursiveQuery {
                        static_term: Arc::new(static_term),
                        ..query
                    }))
                },
            );
        }
        plan.map_subqueries(|subquery| {
            Self::rewrite_up(subquery, registry, alias_generator)
        })?
        .transform_data(|plan| {
            plan.map_children(|child| Self::rewrite_up(child, registry, alias_generator))
        })?
        .transform_data(|plan| Self::rewrite_join(plan, registry, alias_generator))
    }

    fn rewrite_join(
        plan: LogicalPlan,
        registry: &dyn FunctionRegistry,
        alias_generator: &AliasGenerator,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(join) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let Some(filter) = &join.filter else {
            return Ok(Transformed::no(plan));
        };
        if !matches!(
            join.join_type,
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark
        ) || !join.on.is_empty()
            || join.null_aware
            // A volatile filter is evaluated per pair of rows, which a single
            // `min`/`max` cannot reproduce.
            || filter.is_volatile()
        {
            return Ok(Transformed::no(plan));
        }
        let (left, right) = (join.left.schema(), join.right.schema());
        let Some(SplitFilter {
            left_only,
            right_only,
            outer,
            op,
            inner,
            extreme,
        }) = split_filter(filter, left, right)
        else {
            return Ok(Transformed::no(plan));
        };

        // See the doc comment: no expression the rewrite evaluates may fail
        // where the join would not have evaluated it. This also declines
        // subqueries and outer references, before anything below types them.
        let all_cannot_fail =
            |exprs: &[&Expr], schema| exprs.iter().all(|e| cannot_fail(e, schema));
        if !(cannot_fail(outer, left)
            && all_cannot_fail(&left_only, left)
            && cannot_fail(inner, right)
            && all_cannot_fail(&right_only, right)
            && plan_expressions_cannot_fail(&join.right)?)
        {
            return Ok(Transformed::no(plan));
        }
        // A function registered as `min`/`max` that does not declare itself as
        // such through `is_descending` keeps the join: an override may order
        // values differently from the comparison.
        let descending = extreme == "max";
        let Some(extreme) = registry
            .udaf(extreme)
            .ok()
            .filter(|udaf| udaf.is_descending() == Some(descending))
        else {
            return Ok(Transformed::no(plan));
        };
        // `min`/`max` must order the keys the way the comparison does, on the
        // key's own type:
        // - Nested types: the comparison puts a NULL element or field first, while
        //   `min`/`max` put it last (lists) or skip it (structs), and some nested
        //   types have no `min`/`max` at all.
        // - Dictionary and RunEndEncoded: `min`/`max` coerce them to the value
        //   type. The analyzer does that for aggregates it sees, but it has
        //   already run. RunEndEncoded has no `min`/`max` accumulator, and
        //   Dictionary falls back to a per-row one that made the rewrite slower
        //   than the join.
        // - Floats: `min`/`max` may be answered from statistics, and Parquet's
        //   leave out NaN, which the comparison orders above every other value
        //   (-NaN below), so they can give the wrong `max` (`min`)
        //   (https://github.com/apache/datafusion/issues/15812).
        // `min`/`max` must also return the key's type, which the comparison
        // was typed against: an override may not.
        let key_type = inner.get_type(right)?;
        let key = std::slice::from_ref(&key_type);
        let keeps_type = !key_type.is_nested()
            && !key_type.is_floating()
            && extreme
                .coerce_types(key)
                .is_ok_and(|coerced| coerced == key)
            && extreme
                .return_type(key)
                .is_ok_and(|returned| returned == key_type);
        if !keeps_type {
            return Ok(Transformed::no(plan));
        }
        let input = match conjunction(right_only.into_iter().cloned()) {
            Some(predicate) => Arc::new(LogicalPlan::Filter(Filter::try_new(
                predicate,
                Arc::clone(&join.right),
            )?)),
            None => Arc::clone(&join.right),
        };
        // Each subquery gets its own alias. The physical planner runs equal
        // scalar subqueries once, and two plans can be equal while reading
        // different data: `TableScan` equality ignores the source, so a scan of
        // `generate_series(1, 3)` equals one of `generate_series(1, 10)`.
        let aggregate = LogicalPlanBuilder::from(input)
            .aggregate(Vec::<Expr>::new(), vec![extreme.call(vec![inner.clone()])])?
            .alias(alias_generator.next("__existence_sq"))?
            .build()?;
        let comparison = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(outer.clone()),
            op,
            Box::new(scalar_subquery(Arc::new(aggregate))),
        ));

        // `IS NOT TRUE` and `IS TRUE` below keep the join's NULL semantics: a row
        // with a NULL key, or an empty or all-NULL `r` (a NULL `min`/`max`), has
        // no match. The left-only conjuncts must be inside the predicate for this
        // to hold, since a row that fails them has no match and is still kept by
        // the anti join.
        let predicate = match conjunction(left_only.into_iter().cloned()) {
            Some(left_only) => left_only.and(comparison),
            None => comparison,
        };

        let left_plan = Arc::clone(&join.left);
        let new_plan = match join.join_type {
            JoinType::LeftSemi => {
                LogicalPlan::Filter(Filter::try_new(predicate, left_plan)?)
            }
            JoinType::LeftAnti => {
                LogicalPlan::Filter(Filter::try_new(is_not_true(predicate), left_plan)?)
            }
            JoinType::LeftMark => {
                // Keep the join's `mark` field, qualifier included, so the parent
                // that reads it still resolves.
                let schema = &join.schema;
                let (qualifier, field) =
                    schema.qualified_field(schema.fields().len() - 1);
                let mark =
                    is_true(predicate).alias_qualified(qualifier.cloned(), field.name());
                let exprs = left_plan
                    .schema()
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .chain([mark])
                    .collect();
                LogicalPlan::Projection(Projection::try_new(exprs, left_plan)?)
            }
            join_type => {
                return internal_err!("expected an existence join, got {join_type}");
            }
        };
        Ok(Transformed::yes(new_plan))
    }
}

/// The join filter split into what the rewrite needs. See
/// [`ExistenceJoinToAggregate`] for why each part is handled the way it is.
struct SplitFilter<'a> {
    left_only: Vec<&'a Expr>,
    right_only: Vec<&'a Expr>,
    /// The comparison is `outer op inner`, with `outer` referencing only the
    /// left input and `inner` only the right one.
    outer: &'a Expr,
    op: Operator,
    inner: &'a Expr,
    /// The aggregate the comparison is rewritten against, `"min"` or `"max"`
    extreme: &'static str,
}

/// Which inputs an expression references.
enum Side {
    /// No columns at all
    Neither,
    Left,
    Right,
    Both,
}

/// Returns `None` when `expr` reads a column that belongs to neither input, or
/// to both, which the rewrite cannot place.
fn side(expr: &Expr, left: &DFSchema, right: &DFSchema) -> Option<Side> {
    let (mut reads_left, mut reads_right) = (false, false);
    for column in expr.column_refs() {
        match (
            left.is_column_from_schema(column),
            right.is_column_from_schema(column),
        ) {
            (true, false) => reads_left = true,
            (false, true) => reads_right = true,
            _ => return None,
        }
    }
    Some(match (reads_left, reads_right) {
        (false, false) => Side::Neither,
        (true, false) => Side::Left,
        (false, true) => Side::Right,
        (true, true) => Side::Both,
    })
}

fn split_filter<'a>(
    filter: &'a Expr,
    left: &DFSchema,
    right: &DFSchema,
) -> Option<SplitFilter<'a>> {
    let (mut left_only, mut right_only, mut cross) = (vec![], vec![], None);
    for conjunct in split_conjunction(filter) {
        match side(conjunct, left, right)? {
            Side::Neither | Side::Left => left_only.push(conjunct),
            Side::Right => right_only.push(conjunct),
            Side::Both if cross.is_none() => cross = Some(conjunct),
            Side::Both => return None,
        }
    }
    let Expr::BinaryExpr(BinaryExpr {
        left: a,
        op,
        right: b,
    }) = cross?
    else {
        return None;
    };
    if !matches!(
        op,
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    ) {
        return None;
    }
    let (outer, op, inner) = match (side(a, left, right)?, side(b, left, right)?) {
        (Side::Left, Side::Right) => (a, *op, b),
        (Side::Right, Side::Left) => (b, op.swap()?, a),
        _ => return None,
    };
    let extreme = if matches!(op, Operator::Lt | Operator::LtEq) {
        "max"
    } else {
        "min"
    };
    Some(SplitFilter {
        left_only,
        right_only,
        outer,
        op,
        inner,
        extreme,
    })
}

/// Whether evaluating `expr`, typed against `schema`, cannot fail on any row.
/// Every variant is listed, so a new one has to be classified here.
fn cannot_fail(expr: &Expr, schema: &DFSchema) -> bool {
    match expr {
        Expr::Column(_) | Expr::Literal(..) => true,
        Expr::Alias(Alias { expr, .. })
        | Expr::Not(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsNotUnknown(expr) => cannot_fail(expr, schema),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
                    | Operator::And
                    | Operator::Or
            ) && cannot_fail(left, schema)
                && cannot_fail(right, schema)
        }
        Expr::InList(InList { expr, list, .. }) => {
            cannot_fail(expr, schema) && list.iter().all(|e| cannot_fail(e, schema))
        }
        // A widening cast maps every value of its input.
        Expr::Cast(Cast { expr, field }) => {
            expr.get_type(schema)
                .is_ok_and(|from| CastExpr::check_bigger_cast(field.data_type(), &from))
                && cannot_fail(expr, schema)
        }
        // Arithmetic and functions can fail on some values (`10 / 0`), and
        // nothing tells which functions cannot. Subqueries run plans of their
        // own, and an outer reference would make the new subquery correlated.
        // `TRY_CAST` still fails on some values, such as an out-of-range date
        // cast to a string.
        Expr::TryCast(..)
        | Expr::ScalarVariable(..)
        | Expr::Like(..)
        | Expr::SimilarTo(..)
        | Expr::Negative(..)
        | Expr::Between(..)
        | Expr::Case(..)
        | Expr::ScalarFunction(..)
        | Expr::AggregateFunction(..)
        | Expr::WindowFunction(..)
        | Expr::Exists(..)
        | Expr::InSubquery(..)
        | Expr::SetComparison(..)
        | Expr::ScalarSubquery(..)
        | Expr::GroupingSet(..)
        | Expr::Placeholder(..)
        | Expr::OuterReferenceColumn(..)
        | Expr::Unnest(..)
        | Expr::HigherOrderFunction(..)
        | Expr::Lambda(..)
        | Expr::LambdaVariable(..) => false,
    }
}

/// Whether no expression in `plan` can fail on any row: it only scans,
/// filters, projects and aliases, with expressions [`cannot_fail`] accepts.
/// Reading a scan can still fail.
fn plan_expressions_cannot_fail(plan: &LogicalPlan) -> Result<bool> {
    let may_fail = plan.exists(|node| {
        let allowed = match node {
            LogicalPlan::TableScan(scan) if scan.filters.is_empty() => true,
            // Pushed-down filters are typed against the whole table, and may
            // read columns the scan does not project. A table whose schema has
            // no `DFSchema`, such as one with duplicate field names, keeps the
            // join.
            LogicalPlan::TableScan(scan) => DFSchema::try_from_qualified_schema(
                scan.table_name.clone(),
                &scan.source.schema(),
            )
            .is_ok_and(|schema| scan.filters.iter().all(|e| cannot_fail(e, &schema))),
            LogicalPlan::Filter(filter) => {
                cannot_fail(&filter.predicate, filter.input.schema())
            }
            LogicalPlan::Projection(projection) => projection
                .expr
                .iter()
                .all(|e| cannot_fail(e, projection.input.schema())),
            LogicalPlan::Subquery(sq) if !sq.is_correlated() => true,
            #[expect(deprecated)]
            LogicalPlan::SubqueryAlias(_) => true,
            _ => false,
        };
        Ok(!allowed)
    })?;
    Ok(!may_fail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::udfs::PlacementTestUDF;
    use crate::test::*;

    use arrow::datatypes::{DataType, Field, Fields, Schema};
    use datafusion_common::config::ConfigOptions;
    use datafusion_expr::expr_fn::in_subquery;
    use datafusion_expr::function::AccumulatorArgs;
    use datafusion_expr::logical_plan::builder::table_scan_with_filters;
    use datafusion_expr::{
        Accumulator, AggregateUDF, AggregateUDFImpl, ScalarUDF, Signature, Volatility,
        cast, col, lit, out_ref_col, table_scan, try_cast,
    };
    use datafusion_functions_aggregate::min_max::{max_udaf, min_udaf};

    /// `udafs` in the registry, and the `enable_existence_join_to_aggregate`
    /// gate set to `enable`.
    fn config(enable: bool, udafs: Vec<Arc<AggregateUDF>>) -> RegistryOptimizerContext {
        let mut options = ConfigOptions::default();
        options.optimizer.enable_existence_join_to_aggregate = enable;
        RegistryOptimizerContext::new(options, udafs)
    }

    fn with_gate(enable: bool) -> RegistryOptimizerContext {
        config(enable, vec![max_udaf(), min_udaf()])
    }

    /// `l <join_type> JOIN r ON <filter>` over two `test_table_scan` tables.
    fn join(join_type: JoinType, filter: Expr) -> Result<LogicalPlan> {
        LogicalPlanBuilder::from(test_table_scan_with_name("l")?)
            .join_on(test_table_scan_with_name("r")?, join_type, vec![filter])?
            .build()
    }

    /// `l LEFT SEMI JOIN r ON l.v < r.v`, with `v` of `data_type` on both sides.
    fn semi_join_on_key(data_type: DataType) -> Result<LogicalPlan> {
        let schema = Schema::new(vec![Field::new("v", data_type, true)]);
        table_scan(Some("l"), &schema, None)?
            .join_on(
                table_scan(Some("r"), &schema, None)?.build()?,
                JoinType::LeftSemi,
                vec![col("l.v").lt(col("r.v"))],
            )?
            .build()
    }

    fn rewrite(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        ExistenceJoinToAggregate::new().rewrite(plan, &with_gate(true))
    }

    /// Asserts that the rule leaves `plan` unchanged.
    fn assert_unchanged(plan: LogicalPlan) -> Result<()> {
        assert_unchanged_with(plan, &with_gate(true))
    }

    fn assert_unchanged_with(
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<()> {
        let expected = plan.clone();
        let optimized = ExistenceJoinToAggregate::new().rewrite(plan, config)?;
        assert!(!optimized.transformed);
        assert_eq!(optimized.data, expected);
        Ok(())
    }

    // ---------- rewrite fires ----------

    #[test]
    fn semi_lt_uses_max() -> Result<()> {
        let optimized = rewrite(join(JoinType::LeftSemi, col("l.a").lt(col("r.a")))?)?;
        assert!(optimized.transformed);
        insta::assert_snapshot!(optimized.data, @"
        Filter: l.a < (<subquery>)
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[max(r.a)]]
                TableScan: r
          TableScan: l
        ");
        Ok(())
    }

    #[test]
    fn semi_gt_eq_uses_min() -> Result<()> {
        let plan = join(JoinType::LeftSemi, col("l.a").gt_eq(col("r.a")))?;
        insta::assert_snapshot!(rewrite(plan)?.data, @"
        Filter: l.a >= (<subquery>)
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[min(r.a)]]
                TableScan: r
          TableScan: l
        ");
        Ok(())
    }

    #[test]
    fn semi_swapped_operands_flip_the_operator() -> Result<()> {
        // `r.a > l.a` is `l.a < r.a`, decided by `max(r.a)`.
        let plan = join(JoinType::LeftSemi, col("r.a").gt(col("l.a")))?;
        insta::assert_snapshot!(rewrite(plan)?.data, @"
        Filter: l.a < (<subquery>)
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[max(r.a)]]
                TableScan: r
          TableScan: l
        ");
        Ok(())
    }

    #[test]
    fn anti_wraps_the_predicate_in_is_not_true() -> Result<()> {
        let plan = join(JoinType::LeftAnti, col("l.a").lt(col("r.a")))?;
        insta::assert_snapshot!(rewrite(plan)?.data, @"
        Filter: l.a < (<subquery>) IS NOT TRUE
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[max(r.a)]]
                TableScan: r
          TableScan: l
        ");
        Ok(())
    }

    #[test]
    fn mark_projects_is_true_as_the_mark_field() -> Result<()> {
        let plan = join(JoinType::LeftMark, col("l.a").lt(col("r.a")))?;
        let schema = Arc::clone(plan.schema());
        let optimized = rewrite(plan)?.data;
        insta::assert_snapshot!(optimized, @"
        Projection: l.a, l.b, l.c, l.a < (<subquery>) IS TRUE AS mark
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[max(r.a)]]
                TableScan: r
          TableScan: l
        ");
        assert!(
            optimized
                .schema()
                .logically_equivalent_names_and_types(&schema)
        );
        // The parent reads the mark column by its qualified name.
        let (qualifier, field) = optimized.schema().qualified_field(3);
        assert_eq!(qualifier.map(|q| q.to_string()), Some("r".to_string()));
        assert_eq!(field.name(), "mark");
        Ok(())
    }

    #[test]
    fn left_only_conjunct_stays_in_the_predicate() -> Result<()> {
        let filter = col("l.b").eq(lit(0u32)).and(col("l.a").lt(col("r.a")));
        insta::assert_snapshot!(rewrite(join(JoinType::LeftSemi, filter)?)?.data, @"
        Filter: l.b = UInt32(0) AND l.a < (<subquery>)
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[max(r.a)]]
                TableScan: r
          TableScan: l
        ");
        Ok(())
    }

    #[test]
    fn anti_keeps_the_left_only_conjunct_inside_is_not_true() -> Result<()> {
        // A row that fails `l.b = 0` has no match, so the anti join keeps it:
        // the conjunct must not filter `l` on its own.
        let filter = col("l.b").eq(lit(0u32)).and(col("l.a").lt(col("r.a")));
        let optimized = rewrite(join(JoinType::LeftAnti, filter)?)?.data;
        insta::assert_snapshot!(optimized, @"
        Filter: l.b = UInt32(0) AND l.a < (<subquery>) IS NOT TRUE
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[max(r.a)]]
                TableScan: r
          TableScan: l
        ");
        // `Display` prints `(A AND B) IS NOT TRUE` and `A AND (B IS NOT TRUE)` the
        // same way, so check that the AND is under the IS NOT TRUE.
        let LogicalPlan::Filter(filter) = &optimized else {
            panic!("expected a Filter, got {optimized}");
        };
        let Expr::IsNotTrue(inner) = &filter.predicate else {
            panic!("expected IS NOT TRUE at the root, got {}", filter.predicate);
        };
        assert!(matches!(
            inner.as_ref(),
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::And,
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn right_only_conjunct_filters_the_aggregate_input() -> Result<()> {
        // Only rows of `r` with `r.b > 5` may be the match, so they alone feed `max`.
        let filter = col("l.a").lt(col("r.a")).and(col("r.b").gt(lit(5u32)));
        insta::assert_snapshot!(rewrite(join(JoinType::LeftSemi, filter)?)?.data, @"
        Filter: l.a < (<subquery>)
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[max(r.a)]]
                Filter: r.b > UInt32(5)
                  TableScan: r
          TableScan: l
        ");
        Ok(())
    }

    #[test]
    fn in_list_that_cannot_fail_is_kept() -> Result<()> {
        let in_list = col("r.b").in_list(vec![lit(1u32), lit(2u32)], false);
        let filter = col("l.a").lt(col("r.a")).and(in_list);
        insta::assert_snapshot!(rewrite(join(JoinType::LeftSemi, filter)?)?.data, @"
        Filter: l.a < (<subquery>)
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[max(r.a)]]
                Filter: r.b IN ([UInt32(1), UInt32(2)])
                  TableScan: r
          TableScan: l
        ");
        Ok(())
    }

    #[test]
    fn widening_casts_are_kept() -> Result<()> {
        let filter =
            cast(col("l.a"), DataType::UInt64).lt(cast(col("r.a"), DataType::UInt64));
        insta::assert_snapshot!(rewrite(join(JoinType::LeftSemi, filter)?)?.data, @"
        Filter: CAST(l.a AS UInt64) < (<subquery>)
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[max(CAST(r.a AS UInt64))]]
                TableScan: r
          TableScan: l
        ");
        Ok(())
    }

    /// `l LEFT SEMI JOIN r ON l.a < r.a`, where the scan of `r` projects only
    /// `a` and has `filter` pushed into it.
    fn semi_join_on_filtered_scan(filter: Expr) -> Result<LogicalPlan> {
        let schema = Schema::new(test_table_scan_fields());
        let right =
            table_scan_with_filters(Some("r"), &schema, Some(vec![0]), vec![filter])?
                .build()?;
        LogicalPlanBuilder::from(test_table_scan_with_name("l")?)
            .join_on(right, JoinType::LeftSemi, vec![col("l.a").lt(col("r.a"))])?
            .build()
    }

    #[test]
    fn scan_filters_that_cannot_fail_are_kept() -> Result<()> {
        // `r.b` is not projected, so the filter is typed against the whole table.
        let filter = cast(col("r.b"), DataType::UInt64).gt(lit(5u64));
        let optimized = rewrite(semi_join_on_filtered_scan(filter)?)?;
        assert!(optimized.transformed);
        insta::assert_snapshot!(optimized.data, @"
        Filter: l.a < (<subquery>)
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[max(r.a)]]
                TableScan: r projection=[a], full_filters=[CAST(r.b AS UInt64) > UInt64(5)]
          TableScan: l
        ");
        Ok(())
    }

    #[test]
    fn aliased_inner_plan() -> Result<()> {
        let right = LogicalPlanBuilder::from(test_table_scan_with_name("r")?)
            .alias("sq")?
            .build()?;
        let plan = LogicalPlanBuilder::from(test_table_scan_with_name("l")?)
            .join_on(right, JoinType::LeftSemi, vec![col("l.a").lt(col("sq.a"))])?
            .build()?;
        let optimized = rewrite(plan)?;
        assert!(optimized.transformed);
        insta::assert_snapshot!(optimized.data, @"
        Filter: l.a < (<subquery>)
          Subquery:
            Subquery: __existence_sq_1
              Aggregate: groupBy=[[]], aggr=[[max(sq.a)]]
                Subquery: sq
                  TableScan: r
          TableScan: l
        ");
        Ok(())
    }

    // ---------- rewrite does not fire ----------

    #[test]
    fn filter_shapes_not_rewritten() -> Result<()> {
        let lt = col("l.a").lt(col("r.a"));
        for filter in [
            // Needs both `min` and `max`, each a subquery evaluating `r`.
            col("l.a").not_eq(col("r.a")),
            // One subquery per term, each evaluating `r`; a one-sided term
            // would also need `r` to be non-empty.
            lt.clone().or(col("l.b").gt(col("r.b"))),
            lt.clone().or(col("l.b").lt(lit(5u32))),
            // Both must hold for the same row of `r`, while their extremes can
            // come from different rows.
            lt.clone().and(col("l.b").gt(col("r.b"))),
            // No single extreme decides an equality.
            col("l.b").eq(col("r.b")).and(lt),
            // An operand that reads both inputs.
            (col("l.a") + col("r.b")).lt(col("r.a")),
        ] {
            assert_unchanged(join(JoinType::LeftSemi, filter)?)?;
        }
        Ok(())
    }

    #[test]
    fn gate_off() -> Result<()> {
        let plan = join(JoinType::LeftSemi, col("l.a").lt(col("r.a")))?;
        assert_unchanged_with(plan, &with_gate(false))
    }

    #[test]
    fn registry_without_min_max() -> Result<()> {
        let plan = join(JoinType::LeftSemi, col("l.a").lt(col("r.a")))?;
        assert_unchanged_with(plan, &config(true, vec![]))
    }

    #[test]
    fn context_without_a_registry() -> Result<()> {
        let mut options = ConfigOptions::default();
        options.optimizer.enable_existence_join_to_aggregate = true;
        let config = crate::OptimizerContext::new_with_config_options(Arc::new(options));
        let plan = join(JoinType::LeftSemi, col("l.a").lt(col("r.a")))?;
        assert_unchanged_with(plan, &config)
    }

    #[test]
    fn max_that_does_not_declare_itself() -> Result<()> {
        // A function registered as `max` that leaves `is_descending` unset may
        // order values differently from `<`.
        let plan = join(JoinType::LeftSemi, col("l.a").lt(col("r.a")))?;
        let max = Arc::new(AggregateUDF::from(TestMax::new(None, None)));
        assert_unchanged_with(plan, &config(true, vec![max, min_udaf()]))
    }

    #[test]
    fn max_that_returns_another_type() -> Result<()> {
        // The comparison was typed against the `UInt32` key.
        let plan = join(JoinType::LeftSemi, col("l.a").lt(col("r.a")))?;
        let max = TestMax::new(Some(true), Some(DataType::Int64));
        let max = Arc::new(AggregateUDF::from(max));
        assert_unchanged_with(plan, &config(true, vec![max, min_udaf()]))
    }

    /// A function named `max` with the given `is_descending`, returning
    /// `return_type` or else its argument's type.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TestMax {
        signature: Signature,
        is_descending: Option<bool>,
        return_type: Option<DataType>,
    }

    impl TestMax {
        fn new(is_descending: Option<bool>, return_type: Option<DataType>) -> Self {
            Self {
                signature: Signature::user_defined(Volatility::Immutable),
                is_descending,
                return_type,
            }
        }
    }

    impl AggregateUDFImpl for TestMax {
        fn name(&self) -> &str {
            "max"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
            Ok(arg_types.to_vec())
        }

        fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
            Ok(self
                .return_type
                .clone()
                .unwrap_or_else(|| arg_types[0].clone()))
        }

        fn is_descending(&self) -> Option<bool> {
            self.is_descending
        }

        fn accumulator(
            &self,
            _acc_args: AccumulatorArgs,
        ) -> Result<Box<dyn Accumulator>> {
            unimplemented!("not needed for this test")
        }
    }

    #[test]
    fn non_existence_join_types() -> Result<()> {
        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Full,
            JoinType::RightSemi,
            JoinType::RightAnti,
            JoinType::RightMark,
        ] {
            assert_unchanged(join(join_type, col("l.a").lt(col("r.a")))?)?;
        }
        Ok(())
    }

    #[test]
    fn equi_join_keys() -> Result<()> {
        let plan = LogicalPlanBuilder::from(test_table_scan_with_name("l")?)
            .join_detailed(
                test_table_scan_with_name("r")?,
                JoinType::LeftSemi,
                (vec!["l.b"], vec!["r.b"]),
                Some(col("l.a").lt(col("r.a"))),
                datafusion_common::NullEquality::NullEqualsNothing,
            )?
            .build()?;
        assert_unchanged(plan)
    }

    #[test]
    fn fallible_filter_expressions() -> Result<()> {
        // The join may never evaluate these on a row the rewrite evaluates them on.
        let lt = col("l.a").lt(col("r.a"));
        for filter in [
            (col("l.a") + lit(1u32)).lt(col("r.a")),
            col("l.a").lt(col("r.a") / col("r.b")),
            cast(col("l.a"), DataType::UInt8).lt(cast(col("r.a"), DataType::UInt8)),
            (col("l.b") / lit(2u32)).eq(lit(0u32)).and(lt.clone()),
            lt.clone().and((lit(10u32) / col("r.b")).gt(lit(0u32))),
            lt.clone().and(
                (lit(10u32) / col("r.b")).in_list(vec![lit(1u32), lit(2u32)], false),
            ),
            lt.clone()
                .and(col("r.b").in_list(vec![lit(1u32), lit(10u32) / col("r.b")], false)),
            lt.and(try_cast(col("r.b"), DataType::Utf8).not_eq(lit(""))),
        ] {
            assert_unchanged(join(JoinType::LeftSemi, filter)?)?;
        }
        Ok(())
    }

    #[test]
    fn recursive_term_not_rewritten() -> Result<()> {
        // `r` in the recursive term stands in for a work table whose source
        // reports `TableType::Base`, as a `ContextProvider` may implement it.
        let semi = join(JoinType::LeftSemi, col("l.a").lt(col("r.a")))?;
        let plan = LogicalPlanBuilder::from(semi.clone())
            .to_recursive_query("t".to_string(), semi, false)?
            .build()?;
        insta::assert_snapshot!(rewrite(plan)?.data, @"
        RecursiveQuery: is_distinct=false
          Filter: l.a < (<subquery>)
            Subquery:
              Subquery: __existence_sq_1
                Aggregate: groupBy=[[]], aggr=[[max(r.a)]]
                  TableScan: r
            TableScan: l
          LeftSemi Join:  Filter: l.a < r.a
            TableScan: l
            TableScan: r
        ");
        Ok(())
    }

    #[test]
    fn join_inside_a_scalar_subquery() -> Result<()> {
        let semi = join(JoinType::LeftSemi, col("l.a").lt(col("r.a")))?;
        let subquery = LogicalPlanBuilder::from(semi)
            .aggregate(Vec::<Expr>::new(), vec![max_udaf().call(vec![col("l.a")])])?
            .build()?;
        let plan = LogicalPlanBuilder::from(test_table_scan_with_name("s")?)
            .filter(col("s.a").lt(scalar_subquery(Arc::new(subquery))))?
            .build()?;
        insta::assert_snapshot!(rewrite(plan)?.data, @"
        Filter: s.a < (<subquery>)
          Subquery:
            Aggregate: groupBy=[[]], aggr=[[max(l.a)]]
              Filter: l.a < (<subquery>)
                Subquery:
                  Subquery: __existence_sq_1
                    Aggregate: groupBy=[[]], aggr=[[max(r.a)]]
                      TableScan: r
                TableScan: l
          TableScan: s
        ");
        Ok(())
    }

    #[test]
    #[cfg(feature = "recursive_protection")]
    fn deep_plan_does_not_overflow_the_stack() -> Result<()> {
        let mut plan = join(JoinType::LeftSemi, col("l.a").lt(col("r.a")))?;
        for _ in 0..1000 {
            plan = LogicalPlanBuilder::from(plan)
                .filter(col("l.b").gt(lit(0u32)))?
                .build()?;
        }
        assert!(rewrite(plan)?.transformed);
        Ok(())
    }

    #[test]
    fn scan_of_a_table_without_a_dfschema() -> Result<()> {
        // The scan projects only `b`, so it plans, but the whole table, with
        // two fields named `a`, has no `DFSchema` to type its filter against.
        let schema = Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::UInt32, false),
        ]);
        let filter = col("r.b").gt(lit(5u32));
        let right =
            table_scan_with_filters(Some("r"), &schema, Some(vec![2]), vec![filter])?
                .build()?;
        let plan = LogicalPlanBuilder::from(test_table_scan_with_name("l")?)
            .join_on(right, JoinType::LeftSemi, vec![col("l.a").lt(col("r.b"))])?
            .build()?;
        assert_unchanged(plan)
    }

    #[test]
    fn fallible_inner_plan() -> Result<()> {
        // A filter on `r` alone that may fail, also below an alias, and a node
        // other than a scan, filter, projection or alias.
        let filtered = LogicalPlanBuilder::from(test_table_scan_with_name("r")?)
            .filter((lit(10u32) / col("r.b")).gt(lit(0u32)))?
            .build()?;
        let aliased = LogicalPlanBuilder::from(filtered.clone())
            .alias("r")?
            .build()?;
        let aggregated = LogicalPlanBuilder::from(test_table_scan_with_name("r")?)
            .aggregate(vec![col("r.a")], Vec::<Expr>::new())?
            .build()?;
        for right in [filtered, aliased, aggregated] {
            let plan = LogicalPlanBuilder::from(test_table_scan_with_name("l")?)
                .join_on(right, JoinType::LeftSemi, vec![col("l.a").lt(col("r.a"))])?
                .build()?;
            assert_unchanged(plan)?;
        }
        Ok(())
    }

    #[test]
    fn fallible_scan_filter() -> Result<()> {
        let filter = (lit(10u32) / col("r.b")).gt(lit(0u32));
        assert_unchanged(semi_join_on_filtered_scan(filter)?)
    }

    #[test]
    fn volatile_filter() -> Result<()> {
        let volatile = ScalarUDF::from(
            PlacementTestUDF::new().with_volatility(Volatility::Volatile),
        );
        let filter = col("l.a").lt(volatile.call(vec![col("r.a")]));
        assert_unchanged(join(JoinType::LeftSemi, filter)?)
    }

    #[test]
    fn outer_reference_in_filter() -> Result<()> {
        let filter = col("l.a")
            .lt(col("r.a"))
            .and(col("r.b").eq(out_ref_col(DataType::UInt32, "outer.b")));
        assert_unchanged(join(JoinType::LeftSemi, filter)?)
    }

    #[test]
    fn outer_reference_in_inner_plan() -> Result<()> {
        // The new scalar subquery would be correlated with the enclosing query.
        let right = LogicalPlanBuilder::from(test_table_scan_with_name("r")?)
            .filter(col("r.b").eq(out_ref_col(DataType::UInt32, "outer.b")))?
            .build()?;
        let plan = LogicalPlanBuilder::from(test_table_scan_with_name("l")?)
            .join_on(right, JoinType::LeftSemi, vec![col("l.a").lt(col("r.a"))])?
            .build()?;
        assert_unchanged(plan)
    }

    #[test]
    fn subquery_in_filter() -> Result<()> {
        let subquery = LogicalPlanBuilder::from(test_table_scan_with_name("s")?)
            .project(vec![col("s.a")])?
            .build()?;
        let filter = col("l.a")
            .lt(col("r.a"))
            .and(in_subquery(col("r.b"), Arc::new(subquery)));
        assert_unchanged(join(JoinType::LeftSemi, filter)?)
    }

    #[test]
    fn key_types_not_rewritten() -> Result<()> {
        let element = Arc::new(Field::new_list_field(DataType::UInt32, true));
        let struct_fields = Fields::from(vec![Field::new("x", DataType::UInt32, true)]);
        for data_type in [
            // `min`/`max` and the comparison disagree on where a NULL element
            // or field sorts.
            DataType::List(Arc::clone(&element)),
            DataType::LargeList(Arc::clone(&element)),
            DataType::FixedSizeList(Arc::clone(&element), 1),
            DataType::ListView(Arc::clone(&element)),
            DataType::Struct(struct_fields),
            DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::List(Arc::clone(&element))),
            ),
            // Statistics may leave out NaN.
            DataType::Float16,
            DataType::Float32,
            DataType::Float64,
            // `min`/`max` coerce these to their value type, which this rule,
            // running after the analyzer, would not do.
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int64)),
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", DataType::Int32, true)),
            ),
        ] {
            assert_unchanged(semi_join_on_key(data_type)?)?;
        }
        Ok(())
    }
}
