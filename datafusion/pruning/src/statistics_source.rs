// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::collections::HashSet;
use std::fmt::Debug;
use std::sync::Arc;

use arrow::array::ArrayRef;
use datafusion_common::pruning::PruningStatistics;
use datafusion_common::{Column, ScalarValue};
use datafusion_physical_expr::expressions as phys_expr;
use datafusion_physical_plan::PhysicalExpr;

use arrow::datatypes::{DataType, SchemaRef};

use crate::{RequiredColumns, UnhandledPredicateHook};

/// A standard container-level statistic requested by [`PruningPredicate`](crate::PruningPredicate)
/// from a [`PruningStatistics`] source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StandardStatistic<K = Column> {
    /// Conservative lower bound of all non-null values of `K` in each container.
    Min(K),
    /// Conservative upper bound of all non-null values of `K` in each container.
    Max(K),
    /// Number of null values of `K` in each container.
    NullCount(K),
    /// Total number of rows in each container.
    RowCount,
    /// Value containment check for `K` against a set of literals (for example,
    /// a Parquet Bloom filter).
    Contained(K, Arc<HashSet<ScalarValue>>),
}

impl<K> StandardStatistic<K> {
    /// Returns the expression key that this statistic describes, or `None` for
    /// container-level statistics such as [`Self::RowCount`].
    pub fn key(&self) -> Option<&K> {
        match self {
            Self::Min(key)
            | Self::Max(key)
            | Self::NullCount(key)
            | Self::Contained(key, _) => Some(key),
            Self::RowCount => None,
        }
    }
}

/// Provides container-level statistics arrays for a [`PruningPredicate<S>`](crate::PruningPredicate).
///
/// Every [`PruningStatistics<K>`] automatically implements
/// `StatisticsProvider<StandardStatistic<K>>`. Custom sources with their own
/// statistic descriptor `S` can implement this trait directly.
pub trait StatisticsProvider<S> {
    /// Returns the number of containers being pruned.
    fn container_count(&self) -> usize;

    /// Returns an array with one entry per container for `stat`, or `None` if
    /// the statistic is not available.
    fn statistic(&self, stat: &S) -> Option<ArrayRef>;
}

impl<K, T: PruningStatistics<K> + ?Sized> StatisticsProvider<StandardStatistic<K>> for T {
    fn container_count(&self) -> usize {
        PruningStatistics::<K>::num_containers(self)
    }

    fn statistic(&self, stat: &StandardStatistic<K>) -> Option<ArrayRef> {
        match stat {
            StandardStatistic::Min(key) => self.min_values(key),
            StandardStatistic::Max(key) => self.max_values(key),
            StandardStatistic::NullCount(key) => self.null_counts(key),
            StandardStatistic::RowCount => self.row_counts(),
            StandardStatistic::Contained(key, values) => self
                .contained(key, values)
                .map(|arr| Arc::new(arr) as ArrayRef),
        }
    }
}

/// The answer of a [`StatisticsResolver`] for one leaf of a predicate.
///
/// Both expressions read the statistics batch. They reference statistics that
/// the resolver registered with [`ResolveContext::register`] or with the
/// helpers in [`standard`](crate::standard) and [`bloom`](crate::bloom).
///
/// | Field       | TRUE or NULL for a container                | FALSE for a container                 |
/// |-------------|---------------------------------------------|---------------------------------------|
/// | `may_match` | some row may satisfy the leaf               | no row satisfies the leaf             |
/// | `all_match` | every row satisfies the leaf (TRUE only)    | some row may not satisfy the leaf     |
///
/// The builder uses `all_match` for `NOT leaf`: `NOT leaf` may match unless
/// every row satisfies `leaf`. If `all_match` is `None`, the builder treats
/// `NOT leaf` as unknown and keeps every container.
#[derive(Debug, Clone)]
pub struct Resolved {
    /// FALSE only if no row of the container satisfies the leaf.
    pub may_match: Arc<dyn PhysicalExpr>,
    /// TRUE only if every row of the container satisfies the leaf.
    pub all_match: Option<Arc<dyn PhysicalExpr>>,
}

impl Resolved {
    /// A leaf that the resolver can only prune positively.
    pub fn may_match(may_match: Arc<dyn PhysicalExpr>) -> Self {
        Self {
            may_match,
            all_match: None,
        }
    }
}

/// What a [`StatisticsResolver`] gets for one leaf: the statistics registry
/// and the settings of the build.
pub struct ResolveContext<'a, S> {
    pub(crate) schema: &'a SchemaRef,
    pub(crate) max_in_list_size: usize,
    pub(crate) unhandled_hook: &'a Arc<dyn UnhandledPredicateHook>,
    pub(crate) stats: &'a mut RequiredColumns<S>,
    pub(crate) filter_semantics_only: &'a mut bool,
}

impl<S> ResolveContext<'_, S> {
    /// The schema of the predicate.
    pub fn schema(&self) -> &SchemaRef {
        self.schema
    }

    /// The statistics that the predicate reads so far.
    pub fn stats(&mut self) -> &mut RequiredColumns<S> {
        self.stats
    }

    /// Registers a statistic and returns the column that holds it in the
    /// statistics batch. See [`RequiredColumns::register`].
    pub fn register(
        &mut self,
        stat: S,
        name: impl Into<String>,
        data_type: DataType,
    ) -> Arc<dyn PhysicalExpr>
    where
        S: PartialEq,
    {
        self.stats.register(stat, name, data_type)
    }

    /// Returns the expression for a part of a leaf that has no statistics.
    /// It is `true` unless a [`PredicateRewriter`](crate::PredicateRewriter)
    /// sets another hook.
    pub fn unknown(&self, expr: &Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
        self.unhandled_hook.handle(expr)
    }

    /// Marks the predicate as unable to prove a full match by inversion.
    /// Call this when `may_match` relies on the filter semantics that a NULL
    /// row does not pass.
    pub fn set_filter_semantics_only(&mut self) {
        *self.filter_semantics_only = true;
    }
}

/// Rewrites the leaves of a predicate in terms of container statistics.
///
/// [`PruningPredicateBuilder`](crate::PruningPredicateBuilder) keeps the
/// `AND`, `OR`, `NOT` and boolean `CASE` structure of the predicate. It asks
/// the resolver about every other node, and about each `NOT` node before it
/// uses `all_match` of the child. A leaf with no answer is unknown, and the
/// builder replaces it with `true` at that depth.
///
/// A resolver composes the helpers of [`standard`](crate::standard) and
/// [`bloom`](crate::bloom), or registers its own statistics. So the same
/// function can be a predicate in one leaf, and the operand of `IS NULL` in
/// another leaf, with different statistics.
///
/// | Resolver           | Leaves                                        |
/// |--------------------|-----------------------------------------------|
/// | [`ColumnResolver`] | [`standard::resolve`](crate::standard::resolve) with column keys |
/// | Your own           | What `resolve` accepts                        |
pub trait StatisticsResolver {
    /// Names the statistics of one operand for the standard statistics.
    type Key: Clone + Debug + PartialEq;

    /// The statistic descriptor stored in [`PruningPredicate<Self::Stat>`](crate::PruningPredicate)
    /// and passed back to [`StatisticsProvider<Self::Stat>`] during pruning.
    type Stat: Clone + Debug + PartialEq;

    /// Rewrites one leaf of the predicate, or returns `None` if the leaf is
    /// unknown.
    fn resolve(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        ctx: &mut ResolveContext<'_, Self::Stat>,
    ) -> Option<Resolved>;

    /// Returns the key of an operand whose standard statistics exist.
    ///
    /// The builder does not use this to rewrite leaves. It uses it only for
    /// [`PruningPredicate::literal_guarantees`](crate::PruningPredicate::literal_guarantees)
    /// and for the NULL terms of
    /// [`PruningPredicateBuilder::try_build_inverse`](crate::PruningPredicateBuilder::try_build_inverse).
    /// The default has no keys: no literal guarantees, and no inverse for a
    /// predicate that reads standard statistics.
    fn key(&self, _expr: &Arc<dyn PhysicalExpr>) -> Option<Self::Key> {
        None
    }

    /// Returns the descriptor of a standard statistic of an operand that
    /// [`Self::key`] names, or `None` if this resolver has no such statistic.
    ///
    /// The builder calls this only for the same two cases as [`Self::key`].
    /// The default has no standard statistics.
    fn standard(&self, _stat: StandardStatistic<Self::Key>) -> Option<Self::Stat> {
        None
    }
}

impl<R: StatisticsResolver + ?Sized> StatisticsResolver for &R {
    type Key = R::Key;
    type Stat = R::Stat;

    fn resolve(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        ctx: &mut ResolveContext<'_, Self::Stat>,
    ) -> Option<Resolved> {
        (**self).resolve(expr, ctx)
    }

    fn key(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Self::Key> {
        (**self).key(expr)
    }

    fn standard(&self, stat: StandardStatistic<Self::Key>) -> Option<Self::Stat> {
        (**self).standard(stat)
    }
}

/// The default [`StatisticsResolver`]: every column has statistics, and no
/// other expression has. Each leaf uses [`standard::resolve`](crate::standard::resolve).
///
/// The key is the [`Column`] that [`PruningStatistics`] takes. It holds
/// the name of the column, and no relation.
#[derive(Debug, Clone, Copy, Default)]
pub struct ColumnResolver;

impl ColumnResolver {
    /// The column key of `expr`, if `expr` is a column.
    pub fn column_key(expr: &Arc<dyn PhysicalExpr>) -> Option<Column> {
        expr.downcast_ref::<phys_expr::Column>()
            .map(|column| Column::from_name(column.name()))
    }
}

impl StatisticsResolver for ColumnResolver {
    type Key = Column;
    type Stat = StandardStatistic<Column>;

    fn resolve(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        ctx: &mut ResolveContext<'_, Self::Stat>,
    ) -> Option<Resolved> {
        crate::standard::resolve(expr, &Self::column_key, ctx)
    }

    fn key(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Column> {
        Self::column_key(expr)
    }

    fn standard(&self, stat: StandardStatistic<Column>) -> Option<Self::Stat> {
        Some(stat)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Guarantee;
    use crate::{PruningPredicate, PruningPredicateBuilder};
    use arrow::array::{ArrayRef, BooleanArray, Int32Array, UInt64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::ScalarValue;
    use datafusion_common::pruning::PruningStatistics;
    use datafusion_expr_common::operator::Operator;
    use std::collections::HashSet;

    /// Column `a` has the bounds `[1, 5]` and `[10, 20]`, and `contained`
    /// rules out the second container for every column.
    struct ColumnStats;

    impl PruningStatistics for ColumnStats {
        fn min_values(&self, column: &Column) -> Option<ArrayRef> {
            (column.name == "a").then(|| Arc::new(Int32Array::from(vec![1, 10])) as _)
        }
        fn max_values(&self, column: &Column) -> Option<ArrayRef> {
            (column.name == "a").then(|| Arc::new(Int32Array::from(vec![5, 20])) as _)
        }
        fn num_containers(&self) -> usize {
            2
        }
        fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
            (column.name == "a").then(|| Arc::new(UInt64Array::from(vec![3, 4])) as _)
        }
        fn row_counts(&self) -> Option<ArrayRef> {
            Some(Arc::new(UInt64Array::from(vec![100, 200])))
        }
        fn contained(
            &self,
            column: &Column,
            _values: &HashSet<ScalarValue>,
        ) -> Option<BooleanArray> {
            (column.name == "a").then(|| BooleanArray::from(vec![None, Some(false)]))
        }
    }

    fn col(name: &str, index: usize) -> Arc<dyn PhysicalExpr> {
        Arc::new(phys_expr::Column::new(name, index))
    }

    fn lit(value: i32) -> Arc<dyn PhysicalExpr> {
        phys_expr::lit(value)
    }

    fn binary(
        left: Arc<dyn PhysicalExpr>,
        op: Operator,
        right: Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn PhysicalExpr> {
        Arc::new(phys_expr::BinaryExpr::new(left, op, right))
    }

    /// The key of a sum, such as `a + b`.
    #[derive(Debug, Clone, PartialEq)]
    struct Sum;

    /// Sums have statistics. Columns have none.
    struct SumResolver;

    impl StatisticsResolver for SumResolver {
        type Key = Sum;
        type Stat = StandardStatistic<Sum>;

        fn resolve(
            &self,
            expr: &Arc<dyn PhysicalExpr>,
            ctx: &mut ResolveContext<'_, Self::Stat>,
        ) -> Option<Resolved> {
            crate::standard::resolve(expr, &|e| self.key(e), ctx)
        }

        fn key(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Sum> {
            expr.downcast_ref::<phys_expr::BinaryExpr>()
                .is_some_and(|binary| *binary.op() == Operator::Plus)
                .then_some(Sum)
        }

        fn standard(&self, stat: StandardStatistic<Sum>) -> Option<Self::Stat> {
            Some(stat)
        }
    }

    /// Two containers with these statistics for a sum, and with the
    /// statistics of [`ColumnStats`] for a column:
    ///
    /// | Container | min | max | Nulls | Rows | Bloom filter |
    /// |-----------|-----|-----|-------|------|--------------|
    /// | 0         | 1   | 3   | 0     | 5    | no value     |
    /// | 1         | 10  | 20  | 5     | 5    | unknown      |
    struct SumStats;

    impl PruningStatistics<Sum> for SumStats {
        fn min_values(&self, _sum: &Sum) -> Option<ArrayRef> {
            Some(Arc::new(Int32Array::from(vec![1, 10])))
        }
        fn max_values(&self, _sum: &Sum) -> Option<ArrayRef> {
            Some(Arc::new(Int32Array::from(vec![3, 20])))
        }
        fn num_containers(&self) -> usize {
            2
        }
        fn null_counts(&self, _sum: &Sum) -> Option<ArrayRef> {
            Some(Arc::new(UInt64Array::from(vec![0, 5])))
        }
        fn row_counts(&self) -> Option<ArrayRef> {
            Some(Arc::new(UInt64Array::from(vec![5, 5])))
        }
        fn contained(
            &self,
            _sum: &Sum,
            _values: &HashSet<ScalarValue>,
        ) -> Option<BooleanArray> {
            Some(BooleanArray::from(vec![Some(false), None]))
        }
    }

    /// The same type is also a source for the column key.
    impl PruningStatistics for SumStats {
        fn min_values(&self, column: &Column) -> Option<ArrayRef> {
            PruningStatistics::min_values(&ColumnStats, column)
        }
        fn max_values(&self, column: &Column) -> Option<ArrayRef> {
            PruningStatistics::max_values(&ColumnStats, column)
        }
        fn num_containers(&self) -> usize {
            2
        }
        fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
            PruningStatistics::null_counts(&ColumnStats, column)
        }
        fn row_counts(&self) -> Option<ArrayRef> {
            PruningStatistics::row_counts(&ColumnStats)
        }
        fn contained(
            &self,
            column: &Column,
            values: &HashSet<ScalarValue>,
        ) -> Option<BooleanArray> {
            PruningStatistics::contained(&ColumnStats, column, values)
        }
    }

    fn sum_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("c", DataType::Int32, true),
        ]))
    }

    /// `a + b`
    fn sum() -> Arc<dyn PhysicalExpr> {
        binary(col("a", 0), Operator::Plus, col("b", 1))
    }

    /// A predicate that reads the statistics of columns.
    fn column_predicate(expr: Arc<dyn PhysicalExpr>) -> PruningPredicate {
        PruningPredicateBuilder::new()
            .with_file_schema(sum_schema())
            .try_build(expr)
            .unwrap()
    }

    /// A predicate that reads the statistics of sums.
    fn sum_predicate(
        expr: Arc<dyn PhysicalExpr>,
    ) -> PruningPredicate<StandardStatistic<Sum>> {
        PruningPredicateBuilder::new()
            .with_file_schema(sum_schema())
            .with_resolver(SumResolver)
            .try_build(expr)
            .unwrap()
    }

    #[test]
    fn resolved_expression_reads_its_own_statistics() {
        let expr = binary(sum(), Operator::Gt, lit(5));
        let predicate = sum_predicate(Arc::clone(&expr));
        assert_eq!(
            predicate.predicate_expr().to_string(),
            "a@0 + b@1_null_count@1 != row_count@2 AND a@0 + b@1_max@0 > 5"
        );
        // Container 0 has max 3. Container 1 holds only nulls.
        assert_eq!(predicate.prune(&SumStats).unwrap(), [false, false]);
        let required = predicate.required_columns();
        assert!(required.exprs().all(|expr| expr == &sum()));
        assert_eq!(
            required
                .statistics()
                .filter_map(StandardStatistic::key)
                .collect::<Vec<_>>(),
            [&Sum; 2]
        );

        // By default only columns have statistics, and `a + b` is not one.
        let predicate = column_predicate(expr);
        assert!(predicate.always_true());
    }

    #[test]
    fn full_match_inverse_checks_resolved_expression_for_nulls() {
        let inverse = PruningPredicateBuilder::new()
            .with_file_schema(sum_schema())
            .with_resolver(SumResolver)
            .try_build_inverse(binary(sum(), Operator::Gt, lit(5)))
            .unwrap()
            .unwrap();
        // The null check reads the null count of `a + b`, not of a column.
        assert_eq!(
            inverse.predicate_expr().to_string(),
            "a@0 + b@1_null_count@1 != row_count@2 AND a@0 + b@1_min@0 <= 5 OR a@0 + b@1_null_count@1 > 0"
        );
        assert_eq!(
            inverse
                .required_columns()
                .statistics()
                .filter_map(StandardStatistic::key)
                .collect::<Vec<_>>(),
            [&Sum; 2]
        );
    }

    #[test]
    fn resolved_expression_null_checks() {
        let is_null: Arc<dyn PhysicalExpr> = Arc::new(phys_expr::IsNullExpr::new(sum()));
        let predicate = sum_predicate(is_null);
        assert_eq!(
            predicate.predicate_expr().to_string(),
            "a@0 + b@1_null_count@0 > 0"
        );
        assert_eq!(predicate.prune(&SumStats).unwrap(), [false, true]);

        let is_not_null: Arc<dyn PhysicalExpr> =
            Arc::new(phys_expr::IsNotNullExpr::new(sum()));
        let predicate = sum_predicate(is_not_null);
        assert_eq!(
            predicate.predicate_expr().to_string(),
            "a@0 + b@1_null_count@1 != row_count@0"
        );
        assert_eq!(predicate.prune(&SumStats).unwrap(), [true, false]);
    }

    #[test]
    fn outermost_resolved_expression_wins() {
        // `(a + b) + c` and `a + b` are both sums.
        let outer = binary(sum(), Operator::Plus, col("c", 2));
        let predicate = sum_predicate(binary(Arc::clone(&outer), Operator::Gt, lit(5)));
        assert!(
            predicate
                .required_columns()
                .exprs()
                .all(|expr| expr == &outer)
        );
    }

    #[test]
    fn rewrite_looks_inside_an_expression_that_is_not_resolved() {
        // `-(a + b) > -2` is `a + b < 2`
        let negative: Arc<dyn PhysicalExpr> =
            Arc::new(phys_expr::NegativeExpr::new(sum()));
        let predicate = sum_predicate(binary(negative, Operator::Gt, lit(-2)));
        assert_eq!(
            predicate.predicate_expr().to_string(),
            "a@0 + b@1_null_count@1 != row_count@2 AND a@0 + b@1_min@0 < 2"
        );
        assert_eq!(predicate.prune(&SumStats).unwrap(), [true, false]);
    }

    #[test]
    fn resolved_expression_literal_guarantee() {
        let expr = binary(
            binary(sum(), Operator::Eq, lit(2)),
            Operator::Or,
            binary(sum(), Operator::Eq, lit(15)),
        );
        let predicate = sum_predicate(expr);
        let guarantees = predicate.literal_guarantees();
        let [guarantee] = guarantees.as_slice() else {
            panic!("expected one guarantee");
        };
        assert_eq!(guarantee.key, Sum);
        assert_eq!(guarantee.guarantee, Guarantee::In);
        assert_eq!(
            guarantee.literals,
            HashSet::from([ScalarValue::from(2), ScalarValue::from(15)])
        );
        // The bounds keep container 0 for the value 2. `contained` rules it
        // out. Container 1 holds only nulls.
        assert_eq!(predicate.prune(&SumStats).unwrap(), [false, false]);
    }

    #[test]
    fn two_statistics_expressions_in_one_comparison_are_not_prunable() {
        let other_sum = binary(col("b", 1), Operator::Plus, col("c", 2));
        assert!(sum_predicate(binary(sum(), Operator::Gt, other_sum)).always_true());
    }

    #[test]
    fn column_without_a_key_is_not_prunable() {
        // `SumResolver` gives no key to `c`. So `c` has no statistics, and
        // it is not a constant either.
        for expr in [
            binary(col("c", 2), Operator::Gt, lit(5)),
            binary(sum(), Operator::Gt, col("c", 2)),
            binary(col("c", 2), Operator::Eq, lit(5)),
            Arc::new(phys_expr::IsNullExpr::new(col("c", 2))),
        ] {
            assert!(sum_predicate(expr).always_true());
        }
    }

    /// Reads every statistic of column `a` through the method syntax that
    /// code written for the trait without a key parameter uses.
    fn read_column_a<S: PruningStatistics + ?Sized>(stats: &S) {
        let a = Column::from_name("a");
        let values = HashSet::from([ScalarValue::from(1)]);
        let min = stats.min_values(&a).unwrap();
        assert_eq!(min.as_ref(), &Int32Array::from(vec![1, 10]));
        let max = stats.max_values(&a).unwrap();
        assert_eq!(max.as_ref(), &Int32Array::from(vec![5, 20]));
        let nulls = stats.null_counts(&a).unwrap();
        assert_eq!(nulls.as_ref(), &UInt64Array::from(vec![3, 4]));
        let rows = stats.row_counts().unwrap();
        assert_eq!(rows.as_ref(), &UInt64Array::from(vec![100, 200]));
        assert_eq!(
            stats.contained(&a, &values),
            Some(BooleanArray::from(vec![None, Some(false)]))
        );
        assert_eq!(stats.num_containers(), 2);
    }

    #[test]
    fn column_key_is_the_default() {
        // The key holds the name of the column only
        let a = ColumnResolver.key(&col("a", 7)).unwrap();
        assert_eq!(a, Column::from_name("a"));

        read_column_a(&ColumnStats);
        let boxed: Box<dyn PruningStatistics> = Box::new(ColumnStats);
        read_column_a(boxed.as_ref());
        let shared: Arc<dyn PruningStatistics + Send + Sync> = Arc::new(ColumnStats);
        read_column_a(shared.as_ref());
    }

    #[test]
    fn source_with_two_keys_needs_the_key_for_keyless_methods() {
        // `SumStats` implements the trait for two keys. A method that takes
        // a key infers the impl from it. `row_counts` and `num_containers`
        // take no key, so the caller must name the impl.
        let min = SumStats.min_values(&Sum).unwrap();
        assert_eq!(min.as_ref(), &Int32Array::from(vec![1, 10]));
        let min = SumStats.min_values(&Column::from_name("a")).unwrap();
        assert_eq!(min.as_ref(), &Int32Array::from(vec![1, 10]));
        assert_eq!(PruningStatistics::<Sum>::num_containers(&SumStats), 2);
        assert_eq!(
            <SumStats as PruningStatistics>::num_containers(&SumStats),
            2
        );
    }

    #[test]
    fn column_resolver_resolves_only_columns() {
        assert!(ColumnResolver.key(&sum()).is_none());
        assert!(ColumnResolver.key(&lit(1)).is_none());
    }

    #[test]
    fn one_source_serves_two_keys() {
        // `a > 7` reads the column statistics of `SumStats`.
        let columns = column_predicate(binary(col("a", 0), Operator::Gt, lit(7)));
        assert_eq!(columns.prune(&SumStats).unwrap(), [false, true]);
        assert_eq!(
            columns
                .prune(&ColumnStats as &dyn PruningStatistics)
                .unwrap(),
            [false, true]
        );
        // `a + b > 7` reads the sum statistics of `SumStats`.
        let sums = sum_predicate(binary(sum(), Operator::Gt, lit(7)));
        assert_eq!(sums.prune(&SumStats).unwrap(), [false, false]);
    }

    #[test]
    fn literal_guarantee_passes_the_column_key() {
        // The bounds keep the first container for `a = 3`. `contained` rules
        // out the second container.
        let predicate = column_predicate(binary(col("a", 1), Operator::Eq, lit(3)));
        let guarantees = predicate.literal_guarantees();
        let [guarantee] = guarantees.as_slice() else {
            panic!("expected one guarantee");
        };
        assert_eq!(guarantee.key, Column::from_name("a"));
        assert_eq!(predicate.literal_columns(), ["a"]);
        assert_eq!(predicate.prune(&ColumnStats).unwrap(), [true, false]);
    }
}
