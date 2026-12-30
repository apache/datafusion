// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Expression-level statistics: the provider chain and the walk over an
//! expression tree.
//!
//! This mirrors the operator level one level down:
//!
//! | operator level           | expression level                |
//! |--------------------------|---------------------------------|
//! | `StatisticsContext`      | [`SynopsisContext`]             |
//! | `StatisticsRegistry`     | [`SynopsisRegistry`]            |
//! | `StatisticsProvider`     | [`SynopsisProvider`]            |
//! | `statistics_from_inputs` | `synopsis_from_inputs`          |
//!
//! An expression implements only its own rule, in
//! [`PhysicalExpr::synopsis_from_inputs`]. The [`SynopsisContext`]
//! walks the expression tree and caches the results. The
//! [`SynopsisRegistry`] holds the custom providers, which take precedence
//! over the built-in rules.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use arrow::datatypes::{DataType, Schema};
use datafusion_common::stats::Precision;
use datafusion_common::{ColumnStatistics, ScalarValue, Statistics};
use datafusion_expr_common::interval_arithmetic::Interval;
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_expr_common::synopsis::{ExprSynopsis, SynopsisArgs};

use crate::projection::bounds_statistics;
use crate::utils::range_distinct_count;

/// Result of attempting to compute a synopsis with a [`SynopsisProvider`],
/// the expression-level counterpart of `StatisticsResult`.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "returned once per provider call and matched at once"
)]
pub enum SynopsisResult {
    /// The synopsis was computed by this provider.
    Computed(ExprSynopsis),
    /// This provider does not handle this expression; delegate to the next
    /// provider in the chain, and then to the built-in rules.
    Delegate,
}

/// A custom source of expression synopses, the expression-level counterpart
/// of `StatisticsProvider`.
///
/// A provider receives the [`SynopsisContext`], so it can compute
/// sub-expressions through the whole chain, including the other providers,
/// in the same way as the built-in rules.
pub trait SynopsisProvider: Debug + Send + Sync {
    /// Returns the synopsis of `expr`, or [`SynopsisResult::Delegate`] to
    /// leave `expr` to the next provider and then to the built-in rules.
    fn compute_synopsis(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        ctx: &SynopsisContext,
    ) -> SynopsisResult;
}

/// An ordered chain of [`SynopsisProvider`]s, the expression-level
/// counterpart of `StatisticsRegistry`.
///
/// The registry holds no per-walk state, so one registry can serve many
/// contexts. Providers are asked in order, and the first one that returns
/// [`SynopsisResult::Computed`] supplies the synopsis.
#[derive(Debug, Default, Clone)]
pub struct SynopsisRegistry {
    providers: Vec<Arc<dyn SynopsisProvider>>,
}

impl SynopsisRegistry {
    /// Creates a new empty registry.
    pub const fn new() -> Self {
        Self {
            providers: Vec::new(),
        }
    }

    /// Creates a registry with the given provider chain, in priority order
    /// (first match wins).
    pub fn with_providers(providers: Vec<Arc<dyn SynopsisProvider>>) -> Self {
        Self { providers }
    }

    /// Register a provider at the front of the chain (higher priority).
    pub fn register(&mut self, provider: Arc<dyn SynopsisProvider>) {
        self.providers.insert(0, provider);
    }

    /// Returns the current provider chain.
    pub fn providers(&self) -> &[Arc<dyn SynopsisProvider>] {
        &self.providers
    }
}

/// An empty registry for [`SynopsisContext::new`]. The context borrows its
/// registry, so the registry must outlive it.
static EMPTY: SynopsisRegistry = SynopsisRegistry {
    providers: Vec::new(),
};

/// One cache entry: the computed synopsis, or `None` while computation of the
/// same expression is still in progress (the re-entrancy guard) or when
/// nothing computed it.
type CacheEntry = Option<ExprSynopsis>;

/// Walks an expression tree and caches the synopsis of each expression, the
/// expression-level counterpart of `StatisticsContext`.
///
/// The cache is keyed by the expression itself, through the `DynEq` and
/// `DynHash` bounds of `PhysicalExpr`, so two structurally equal
/// sub-expressions share one entry even when they are separate allocations.
/// Hashing a key walks its sub-tree.
#[derive(Debug)]
pub struct SynopsisContext<'a> {
    args: SynopsisArgs<'a>,
    registry: &'a SynopsisRegistry,
    cache: RefCell<HashMap<Arc<dyn PhysicalExpr>, CacheEntry>>,
}

impl<'a> SynopsisContext<'a> {
    /// Creates a context with no registered providers, so every expression
    /// is computed through the built-in rules.
    pub fn new(input_stats: &'a Statistics, input_schema: &'a Schema) -> Self {
        Self::new_with_registry(input_stats, input_schema, &EMPTY)
    }

    /// Creates a context whose walk consults `registry`'s provider chain
    /// before falling back to the built-in rules.
    pub fn new_with_registry(
        input_stats: &'a Statistics,
        input_schema: &'a Schema,
        registry: &'a SynopsisRegistry,
    ) -> Self {
        Self {
            args: SynopsisArgs::new(input_stats, input_schema),
            registry,
            cache: RefCell::new(HashMap::new()),
        }
    }

    /// The arguments every expression in this walk is computed against, the
    /// same ones the built-in rules see.
    pub fn args(&self) -> &SynopsisArgs<'a> {
        &self.args
    }

    /// Computes the synopsis of `expr`, caching it by structural expression
    /// identity.
    ///
    /// The registered providers are asked first, and the first answer is the
    /// result. Otherwise the built-in estimate applies: the expression's own
    /// rule on the synopses of its children, which are computed in the same
    /// way. A missing range comes from `evaluate_bounds` on the children's
    /// ranges, for a provider's answer too.
    pub fn compute(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<ExprSynopsis> {
        // The borrow ends here, before any recursive call.
        if let Some(cached) = self.cache.borrow().get(expr) {
            return cached.clone();
        }

        // Insert `None` first, so a provider that asks for this same expression
        // receives `None` instead of recursing indefinitely.
        self.cache.borrow_mut().insert(Arc::clone(expr), None);

        // This fails only if the context was created with the wrong schema.
        let Ok(data_type) = expr.data_type(self.args.input_schema()) else {
            return None;
        };

        let mut result = self
            .provider_answer(expr, &data_type)
            .map(|synopsis| self.fill_missing_range(expr, &data_type, synopsis));
        if result.is_none() {
            result = self.compute_from_children(expr, &data_type);
        }
        if let Some(synopsis) = result.as_mut() {
            self.fill_missing_distinct_count(synopsis);
        }

        self.cache
            .borrow_mut()
            .insert(Arc::clone(expr), result.clone());
        result
    }

    fn provider_answer(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        data_type: &DataType,
    ) -> Option<ExprSynopsis> {
        self.registry.providers.iter().find_map(|p| {
            match p.compute_synopsis(expr, self) {
                SynopsisResult::Computed(synopsis) => {
                    let conformed = conform(synopsis, data_type);
                    if conformed.is_none() {
                        log::debug!(
                            "ignoring {p:?}: selectivity on non-Boolean expression {expr}"
                        );
                    }
                    conformed
                }
                SynopsisResult::Delegate => None,
            }
        })
    }

    /// Computes `expr` by computing its children through the full chain,
    /// applying `expr`'s own rule to their synopses, and filling a missing
    /// range from their ranges.
    fn compute_from_children(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        data_type: &DataType,
    ) -> Option<ExprSynopsis> {
        let children = expr.children();
        let child_synopses: Vec<Option<ExprSynopsis>> =
            children.iter().copied().map(|c| self.compute(c)).collect();

        // A child with no synopsis is passed to the rule as an unknown
        // synopsis of its type, so the rule can still use what the other
        // children know (for example, `AND` with one known side). The rule
        // is skipped only when a child's type cannot be computed.
        let computed: Option<Vec<ExprSynopsis>> = children
            .iter()
            .zip(&child_synopses)
            .map(|(child, synopsis)| match synopsis {
                Some(synopsis) => Some(synopsis.clone()),
                None => child
                    .data_type(self.args.input_schema())
                    .ok()
                    .map(ExprSynopsis::unknown),
            })
            .collect();
        let synopsis = computed.and_then(|computed| {
            expr.synopsis_from_inputs(&self.args, &computed)
                .and_then(|s| conform(s, data_type))
        });

        // Leaves (no children) keep their own min/max, set by the `Column` and
        // `Literal` rules.
        if children.is_empty() {
            return synopsis;
        }
        self.merge_evaluated_range(expr, &child_synopses, data_type, synopsis)
    }

    /// Bounds the distinct count by the number of values in the range, or in
    /// the type for a Boolean. A missing distinct count becomes that number
    /// when it is below the input row count: a larger number says nothing
    /// new, since there is at most one value per row.
    fn fill_missing_distinct_count(&self, synopsis: &mut ExprSynopsis) {
        let cardinality = range_distinct_count(&synopsis.column).or_else(|| {
            (synopsis.data_type == DataType::Boolean)
                .then(|| {
                    Interval::make_unbounded(&DataType::Boolean)
                        .ok()?
                        .cardinality()
                })
                .flatten()
                .and_then(|count| usize::try_from(count).ok())
        });
        let Some(cardinality) = cardinality else {
            return;
        };
        if let Some(&ndv) = synopsis.column.distinct_count.get_value() {
            if cardinality < ndv {
                synopsis.column.distinct_count = Precision::Inexact(cardinality);
            }
            return;
        }
        let Some(&rows) = self.args.input_stats().num_rows.get_value() else {
            return;
        };
        if cardinality < rows {
            synopsis.column.distinct_count = Precision::Inexact(cardinality);
        }
    }

    /// Fills a missing range of a provider's answer for a non-leaf `expr`,
    /// computing its children only when needed.
    fn fill_missing_range(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        data_type: &DataType,
        synopsis: ExprSynopsis,
    ) -> ExprSynopsis {
        let children = expr.children();
        let has_range = synopsis.column.min_value != Precision::Absent
            && synopsis.column.max_value != Precision::Absent;
        if children.is_empty() || has_range {
            return synopsis;
        }
        let child_synopses: Vec<Option<ExprSynopsis>> =
            children.iter().map(|child| self.compute(child)).collect();
        self.merge_evaluated_range(
            expr,
            &child_synopses,
            data_type,
            Some(synopsis.clone()),
        )
        .unwrap_or(synopsis)
    }

    /// Computes `expr`'s range from its children's ranges with
    /// [`bounds_statistics`], as a projection does, and fills the missing
    /// min/max of `synopsis`, creating one that carries only the range when
    /// `synopsis` is `None`.
    fn merge_evaluated_range(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        child_synopses: &[Option<ExprSynopsis>],
        data_type: &DataType,
        synopsis: Option<ExprSynopsis>,
    ) -> Option<ExprSynopsis> {
        let child_stats: Vec<ColumnStatistics> = child_synopses
            .iter()
            .map(|child| {
                child
                    .as_ref()
                    .map_or_else(ColumnStatistics::new_unknown, |child| {
                        child.column.clone()
                    })
            })
            .collect();
        let bounds = bounds_statistics(expr.as_ref(), &child_stats);
        let has_type = |bound: &Precision<ScalarValue>| {
            bound
                .get_value()
                .is_some_and(|value| value.data_type() == *data_type)
        };
        if !has_type(&bounds.min_value) || !has_type(&bounds.max_value) {
            return synopsis;
        }
        let mut synopsis =
            synopsis.unwrap_or_else(|| ExprSynopsis::unknown(data_type.clone()));
        if synopsis.column.min_value == Precision::Absent {
            synopsis.column.min_value = bounds.min_value;
        }
        if synopsis.column.max_value == Precision::Absent {
            synopsis.column.max_value = bounds.max_value;
        }
        Some(synopsis)
    }
}

/// Sets the synopsis type from the schema, whatever the provider or rule
/// declared, and rejects a selectivity on a non-Boolean expression, where it
/// has no meaning.
fn conform(mut synopsis: ExprSynopsis, data_type: &DataType) -> Option<ExprSynopsis> {
    synopsis.data_type = data_type.clone();
    (synopsis.selectivity.is_none() || *data_type == DataType::Boolean)
        .then_some(synopsis)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expressions::{BinaryExpr, CastExpr, Column, lit};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::stats::Precision;
    use datafusion_common::{ColumnStatistics, ScalarValue};
    use datafusion_expr::Operator;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn cs(ndv: usize, min: f64, max: f64) -> ColumnStatistics {
        ColumnStatistics {
            distinct_count: Precision::Exact(ndv),
            min_value: Precision::Exact(ScalarValue::Float64(Some(min))),
            max_value: Precision::Exact(ScalarValue::Float64(Some(max))),
            ..ColumnStatistics::new_unknown()
        }
    }

    /// One column of the given type, with the given NDV, plus the schema it
    /// is defined against.
    fn one_col_stats(ndv: usize, data_type: DataType) -> (Statistics, Schema) {
        let stats = Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Absent,
            column_statistics: vec![cs(ndv, 0.0, 100.0)],
        };
        let schema = Schema::new(vec![Field::new("col0", data_type, true)]);
        (stats, schema)
    }

    #[test]
    fn column_leaf_is_computed_and_structurally_equal_subexpressions_share_a_cache_entry()
    {
        let (stats, schema) = one_col_stats(7, DataType::Float64);
        let counter = Arc::new(AtomicUsize::new(0));
        let registry = SynopsisRegistry::with_providers(vec![Arc::new(
            CountComputations(Arc::clone(&counter)),
        )]);
        let ctx = SynopsisContext::new_with_registry(&stats, &schema, &registry);

        let x: Arc<dyn PhysicalExpr> = Arc::new(Column::new("x", 0));
        assert_eq!(
            ctx.compute(&x).and_then(|s| s.ndv()),
            Some(7),
            "a leaf Column's synopsis comes from the input statistics"
        );

        // Two separate allocations with identical structure.
        let build = || -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("x", 0)),
                Operator::Plus,
                lit(1.0_f64),
            ))
        };
        let first = build();
        let second = build();

        ctx.compute(&first);
        let after_first = counter.load(Ordering::Relaxed);
        assert!(after_first > 0, "the first computation consults the chain");

        ctx.compute(&second);
        assert_eq!(
            counter.load(Ordering::Relaxed),
            after_first,
            "the structurally equal expression is served from the cache"
        );
    }

    /// Counts how many expressions reach the provider chain, which happens only
    /// on a cache miss.
    #[derive(Debug)]
    struct CountComputations(Arc<AtomicUsize>);

    impl SynopsisProvider for CountComputations {
        fn compute_synopsis(
            &self,
            _expr: &Arc<dyn PhysicalExpr>,
            _ctx: &SynopsisContext,
        ) -> SynopsisResult {
            self.0.fetch_add(1, Ordering::Relaxed);
            SynopsisResult::Delegate
        }
    }

    #[test]
    fn injective_ndv_rule_through_nested_expression_type_aware_and_unknown_fallback() {
        let (float_stats, float_schema) = one_col_stats(42, DataType::Float64);
        let float_ctx = SynopsisContext::new(&float_stats, &float_schema);

        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let a_plus_1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::clone(&a),
            Operator::Plus,
            lit(1.0_f64),
        ));
        let nested: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(a_plus_1, Operator::Minus, lit(2.0_f64)));
        assert_eq!(
            float_ctx.compute(&nested).map(|s| s.column.distinct_count),
            Some(Precision::Inexact(42)),
            "the count carries through both operators, inexact for a floating \
             point column"
        );

        let a_mod_5: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(a, Operator::Modulo, lit(5.0_f64)));
        assert!(
            float_ctx.compute(&a_mod_5).is_none(),
            "Modulo has no rule, so it has an unknown synopsis even though both \
             operands are known"
        );

        let (int_stats, int_schema) = one_col_stats(42, DataType::Int64);
        let int_ctx = SynopsisContext::new(&int_stats, &int_schema);
        let b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 0));
        let b_plus_1: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(b, Operator::Plus, lit(1_i64)));
        assert_eq!(
            int_ctx.compute(&b_plus_1).map(|s| s.column.distinct_count),
            Some(Precision::Exact(42)),
            "the count carries through unchanged, exact for an integer column"
        );

        let b_plus_float: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("b", 0)),
            Operator::Plus,
            lit(1.0_f64),
        ));
        assert_eq!(
            int_ctx
                .compute(&b_plus_float)
                .map(|s| s.column.distinct_count),
            Some(Precision::Inexact(42)),
            "an integer operand with a floating point result is inexact"
        );
    }

    // Adding a non-NULL constant is NULL exactly where the other operand is,
    // so the result keeps that operand's null count.
    #[test]
    fn adding_a_constant_keeps_the_null_count() {
        let (mut stats, schema) = one_col_stats(42, DataType::Int64);
        stats.column_statistics[0].null_count = Precision::Exact(3);
        let ctx = SynopsisContext::new(&stats, &schema);
        let b_plus_1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("b", 0)),
            Operator::Plus,
            lit(1_i64),
        ));
        assert_eq!(
            ctx.compute(&b_plus_1).map(|s| s.column.null_count),
            Some(Precision::Exact(3))
        );
    }

    // A NULL constant makes every result NULL, so the result has no distinct
    // value and one NULL per row.
    #[test]
    fn adding_a_null_constant_is_all_null() {
        let (stats, schema) = one_col_stats(42, DataType::Int64);
        let ctx = SynopsisContext::new(&stats, &schema);
        let b_plus_null: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("b", 0)),
            Operator::Plus,
            lit(ScalarValue::Int64(None)),
        ));
        let column = ctx.compute(&b_plus_null).unwrap().column;
        assert_eq!(column.distinct_count, Precision::Exact(0));
        assert_eq!(column.null_count, Precision::Exact(100));
    }

    /// Overrides any binary expression, so the built-in rule for it is bypassed.
    #[derive(Debug)]
    struct OverrideBinary {
        ndv: usize,
    }

    impl SynopsisProvider for OverrideBinary {
        fn compute_synopsis(
            &self,
            expr: &Arc<dyn PhysicalExpr>,
            _ctx: &SynopsisContext,
        ) -> SynopsisResult {
            let Some(_) = expr.downcast_ref::<BinaryExpr>() else {
                return SynopsisResult::Delegate;
            };
            SynopsisResult::Computed(ExprSynopsis::from_column(
                ColumnStatistics {
                    distinct_count: Precision::Exact(self.ndv),
                    ..ColumnStatistics::new_unknown()
                },
                DataType::Float64,
            ))
        }
    }

    /// Asks the context for its own expression.
    #[derive(Debug)]
    struct AsksForItself;

    impl SynopsisProvider for AsksForItself {
        fn compute_synopsis(
            &self,
            expr: &Arc<dyn PhysicalExpr>,
            ctx: &SynopsisContext,
        ) -> SynopsisResult {
            match ctx.compute(expr) {
                Some(synopsis) => SynopsisResult::Computed(synopsis),
                None => SynopsisResult::Delegate,
            }
        }
    }

    // The provider receives `None` for its own expression, so the built-in rule
    // supplies the synopsis.
    #[test]
    fn provider_computing_its_own_expression_terminates() {
        let (stats, schema) = one_col_stats(42, DataType::Float64);
        let registry = SynopsisRegistry::with_providers(vec![Arc::new(AsksForItself)]);
        let ctx = SynopsisContext::new_with_registry(&stats, &schema, &registry);

        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        assert_eq!(ctx.compute(&a).and_then(|s| s.ndv()), Some(42));
    }

    /// Supplies correct statistics with the wrong data type.
    #[derive(Debug)]
    struct MislabelledColumn;

    impl SynopsisProvider for MislabelledColumn {
        fn compute_synopsis(
            &self,
            expr: &Arc<dyn PhysicalExpr>,
            _ctx: &SynopsisContext,
        ) -> SynopsisResult {
            let Some(_) = expr.downcast_ref::<Column>() else {
                return SynopsisResult::Delegate;
            };
            SynopsisResult::Computed(ExprSynopsis::from_column(
                ColumnStatistics {
                    distinct_count: Precision::Exact(7),
                    ..ColumnStatistics::new_unknown()
                },
                DataType::Utf8,
            ))
        }
    }

    #[test]
    fn synopsis_type_follows_the_input_schema() {
        let (stats, schema) = one_col_stats(42, DataType::Float64);
        let registry =
            SynopsisRegistry::with_providers(vec![Arc::new(MislabelledColumn)]);
        let ctx = SynopsisContext::new_with_registry(&stats, &schema, &registry);

        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let synopsis = ctx.compute(&a).expect("the provider supplies a synopsis");
        assert_eq!(synopsis.data_type, DataType::Float64);
        assert_eq!(
            synopsis.ndv(),
            Some(7),
            "the provider's statistics are kept"
        );
    }

    /// Sets a selectivity on any column and declares the synopsis Boolean.
    #[derive(Debug)]
    struct SelectivityOnAnyColumn;

    impl SynopsisProvider for SelectivityOnAnyColumn {
        fn compute_synopsis(
            &self,
            expr: &Arc<dyn PhysicalExpr>,
            _ctx: &SynopsisContext,
        ) -> SynopsisResult {
            let Some(_) = expr.downcast_ref::<Column>() else {
                return SynopsisResult::Delegate;
            };
            SynopsisResult::Computed(ExprSynopsis {
                selectivity: Some(0.5),
                ..ExprSynopsis::unknown(DataType::Boolean)
            })
        }
    }

    #[test]
    fn selectivity_on_non_boolean_expression_is_rejected() {
        let (stats, schema) = one_col_stats(42, DataType::Float64);
        let registry =
            SynopsisRegistry::with_providers(vec![Arc::new(SelectivityOnAnyColumn)]);
        let ctx = SynopsisContext::new_with_registry(&stats, &schema, &registry);

        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let synopsis = ctx
            .compute(&a)
            .expect("the built-in rule computes the column");
        assert_eq!(
            synopsis.selectivity, None,
            "the provider's synopsis is rejected"
        );
        assert_eq!(
            synopsis.ndv(),
            Some(42),
            "the built-in column lookup supplies the synopsis instead"
        );
    }

    // A provider's answer replaces the built-in rule's.
    #[test]
    fn provider_answer_replaces_builtin() {
        let (stats, schema) = one_col_stats(42, DataType::Float64);
        let registry =
            SynopsisRegistry::with_providers(vec![Arc::new(OverrideBinary { ndv: 999 })]);
        let ctx = SynopsisContext::new_with_registry(&stats, &schema, &registry);

        let a_plus_1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Plus,
            lit(1.0_f64),
        ));
        assert_eq!(ctx.compute(&a_plus_1).and_then(|s| s.ndv()), Some(999));
    }

    /// Knows the selectivity of a named Boolean column, for example the
    /// result of a predicate evaluated earlier.
    #[derive(Debug)]
    struct ColumnSelectivity {
        column: &'static str,
        selectivity: f64,
    }
    impl SynopsisProvider for ColumnSelectivity {
        fn compute_synopsis(
            &self,
            expr: &Arc<dyn PhysicalExpr>,
            _ctx: &SynopsisContext,
        ) -> SynopsisResult {
            let Some(col) = expr.downcast_ref::<Column>() else {
                return SynopsisResult::Delegate;
            };
            if col.name() != self.column {
                return SynopsisResult::Delegate;
            }
            SynopsisResult::Computed(ExprSynopsis {
                selectivity: Some(self.selectivity),
                ..ExprSynopsis::unknown(DataType::Boolean)
            })
        }
    }

    /// Combines two predicates under `AND` as the product of their
    /// selectivities. It computes its children through the context, so the
    /// rest of the chain answers for them.
    #[derive(Debug)]
    struct AndCombiner;
    impl SynopsisProvider for AndCombiner {
        fn compute_synopsis(
            &self,
            expr: &Arc<dyn PhysicalExpr>,
            ctx: &SynopsisContext,
        ) -> SynopsisResult {
            let Some(binary) = expr.downcast_ref::<BinaryExpr>() else {
                return SynopsisResult::Delegate;
            };
            if *binary.op() != Operator::And {
                return SynopsisResult::Delegate;
            }
            let Some(left) = ctx.compute(binary.left()).and_then(|s| s.selectivity)
            else {
                return SynopsisResult::Delegate;
            };
            let Some(right) = ctx.compute(binary.right()).and_then(|s| s.selectivity)
            else {
                return SynopsisResult::Delegate;
            };
            SynopsisResult::Computed(ExprSynopsis {
                selectivity: Some(left * right),
                ..ExprSynopsis::unknown(DataType::Boolean)
            })
        }
    }

    #[test]
    fn provider_computes_children_through_chain_for_and() {
        let stats = Statistics {
            num_rows: Precision::Exact(1000),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics::new_unknown(),
                ColumnStatistics::new_unknown(),
            ],
        };
        let schema = Schema::new(vec![
            Field::new("p", DataType::Boolean, true),
            Field::new("q", DataType::Boolean, true),
        ]);
        let p: Arc<dyn PhysicalExpr> = Arc::new(Column::new("p", 0));
        let q: Arc<dyn PhysicalExpr> = Arc::new(Column::new("q", 1));
        let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(p, Operator::And, q));

        let registry = SynopsisRegistry::with_providers(vec![
            Arc::new(ColumnSelectivity {
                column: "q",
                selectivity: 0.5,
            }),
            Arc::new(ColumnSelectivity {
                column: "p",
                selectivity: 0.2,
            }),
            Arc::new(AndCombiner),
        ]);
        let ctx = SynopsisContext::new_with_registry(&stats, &schema, &registry);
        let sel = ctx
            .compute(&pred)
            .and_then(|s| s.selectivity)
            .expect("AndCombiner computes both operands through the chain");
        assert!(
            (sel - 0.1).abs() < 1e-9,
            "AND selectivity = 0.2 * 0.5 = {sel}"
        );
    }

    // A cast keeps the child's distinct count and null count when it keeps
    // every value: a widening cast, or a narrowing cast whose input bounds
    // fit the target type. Otherwise they are absent.
    #[test]
    fn cast_keeps_distinct_count_when_it_keeps_every_value() {
        let range = |min: i32, max: i32| Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                distinct_count: Precision::Exact(6),
                null_count: Precision::Exact(3),
                min_value: Precision::Exact(ScalarValue::Int32(Some(min))),
                max_value: Precision::Exact(ScalarValue::Int32(Some(max))),
                ..ColumnStatistics::new_unknown()
            }],
        };
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
        let cast = |data_type: DataType| -> Arc<dyn PhysicalExpr> {
            Arc::new(CastExpr::new(
                Arc::new(Column::new("a", 0)),
                data_type,
                None,
            ))
        };
        let small = range(0, 100);
        let ctx = SynopsisContext::new(&small, &schema);
        let widened = ctx.compute(&cast(DataType::Int64)).unwrap().column;
        assert_eq!(widened.distinct_count, Precision::Exact(6));
        assert_eq!(widened.null_count, Precision::Exact(3));
        assert_eq!(
            ctx.compute(&cast(DataType::Int8))
                .unwrap()
                .column
                .distinct_count,
            Precision::Exact(6),
            "[0, 100] fits in Int8"
        );

        let large = range(0, 1000);
        let ctx = SynopsisContext::new(&large, &schema);
        assert_eq!(
            ctx.compute(&cast(DataType::Int8))
                .unwrap()
                .column
                .distinct_count,
            Precision::Absent,
            "[0, 1000] does not fit in Int8"
        );
    }

    // Neither operand of `a + b` is a constant, so no built-in NDV rule
    // covers it and the distinct count is absent. `evaluate_bounds` still
    // supplies a range: the minimum is the sum of the operands' minimums
    // and the maximum is the sum of the operands' maximums, both `Inexact`.
    #[test]
    fn range_from_evaluate_bounds_when_no_ndv_rule_applies() {
        let int_cs = |min: i64, max: i64| ColumnStatistics {
            min_value: Precision::Exact(ScalarValue::Int64(Some(min))),
            max_value: Precision::Exact(ScalarValue::Int64(Some(max))),
            ..ColumnStatistics::new_unknown()
        };
        let stats = Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Absent,
            column_statistics: vec![int_cs(0, 99), int_cs(200, 300)],
        };
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]);
        let ctx = SynopsisContext::new(&stats, &schema);

        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 1));
        let sum: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(a, Operator::Plus, b));

        let synopsis = ctx
            .compute(&sum)
            .expect("evaluate_bounds supplies a range even with no NDV rule");
        assert_eq!(
            synopsis.column.min_value,
            Precision::Inexact(ScalarValue::Int64(Some(200))),
            "the minimum is the sum of the operands' minimums"
        );
        assert_eq!(
            synopsis.column.max_value,
            Precision::Inexact(ScalarValue::Int64(Some(399))),
            "the maximum is the sum of the operands' maximums"
        );
        assert_eq!(
            synopsis.column.distinct_count,
            Precision::Absent,
            "no built-in rule covers two non-constant operands"
        );
    }

    /// Supplies a distinct count and a minimum for any binary expression,
    /// but no maximum.
    #[derive(Debug)]
    struct NdvAndMinimum;

    impl SynopsisProvider for NdvAndMinimum {
        fn compute_synopsis(
            &self,
            expr: &Arc<dyn PhysicalExpr>,
            _ctx: &SynopsisContext,
        ) -> SynopsisResult {
            let Some(_) = expr.downcast_ref::<BinaryExpr>() else {
                return SynopsisResult::Delegate;
            };
            SynopsisResult::Computed(ExprSynopsis::from_column(
                ColumnStatistics {
                    distinct_count: Precision::Exact(5),
                    min_value: Precision::Exact(ScalarValue::Int64(Some(250))),
                    ..ColumnStatistics::new_unknown()
                },
                DataType::Int64,
            ))
        }
    }

    // A provider's answer keeps the minimum it sets, and gets the maximum it
    // leaves out from `evaluate_bounds`, as a built-in rule's answer would.
    #[test]
    fn provider_synopsis_gets_a_missing_range_and_keeps_its_own() {
        let int_cs = |min: i64, max: i64| ColumnStatistics {
            min_value: Precision::Exact(ScalarValue::Int64(Some(min))),
            max_value: Precision::Exact(ScalarValue::Int64(Some(max))),
            ..ColumnStatistics::new_unknown()
        };
        let stats = Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Absent,
            column_statistics: vec![int_cs(0, 99), int_cs(200, 300)],
        };
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]);
        let registry = SynopsisRegistry::with_providers(vec![Arc::new(NdvAndMinimum)]);
        let ctx = SynopsisContext::new_with_registry(&stats, &schema, &registry);

        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 1));
        let sum: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(a, Operator::Plus, b));

        let synopsis = ctx.compute(&sum).expect("the provider supplies a synopsis");
        assert_eq!(synopsis.ndv(), Some(5));
        assert_eq!(
            synopsis.column.min_value,
            Precision::Exact(ScalarValue::Int64(Some(250))),
            "the provider's minimum is kept"
        );
        assert_eq!(
            synopsis.column.max_value,
            Precision::Inexact(ScalarValue::Int64(Some(399))),
            "the missing maximum comes from evaluate_bounds"
        );
    }

    // A missing distinct count is the number of values the range holds, or
    // the type holds for a Boolean, when that is below the row count.
    #[test]
    fn distinct_count_from_the_size_of_the_range() {
        let int = |v: i32| ScalarValue::Int32(Some(v));
        let range = |min: i32, max: i32| ColumnStatistics {
            min_value: Precision::Exact(int(min)),
            max_value: Precision::Exact(int(max)),
            ..ColumnStatistics::new_unknown()
        };
        let stats = Statistics {
            num_rows: Precision::Exact(10_000),
            total_byte_size: Precision::Absent,
            column_statistics: vec![range(0, 99), range(200, 300), range(0, 1_000_000)],
        };
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);
        let ctx = SynopsisContext::new(&stats, &schema);
        let ndv = |expr: &Arc<dyn PhysicalExpr>| {
            ctx.compute(expr).map(|s| s.column.distinct_count)
        };
        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 1));
        let c: Arc<dyn PhysicalExpr> = Arc::new(Column::new("c", 2));

        let sum: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(Arc::clone(&a), Operator::Plus, b));
        assert_eq!(ndv(&sum), Some(Precision::Inexact(200)), "[200, 399]");

        let gt: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(a, Operator::Gt, lit(50_i32)));
        assert_eq!(ndv(&gt), Some(Precision::Inexact(2)), "true and false");

        assert_eq!(
            ndv(&c),
            Some(Precision::Absent),
            "a range larger than the row count says nothing new"
        );
    }
}
