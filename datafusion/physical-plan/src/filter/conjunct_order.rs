// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Adaptive conjunct ordering for [`FilterExec`], controlled by
//! `datafusion.execution.adaptive_filter_reordering`.
//!
//! The order of the conjuncts of an `AND` predicate is important.
//! [`BinaryExpr`] evaluates an `AND` chain from left to right. When the
//! conjuncts so far are `false` for most rows, it removes those rows before it
//! evaluates a costly conjunct (see [`PRE_SELECTION_THRESHOLD`]). For example,
//! in `s LIKE '%a%' AND s LIKE '%rare%'`, the second conjunct removes most
//! rows. If it is first, the other conjunct is evaluated only on the few rows
//! that remain.
//!
//! [`ConjunctOrder`] finds a better order for one stream:
//!
//! 1. For the first [`WARMUP_BATCHES`] batches, it evaluates the predicate as
//!    written. Each conjunct is wrapped in a [`MeasuredConjunct`] that records
//!    a [`FilterCost`], measured with a [`Clock`].
//! 2. Then it ranks the conjuncts by rows removed per nanosecond, and
//!    estimates the cost of the new order and of the written order. It uses
//!    the new order only if its cost is at least [`MIN_GAIN`] smaller.
//! 3. It evaluates the new order as an ordinary `AND` chain of [`BinaryExpr`],
//!    or the written predicate unchanged.
//!
//! The decision is made one time. The state is local to the stream, thus
//! executions and partitions do not share it.
//!
//! # Results and errors do not change
//!
//! | Conjunct | Rule |
//! |---|---|
//! | volatile | The whole predicate keeps the written order. |
//! | may fail for some rows (see [`is_infallible`]) | It keeps its place, and no conjunct moves across it. |
//! | other | It can change places with its neighbors. |
//!
//! [`BinaryExpr`] reports an error of a conjunct only if the conjunct fails on
//! a row that the conjuncts before it did not already decide. The second rule
//! keeps the set of conjuncts before a fallible conjunct, thus it keeps those
//! rows:
//!
//! ```text
//! a >= 0 AND b <> 0 AND 1 / b > 2 AND c < 5 AND d < 5
//! \_______________/     \_______/     \_____________/
//!    can swap            fixed          can swap
//! ```
//!
//! [`FilterExec`]: crate::filter::FilterExec

use std::fmt::{self, Debug, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use arrow::array::{Array, RecordBatch};
use arrow::datatypes::{FieldRef, Schema};
use datafusion_common::Result;
use datafusion_common::cast::as_boolean_array;
use datafusion_expr::{ColumnarValue, Operator};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{
    BinaryExpr, PRE_SELECTION_THRESHOLD, is_cheap_and_infallible, is_infallible,
};
use datafusion_physical_expr::filter_stats::{Clock, FilterCost};
use datafusion_physical_expr::{conjunction, split_conjunction};
use datafusion_physical_expr_common::physical_expr::is_volatile;

/// Number of non-empty batches that a stream measures before it decides.
const WARMUP_BATCHES: usize = 8;

/// A new order must be at least this fraction cheaper than the written order.
const MIN_GAIN: f64 = 0.05;

/// What the type of a conjunct tells about its evaluation.
#[derive(Debug, Clone, Copy, PartialEq)]
struct ConjunctKind {
    /// The values in a row cannot make it fail. See [`is_infallible`].
    is_infallible: bool,
    /// `AND` evaluates it on all the rows of its input, even if most rows are
    /// already decided. See [`is_cheap_and_infallible`].
    is_cheap: bool,
}

impl ConjunctKind {
    fn new(conjunct: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Self {
        Self {
            is_infallible: is_infallible(conjunct, schema),
            is_cheap: is_cheap_and_infallible(conjunct, schema),
        }
    }
}

/// The measurements of the warm-up batches.
///
/// In each [`FilterCost`], `rows_out` counts the rows that are `true` or
/// `null`. A `null` row does not pass the filter, but `AND` still gives it to
/// the next conjuncts, because a later `false` decides it.
#[derive(Debug, Default)]
struct Measurements {
    /// For each batch, the cost of each conjunct in that batch.
    batches: Vec<Vec<FilterCost>>,
}

impl Measurements {
    /// The cost of conjunct `i` in all batches.
    fn total(&self, i: usize) -> FilterCost {
        let mut total = FilterCost::default();
        for batch in &self.batches {
            total.add(batch[i].rows_in, batch[i].rows_out, batch[i].nanos);
        }
        total
    }
}

/// Fraction of the rows that a conjunct leaves undecided, or `None` if it was
/// not evaluated on any row.
fn undecided_fraction(cost: &FilterCost) -> Option<f64> {
    (cost.rows_in > 0).then(|| cost.rows_out as f64 / cost.rows_in as f64)
}

/// Wraps a conjunct and records its [`FilterCost`] for one batch. The result of
/// the conjunct does not change.
///
/// [`BinaryExpr`] does not know that a wrapped conjunct is cheap, thus during
/// the warm-up it can remove decided rows before a cheap conjunct too.
#[derive(Debug)]
struct MeasuredConjunct {
    inner: Arc<dyn PhysicalExpr>,
    clock: Arc<dyn Clock>,
    rows_in: AtomicU64,
    rows_out: AtomicU64,
    nanos: AtomicU64,
}

impl MeasuredConjunct {
    fn new(inner: Arc<dyn PhysicalExpr>, clock: Arc<dyn Clock>) -> Self {
        Self {
            inner,
            clock,
            rows_in: AtomicU64::new(0),
            rows_out: AtomicU64::new(0),
            nanos: AtomicU64::new(0),
        }
    }

    /// Returns the cost of the last batch and resets it.
    fn take(&self) -> FilterCost {
        FilterCost {
            rows_in: self.rows_in.swap(0, Relaxed),
            rows_out: self.rows_out.swap(0, Relaxed),
            nanos: self.nanos.swap(0, Relaxed),
        }
    }
}

impl PartialEq for MeasuredConjunct {
    fn eq(&self, other: &Self) -> bool {
        self.inner.eq(&other.inner)
    }
}

impl Eq for MeasuredConjunct {}

impl Hash for MeasuredConjunct {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.inner.hash(state);
    }
}

impl Display for MeasuredConjunct {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.inner)
    }
}

impl PhysicalExpr for MeasuredConjunct {
    fn return_field(&self, input_schema: &Schema) -> Result<FieldRef> {
        self.inner.return_field(input_schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let rows_in = batch.num_rows();
        let start = self.clock.now_nanos();
        let result = self.inner.evaluate(batch)?.into_array(rows_in)?;
        let nanos = self.clock.now_nanos().saturating_sub(start);
        let mask = as_boolean_array(&result)?;
        let rows_out = mask.true_count() + mask.null_count();
        self.rows_in.fetch_add(rows_in as u64, Relaxed);
        self.rows_out.fetch_add(rows_out as u64, Relaxed);
        self.nanos.fetch_add(nanos, Relaxed);
        Ok(ColumnarValue::Array(result))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.inner]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        datafusion_common::assert_eq_or_internal_err!(
            children.len(),
            1,
            "MeasuredConjunct: expected 1 child"
        );
        Ok(Arc::new(Self::new(
            children.remove(0),
            Arc::clone(&self.clock),
        )))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.inner.fmt_sql(f)
    }
}

/// The state of a [`ConjunctOrder`].
#[derive(Debug)]
enum State {
    /// Evaluates the written predicate with measured conjuncts.
    Measuring {
        /// The written predicate, with each conjunct wrapped.
        predicate: Arc<dyn PhysicalExpr>,
        /// The wrapped conjuncts, in the order of [`split_conjunction`].
        measured: Vec<Arc<MeasuredConjunct>>,
        /// The kinds of the conjuncts, in the same order.
        kinds: Vec<ConjunctKind>,
        /// The non-empty batches so far.
        measurements: Measurements,
    },
    /// The decision is made.
    Decided {
        predicate: Arc<dyn PhysicalExpr>,
        /// The new order (indexes into the written conjuncts), or `None` if
        /// the written predicate is kept.
        order: Option<Vec<usize>>,
    },
}

/// Evaluates an `AND` predicate for one stream, and changes the order of its
/// conjuncts when that is clearly faster. See the [module
/// documentation](self).
#[derive(Debug)]
pub(crate) struct ConjunctOrder {
    written: Arc<dyn PhysicalExpr>,
    state: State,
}

impl ConjunctOrder {
    /// Returns `None` if the order of the conjuncts of `predicate` cannot
    /// change: a conjunct is volatile, or no two neighbors can change places.
    pub(crate) fn try_new(
        predicate: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
        clock: &Arc<dyn Clock>,
    ) -> Option<Self> {
        Self::try_new_with_kinds(predicate, clock, |c| ConjunctKind::new(c, schema))
    }

    fn try_new_with_kinds(
        predicate: &Arc<dyn PhysicalExpr>,
        clock: &Arc<dyn Clock>,
        kind: impl Fn(&Arc<dyn PhysicalExpr>) -> ConjunctKind,
    ) -> Option<Self> {
        let kinds: Vec<_> = split_conjunction(predicate).into_iter().map(kind).collect();
        let can_swap = kinds
            .windows(2)
            .any(|pair| pair[0].is_infallible && pair[1].is_infallible);
        if !can_swap || is_volatile(predicate) {
            return None;
        }
        let mut measured = Vec::with_capacity(kinds.len());
        let wrapped = wrap_conjuncts(predicate, clock, &mut measured);
        Some(Self {
            written: Arc::clone(predicate),
            state: State::Measuring {
                predicate: wrapped,
                measured,
                kinds,
                measurements: Measurements::default(),
            },
        })
    }

    /// Evaluates the predicate on `batch`.
    pub(crate) fn evaluate(&mut self, batch: &RecordBatch) -> Result<ColumnarValue> {
        match &mut self.state {
            State::Decided { predicate, .. } => predicate.evaluate(batch),
            State::Measuring {
                predicate,
                measured,
                kinds,
                measurements,
            } => {
                let result = predicate.evaluate(batch)?;
                if batch.num_rows() > 0 {
                    let costs = measured.iter().map(|m| m.take()).collect();
                    measurements.batches.push(costs);
                }
                if measurements.batches.len() >= WARMUP_BATCHES {
                    self.state = decide(&self.written, kinds, measurements);
                }
                Ok(result)
            }
        }
    }

    /// The new order, if the decision is made and it changed the order.
    pub(crate) fn new_order(&self) -> Option<&[usize]> {
        match &self.state {
            State::Decided { order, .. } => order.as_deref(),
            State::Measuring { .. } => None,
        }
    }

    /// True while the stream measures the conjuncts.
    pub(crate) fn is_measuring(&self) -> bool {
        matches!(self.state, State::Measuring { .. })
    }
}

/// Returns `predicate` with each conjunct of its root `AND` chain wrapped in
/// a [`MeasuredConjunct`]. The shape of the `AND` tree does not change. The
/// wrappers are added to `measured` in the order of [`split_conjunction`].
fn wrap_conjuncts(
    predicate: &Arc<dyn PhysicalExpr>,
    clock: &Arc<dyn Clock>,
    measured: &mut Vec<Arc<MeasuredConjunct>>,
) -> Arc<dyn PhysicalExpr> {
    if let Some(binary) = predicate.downcast_ref::<BinaryExpr>()
        && *binary.op() == Operator::And
    {
        let left = wrap_conjuncts(binary.left(), clock, measured);
        let right = wrap_conjuncts(binary.right(), clock, measured);
        return Arc::new(BinaryExpr::new(left, Operator::And, right));
    }
    let wrapper = Arc::new(MeasuredConjunct::new(
        Arc::clone(predicate),
        Arc::clone(clock),
    ));
    measured.push(Arc::clone(&wrapper));
    wrapper
}

/// Decides the order from the measurements.
fn decide(
    written: &Arc<dyn PhysicalExpr>,
    kinds: &[ConjunctKind],
    measurements: &Measurements,
) -> State {
    let written_order: Vec<usize> = (0..kinds.len()).collect();
    let order = rank(kinds, measurements);
    let is_better = order != written_order
        && expected_cost(kinds, measurements, &order)
            < (1.0 - MIN_GAIN) * expected_cost(kinds, measurements, &written_order);
    if !is_better {
        return State::Decided {
            predicate: Arc::clone(written),
            order: None,
        };
    }
    let conjuncts = split_conjunction(written);
    State::Decided {
        predicate: conjunction(order.iter().map(|&i| Arc::clone(conjuncts[i]))),
        order: Some(order),
    }
}

/// Indexes of the conjuncts. Each run of conjuncts that can change places is
/// sorted by [`FilterCost::rows_removed_per_nano`], from high to low. The sort
/// is stable.
///
/// A conjunct that was not evaluated keeps its place, because only a
/// successful evaluation shows that it cannot fail (see [`is_infallible`]).
fn rank(kinds: &[ConjunctKind], measurements: &Measurements) -> Vec<usize> {
    let keys: Vec<Option<f64>> = kinds
        .iter()
        .enumerate()
        .map(|(i, kind)| {
            let key = measurements.total(i).rows_removed_per_nano();
            key.filter(|_| kind.is_infallible)
        })
        .collect();
    let mut order: Vec<usize> = (0..kinds.len()).collect();
    for run in order.chunk_by_mut(|&a, &b| keys[a].is_some() && keys[b].is_some()) {
        run.sort_by(|&a, &b| {
            let (a, b) = (keys[a].unwrap_or(0.0), keys[b].unwrap_or(0.0));
            b.total_cmp(&a)
        });
    }
    order
}

/// Estimated nanoseconds to evaluate the warm-up batches when the conjuncts
/// are in `order`. It models `BinaryExpr::evaluate_conjunction`:
///
/// * Before a conjunct that is not cheap, `AND` removes the decided rows from
///   the input if at most [`PRE_SELECTION_THRESHOLD`] of the rows of the batch
///   are undecided. The input stays small for all the conjuncts after it.
/// * `AND` stops when no row of the batch is undecided.
///
/// A conjunct costs the same for each row in every order. In one batch, the
/// conjuncts are assumed to be independent. A conjunct that was not evaluated
/// costs nothing.
fn expected_cost(
    kinds: &[ConjunctKind],
    measurements: &Measurements,
    order: &[usize],
) -> f64 {
    let totals: Vec<_> = (0..kinds.len()).map(|i| measurements.total(i)).collect();
    let mut cost = 0.0;
    for batch in &measurements.batches {
        // `AND` always evaluates the first written conjunct on all rows.
        let num_rows = batch[0].rows_in as f64;
        // Fractions of the rows of the batch.
        let mut undecided = 1.0;
        let mut input = 1.0;
        for &i in order {
            let Some(nanos_per_row) = totals[i].nanos_per_row() else {
                continue;
            };
            if !kinds[i].is_cheap && undecided <= f64::from(PRE_SELECTION_THRESHOLD) {
                input = undecided;
            }
            cost += num_rows * input * nanos_per_row;
            // A conjunct that did not run in this batch uses its average.
            undecided *= undecided_fraction(&batch[i])
                .or_else(|| undecided_fraction(&totals[i]))
                .unwrap_or(1.0);
            if undecided == 0.0 {
                break;
            }
        }
    }
    cost
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BooleanArray, Int32Array};
    use arrow::datatypes::{DataType, Field};
    use datafusion_physical_expr::expressions::{binary, col, lit};
    use datafusion_physical_expr::filter_stats::ManualClock;

    /// A conjunct that moves the manual clock by `nanos_per_row` for each row
    /// that it evaluates. The clock does not move otherwise.
    #[derive(Debug)]
    struct Costly {
        inner: Arc<dyn PhysicalExpr>,
        clock: Arc<ManualClock>,
        nanos_per_row: u64,
        volatile: bool,
    }

    impl PartialEq for Costly {
        fn eq(&self, other: &Self) -> bool {
            self.inner.eq(&other.inner) && self.nanos_per_row == other.nanos_per_row
        }
    }

    impl Eq for Costly {}

    impl Hash for Costly {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.inner.hash(state);
        }
    }

    impl Display for Costly {
        fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
            write!(f, "{}", self.inner)
        }
    }

    impl PhysicalExpr for Costly {
        fn return_field(&self, input_schema: &Schema) -> Result<FieldRef> {
            self.inner.return_field(input_schema)
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
            self.clock
                .advance(self.nanos_per_row * batch.num_rows() as u64);
            self.inner.evaluate(batch)
        }

        fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
            vec![&self.inner]
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            Ok(self)
        }

        fn fmt_sql(&self, f: &mut Formatter<'_>) -> fmt::Result {
            self.inner.fmt_sql(f)
        }

        fn is_volatile_node(&self) -> bool {
            self.volatile
        }
    }

    /// The kind of the expression in a [`Costly`]. `is_cheap` is `false`,
    /// because [`BinaryExpr`] does not know [`Costly`].
    fn costly_kind(conjunct: &Arc<dyn PhysicalExpr>) -> ConjunctKind {
        let costly = conjunct.downcast_ref::<Costly>().unwrap();
        ConjunctKind {
            is_cheap: false,
            ..ConjunctKind::new(&costly.inner, &schema())
        }
    }

    const ROWS: i32 = 100;

    /// | Column | Values |
    /// |---|---|
    /// | `a` | the row number |
    /// | `b` | `a` in the even rows, null in the odd rows |
    /// | `c` | `a`, null in each row that is a multiple of 20 |
    /// | `d` | `a % 5` |
    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, true),
            Field::new("c", DataType::Int32, true),
            Field::new("d", DataType::Int32, false),
        ])
    }

    fn batch(rows: std::ops::Range<i32>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(schema()),
            vec![
                Arc::new(Int32Array::from_iter_values(rows.clone())),
                Arc::new(Int32Array::from_iter(
                    rows.clone().map(|v| (v % 2 == 0).then_some(v)),
                )),
                Arc::new(Int32Array::from_iter(
                    rows.clone().map(|v| (v % 20 != 0).then_some(v)),
                )),
                Arc::new(Int32Array::from_iter_values(rows.map(|v| v % 5))),
            ],
        )
        .unwrap()
    }

    struct Scenario {
        clock: Arc<ManualClock>,
    }

    impl Scenario {
        fn new() -> Self {
            Self {
                clock: Arc::new(ManualClock::new()),
            }
        }

        /// `column op value`, which costs `nanos_per_row` for each row.
        fn conjunct(
            &self,
            column: &str,
            op: Operator,
            value: i32,
            nanos_per_row: u64,
        ) -> Arc<dyn PhysicalExpr> {
            let schema = schema();
            let inner =
                binary(col(column, &schema).unwrap(), op, lit(value), &schema).unwrap();
            self.costly(inner, nanos_per_row)
        }

        /// `inner`, which costs `nanos_per_row` for each row.
        fn costly(
            &self,
            inner: Arc<dyn PhysicalExpr>,
            nanos_per_row: u64,
        ) -> Arc<dyn PhysicalExpr> {
            Arc::new(Costly {
                inner,
                clock: Arc::clone(&self.clock),
                nanos_per_row,
                volatile: false,
            })
        }

        /// `100 / a > 2`, which fails if `a` is zero.
        fn division(&self, nanos_per_row: u64) -> Arc<dyn PhysicalExpr> {
            let schema = schema();
            let a = col("a", &schema).unwrap();
            let quotient = binary(lit(100), Operator::Divide, a, &schema).unwrap();
            let inner = binary(quotient, Operator::Gt, lit(2), &schema).unwrap();
            self.costly(inner, nanos_per_row)
        }

        fn try_order(&self, predicate: &Arc<dyn PhysicalExpr>) -> Option<ConjunctOrder> {
            let clock = Arc::clone(&self.clock) as Arc<dyn Clock>;
            ConjunctOrder::try_new_with_kinds(predicate, &clock, costly_kind)
        }

        fn order(&self, predicate: &Arc<dyn PhysicalExpr>) -> ConjunctOrder {
            self.try_order(predicate).expect("can reorder")
        }
    }

    fn and(
        left: Arc<dyn PhysicalExpr>,
        right: Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(left, Operator::And, right))
    }

    fn mask(value: ColumnarValue) -> BooleanArray {
        as_boolean_array(&value.into_array(ROWS as usize).unwrap())
            .unwrap()
            .clone()
    }

    /// Evaluates `batches` batches. Returns, for each batch, the strategy
    /// that was used: `measure`, `written` or `order [..]`. Also checks that
    /// each result is the same as the result of `predicate`.
    fn run(
        order: &mut ConjunctOrder,
        predicate: &Arc<dyn PhysicalExpr>,
        batches: usize,
    ) -> Vec<String> {
        (0..batches)
            .map(|_| {
                let strategy = if order.is_measuring() {
                    "measure".to_string()
                } else if let Some(new_order) = order.new_order() {
                    format!("order {new_order:?}")
                } else {
                    "written".to_string()
                };
                let batch = batch(0..ROWS);
                let got = mask(order.evaluate(&batch).unwrap());
                let want = mask(predicate.evaluate(&batch).unwrap());
                assert_eq!(got, want);
                strategy
            })
            .collect()
    }

    /// `measure` for the warm-up batches, then `then` for 2 batches.
    fn trace(then: &str) -> Vec<String> {
        let mut trace = vec!["measure".to_string(); WARMUP_BATCHES];
        trace.extend([then.to_string(), then.to_string()]);
        trace
    }

    fn decided_predicate(order: &ConjunctOrder) -> &Arc<dyn PhysicalExpr> {
        match &order.state {
            State::Decided { predicate, .. } => predicate,
            State::Measuring { .. } => panic!("still measuring"),
        }
    }

    /// `a >= 0` keeps all rows and `a < 5` keeps 5% of the rows, at the
    /// same cost. `a < 5` goes first.
    #[test]
    fn selective_conjunct_moves_first() {
        let s = Scenario::new();
        let predicate = and(
            s.conjunct("a", Operator::GtEq, 0, 10),
            s.conjunct("a", Operator::Lt, 5, 10),
        );
        let mut order = s.order(&predicate);
        assert_eq!(run(&mut order, &predicate, 10), trace("order [1, 0]"));
        assert_eq!(
            decided_predicate(&order).to_string(),
            "a@0 < 5 AND a@0 >= 0"
        );
    }

    /// The written order is already the best: the written predicate is kept
    /// unchanged (the same `Arc`).
    #[test]
    fn best_written_order_is_kept() {
        let s = Scenario::new();
        let predicate = and(
            s.conjunct("a", Operator::Lt, 5, 10),
            s.conjunct("a", Operator::GtEq, 0, 10),
        );
        let mut order = s.order(&predicate);
        assert_eq!(run(&mut order, &predicate, 10), trace("written"));
        assert!(Arc::ptr_eq(decided_predicate(&order), &predicate));
    }

    /// `a >= 10` is cheap (1 ns for each row) and removes 10% of the rows.
    /// `a < 20` is expensive (100 ns for each row) and removes 80%. The
    /// cheap conjunct removes more rows per nanosecond, thus it stays first.
    #[test]
    fn cheap_conjunct_stays_before_expensive_selective_conjunct() {
        let s = Scenario::new();
        let predicate = and(
            s.conjunct("a", Operator::GtEq, 10, 1),
            s.conjunct("a", Operator::Lt, 20, 100),
        );
        let mut order = s.order(&predicate);
        assert_eq!(run(&mut order, &predicate, 10), trace("written"));
    }

    /// `a < 30` keeps 30% of the rows. This is more than
    /// `PRE_SELECTION_THRESHOLD`, thus `AND` evaluates the next conjunct on
    /// all rows. The new order is not cheaper, thus it is not used.
    #[test]
    fn no_reorder_when_and_cannot_pre_select() {
        let s = Scenario::new();
        let predicate = and(
            s.conjunct("a", Operator::GtEq, 10, 10),
            s.conjunct("a", Operator::Lt, 30, 10),
        );
        let mut order = s.order(&predicate);
        assert_eq!(run(&mut order, &predicate, 10), trace("written"));

        // With `a < 10` (10% of the rows), `AND` pre-selects.
        let predicate = and(
            s.conjunct("a", Operator::GtEq, 10, 10),
            s.conjunct("a", Operator::Lt, 10, 10),
        );
        let mut order = s.order(&predicate);
        assert_eq!(run(&mut order, &predicate, 10), trace("order [1, 0]"));
    }

    /// `null` rows stay undecided. `b < 10` is `null` for 50% of the rows, thus
    /// `AND` cannot pre-select. `c < 10` is `true` for 9% and `null` for 5% of
    /// the rows, thus `AND` pre-selects 14%.
    #[test]
    fn null_rows_are_undecided() {
        let s = Scenario::new();
        for (column, then) in [("b", "written"), ("c", "order [1, 0]")] {
            let predicate = and(
                s.conjunct("a", Operator::GtEq, 0, 10),
                s.conjunct(column, Operator::Lt, 10, 10),
            );
            let mut order = s.order(&predicate);
            assert_eq!(run(&mut order, &predicate, 10), trace(then), "{column}");
        }
    }

    /// `AND` applies the threshold to the rows that all the conjuncts so far
    /// leave undecided. `a >= 50` and `d < 2` keep 50% and 40% of the rows.
    /// Neither pre-selects alone, but together they keep 20%.
    #[test]
    fn conjuncts_pre_select_together() {
        let s = Scenario::new();
        let predicate = conjunction([
            s.conjunct("a", Operator::GtEq, 0, 100),
            s.conjunct("a", Operator::GtEq, 50, 1),
            s.conjunct("d", Operator::Lt, 2, 1),
            s.conjunct("a", Operator::GtEq, 0, 2000),
        ]);
        let mut order = s.order(&predicate);
        let expected = "order [2, 1, 0, 3]";
        assert_eq!(run(&mut order, &predicate, 10), trace(expected));
    }

    /// `AND` does not remove rows before a cheap conjunct, but a cheap conjunct
    /// uses the smaller input that a costly conjunct before it left.
    #[test]
    fn expected_cost_of_cheap_conjuncts() {
        let kind = |is_cheap| ConjunctKind {
            is_infallible: true,
            is_cheap,
        };
        let cost = |rows_out| FilterCost {
            rows_in: 100,
            rows_out,
            nanos: 100,
        };
        let measurements = Measurements {
            batches: vec![vec![cost(10), cost(100), cost(100)]],
        };
        for (is_cheap, expected) in [
            ([true, true, true], 100.0 + 100.0 + 100.0),
            ([true, true, false], 100.0 + 100.0 + 10.0),
            ([true, false, true], 100.0 + 10.0 + 10.0),
        ] {
            let kinds = is_cheap.map(kind);
            let got = expected_cost(&kinds, &measurements, &[0, 1, 2]);
            assert!((got - expected).abs() < 1e-9, "{is_cheap:?}: {got}");
        }
    }

    /// The model gives the time that [`BinaryExpr`] really uses for the
    /// written order, for any shape of the `AND` tree.
    #[test]
    fn expected_cost_matches_binary_expr() {
        let s = Scenario::new();
        let a = |op, value, nanos| s.conjunct("a", op, value, nanos);
        use Operator::{GtEq, Lt};
        let predicates = [
            // At the threshold (20 rows), above it, and no row.
            and(a(Lt, 20, 3), a(GtEq, 0, 7)),
            and(a(Lt, 21, 3), a(GtEq, 0, 7)),
            and(a(Lt, 0, 3), a(GtEq, 0, 7)),
            // 50 rows, then 20 rows.
            and(
                and(a(GtEq, 50, 3), s.conjunct("d", Lt, 2, 5)),
                a(GtEq, 0, 7),
            ),
            and(
                a(GtEq, 50, 3),
                and(s.conjunct("d", Lt, 2, 5), a(GtEq, 0, 7)),
            ),
            // 5 `true` rows and 50 `null` rows.
            and(s.conjunct("b", Lt, 10, 3), a(GtEq, 0, 7)),
            // 9 `true` rows and 5 `null` rows.
            and(s.conjunct("c", Lt, 10, 3), a(GtEq, 0, 7)),
        ];
        for predicate in predicates {
            let clock = Arc::clone(&s.clock) as Arc<dyn Clock>;
            let mut measured = vec![];
            let wrapped = wrap_conjuncts(&predicate, &clock, &mut measured);
            let start = s.clock.now_nanos();
            wrapped.evaluate(&batch(0..ROWS)).unwrap();
            let nanos = (s.clock.now_nanos() - start) as f64;

            let conjuncts = split_conjunction(&predicate);
            let kinds: Vec<_> = conjuncts.into_iter().map(costly_kind).collect();
            let measurements = Measurements {
                batches: vec![measured.iter().map(|m| m.take()).collect()],
            };
            let order: Vec<_> = (0..kinds.len()).collect();
            let got = expected_cost(&kinds, &measurements, &order);
            assert!((got - nanos).abs() < 1e-6, "{predicate}: {got} != {nanos}");
        }
    }

    /// Three conjuncts, from the most to the least rows removed per
    /// nanosecond.
    #[test]
    fn three_conjuncts_are_ranked() {
        let s = Scenario::new();
        let predicate = and(
            and(
                s.conjunct("a", Operator::GtEq, 0, 10),
                s.conjunct("a", Operator::GtEq, 10, 10),
            ),
            s.conjunct("a", Operator::Lt, 5, 10),
        );
        let mut order = s.order(&predicate);
        assert_eq!(run(&mut order, &predicate, 10), trace("order [2, 1, 0]"));
        assert_eq!(
            decided_predicate(&order).to_string(),
            "a@0 < 5 AND a@0 >= 10 AND a@0 >= 0"
        );
    }

    /// No conjunct moves across `100 / a > 2`, although `a < 5` is the most
    /// selective conjunct. The conjuncts on each side of it change places.
    #[test]
    fn fallible_conjunct_is_a_barrier() {
        let s = Scenario::new();
        let predicate = conjunction([
            s.conjunct("a", Operator::GtEq, 0, 100),
            s.conjunct("a", Operator::NotEq, 0, 1),
            s.conjunct("a", Operator::Lt, 15, 1),
            s.division(10),
            s.conjunct("a", Operator::GtEq, 0, 100),
            s.conjunct("a", Operator::Lt, 5, 1),
        ]);
        let mut order = s.order(&predicate);
        let expected = "order [2, 1, 0, 3, 5, 4]";
        assert_eq!(run(&mut order, &predicate, 10), trace(expected));
    }

    /// A reorder neither causes nor hides an error. The warm-up batches do not
    /// have `a = 0`, thus the division does not fail before the decision.
    #[test]
    fn reorder_keeps_errors() {
        let s = Scenario::new();
        let all = || s.conjunct("a", Operator::GtEq, 0, 100);
        let guard = || s.conjunct("a", Operator::NotEq, 0, 1);
        let few = || s.conjunct("a", Operator::Lt, 15, 1);
        for (predicate, new_order, fails) in [
            // The guard stays before the division.
            (
                conjunction([all(), guard(), few(), s.division(1)]),
                "order [2, 1, 0, 3]",
                false,
            ),
            // The guard stays after the division.
            (
                conjunction([s.division(1), all(), guard(), few()]),
                "order [0, 3, 2, 1]",
                true,
            ),
        ] {
            let mut order = s.order(&predicate);
            for _ in 0..WARMUP_BATCHES {
                order.evaluate(&batch(1..ROWS + 1)).unwrap();
            }
            let decided = format!("order {:?}", order.new_order().unwrap());
            assert_eq!(decided, new_order);

            let zero = batch(0..ROWS);
            let want = predicate.evaluate(&zero).map(mask);
            let got = order.evaluate(&zero).map(mask);
            assert_eq!(want.is_err(), fails, "{predicate}");
            match (want, got) {
                (Ok(want), Ok(got)) => assert_eq!(got, want),
                (Err(want), Err(got)) => {
                    assert_eq!(got.strip_backtrace(), want.strip_backtrace())
                }
                (want, got) => panic!("{predicate}: {got:?}, expected {want:?}"),
            }
        }
    }

    /// `a < 0` stops the evaluation in each warm-up batch, thus the conjuncts
    /// after it never run and nothing shows that they cannot fail.
    #[test]
    fn conjuncts_that_did_not_run_keep_their_place() {
        let s = Scenario::new();
        let predicate = conjunction([
            s.conjunct("a", Operator::GtEq, 0, 100),
            s.conjunct("a", Operator::Lt, 0, 1),
            s.conjunct("a", Operator::GtEq, 0, 1),
            s.conjunct("a", Operator::Lt, 5, 1),
        ]);
        let mut order = s.order(&predicate);
        let expected = "order [1, 0, 2, 3]";
        assert_eq!(run(&mut order, &predicate, 10), trace(expected));
    }

    /// Empty batches do not count as measured batches.
    #[test]
    fn empty_batches_are_not_measured() {
        let s = Scenario::new();
        let predicate = and(
            s.conjunct("a", Operator::GtEq, 0, 10),
            s.conjunct("a", Operator::Lt, 5, 10),
        );
        let mut order = s.order(&predicate);
        for _ in 0..2 * WARMUP_BATCHES {
            order.evaluate(&batch(0..0)).unwrap();
        }
        assert!(order.is_measuring());
    }

    /// The order cannot change with fewer than two conjuncts, with a volatile
    /// conjunct, or without two infallible neighbors.
    #[test]
    fn some_predicates_are_not_reordered() {
        let s = Scenario::new();
        let few = || s.conjunct("a", Operator::Lt, 5, 10);
        let all = || s.conjunct("a", Operator::GtEq, 0, 10);
        assert!(s.try_order(&few()).is_none());
        assert!(s.try_order(&and(all(), s.division(10))).is_none());
        let split = conjunction([all(), s.division(10), few()]);
        assert!(s.try_order(&split).is_none());
        assert!(s.try_order(&and(all(), few())).is_some());

        let volatile: Arc<dyn PhysicalExpr> = Arc::new(Costly {
            inner: few(),
            clock: Arc::clone(&s.clock),
            nanos_per_row: 10,
            volatile: true,
        });
        let kind = |_: &Arc<dyn PhysicalExpr>| ConjunctKind {
            is_infallible: true,
            is_cheap: false,
        };
        let clock = Arc::clone(&s.clock) as Arc<dyn Clock>;
        let try_new = |p| ConjunctOrder::try_new_with_kinds(&p, &clock, kind);
        assert!(try_new(conjunction([all(), few(), few()])).is_some());
        assert!(try_new(conjunction([all(), few(), volatile])).is_none());
    }
}
