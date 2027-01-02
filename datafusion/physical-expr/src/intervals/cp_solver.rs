// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Constraint propagator/solver for custom [`PhysicalExpr`] graphs.
//!
//! The constraint propagator/solver in DataFusion uses interval arithmetic to
//! perform mathematical operations on intervals, which represent a range of
//! possible values rather than a single point value. This allows for the
//! propagation of ranges through mathematical operations, and can be used to
//! compute bounds for a complicated expression. The key idea is that by
//! breaking down a complicated expression into simpler terms, and then
//! combining the bounds for those simpler terms, one can obtain bounds for the
//! overall expression.
//!
//! This way of using interval arithmetic to compute bounds for a complex
//! expression by combining the bounds for the constituent terms within the
//! original expression allows us to reason about the range of possible values
//! of the expression. This information later can be used in range pruning of
//! the provably unnecessary parts of `RecordBatch`es.
//!
//! # Example
//!
//! For example, consider a mathematical expression such as `x^2 + y = 4` \[1\].
//! Since this expression would be a binary tree in [`PhysicalExpr`] notation,
//! this type of an hierarchical computation is well-suited for a graph based
//! implementation. In such an implementation, an equation system `f(x) = 0` is
//! represented by a directed acyclic expression graph (DAEG).
//!
//! In order to use interval arithmetic to compute bounds for this expression,
//! one would first determine intervals that represent the possible values of
//! `x` and `y` Let's say that the interval for `x` is `[1, 2]` and the interval
//! for `y` is `[-3, 1]`. In the chart below, you can see how the computation
//! takes place.
//!
//! # References
//!
//! 1. Kabak, Mehmet Ozan. Analog Circuit Start-Up Behavior Analysis: An Interval
//!    Arithmetic Based Approach, Chapter 4. Stanford University, 2015.
//! 2. Moore, Ramon E. Interval analysis. Vol. 4. Englewood Cliffs: Prentice-Hall, 1966.
//! 3. F. Messine, "Deterministic global optimization using interval constraint
//!    propagation techniques," RAIRO-Operations Research, vol. 38, no. 04,
//!    pp. 277-293, 2004.
//!
//! # Illustration
//!
//! ## Computing bounds for an expression using interval arithmetic
//!
//! ```text
//!             +-----+                         +-----+
//!        +----|  +  |----+               +----|  +  |----+
//!        |    |     |    |               |    |     |    |
//!        |    +-----+    |               |    +-----+    |
//!        |               |               |               |
//!    +-----+           +-----+       +-----+           +-----+
//!    |   2 |           |  y  |       |   2 | [1, 4]    |  y  |
//!    |[.]  |           |     |       |[.]  |           |     |
//!    +-----+           +-----+       +-----+           +-----+
//!       |                               |
//!       |                               |
//!     +---+                           +---+
//!     | x | [1, 2]                    | x | [1, 2]
//!     +---+                           +---+
//!
//!  (a) Bottom-up evaluation: Step 1 (b) Bottom up evaluation: Step 2
//!
//!                                      [1 - 3, 4 + 1] = [-2, 5]
//!             +-----+                         +-----+
//!        +----|  +  |----+               +----|  +  |----+
//!        |    |     |    |               |    |     |    |
//!        |    +-----+    |               |    +-----+    |
//!        |               |               |               |
//!    +-----+           +-----+       +-----+           +-----+
//!    |   2 |[1, 4]     |  y  |       |   2 |[1, 4]     |  y  |
//!    |[.]  |           |     |       |[.]  |           |     |
//!    +-----+           +-----+       +-----+           +-----+
//!       |              [-3, 1]          |              [-3, 1]
//!       |                               |
//!     +---+                           +---+
//!     | x | [1, 2]                    | x | [1, 2]
//!     +---+                           +---+
//!
//!  (c) Bottom-up evaluation: Step 3 (d) Bottom-up evaluation: Step 4
//! ```
//!
//! ## Top-down constraint propagation using inverse semantics
//!
//! ```text
//!    [-2, 5] ∩ [4, 4] = [4, 4]               [4, 4]
//!            +-----+                         +-----+
//!       +----|  +  |----+               +----|  +  |----+
//!       |    |     |    |               |    |     |    |
//!       |    +-----+    |               |    +-----+    |
//!       |               |               |               |
//!    +-----+           +-----+       +-----+           +-----+
//!    |   2 | [1, 4]    |  y  |       |   2 | [1, 4]    |  y  | [0, 1]*
//!    |[.]  |           |     |       |[.]  |           |     |
//!    +-----+           +-----+       +-----+           +-----+
//!      |              [-3, 1]          |
//!      |                               |
//!    +---+                           +---+
//!    | x | [1, 2]                    | x | [1, 2]
//!    +---+                           +---+
//!
//!  (a) Top-down propagation: Step 1 (b) Top-down propagation: Step 2
//!
//!                                     [1 - 3, 4 + 1] = [-2, 5]
//!            +-----+                         +-----+
//!       +----|  +  |----+               +----|  +  |----+
//!       |    |     |    |               |    |     |    |
//!       |    +-----+    |               |    +-----+    |
//!       |               |               |               |
//!    +-----+           +-----+       +-----+           +-----+
//!    |   2 |[3, 4]**   |  y  |       |   2 |[3, 4]     |  y  |
//!    |[.]  |           |     |       |[.]  |           |     |
//!    +-----+           +-----+       +-----+           +-----+
//!      |              [0, 1]           |              [-3, 1]
//!      |                               |
//!    +---+                           +---+
//!    | x | [1, 2]                    | x | [sqrt(3), 2]***
//!    +---+                           +---+
//!
//!  (c) Top-down propagation: Step 3  (d) Top-down propagation: Step 4
//!
//!    * [-3, 1] ∩ ([4, 4] - [1, 4]) = [0, 1]
//!    ** [1, 4] ∩ ([4, 4] - [0, 1]) = [3, 4]
//!    *** [1, 2] ∩ [sqrt(3), sqrt(4)] = [sqrt(3), 2]
//! ```

use std::collections::HashSet;
use std::fmt::{Display, Formatter};
use std::mem::{size_of, size_of_val};
use std::sync::Arc;

use super::utils::{
    convert_duration_type_to_interval, convert_interval_type_to_duration, get_inverse_op,
};
use crate::PhysicalExpr;
use crate::expressions::{BinaryExpr, Literal};
use crate::utils::{ExprTreeNode, build_dag};

use arrow::datatypes::{DataType, Schema};
use datafusion_common::heap_size::{DFHeapSize, DFHeapSizeCtx};
use datafusion_common::{Result, ScalarValue, internal_err, not_impl_err};
use datafusion_expr::Operator;
use datafusion_expr::interval_arithmetic::{Interval, apply_operator, satisfy_greater};

use petgraph::Outgoing;
use petgraph::graph::NodeIndex;
use petgraph::stable_graph::{DefaultIx, StableGraph};
use petgraph::visit::{Bfs, Dfs, DfsPostOrder, EdgeRef};

/// This object implements a directed acyclic expression graph (DAEG) that
/// is used to compute ranges for expressions through interval arithmetic.
#[derive(Clone, Debug)]
pub struct ExprIntervalGraph {
    graph: StableGraph<ExprIntervalGraphNode, usize>,
    root: NodeIndex,
}

/// This object encapsulates all possible constraint propagation results.
#[derive(PartialEq, Debug)]
pub enum PropagationResult {
    CannotPropagate,
    Infeasible,
    Success,
}

/// This is a node in the DAEG; it encapsulates a reference to the actual
/// [`PhysicalExpr`] as well as an interval containing expression bounds.
#[derive(Clone, Debug)]
pub struct ExprIntervalGraphNode {
    expr: Arc<dyn PhysicalExpr>,
    interval: Interval,
}

impl PartialEq for ExprIntervalGraphNode {
    fn eq(&self, other: &Self) -> bool {
        self.expr.eq(&other.expr)
    }
}

impl Display for ExprIntervalGraphNode {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.expr)
    }
}

impl ExprIntervalGraphNode {
    /// Constructs a new DAEG node with an `[-∞, ∞]` range.
    pub fn new_unbounded(expr: Arc<dyn PhysicalExpr>, dt: &DataType) -> Result<Self> {
        Interval::make_unbounded(dt)
            .map(|interval| ExprIntervalGraphNode { expr, interval })
    }

    /// Constructs a new DAEG node with the given range.
    pub fn new_with_interval(expr: Arc<dyn PhysicalExpr>, interval: Interval) -> Self {
        ExprIntervalGraphNode { expr, interval }
    }

    /// Get the interval object representing the range of the expression.
    pub fn interval(&self) -> &Interval {
        &self.interval
    }

    /// Computes the bounds of this node from the bounds of its children.
    ///
    /// Interval endpoints order -0.0 before 0.0 while SQL comparisons treat them as
    /// equal. So comparisons see both as 0.0, and a factor or divisor that can be one of
    /// them can also be the other.
    ///
    /// The bounds of a quotient do not cover the NaN from dividing two infinities, see
    /// [`ExprIntervalGraph::is_certainly_false`].
    fn evaluate_bounds(&self, children: &[&Interval]) -> Result<Interval> {
        let is_floating = children.iter().any(|c| c.data_type().is_floating());
        match self.expr.downcast_ref::<BinaryExpr>().map(|expr| expr.op()) {
            Some(op) if is_floating && op.supports_propagation() => {
                let children = children
                    .iter()
                    .map(|child| {
                        Interval::try_new(
                            child.lower().clone().normalize(),
                            child.upper().clone().normalize(),
                        )
                    })
                    .collect::<Result<Vec<_>>>()?;
                self.expr
                    .evaluate_bounds(&children.iter().collect::<Vec<_>>())
            }
            Some(Operator::Multiply) if is_floating => self.expr.evaluate_bounds(&[
                &include_both_zeros(children[0])?,
                &include_both_zeros(children[1])?,
            ]),
            Some(Operator::Divide) if children[1].data_type().is_floating() => self
                .expr
                .evaluate_bounds(&[children[0], &include_both_zeros(children[1])?]),
            _ => self.expr.evaluate_bounds(children),
        }
    }

    /// This function creates a DAEG node from DataFusion's [`ExprTreeNode`]
    /// object. Literals are created with definite, singleton intervals while
    /// any other expression starts with an indefinite interval (`[-∞, ∞]`).
    pub fn make_node(node: &ExprTreeNode<NodeIndex>, schema: &Schema) -> Result<Self> {
        let expr = Arc::clone(&node.expr);
        if let Some(literal) = expr.downcast_ref::<Literal>() {
            let value = literal.value();
            Interval::try_new(value.clone(), value.clone())
                .map(|interval| Self::new_with_interval(expr, interval))
        } else {
            expr.data_type(schema)
                .and_then(|dt| Self::new_unbounded(expr, &dt))
        }
    }
}

/// Extends a floating-point interval that ends at one zero to include the other one.
fn include_both_zeros(interval: &Interval) -> Result<Interval> {
    let zero = ScalarValue::new_zero(&interval.data_type())?;
    let neg_zero = zero.arithmetic_negate()?;
    let (lower, upper) = (interval.lower().clone(), interval.upper().clone());
    Interval::try_new(
        if lower == zero {
            neg_zero.clone()
        } else {
            lower
        },
        if upper == neg_zero { zero } else { upper },
    )
}

/// Splits a floating-point interval that includes zero into its negative and positive
/// values. Returns `None` for any other interval.
fn split_at_zero(interval: &Interval) -> Result<Option<[Interval; 2]>> {
    if !interval.data_type().is_floating() {
        return Ok(None);
    }
    let interval = include_both_zeros(interval)?;
    let zero = ScalarValue::new_zero(&interval.data_type())?;
    if !interval.contains_value(&zero)? {
        return Ok(None);
    }
    Ok(Some([
        Interval::try_new(interval.lower().clone(), zero.arithmetic_negate()?)?,
        Interval::try_new(zero, interval.upper().clone())?,
    ]))
}

/// Divides `dividend` by either `[x, -0.0]` or `[0.0, x]`.
///
/// [`Interval::div`] treats both as spanning zero. If the signs of zero are told apart,
/// the quotient has one sign and is unbounded only in that direction.
fn divide_by_one_sign(dividend: &Interval, divisor: &Interval) -> Result<Interval> {
    let dt = dividend.data_type();
    let zero = ScalarValue::new_zero(&dt)?;
    let unbounded = ScalarValue::try_from(&dt)?;
    let (smallest, dividend_is_positive) = if dividend.lower() > &zero {
        (dividend.lower(), true)
    } else if !dividend.upper().is_null() && dividend.upper().clone().normalize() < zero {
        (dividend.upper(), false)
    } else {
        // 0.0 / 0.0 is NaN.
        return Interval::make_unbounded(&dt);
    };
    let divisor_is_positive = divisor.lower() == &zero;
    let largest = if divisor_is_positive {
        divisor.upper()
    } else {
        divisor.lower()
    };
    // This is a value the filter itself can compute, so it needs no rounding margin.
    let closest_to_zero = if largest.is_null() {
        zero
    } else {
        smallest.div(largest)?
    };
    if dividend_is_positive == divisor_is_positive {
        Interval::try_new(closest_to_zero, unbounded)
    } else {
        Interval::try_new(unbounded, closest_to_zero)
    }
}

/// This function refines intervals `left_child` and `right_child` by applying
/// constraint propagation through `parent` via operation. The main idea is
/// that we can shrink ranges of variables x and y using parent interval p.
///
/// Assuming that x,y and p has ranges `[xL, xU]`, `[yL, yU]`, and `[pL, pU]`, we
/// apply the following operations:
/// - For plus operation, specifically, we would first do
///     - `[xL, xU]` <- (`[pL, pU]` - `[yL, yU]`) ∩ `[xL, xU]`, and then
///     - `[yL, yU]` <- (`[pL, pU]` - `[xL, xU]`) ∩ `[yL, yU]`.
/// - For minus operation, specifically, we would first do
///     - `[xL, xU]` <- (`[yL, yU]` + `[pL, pU]`) ∩ `[xL, xU]`, and then
///     - `[yL, yU]` <- (`[xL, xU]` - `[pL, pU]`) ∩ `[yL, yU]`.
/// - For multiplication operation, specifically, we would first do
///     - `[xL, xU]` <- (`[pL, pU]` / `[yL, yU]`) ∩ `[xL, xU]`, and then
///     - `[yL, yU]` <- (`[pL, pU]` / `[xL, xU]`) ∩ `[yL, yU]`.
/// - For division operation, specifically, we would first do
///     - `[xL, xU]` <- (`[yL, yU]` * `[pL, pU]`) ∩ `[xL, xU]`, and then
///     - `[yL, yU]` <- (`[xL, xU]` / `[pL, pU]`) ∩ `[yL, yU]`.
pub fn propagate_arithmetic(
    op: &Operator,
    parent: &Interval,
    left_child: &Interval,
    right_child: &Interval,
) -> Result<Option<(Interval, Interval)>> {
    let inverse_op = get_inverse_op(*op)?;
    match (left_child.data_type(), right_child.data_type()) {
        // Subtracting two dates gives an `Int64` day count (not a calendar
        // interval), month-end clamping makes date/interval inversion
        // ambiguous, and `Time` arithmetic wraps around midnight / lacks
        // inverse Arrow kernels. Skip backward propagation conservatively.
        (
            DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_),
            DataType::Interval(_),
        )
        | (
            DataType::Interval(_),
            DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_),
        )
        | (DataType::Date32, DataType::Date32)
        | (DataType::Date64, DataType::Date64) => {
            Ok(Some((left_child.clone(), right_child.clone())))
        }
        // If we have a child whose type is a time interval (i.e. DataType::Interval),
        // we need special handling since timestamp differencing results in a
        // Duration type.
        (DataType::Timestamp(..), DataType::Interval(_)) => {
            propagate_time_interval_at_right(
                left_child,
                right_child,
                parent,
                op,
                &inverse_op,
            )
        }
        (DataType::Interval(_), DataType::Timestamp(..)) => {
            propagate_time_interval_at_left(
                left_child,
                right_child,
                parent,
                op,
                &inverse_op,
            )
        }
        _ => {
            // First, propagate to the left:
            match apply_operator(&inverse_op, parent, right_child)?
                .intersect(left_child)?
            {
                // Left is feasible:
                Some(value) => Ok(
                    // Propagate to the right using the new left.
                    propagate_right(&value, parent, right_child, op, &inverse_op)?
                        .map(|right| (value, right)),
                ),
                // If the left child is infeasible, short-circuit.
                None => Ok(None),
            }
        }
    }
}

/// Compare two scalars the way runtime `Eq` does, instead of with
/// `ScalarValue`'s bit-wise equality. `ScalarValue::PartialEq` is bit-wise for
/// floats (`to_bits`), under which `-0.0 != +0.0`; runtime `Eq` normalizes
/// them via [`ScalarValue::normalize`] (see
/// `physical-expr-common/src/datum.rs`).
fn singleton_values_equal(left: &ScalarValue, right: &ScalarValue) -> bool {
    left.clone().normalize() == right.clone().normalize()
}

/// This function refines intervals `left_child` and `right_child` by applying
/// comparison propagation through `parent` via operation. The main idea is
/// that we can shrink ranges of variables x and y using parent interval p.
/// Two intervals can be ordered in 6 ways for a Gt `>` operator:
/// ```text
///                           (1): Infeasible, short-circuit
/// left:   |        ================                                               |
/// right:  |                           ========================                    |
///
///                             (2): Update both interval
/// left:   |              ======================                                   |
/// right:  |                             ======================                    |
///                                          |
///                                          V
/// left:   |                             =======                                   |
/// right:  |                             =======                                   |
///
///                             (3): Update left interval
/// left:   |                  ==============================                       |
/// right:  |                           ==========                                  |
///                                          |
///                                          V
/// left:   |                           =====================                       |
/// right:  |                           ==========                                  |
///
///                             (4): Update right interval
/// left:   |                           ==========                                  |
/// right:  |                   ===========================                         |
///                                          |
///                                          V
/// left:   |                           ==========                                  |
/// right   |                   ==================                                  |
///
///                                   (5): No change
/// left:   |                       ============================                    |
/// right:  |               ===================                                     |
///
///                                   (6): No change
/// left:   |                                    ====================               |
/// right:  |                ===============                                        |
///
///         -inf --------------------------------------------------------------- +inf
/// ```
pub fn propagate_comparison(
    op: &Operator,
    parent: &Interval,
    left_child: &Interval,
    right_child: &Interval,
) -> Result<Option<(Interval, Interval)>> {
    if parent == &Interval::TRUE {
        match op {
            Operator::Eq => left_child.intersect(right_child).map(|result| {
                result.map(|intersection| (intersection.clone(), intersection))
            }),
            Operator::Gt => satisfy_greater(left_child, right_child, true),
            Operator::GtEq => satisfy_greater(left_child, right_child, false),
            Operator::Lt => satisfy_greater(right_child, left_child, true)
                .map(|t| t.map(reverse_tuple)),
            Operator::LtEq => satisfy_greater(right_child, left_child, false)
                .map(|t| t.map(reverse_tuple)),
            _ => internal_err!(
                "The operator must be a comparison operator to propagate intervals"
            ),
        }
    } else if parent == &Interval::FALSE {
        match op {
            Operator::Eq => {
                // `a = b` being certainly false means `a != b`, which excludes
                // at most a single point from each child. A single interval
                // cannot represent that excluded point, so returning the
                // children unchanged is a safe over-approximation. Returning
                // `None` is not: the caller reads it as infeasible, which
                // discards satisfiable ranges (see issue #19264).
                //
                // The exception is when both children are singletons that are
                // equal under the `Eq` operator's comparison semantics: then
                // `a = b` is certainly true, so `NOT(a = b)` is infeasible.
                // `ScalarValue::PartialEq` is bit-wise for floats, so
                // `singleton_values_equal` normalizes signed zero to match
                // runtime `Eq` behavior -- both when deciding whether a child
                // is a singleton and when comparing the two children.
                // `Interval::try_new` orders endpoints with `total_cmp`, so
                // `[-0.0, +0.0]` is a valid interval whose endpoints differ
                // bit-wise but denote a single `Eq`-comparable value.
                if !left_child.is_unbounded()
                    && !right_child.is_unbounded()
                    && singleton_values_equal(left_child.lower(), left_child.upper())
                    && singleton_values_equal(right_child.lower(), right_child.upper())
                    && singleton_values_equal(left_child.lower(), right_child.lower())
                {
                    Ok(None)
                } else {
                    Ok(Some((left_child.clone(), right_child.clone())))
                }
            }
            Operator::Gt => satisfy_greater(right_child, left_child, false),
            Operator::GtEq => satisfy_greater(right_child, left_child, true),
            Operator::Lt => satisfy_greater(left_child, right_child, false)
                .map(|t| t.map(reverse_tuple)),
            Operator::LtEq => satisfy_greater(left_child, right_child, true)
                .map(|t| t.map(reverse_tuple)),
            _ => internal_err!(
                "The operator must be a comparison operator to propagate intervals"
            ),
        }
    } else {
        // Uncertainty cannot change any end-point of the intervals.
        Ok(Some((left_child.clone(), right_child.clone())))
    }
}

impl ExprIntervalGraph {
    pub fn try_new(expr: Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<Self> {
        // Build the full graph:
        let (root, graph) =
            build_dag(expr, &|node| ExprIntervalGraphNode::make_node(node, schema))?;
        Ok(Self { graph, root })
    }

    pub fn node_count(&self) -> usize {
        self.graph.node_count()
    }

    /// Returns retained bytes, including `Self`, backing capacity and interval
    /// heaps, but excluding shared [`PhysicalExpr`] pointees.
    pub fn size(&self) -> usize {
        // StableGraph stores a Graph<Option<N>, Option<E>>. Its vacant slots
        // and spare capacity remain allocated after nodes/edges are removed.
        let (nodes, edges) = self.graph.capacity();
        let node_memory_usage =
            nodes * size_of::<petgraph::graph::Node<Option<ExprIntervalGraphNode>>>();
        let edge_memory_usage = edges * size_of::<petgraph::graph::Edge<Option<usize>>>();
        let mut ctx = DFHeapSizeCtx::default();
        let interval_memory_usage: usize = self
            .graph
            .node_weights()
            .map(|node| {
                node.interval.lower().heap_size(&mut ctx)
                    + node.interval.upper().heap_size(&mut ctx)
            })
            .sum();

        size_of_val(self) + node_memory_usage + edge_memory_usage + interval_memory_usage
    }

    // Sometimes, we do not want to calculate and/or propagate intervals all
    // way down to leaf expressions. For example, assume that we have a
    // `SymmetricHashJoin` which has a child with an output ordering like:
    //
    // ```text
    // PhysicalSortExpr {
    //     expr: BinaryExpr('a', +, 'b'),
    //     sort_option: ..
    // }
    // ```
    //
    // i.e. its output order comes from a clause like `ORDER BY a + b`. In such
    // a case, we must calculate the interval for the `BinaryExpr(a, +, b)`
    // instead of the columns inside this `BinaryExpr`, because this interval
    // decides whether we prune or not. Therefore, children `PhysicalExpr`s of
    // this `BinaryExpr` may be pruned for performance. The figure below
    // explains this example visually.
    //
    // Note that we just remove the nodes from the DAEG, do not make any change
    // to the plan itself.
    //
    // ```text
    //
    //                                  +-----+                                          +-----+
    //                                  | GT  |                                          | GT  |
    //                         +--------|     |-------+                         +--------|     |-------+
    //                         |        +-----+       |                         |        +-----+       |
    //                         |                      |                         |                      |
    //                      +-----+                   |                      +-----+                   |
    //                      |Cast |                   |                      |Cast |                   |
    //                      |     |                   |             --\      |     |                   |
    //                      +-----+                   |       ----------     +-----+                   |
    //                         |                      |             --/         |                      |
    //                         |                      |                         |                      |
    //                      +-----+                +-----+                   +-----+                +-----+
    //                   +--|Plus |--+          +--|Plus |--+                |Plus |             +--|Plus |--+
    //                   |  |     |  |          |  |     |  |                |     |             |  |     |  |
    //  Prune from here  |  +-----+  |          |  +-----+  |                +-----+             |  +-----+  |
    //  ------------------------------------    |           |                                    |           |
    //                   |           |          |           |                                    |           |
    //                +-----+     +-----+    +-----+     +-----+                              +-----+     +-----+
    //                | a   |     |  b  |    |  c  |     |  2  |                              |  c  |     |  2  |
    //                |     |     |     |    |     |     |     |                              |     |     |     |
    //                +-----+     +-----+    +-----+     +-----+                              +-----+     +-----+
    //
    // ```

    /// This function associates stable node indices with [`PhysicalExpr`]s so
    /// that we can match `Arc<dyn PhysicalExpr>` and NodeIndex objects during
    /// membership tests.
    pub fn gather_node_indices(
        &mut self,
        exprs: &[Arc<dyn PhysicalExpr>],
    ) -> Vec<(Arc<dyn PhysicalExpr>, usize)> {
        let graph = &self.graph;
        let mut bfs = Bfs::new(graph, self.root);
        // We collect the node indices (usize) of [PhysicalExpr]s in the order
        // given by argument `exprs`. To preserve this order, we initialize each
        // expression's node index with usize::MAX, and then find the corresponding
        // node indices by traversing the graph.
        let mut removals = vec![];
        let mut expr_node_indices = exprs
            .iter()
            .map(|e| (Arc::clone(e), usize::MAX))
            .collect::<Vec<_>>();
        while let Some(node) = bfs.next(graph) {
            // Get the plan corresponding to this node:
            let expr = &graph[node].expr;
            // If the current expression is among `exprs`, slate its children
            // for removal:
            if let Some(value) = exprs.iter().position(|e| expr.eq(e)) {
                // Update the node index of the associated `PhysicalExpr`:
                expr_node_indices[value].1 = node.index();
                for edge in graph.edges_directed(node, Outgoing) {
                    // Slate the child for removal, do not remove immediately.
                    removals.push(edge.id());
                }
            }
        }
        for edge_idx in removals {
            self.graph.remove_edge(edge_idx);
        }
        // Get the set of node indices reachable from the root node:
        let connected_nodes = self.connected_nodes();
        // Remove nodes not connected to the root node:
        self.graph
            .retain_nodes(|_, index| connected_nodes.contains(&index));
        expr_node_indices
    }

    /// Returns the set of node indices reachable from the root node via a
    /// simple depth-first search.
    fn connected_nodes(&self) -> HashSet<NodeIndex> {
        let mut nodes = HashSet::with_capacity(self.graph.node_count());
        let mut dfs = Dfs::new(&self.graph, self.root);
        while let Some(node) = dfs.next(&self.graph) {
            nodes.insert(node);
        }
        nodes
    }

    /// Updates intervals for all expressions in the DAEG by successive
    /// bottom-up and top-down traversals.
    pub fn update_ranges(
        &mut self,
        leaf_bounds: &mut [(usize, Interval)],
        given_range: Interval,
    ) -> Result<PropagationResult> {
        self.assign_intervals(leaf_bounds);
        let bounds = self.evaluate_bounds()?;
        // There are three possible cases to consider:
        // (1) given_range ⊇ bounds => Nothing to propagate
        // (2) ∅ ⊂ (given_range ∩ bounds) ⊂ bounds => Can propagate
        // (3) Disjoint sets => Infeasible
        if given_range.contains(bounds)? == Interval::TRUE {
            // First case:
            Ok(PropagationResult::CannotPropagate)
        } else if bounds.contains(&given_range)? != Interval::FALSE {
            // Second case:
            let result = self.propagate_constraints(given_range);
            self.update_intervals(leaf_bounds);
            result
        } else {
            // Third case:
            Ok(PropagationResult::Infeasible)
        }
    }

    /// This function assigns given ranges to expressions in the DAEG.
    /// The argument `assignments` associates indices of sought expressions
    /// with their corresponding new ranges.
    pub fn assign_intervals(&mut self, assignments: &[(usize, Interval)]) {
        for (index, interval) in assignments {
            let node_index = NodeIndex::from(*index as DefaultIx);
            self.graph[node_index].interval = interval.clone();
        }
    }

    /// This function fetches ranges of expressions from the DAEG. The argument
    /// `assignments` associates indices of sought expressions with their ranges,
    /// which this function modifies to reflect the intervals in the DAEG.
    pub fn update_intervals(&self, assignments: &mut [(usize, Interval)]) {
        for (index, interval) in assignments.iter_mut() {
            let node_index = NodeIndex::from(*index as DefaultIx);
            *interval = self.graph[node_index].interval.clone();
        }
    }

    /// Computes bounds for an expression using interval arithmetic via a
    /// bottom-up traversal.
    ///
    /// # Examples
    ///
    /// ```
    /// use arrow::datatypes::DataType;
    /// use arrow::datatypes::Field;
    /// use arrow::datatypes::Schema;
    /// use datafusion_common::ScalarValue;
    /// use datafusion_expr::interval_arithmetic::Interval;
    /// use datafusion_expr::Operator;
    /// use datafusion_physical_expr::expressions::{BinaryExpr, Column, Literal};
    /// use datafusion_physical_expr::intervals::cp_solver::ExprIntervalGraph;
    /// use datafusion_physical_expr::PhysicalExpr;
    /// use std::sync::Arc;
    ///
    /// let expr = Arc::new(BinaryExpr::new(
    ///     Arc::new(Column::new("gnz", 0)),
    ///     Operator::Plus,
    ///     Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
    /// ));
    ///
    /// let schema = Schema::new(vec![Field::new("gnz".to_string(), DataType::Int32, true)]);
    ///
    /// let mut graph = ExprIntervalGraph::try_new(expr, &schema).unwrap();
    /// // Do it once, while constructing.
    /// let node_indices = graph.gather_node_indices(&[Arc::new(Column::new("gnz", 0))]);
    /// let left_index = node_indices.get(0).unwrap().1;
    ///
    /// // Provide intervals for leaf variables (here, there is only one).
    /// let intervals = vec![(left_index, Interval::make(Some(10), Some(20)).unwrap())];
    ///
    /// // Evaluate bounds for the composite expression:
    /// graph.assign_intervals(&intervals);
    /// assert_eq!(
    ///     graph.evaluate_bounds().unwrap(),
    ///     &Interval::make(Some(20), Some(30)).unwrap(),
    /// )
    /// ```
    pub fn evaluate_bounds(&mut self) -> Result<&Interval> {
        self.evaluate_bounds_with_divisor(None)
    }

    /// Evaluates the graph like [`Self::evaluate_bounds`]. If `one_signed_divisor` is
    /// given, that node keeps its interval, which must come from [`split_at_zero`].
    fn evaluate_bounds_with_divisor(
        &mut self,
        one_signed_divisor: Option<NodeIndex>,
    ) -> Result<&Interval> {
        let mut dfs = DfsPostOrder::new(&self.graph, self.root);
        while let Some(node) = dfs.next(&self.graph) {
            if Some(node) == one_signed_divisor {
                continue;
            }
            let children_intervals = self.children_intervals(node);
            // If the current expression is a leaf, its interval should already
            // be set externally, just continue with the evaluation procedure:
            if !children_intervals.is_empty() {
                self.graph[node].interval = if one_signed_divisor.is_some()
                    && self.divisor(node) == one_signed_divisor
                {
                    divide_by_one_sign(children_intervals[0], children_intervals[1])?
                } else {
                    self.graph[node].evaluate_bounds(&children_intervals)?
                };
            }
        }
        Ok(self.graph[self.root].interval())
    }

    /// Returns the intervals of the children of `node`, in the order of
    /// [`PhysicalExpr::children`].
    fn children_intervals(&self, node: NodeIndex) -> Vec<&Interval> {
        let neighbors = self.graph.neighbors_directed(node, Outgoing);
        let mut intervals = neighbors
            .map(|child| self.graph[child].interval())
            .collect::<Vec<_>>();
        // Children are stored in reverse order.
        intervals.reverse();
        intervals
    }

    /// Returns true if the expression cannot be true for any values in the intervals
    /// given to [`Self::assign_intervals`].
    ///
    /// This proves more than comparing [`Self::evaluate_bounds`] with
    /// [`Interval::FALSE`]. Dividing by a range that spans zero gives a negative and a
    /// positive range with a gap between them, which a single interval cannot express.
    /// Here both signs of a floating-point divisor are checked separately.
    ///
    /// For example, `100 / b` is negative or at least 1.11 for all `b <= 90`, so it
    /// cannot be 1.
    ///
    /// The result also holds if a division gives NaN because both operands are infinite.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn is_certainly_false(&mut self) -> Result<bool> {
        let is_false = self.evaluate_bounds()? == &Interval::FALSE;
        let nan_quotients = self
            .graph
            .node_indices()
            .filter(|node| self.can_divide_infinities(*node))
            .collect::<Vec<_>>();
        if !is_false && !self.is_false_for_both_signs_of_a_divisor()? {
            return Ok(false);
        }
        for quotient in nan_quotients {
            if !self.is_false_if_nan(quotient)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn is_false_for_both_signs_of_a_divisor(&mut self) -> Result<bool> {
        // Checking one divisor changes the intervals of the others, so collect them first.
        let divisors = self
            .graph
            .node_indices()
            .filter_map(|node| self.divisor(node))
            .map(|divisor| (divisor, self.graph[divisor].interval.clone()))
            .collect::<Vec<_>>();
        for (divisor, original) in divisors {
            let Some(signs) = split_at_zero(&original)? else {
                continue;
            };
            let mut is_false = true;
            for sign in signs {
                self.graph[divisor].interval = sign;
                is_false = is_false
                    && self.evaluate_bounds_with_divisor(Some(divisor))?
                        == &Interval::FALSE;
            }
            self.graph[divisor].interval = original;
            if is_false {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Returns true if `node` can divide two infinities, which gives NaN.
    fn can_divide_infinities(&self, node: NodeIndex) -> bool {
        self.divisor(node).is_some()
            && self.graph[node].interval.data_type().is_floating()
            // Infinite endpoints are stored as unbounded ones.
            && self
                .children_intervals(node)
                .iter()
                .all(|child| child.lower().is_null() || child.upper().is_null())
    }

    /// Returns true if the expression cannot be true when the division `quotient` is NaN.
    ///
    /// Depending on its sign, NaN compares as greater than inf or less than -inf. Which
    /// sign a division gives depends on the CPU, and further arithmetic keeps it.
    fn is_false_if_nan(&mut self, quotient: NodeIndex) -> Result<bool> {
        let dt = self.graph[quotient].interval.data_type();
        let unbounded = ScalarValue::try_from(&dt)?;
        for nan in [
            Interval::try_new(ScalarValue::new_infinity(&dt)?, unbounded.clone())?,
            Interval::try_new(unbounded, ScalarValue::new_neg_infinity(&dt)?)?,
        ] {
            let mut nan_nodes = HashSet::from([quotient]);
            self.graph[quotient].interval = nan.clone();
            let mut dfs = DfsPostOrder::new(&self.graph, self.root);
            while let Some(node) = dfs.next(&self.graph) {
                let children = self.children_intervals(node);
                if children.is_empty() || node == quotient {
                    continue;
                }
                let has_nan = self
                    .graph
                    .neighbors_directed(node, Outgoing)
                    .any(|child| nan_nodes.contains(&child));
                let op = self.graph[node].expr.downcast_ref::<BinaryExpr>();
                let op = op.map(|expr| expr.op());
                self.graph[node].interval =
                    if has_nan && op.is_some_and(Operator::is_numerical_operators) {
                        nan_nodes.insert(node);
                        nan.clone()
                    } else if has_nan && !op.is_some_and(Operator::supports_propagation)
                        || self.can_divide_infinities(node)
                    {
                        Interval::make_unbounded(&self.graph[node].interval.data_type())?
                    } else {
                        self.graph[node].evaluate_bounds(&children)?
                    };
            }
            if self.graph[self.root].interval() != &Interval::FALSE {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Returns the right child of `node` if it is a division.
    fn divisor(&self, node: NodeIndex) -> Option<NodeIndex> {
        let expr = self.graph[node].expr.downcast_ref::<BinaryExpr>()?;
        // Children are stored in reverse order.
        (expr.op() == &Operator::Divide)
            .then(|| self.graph.neighbors_directed(node, Outgoing).next())?
    }

    /// Updates/shrinks bounds for leaf expressions using interval arithmetic
    /// via a top-down traversal.
    fn propagate_constraints(
        &mut self,
        given_range: Interval,
    ) -> Result<PropagationResult> {
        // Adjust the root node with the given range:
        if let Some(interval) = self.graph[self.root].interval.intersect(given_range)? {
            self.graph[self.root].interval = interval;
        } else {
            return Ok(PropagationResult::Infeasible);
        }

        let mut bfs = Bfs::new(&self.graph, self.root);
        let mut children = Vec::new();

        while let Some(node) = bfs.next(&self.graph) {
            let neighbors = self.graph.neighbors_directed(node, Outgoing);
            children.clear();
            children.extend(neighbors);
            // If the current expression is a leaf, its range is now final.
            // So, just continue with the propagation procedure:
            if children.is_empty() {
                continue;
            }
            // Reverse to align with `PhysicalExpr`'s children:
            children.reverse();
            let children_intervals = children
                .iter()
                .map(|child| self.graph[*child].interval())
                .collect::<Vec<_>>();
            let node_interval = self.graph[node].interval();
            // Special case: true OR could in principle be propagated by 3 interval sets,
            // (i.e. left true, or right true, or both true) however we do not support this yet.
            if node_interval == &Interval::TRUE
                && self.graph[node]
                    .expr
                    .downcast_ref::<BinaryExpr>()
                    .is_some_and(|expr| expr.op() == &Operator::Or)
            {
                return not_impl_err!("OR operator cannot yet propagate true intervals");
            }
            let propagated_intervals = self.graph[node]
                .expr
                .propagate_constraints(node_interval, &children_intervals)?;
            if let Some(propagated_intervals) = propagated_intervals {
                for (child, interval) in children.iter().zip(propagated_intervals) {
                    self.graph[*child].interval = interval;
                }
            } else {
                // The constraint is infeasible, report:
                return Ok(PropagationResult::Infeasible);
            }
        }
        Ok(PropagationResult::Success)
    }

    /// Returns the interval associated with the node at the given `index`.
    pub fn get_interval(&self, index: usize) -> Interval {
        self.graph[NodeIndex::new(index)].interval.clone()
    }
}

/// This is a subfunction of the `propagate_arithmetic` function that propagates to the right child.
fn propagate_right(
    left: &Interval,
    parent: &Interval,
    right: &Interval,
    op: &Operator,
    inverse_op: &Operator,
) -> Result<Option<Interval>> {
    match op {
        Operator::Minus => apply_operator(op, left, parent),
        Operator::Plus => apply_operator(inverse_op, parent, left),
        Operator::Divide => apply_operator(op, left, parent),
        Operator::Multiply => apply_operator(inverse_op, parent, left),
        _ => internal_err!("Interval arithmetic does not support the operator {}", op),
    }?
    .intersect(right)
}

/// During the propagation of [`Interval`] values on an [`ExprIntervalGraph`],
/// if there exists a `timestamp - timestamp` operation, the result would be
/// of type `Duration`. However, we may encounter a situation where a time interval
/// is involved in an arithmetic operation with a `Duration` type. This function
/// offers special handling for such cases, where the time interval resides on
/// the left side of the operation.
fn propagate_time_interval_at_left(
    left_child: &Interval,
    right_child: &Interval,
    parent: &Interval,
    op: &Operator,
    inverse_op: &Operator,
) -> Result<Option<(Interval, Interval)>> {
    // We check if the child's time interval(s) has a non-zero month or day field(s).
    // If so, we return it as is without propagating. Otherwise, we first convert
    // the time intervals to the `Duration` type, then propagate, and then convert
    // the bounds to time intervals again.
    let result = if let Some(duration) = convert_interval_type_to_duration(left_child) {
        match apply_operator(inverse_op, parent, right_child)?.intersect(duration)? {
            Some(value) => {
                let left = convert_duration_type_to_interval(&value);
                let right = propagate_right(&value, parent, right_child, op, inverse_op)?;
                match (left, right) {
                    (Some(left), Some(right)) => Some((left, right)),
                    _ => None,
                }
            }
            None => None,
        }
    } else {
        propagate_right(left_child, parent, right_child, op, inverse_op)?
            .map(|right| (left_child.clone(), right))
    };
    Ok(result)
}

/// During the propagation of [`Interval`] values on an [`ExprIntervalGraph`],
/// if there exists a `timestamp - timestamp` operation, the result would be
/// of type `Duration`. However, we may encounter a situation where a time interval
/// is involved in an arithmetic operation with a `Duration` type. This function
/// offers special handling for such cases, where the time interval resides on
/// the right side of the operation.
fn propagate_time_interval_at_right(
    left_child: &Interval,
    right_child: &Interval,
    parent: &Interval,
    op: &Operator,
    inverse_op: &Operator,
) -> Result<Option<(Interval, Interval)>> {
    // We check if the child's time interval(s) has a non-zero month or day field(s).
    // If so, we return it as is without propagating. Otherwise, we first convert
    // the time intervals to the `Duration` type, then propagate, and then convert
    // the bounds to time intervals again.
    let result = if let Some(duration) = convert_interval_type_to_duration(right_child) {
        match apply_operator(inverse_op, parent, &duration)?.intersect(left_child)? {
            Some(value) => {
                propagate_right(left_child, parent, &duration, op, inverse_op)?
                    .and_then(|right| convert_duration_type_to_interval(&right))
                    .map(|right| (value, right))
            }
            None => None,
        }
    } else {
        apply_operator(inverse_op, parent, right_child)?
            .intersect(left_child)?
            .map(|value| (value, right_child.clone()))
    };
    Ok(result)
}

fn reverse_tuple<T, U>((first, second): (T, U)) -> (U, T) {
    (second, first)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expressions::{Column, binary, col, lit};
    use crate::intervals::test_utils::gen_conjunctive_numerical_expr;

    use arrow::array::types::{IntervalDayTime, IntervalMonthDayNano};
    use arrow::datatypes::{Field, TimeUnit};
    use datafusion_common::ScalarValue;

    use itertools::Itertools;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use rstest::*;

    fn expected_graph_backing_size(graph: &ExprIntervalGraph) -> usize {
        let (nodes, edges) = graph.graph.capacity();
        size_of_val(graph)
            + nodes * size_of::<petgraph::graph::Node<Option<ExprIntervalGraphNode>>>()
            + edges * size_of::<petgraph::graph::Edge<Option<usize>>>()
    }

    fn graph_with_capacity(nodes: usize, edges: usize) -> ExprIntervalGraph {
        ExprIntervalGraph {
            graph: StableGraph::with_capacity(nodes, edges),
            root: NodeIndex::new(0),
        }
    }

    fn add_interval_node(
        graph: &mut ExprIntervalGraph,
        expr: Arc<dyn PhysicalExpr>,
        lower: ScalarValue,
        upper: ScalarValue,
    ) -> Result<NodeIndex> {
        let node = ExprIntervalGraphNode::new_with_interval(
            expr,
            Interval::try_new(lower, upper)?,
        );
        Ok(graph.graph.add_node(node))
    }

    #[test]
    fn graph_size_counts_retained_capacity() -> Result<()> {
        let mut graph = graph_with_capacity(0, 0);
        assert_eq!(graph.size(), size_of_val(&graph));

        let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let node = ExprIntervalGraphNode::new_unbounded(expr, &DataType::Int32)?;
        for _ in 0..17 {
            let index = graph.graph.add_node(node.clone());
            if index.index() > 0 {
                graph.graph.add_edge(graph.root, index, 0);
            }
        }
        assert_eq!(graph.size(), expected_graph_backing_size(&graph));

        let grown_size = graph.size();
        graph.graph.remove_node(NodeIndex::new(1));
        assert_eq!(graph.size(), grown_size);
        graph.graph.clear();
        assert_eq!(graph.size(), grown_size);
        Ok(())
    }

    #[test]
    fn graph_size_counts_interval_heaps_not_expression_pointees() -> Result<()> {
        let mut lower = String::with_capacity(73);
        lower.push('a');
        let mut upper = String::with_capacity(91);
        upper.push('z');
        let string_bytes = lower.capacity() + upper.capacity();
        // A large expression allocation is shared, not owned by the graph.
        let expr: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Utf8(Some("x".repeat(4096)))));
        let mut graph = graph_with_capacity(8, 8);
        add_interval_node(
            &mut graph,
            Arc::clone(&expr),
            ScalarValue::Utf8(Some(lower)),
            ScalarValue::Utf8(Some(upper)),
        )?;
        assert_eq!(
            graph.size(),
            expected_graph_backing_size(&graph) + string_bytes
        );

        // All timestamp endpoints share one timezone allocation, including
        // across nodes. Charge the Arc allocation only once.
        let timezone: Arc<str> = Arc::from("UTC");
        let timezone_bytes = 2 * size_of::<usize>() + timezone.len();
        let mut timezone_nodes = Vec::with_capacity(2);
        for _ in 0..2 {
            timezone_nodes.push(add_interval_node(
                &mut graph,
                Arc::clone(&expr),
                ScalarValue::TimestampNanosecond(Some(0), Some(Arc::clone(&timezone))),
                ScalarValue::TimestampNanosecond(Some(1), Some(Arc::clone(&timezone))),
            )?);
        }
        assert_eq!(
            graph.size(),
            expected_graph_backing_size(&graph) + string_bytes + timezone_bytes
        );
        graph.graph.remove_node(graph.root);
        assert_eq!(
            graph.size(),
            expected_graph_backing_size(&graph) + timezone_bytes
        );
        graph.graph.remove_node(timezone_nodes[0]);
        assert_eq!(
            graph.size(),
            expected_graph_backing_size(&graph) + timezone_bytes
        );
        graph.graph.remove_node(timezone_nodes[1]);
        assert_eq!(graph.size(), expected_graph_backing_size(&graph));
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    fn experiment(
        expr: Arc<dyn PhysicalExpr>,
        exprs_with_interval: (Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>),
        left_interval: Interval,
        right_interval: Interval,
        left_expected: Interval,
        right_expected: Interval,
        result: PropagationResult,
        schema: &Schema,
    ) -> Result<()> {
        let col_stats = [
            (Arc::clone(&exprs_with_interval.0), left_interval),
            (Arc::clone(&exprs_with_interval.1), right_interval),
        ];
        let expected = [
            (Arc::clone(&exprs_with_interval.0), left_expected),
            (Arc::clone(&exprs_with_interval.1), right_expected),
        ];
        let mut graph = ExprIntervalGraph::try_new(expr, schema)?;
        let expr_indexes = graph.gather_node_indices(
            &col_stats.iter().map(|(e, _)| Arc::clone(e)).collect_vec(),
        );

        let mut col_stat_nodes = col_stats
            .iter()
            .zip(expr_indexes.iter())
            .map(|((_, interval), (_, index))| (*index, interval.clone()))
            .collect_vec();
        let expected_nodes = expected
            .iter()
            .zip(expr_indexes.iter())
            .map(|((_, interval), (_, index))| (*index, interval.clone()))
            .collect_vec();

        let exp_result = graph.update_ranges(&mut col_stat_nodes[..], Interval::TRUE)?;
        assert_eq!(exp_result, result);
        col_stat_nodes.iter().zip(expected_nodes.iter()).for_each(
            |((_, calculated_interval_node), (_, expected))| {
                // NOTE: These randomized tests only check for conservative containment,
                // not openness/closedness of endpoints.

                // Calculated bounds are relaxed by 1 to cover all strict and
                // and non-strict comparison cases since we have only closed bounds.
                let one = ScalarValue::new_one(&expected.data_type()).unwrap();
                assert!(
                    calculated_interval_node.lower()
                        <= &expected.lower().add(&one).unwrap(),
                    "{}",
                    format!(
                        "Calculated {} must be less than or equal {}",
                        calculated_interval_node.lower(),
                        expected.lower()
                    )
                );
                assert!(
                    calculated_interval_node.upper()
                        >= &expected.upper().sub(&one).unwrap(),
                    "{}",
                    format!(
                        "Calculated {} must be greater than or equal {}",
                        calculated_interval_node.upper(),
                        expected.upper()
                    )
                );
            },
        );
        Ok(())
    }

    macro_rules! generate_cases {
        ($FUNC_NAME:ident, $TYPE:ty, $SCALAR:ident) => {
            fn $FUNC_NAME<const ASC: bool>(
                expr: Arc<dyn PhysicalExpr>,
                left_col: Arc<dyn PhysicalExpr>,
                right_col: Arc<dyn PhysicalExpr>,
                seed: u64,
                expr_left: $TYPE,
                expr_right: $TYPE,
            ) -> Result<()> {
                let mut r = StdRng::seed_from_u64(seed);

                let (left_given, right_given, left_expected, right_expected) = if ASC {
                    let left = r.random_range((0 as $TYPE)..(1000 as $TYPE));
                    let right = r.random_range((0 as $TYPE)..(1000 as $TYPE));
                    (
                        (Some(left), None),
                        (Some(right), None),
                        (Some(<$TYPE>::max(left, right + expr_left)), None),
                        (Some(<$TYPE>::max(right, left + expr_right)), None),
                    )
                } else {
                    let left = r.random_range((0 as $TYPE)..(1000 as $TYPE));
                    let right = r.random_range((0 as $TYPE)..(1000 as $TYPE));
                    (
                        (None, Some(left)),
                        (None, Some(right)),
                        (None, Some(<$TYPE>::min(left, right + expr_left))),
                        (None, Some(<$TYPE>::min(right, left + expr_right))),
                    )
                };

                experiment(
                    expr,
                    (left_col.clone(), right_col.clone()),
                    Interval::make(left_given.0, left_given.1).unwrap(),
                    Interval::make(right_given.0, right_given.1).unwrap(),
                    Interval::make(left_expected.0, left_expected.1).unwrap(),
                    Interval::make(right_expected.0, right_expected.1).unwrap(),
                    PropagationResult::Success,
                    &Schema::new(vec![
                        Field::new(
                            left_col.downcast_ref::<Column>().unwrap().name(),
                            DataType::$SCALAR,
                            true,
                        ),
                        Field::new(
                            right_col.downcast_ref::<Column>().unwrap().name(),
                            DataType::$SCALAR,
                            true,
                        ),
                    ]),
                )
            }
        };
    }
    generate_cases!(generate_case_i32, i32, Int32);
    generate_cases!(generate_case_i64, i64, Int64);
    generate_cases!(generate_case_f32, f32, Float32);
    generate_cases!(generate_case_f64, f64, Float64);

    #[test]
    fn testing_not_possible() -> Result<()> {
        let left_col = Arc::new(Column::new("left_watermark", 0));
        let right_col = Arc::new(Column::new("right_watermark", 0));

        // left_watermark > right_watermark + 5
        let left_and_1 = Arc::new(BinaryExpr::new(
            Arc::clone(&left_col) as Arc<dyn PhysicalExpr>,
            Operator::Plus,
            Arc::new(Literal::new(ScalarValue::Int32(Some(5)))),
        ));
        let expr = Arc::new(BinaryExpr::new(
            left_and_1,
            Operator::Gt,
            Arc::clone(&right_col) as Arc<dyn PhysicalExpr>,
        ));
        experiment(
            expr,
            (
                Arc::clone(&left_col) as Arc<dyn PhysicalExpr>,
                Arc::clone(&right_col) as Arc<dyn PhysicalExpr>,
            ),
            Interval::make(Some(10_i32), Some(20_i32))?,
            Interval::make(Some(100), None)?,
            Interval::make(Some(10), Some(20))?,
            Interval::make(Some(100), None)?,
            PropagationResult::Infeasible,
            &Schema::new(vec![
                Field::new(left_col.name(), DataType::Int32, true),
                Field::new(right_col.name(), DataType::Int32, true),
            ]),
        )
    }

    macro_rules! integer_float_case_1 {
        ($TEST_FUNC_NAME:ident, $GENERATE_CASE_FUNC_NAME:ident, $TYPE:ty, $SCALAR:ident) => {
            #[rstest]
            #[test]
            fn $TEST_FUNC_NAME(
                #[values(0, 1, 2, 3, 4, 12, 32, 314, 3124, 123, 125, 211, 215, 4123)]
                seed: u64,
                #[values(Operator::Gt, Operator::GtEq)] greater_op: Operator,
                #[values(Operator::Lt, Operator::LtEq)] less_op: Operator,
            ) -> Result<()> {
                let left_col = Arc::new(Column::new("left_watermark", 0));
                let right_col = Arc::new(Column::new("right_watermark", 0));

                // left_watermark + 1 > right_watermark + 11 AND left_watermark + 3 < right_watermark + 33
                let expr = gen_conjunctive_numerical_expr(
                    left_col.clone(),
                    right_col.clone(),
                    (
                        Operator::Plus,
                        Operator::Plus,
                        Operator::Plus,
                        Operator::Plus,
                    ),
                    ScalarValue::$SCALAR(Some(1 as $TYPE)),
                    ScalarValue::$SCALAR(Some(11 as $TYPE)),
                    ScalarValue::$SCALAR(Some(3 as $TYPE)),
                    ScalarValue::$SCALAR(Some(33 as $TYPE)),
                    (greater_op, less_op),
                );
                // l > r + 10 AND r > l - 30
                let l_gt_r = 10 as $TYPE;
                let r_gt_l = -30 as $TYPE;
                $GENERATE_CASE_FUNC_NAME::<true>(
                    expr.clone(),
                    left_col.clone(),
                    right_col.clone(),
                    seed,
                    l_gt_r,
                    r_gt_l,
                )?;
                // Descending tests
                // r < l - 10 AND l < r + 30
                let r_lt_l = -l_gt_r;
                let l_lt_r = -r_gt_l;
                $GENERATE_CASE_FUNC_NAME::<false>(
                    expr, left_col, right_col, seed, l_lt_r, r_lt_l,
                )
            }
        };
    }

    integer_float_case_1!(case_1_i32, generate_case_i32, i32, Int32);
    integer_float_case_1!(case_1_i64, generate_case_i64, i64, Int64);
    integer_float_case_1!(case_1_f64, generate_case_f64, f64, Float64);
    integer_float_case_1!(case_1_f32, generate_case_f32, f32, Float32);

    macro_rules! integer_float_case_2 {
        ($TEST_FUNC_NAME:ident, $GENERATE_CASE_FUNC_NAME:ident, $TYPE:ty, $SCALAR:ident) => {
            #[rstest]
            #[test]
            fn $TEST_FUNC_NAME(
                #[values(0, 1, 2, 3, 4, 12, 32, 314, 3124, 123, 125, 211, 215, 4123)]
                seed: u64,
                #[values(Operator::Gt, Operator::GtEq)] greater_op: Operator,
                #[values(Operator::Lt, Operator::LtEq)] less_op: Operator,
            ) -> Result<()> {
                let left_col = Arc::new(Column::new("left_watermark", 0));
                let right_col = Arc::new(Column::new("right_watermark", 0));

                // left_watermark - 1 > right_watermark + 5 AND left_watermark + 3 < right_watermark + 10
                let expr = gen_conjunctive_numerical_expr(
                    left_col.clone(),
                    right_col.clone(),
                    (
                        Operator::Minus,
                        Operator::Plus,
                        Operator::Plus,
                        Operator::Plus,
                    ),
                    ScalarValue::$SCALAR(Some(1 as $TYPE)),
                    ScalarValue::$SCALAR(Some(5 as $TYPE)),
                    ScalarValue::$SCALAR(Some(3 as $TYPE)),
                    ScalarValue::$SCALAR(Some(10 as $TYPE)),
                    (greater_op, less_op),
                );
                // l > r + 6 AND r > l - 7
                let l_gt_r = 6 as $TYPE;
                let r_gt_l = -7 as $TYPE;
                $GENERATE_CASE_FUNC_NAME::<true>(
                    expr.clone(),
                    left_col.clone(),
                    right_col.clone(),
                    seed,
                    l_gt_r,
                    r_gt_l,
                )?;
                // Descending tests
                // r < l - 6 AND l < r + 7
                let r_lt_l = -l_gt_r;
                let l_lt_r = -r_gt_l;
                $GENERATE_CASE_FUNC_NAME::<false>(
                    expr, left_col, right_col, seed, l_lt_r, r_lt_l,
                )
            }
        };
    }

    integer_float_case_2!(case_2_i32, generate_case_i32, i32, Int32);
    integer_float_case_2!(case_2_i64, generate_case_i64, i64, Int64);
    integer_float_case_2!(case_2_f64, generate_case_f64, f64, Float64);
    integer_float_case_2!(case_2_f32, generate_case_f32, f32, Float32);

    macro_rules! integer_float_case_3 {
        ($TEST_FUNC_NAME:ident, $GENERATE_CASE_FUNC_NAME:ident, $TYPE:ty, $SCALAR:ident) => {
            #[rstest]
            #[test]
            fn $TEST_FUNC_NAME(
                #[values(0, 1, 2, 3, 4, 12, 32, 314, 3124, 123, 125, 211, 215, 4123)]
                seed: u64,
                #[values(Operator::Gt, Operator::GtEq)] greater_op: Operator,
                #[values(Operator::Lt, Operator::LtEq)] less_op: Operator,
            ) -> Result<()> {
                let left_col = Arc::new(Column::new("left_watermark", 0));
                let right_col = Arc::new(Column::new("right_watermark", 0));

                // left_watermark - 1 > right_watermark + 5 AND left_watermark - 3 < right_watermark + 10
                let expr = gen_conjunctive_numerical_expr(
                    left_col.clone(),
                    right_col.clone(),
                    (
                        Operator::Minus,
                        Operator::Plus,
                        Operator::Minus,
                        Operator::Plus,
                    ),
                    ScalarValue::$SCALAR(Some(1 as $TYPE)),
                    ScalarValue::$SCALAR(Some(5 as $TYPE)),
                    ScalarValue::$SCALAR(Some(3 as $TYPE)),
                    ScalarValue::$SCALAR(Some(10 as $TYPE)),
                    (greater_op, less_op),
                );
                // l > r + 6 AND r > l - 13
                let l_gt_r = 6 as $TYPE;
                let r_gt_l = -13 as $TYPE;
                $GENERATE_CASE_FUNC_NAME::<true>(
                    expr.clone(),
                    left_col.clone(),
                    right_col.clone(),
                    seed,
                    l_gt_r,
                    r_gt_l,
                )?;
                // Descending tests
                // r < l - 6 AND l < r + 13
                let r_lt_l = -l_gt_r;
                let l_lt_r = -r_gt_l;
                $GENERATE_CASE_FUNC_NAME::<false>(
                    expr, left_col, right_col, seed, l_lt_r, r_lt_l,
                )
            }
        };
    }

    integer_float_case_3!(case_3_i32, generate_case_i32, i32, Int32);
    integer_float_case_3!(case_3_i64, generate_case_i64, i64, Int64);
    integer_float_case_3!(case_3_f64, generate_case_f64, f64, Float64);
    integer_float_case_3!(case_3_f32, generate_case_f32, f32, Float32);

    macro_rules! integer_float_case_4 {
        ($TEST_FUNC_NAME:ident, $GENERATE_CASE_FUNC_NAME:ident, $TYPE:ty, $SCALAR:ident) => {
            #[rstest]
            #[test]
            fn $TEST_FUNC_NAME(
                #[values(0, 1, 2, 3, 4, 12, 32, 314, 3124, 123, 125, 211, 215, 4123)]
                seed: u64,
                #[values(Operator::Gt, Operator::GtEq)] greater_op: Operator,
                #[values(Operator::Lt, Operator::LtEq)] less_op: Operator,
            ) -> Result<()> {
                let left_col = Arc::new(Column::new("left_watermark", 0));
                let right_col = Arc::new(Column::new("right_watermark", 0));

                // left_watermark - 10 > right_watermark - 5 AND left_watermark - 30 < right_watermark - 3
                let expr = gen_conjunctive_numerical_expr(
                    left_col.clone(),
                    right_col.clone(),
                    (
                        Operator::Minus,
                        Operator::Minus,
                        Operator::Minus,
                        Operator::Plus,
                    ),
                    ScalarValue::$SCALAR(Some(10 as $TYPE)),
                    ScalarValue::$SCALAR(Some(5 as $TYPE)),
                    ScalarValue::$SCALAR(Some(3 as $TYPE)),
                    ScalarValue::$SCALAR(Some(10 as $TYPE)),
                    (greater_op, less_op),
                );
                // l > r + 5 AND r > l - 13
                let l_gt_r = 5 as $TYPE;
                let r_gt_l = -13 as $TYPE;
                $GENERATE_CASE_FUNC_NAME::<true>(
                    expr.clone(),
                    left_col.clone(),
                    right_col.clone(),
                    seed,
                    l_gt_r,
                    r_gt_l,
                )?;
                // Descending tests
                // r < l - 5 AND l < r + 13
                let r_lt_l = -l_gt_r;
                let l_lt_r = -r_gt_l;
                $GENERATE_CASE_FUNC_NAME::<false>(
                    expr, left_col, right_col, seed, l_lt_r, r_lt_l,
                )
            }
        };
    }

    integer_float_case_4!(case_4_i32, generate_case_i32, i32, Int32);
    integer_float_case_4!(case_4_i64, generate_case_i64, i64, Int64);
    integer_float_case_4!(case_4_f64, generate_case_f64, f64, Float64);
    integer_float_case_4!(case_4_f32, generate_case_f32, f32, Float32);

    macro_rules! integer_float_case_5 {
        ($TEST_FUNC_NAME:ident, $GENERATE_CASE_FUNC_NAME:ident, $TYPE:ty, $SCALAR:ident) => {
            #[rstest]
            #[test]
            fn $TEST_FUNC_NAME(
                #[values(0, 1, 2, 3, 4, 12, 32, 314, 3124, 123, 125, 211, 215, 4123)]
                seed: u64,
                #[values(Operator::Gt, Operator::GtEq)] greater_op: Operator,
                #[values(Operator::Lt, Operator::LtEq)] less_op: Operator,
            ) -> Result<()> {
                let left_col = Arc::new(Column::new("left_watermark", 0));
                let right_col = Arc::new(Column::new("right_watermark", 0));

                // left_watermark - 10 > right_watermark - 5 AND left_watermark - 30 < right_watermark - 3
                let expr = gen_conjunctive_numerical_expr(
                    left_col.clone(),
                    right_col.clone(),
                    (
                        Operator::Minus,
                        Operator::Minus,
                        Operator::Minus,
                        Operator::Minus,
                    ),
                    ScalarValue::$SCALAR(Some(10 as $TYPE)),
                    ScalarValue::$SCALAR(Some(5 as $TYPE)),
                    ScalarValue::$SCALAR(Some(30 as $TYPE)),
                    ScalarValue::$SCALAR(Some(3 as $TYPE)),
                    (greater_op, less_op),
                );
                // l > r + 5 AND r > l - 27
                let l_gt_r = 5 as $TYPE;
                let r_gt_l = -27 as $TYPE;
                $GENERATE_CASE_FUNC_NAME::<true>(
                    expr.clone(),
                    left_col.clone(),
                    right_col.clone(),
                    seed,
                    l_gt_r,
                    r_gt_l,
                )?;
                // Descending tests
                // r < l - 5 AND l < r + 27
                let r_lt_l = -l_gt_r;
                let l_lt_r = -r_gt_l;
                $GENERATE_CASE_FUNC_NAME::<false>(
                    expr, left_col, right_col, seed, l_lt_r, r_lt_l,
                )
            }
        };
    }

    integer_float_case_5!(case_5_i32, generate_case_i32, i32, Int32);
    integer_float_case_5!(case_5_i64, generate_case_i64, i64, Int64);
    integer_float_case_5!(case_5_f64, generate_case_f64, f64, Float64);
    integer_float_case_5!(case_5_f32, generate_case_f32, f32, Float32);

    #[test]
    fn test_gather_node_indices_dont_remove() -> Result<()> {
        // Expression: a@0 + b@1 + 1 > a@0 - b@1, given a@0 + b@1.
        // Do not remove a@0 or b@1, only remove edges since a@0 - b@1 also
        // depends on leaf nodes a@0 and b@1.
        let left_expr = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Plus,
                Arc::new(Column::new("b", 1)),
            )),
            Operator::Plus,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));

        let right_expr = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Minus,
            Arc::new(Column::new("b", 1)),
        ));
        let expr = Arc::new(BinaryExpr::new(left_expr, Operator::Gt, right_expr));
        let mut graph = ExprIntervalGraph::try_new(
            expr,
            &Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
            ]),
        )
        .unwrap();
        // Define a test leaf node.
        let leaf_node = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Plus,
            Arc::new(Column::new("b", 1)),
        ));
        // Store the current node count.
        let prev_node_count = graph.node_count();
        // Gather the index of node in the expression graph that match the test leaf node.
        graph.gather_node_indices(&[leaf_node]);
        // Store the final node count.
        let final_node_count = graph.node_count();
        // Assert that the final node count is equal the previous node count.
        // This means we did not remove any node.
        assert_eq!(prev_node_count, final_node_count);
        Ok(())
    }

    #[test]
    fn test_gather_node_indices_remove() -> Result<()> {
        // Expression: a@0 + b@1 + 1 > y@0 - z@1, given a@0 + b@1.
        // We expect to remove two nodes since we do not need a@ and b@.
        let left_expr = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Plus,
                Arc::new(Column::new("b", 1)),
            )),
            Operator::Plus,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));

        let right_expr = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("y", 0)),
            Operator::Minus,
            Arc::new(Column::new("z", 1)),
        ));
        let expr = Arc::new(BinaryExpr::new(left_expr, Operator::Gt, right_expr));
        let mut graph = ExprIntervalGraph::try_new(
            expr,
            &Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
                Field::new("y", DataType::Int32, true),
                Field::new("z", DataType::Int32, true),
            ]),
        )
        .unwrap();
        // Define a test leaf node.
        let leaf_node = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Plus,
            Arc::new(Column::new("b", 1)),
        ));
        // Store the current node count.
        let prev_node_count = graph.node_count();
        // Gather the index of node in the expression graph that match the test leaf node.
        graph.gather_node_indices(&[leaf_node]);
        // Store the final node count.
        let final_node_count = graph.node_count();
        // Assert that the final node count is two less than the previous node
        // count; i.e. that we did remove two nodes.
        assert_eq!(prev_node_count, final_node_count + 2);
        Ok(())
    }

    #[test]
    fn test_gather_node_indices_remove_one() -> Result<()> {
        // Expression: a@0 + b@1 + 1 > a@0 - z@1, given a@0 + b@1.
        // We expect to remove one nodesince we still need a@ but not b@.
        let left_expr = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Plus,
                Arc::new(Column::new("b", 1)),
            )),
            Operator::Plus,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));

        let right_expr = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Minus,
            Arc::new(Column::new("z", 1)),
        ));
        let expr = Arc::new(BinaryExpr::new(left_expr, Operator::Gt, right_expr));
        let mut graph = ExprIntervalGraph::try_new(
            expr,
            &Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
                Field::new("z", DataType::Int32, true),
            ]),
        )
        .unwrap();
        // Define a test leaf node.
        let leaf_node = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Plus,
            Arc::new(Column::new("b", 1)),
        ));
        // Store the current node count.
        let prev_node_count = graph.node_count();
        // Gather the index of node in the expression graph that match the test leaf node.
        graph.gather_node_indices(&[leaf_node]);
        // Store the final node count.
        let final_node_count = graph.node_count();
        // Assert that the final node count is one less than the previous node
        // count; i.e. that we did remove two nodes.
        assert_eq!(prev_node_count, final_node_count + 1);
        Ok(())
    }

    #[test]
    fn test_gather_node_indices_cannot_provide() -> Result<()> {
        // Expression: a@0 + 1 + b@1 > y@0 - z@1 -> provide a@0 + b@1
        // TODO: We expect nodes a@0 and b@1 to be pruned, and intervals to be provided from the a@0 + b@1 node.
        // However, we do not have an exact node for a@0 + b@1 due to the binary tree structure of the expressions.
        // Pruning and interval providing for BinaryExpr expressions are more challenging without exact matches.
        // Currently, we only support exact matches for BinaryExprs, but we plan to extend support beyond exact matches in the future.
        let left_expr = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Plus,
                Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
            )),
            Operator::Plus,
            Arc::new(Column::new("b", 1)),
        ));

        let right_expr = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("y", 0)),
            Operator::Minus,
            Arc::new(Column::new("z", 1)),
        ));
        let expr = Arc::new(BinaryExpr::new(left_expr, Operator::Gt, right_expr));
        let mut graph = ExprIntervalGraph::try_new(
            expr,
            &Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
                Field::new("y", DataType::Int32, true),
                Field::new("z", DataType::Int32, true),
            ]),
        )
        .unwrap();
        // Define a test leaf node.
        let leaf_node = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Plus,
            Arc::new(Column::new("b", 1)),
        ));
        // Store the current node count.
        let prev_node_count = graph.node_count();
        // Gather the index of node in the expression graph that match the test leaf node.
        graph.gather_node_indices(&[leaf_node]);
        // Store the final node count.
        let final_node_count = graph.node_count();
        // Assert that the final node count is equal the previous node count (i.e., no node was pruned).
        assert_eq!(prev_node_count, final_node_count);
        Ok(())
    }

    #[test]
    fn test_propagate_constraints_singleton_interval_at_right() -> Result<()> {
        let expression = BinaryExpr::new(
            Arc::new(Column::new("ts_column", 0)),
            Operator::Plus,
            Arc::new(Literal::new(ScalarValue::new_interval_mdn(0, 1, 321))),
        );
        let parent = Interval::try_new(
            // 15.10.2020 - 10:11:12.000_000_321 AM
            ScalarValue::TimestampNanosecond(Some(1_602_756_672_000_000_321), None),
            // 16.10.2020 - 10:11:12.000_000_321 AM
            ScalarValue::TimestampNanosecond(Some(1_602_843_072_000_000_321), None),
        )?;
        let left_child = Interval::try_new(
            // 10.10.2020 - 10:11:12 AM
            ScalarValue::TimestampNanosecond(Some(1_602_324_672_000_000_000), None),
            // 20.10.2020 - 10:11:12 AM
            ScalarValue::TimestampNanosecond(Some(1_603_188_672_000_000_000), None),
        )?;
        let right_child = Interval::try_new(
            // 1 day 321 ns
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano {
                months: 0,
                days: 1,
                nanoseconds: 321,
            })),
            // 1 day 321 ns
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano {
                months: 0,
                days: 1,
                nanoseconds: 321,
            })),
        )?;
        let children = vec![&left_child, &right_child];
        let result = expression
            .propagate_constraints(&parent, &children)?
            .unwrap();

        assert_eq!(
            vec![
                Interval::try_new(
                    // 14.10.2020 - 10:11:12 AM
                    ScalarValue::TimestampNanosecond(
                        Some(1_602_670_272_000_000_000),
                        None
                    ),
                    // 15.10.2020 - 10:11:12 AM
                    ScalarValue::TimestampNanosecond(
                        Some(1_602_756_672_000_000_000),
                        None
                    ),
                )?,
                Interval::try_new(
                    // 1 day 321 ns in Duration type
                    ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano {
                        months: 0,
                        days: 1,
                        nanoseconds: 321,
                    })),
                    // 1 day 321 ns in Duration type
                    ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano {
                        months: 0,
                        days: 1,
                        nanoseconds: 321,
                    })),
                )?
            ],
            result
        );

        Ok(())
    }

    #[test]
    fn test_propagate_constraints_column_interval_at_left() -> Result<()> {
        let expression = BinaryExpr::new(
            Arc::new(Column::new("interval_column", 1)),
            Operator::Plus,
            Arc::new(Column::new("ts_column", 0)),
        );
        let parent = Interval::try_new(
            // 15.10.2020 - 10:11:12 AM
            ScalarValue::TimestampMillisecond(Some(1_602_756_672_000), None),
            // 16.10.2020 - 10:11:12 AM
            ScalarValue::TimestampMillisecond(Some(1_602_843_072_000), None),
        )?;
        let right_child = Interval::try_new(
            // 10.10.2020 - 10:11:12 AM
            ScalarValue::TimestampMillisecond(Some(1_602_324_672_000), None),
            // 20.10.2020 - 10:11:12 AM
            ScalarValue::TimestampMillisecond(Some(1_603_188_672_000), None),
        )?;
        let left_child = Interval::try_new(
            // 2 days in millisecond
            ScalarValue::IntervalDayTime(Some(IntervalDayTime {
                days: 0,
                milliseconds: 172_800_000,
            })),
            // 10 days in millisecond
            ScalarValue::IntervalDayTime(Some(IntervalDayTime {
                days: 0,
                milliseconds: 864_000_000,
            })),
        )?;
        let children = vec![&left_child, &right_child];
        let result = expression
            .propagate_constraints(&parent, &children)?
            .unwrap();

        assert_eq!(
            vec![
                Interval::try_new(
                    // 2 days in millisecond
                    ScalarValue::IntervalDayTime(Some(IntervalDayTime {
                        days: 0,
                        milliseconds: 172_800_000,
                    })),
                    // 6 days
                    ScalarValue::IntervalDayTime(Some(IntervalDayTime {
                        days: 0,
                        milliseconds: 518_400_000,
                    })),
                )?,
                Interval::try_new(
                    // 10.10.2020 - 10:11:12 AM
                    ScalarValue::TimestampMillisecond(Some(1_602_324_672_000), None),
                    // 14.10.2020 - 10:11:12 AM
                    ScalarValue::TimestampMillisecond(Some(1_602_670_272_000), None),
                )?
            ],
            result
        );

        Ok(())
    }

    #[test]
    fn test_propagate_comparison() -> Result<()> {
        // In the examples below:
        // `left` is unbounded: [?, ?],
        // `right` is known to be [1000,1000]
        // so `left` < `right` results in no new knowledge of `right` but knowing that `left` is now < 1000:` [?, 999]
        let left = Interval::make_unbounded(&DataType::Int64)?;
        let right = Interval::make(Some(1000_i64), Some(1000_i64))?;
        assert_eq!(
            (Some((
                Interval::make(None, Some(999_i64))?,
                Interval::make(Some(1000_i64), Some(1000_i64))?,
            ))),
            propagate_comparison(&Operator::Lt, &Interval::TRUE, &left, &right)?
        );

        let left =
            Interval::make_unbounded(&DataType::Timestamp(TimeUnit::Nanosecond, None))?;
        let right = Interval::try_new(
            ScalarValue::TimestampNanosecond(Some(1000), None),
            ScalarValue::TimestampNanosecond(Some(1000), None),
        )?;
        assert_eq!(
            (Some((
                Interval::try_new(
                    ScalarValue::try_from(&DataType::Timestamp(
                        TimeUnit::Nanosecond,
                        None
                    ))
                    .unwrap(),
                    ScalarValue::TimestampNanosecond(Some(999), None),
                )?,
                Interval::try_new(
                    ScalarValue::TimestampNanosecond(Some(1000), None),
                    ScalarValue::TimestampNanosecond(Some(1000), None),
                )?
            ))),
            propagate_comparison(&Operator::Lt, &Interval::TRUE, &left, &right)?
        );

        let left = Interval::make_unbounded(&DataType::Timestamp(
            TimeUnit::Nanosecond,
            Some("+05:00".into()),
        ))?;
        let right = Interval::try_new(
            ScalarValue::TimestampNanosecond(Some(1000), Some("+05:00".into())),
            ScalarValue::TimestampNanosecond(Some(1000), Some("+05:00".into())),
        )?;
        assert_eq!(
            (Some((
                Interval::try_new(
                    ScalarValue::try_from(&DataType::Timestamp(
                        TimeUnit::Nanosecond,
                        Some("+05:00".into()),
                    ))
                    .unwrap(),
                    ScalarValue::TimestampNanosecond(Some(999), Some("+05:00".into())),
                )?,
                Interval::try_new(
                    ScalarValue::TimestampNanosecond(Some(1000), Some("+05:00".into())),
                    ScalarValue::TimestampNanosecond(Some(1000), Some("+05:00".into())),
                )?
            ))),
            propagate_comparison(&Operator::Lt, &Interval::TRUE, &left, &right)?
        );

        Ok(())
    }

    #[test]
    fn test_propagate_eq_false_identical_singletons() -> Result<()> {
        // When both children are the same single-point interval, `a = b` is
        // certainly true, so `NOT(a = b)` (parent = FALSE) is infeasible.
        // This is the only case the `Eq + FALSE` arm reports as infeasible;
        // see issue #19264 and PR #20138.
        let left = Interval::make(Some(0_i64), Some(0_i64))?;
        let right = Interval::make(Some(0_i64), Some(0_i64))?;
        assert_eq!(
            None,
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &left, &right)?
        );

        Ok(())
    }

    #[test]
    fn test_propagate_eq_false_signed_zero_singletons() -> Result<()> {
        // `-0.0` and `+0.0` are equal under SQL/IEEE-754 comparison
        // semantics, even though `ScalarValue::PartialEq` is bit-wise and
        // treats them as distinct. When both children are singletons that
        // are equal under comparison semantics, `a = b` is certainly true
        // and `NOT(a = b)` is infeasible.
        //
        // This case is reachable in nested boolean contexts (e.g.
        // `NOT(a = +0.0) AND b`) where the bottom-up pass does not
        // short-circuit before reaching `propagate_comparison`.
        let left = Interval::try_new(
            ScalarValue::Float32(Some(-0.0f32)),
            ScalarValue::Float32(Some(-0.0f32)),
        )?;
        let right = Interval::try_new(
            ScalarValue::Float32(Some(0.0f32)),
            ScalarValue::Float32(Some(0.0f32)),
        )?;
        assert_eq!(
            None,
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &left, &right)?
        );

        // Float64 variant.
        let left = Interval::try_new(
            ScalarValue::Float64(Some(-0.0f64)),
            ScalarValue::Float64(Some(-0.0f64)),
        )?;
        let right = Interval::try_new(
            ScalarValue::Float64(Some(0.0f64)),
            ScalarValue::Float64(Some(0.0f64)),
        )?;
        assert_eq!(
            None,
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &left, &right)?
        );

        Ok(())
    }

    #[test]
    fn test_propagate_eq_false_distinct_singletons() -> Result<()> {
        // Different single points: `a = b` is certainly false, so `NOT(a = b)`
        // is feasible. The children admit no further refinement, but must be
        // preserved rather than reported as infeasible.
        let left = Interval::make(Some(0_i64), Some(0_i64))?;
        let right = Interval::make(Some(1_i64), Some(1_i64))?;
        assert_eq!(
            Some((left.clone(), right.clone())),
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &left, &right)?
        );

        Ok(())
    }

    #[test]
    fn test_propagate_eq_false_overlapping_intervals() -> Result<()> {
        // The case from issue #19264: `a ∈ [-1, 1]`, `b = 0`. `a = b` is
        // possibly true (at a = 0) and possibly false, so `NOT(a = b)` is
        // feasible. Interval arithmetic cannot exclude the single point 0,
        // so the children are returned unchanged rather than as infeasible.
        let left = Interval::make(Some(-1_i64), Some(1_i64))?;
        let right = Interval::make(Some(0_i64), Some(0_i64))?;
        assert_eq!(
            Some((left.clone(), right.clone())),
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &left, &right)?
        );

        // Overlapping non-singleton intervals: same reasoning, feasible but
        // not refinable.
        let left = Interval::make(Some(-1_i64), Some(1_i64))?;
        let right = Interval::make(Some(0_i64), Some(2_i64))?;
        assert_eq!(
            Some((left.clone(), right.clone())),
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &left, &right)?
        );

        // A structurally singleton-looking `[NULL, NULL]` interval is
        // unbounded, not a known value, and must not be treated as equal to a
        // bounded singleton.
        let left = Interval::make(Some(0_i64), Some(0_i64))?;
        let right = Interval::make::<i64>(None, None)?;
        assert_eq!(
            Some((left.clone(), right.clone())),
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &left, &right)?
        );

        // Two fully unbounded intervals likewise provide no proof that the
        // operands are equal singletons.
        let left = Interval::make::<i64>(None, None)?;
        let right = Interval::make::<i64>(None, None)?;
        assert_eq!(
            Some((left.clone(), right.clone())),
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &left, &right)?
        );

        Ok(())
    }

    #[test]
    fn test_propagate_eq_false_signed_zero_interval_singleton() -> Result<()> {
        // `Interval::try_new` orders endpoints with `total_cmp`, so
        // `[-0.0, +0.0]` is a valid interval. Its endpoints differ bit-wise
        // but denote a single value under `Eq` comparison semantics, so
        // `a = 0.0` is certainly true over it and `NOT(a = 0.0)` is
        // infeasible. A bit-wise `lower() == upper()` singleton check would
        // miss this and report the input intervals as feasible.
        let left = Interval::try_new(
            ScalarValue::Float32(Some(-0.0f32)),
            ScalarValue::Float32(Some(0.0f32)),
        )?;
        let right = Interval::try_new(
            ScalarValue::Float32(Some(0.0f32)),
            ScalarValue::Float32(Some(0.0f32)),
        )?;
        assert_eq!(
            None,
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &left, &right)?
        );

        // The signed-zero span may sit on either side.
        assert_eq!(
            None,
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &right, &left)?
        );

        // Float64 variant.
        let left = Interval::try_new(
            ScalarValue::Float64(Some(-0.0f64)),
            ScalarValue::Float64(Some(0.0f64)),
        )?;
        let right = Interval::try_new(
            ScalarValue::Float64(Some(-0.0f64)),
            ScalarValue::Float64(Some(0.0f64)),
        )?;
        assert_eq!(
            None,
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &left, &right)?
        );

        // A genuinely wider float interval is still not a singleton.
        let left = Interval::try_new(
            ScalarValue::Float64(Some(-0.0f64)),
            ScalarValue::Float64(Some(1.0f64)),
        )?;
        let right = Interval::try_new(
            ScalarValue::Float64(Some(0.0f64)),
            ScalarValue::Float64(Some(0.0f64)),
        )?;
        assert_eq!(
            Some((left.clone(), right.clone())),
            propagate_comparison(&Operator::Eq, &Interval::FALSE, &left, &right)?
        );

        Ok(())
    }

    #[test]
    fn test_propagate_comparison_uncertain_parent_preserves_operands() -> Result<()> {
        // A `TRUE_OR_FALSE` parent proves nothing about either operand, so the
        // shared catch-all arm must return both children unchanged for every
        // comparison operator. Returning `None` here would be read as
        // infeasible and would discard satisfiable ranges (issue #19264).
        let left = Interval::make(Some(-1_i64), Some(5_i64))?;
        let right = Interval::make(Some(0_i64), Some(2_i64))?;
        for op in [
            Operator::Eq,
            Operator::Gt,
            Operator::GtEq,
            Operator::Lt,
            Operator::LtEq,
        ] {
            assert_eq!(
                Some((left.clone(), right.clone())),
                propagate_comparison(&op, &Interval::TRUE_OR_FALSE, &left, &right)?,
                "operands must be preserved for {op} under an uncertain parent"
            );
        }

        // Also holds for singleton and unbounded operands.
        let left = Interval::make(Some(0_i64), Some(0_i64))?;
        let right = Interval::make::<i64>(None, None)?;
        for op in [
            Operator::Eq,
            Operator::Gt,
            Operator::GtEq,
            Operator::Lt,
            Operator::LtEq,
        ] {
            assert_eq!(
                Some((left.clone(), right.clone())),
                propagate_comparison(&op, &Interval::TRUE_OR_FALSE, &left, &right)?,
                "operands must be preserved for {op} under an uncertain parent"
            );
        }

        Ok(())
    }

    #[test]
    fn test_propagate_or() -> Result<()> {
        let expr = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Or,
            Arc::new(Column::new("b", 1)),
        ));
        let parent = Interval::FALSE;
        let children_set = vec![
            vec![&Interval::FALSE, &Interval::TRUE_OR_FALSE],
            vec![&Interval::TRUE_OR_FALSE, &Interval::FALSE],
            vec![&Interval::FALSE, &Interval::FALSE],
            vec![&Interval::TRUE_OR_FALSE, &Interval::TRUE_OR_FALSE],
        ];
        for children in children_set {
            assert_eq!(
                expr.propagate_constraints(&parent, &children)?.unwrap(),
                vec![Interval::FALSE, Interval::FALSE],
            );
        }

        let parent = Interval::FALSE;
        let children_set = vec![
            vec![&Interval::TRUE, &Interval::TRUE_OR_FALSE],
            vec![&Interval::TRUE_OR_FALSE, &Interval::TRUE],
        ];
        for children in children_set {
            assert_eq!(expr.propagate_constraints(&parent, &children)?, None,);
        }

        let parent = Interval::TRUE;
        let children = vec![&Interval::FALSE, &Interval::TRUE_OR_FALSE];
        assert_eq!(
            expr.propagate_constraints(&parent, &children)?.unwrap(),
            vec![Interval::FALSE, Interval::TRUE]
        );

        let parent = Interval::TRUE;
        let children = vec![&Interval::TRUE_OR_FALSE, &Interval::TRUE_OR_FALSE];
        assert_eq!(
            expr.propagate_constraints(&parent, &children)?.unwrap(),
            // Empty means unchanged intervals.
            vec![]
        );

        Ok(())
    }

    #[test]
    fn test_propagate_certainly_false_and() -> Result<()> {
        let expr = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::And,
            Arc::new(Column::new("b", 1)),
        ));
        let parent = Interval::FALSE;
        let children_and_results_set = vec![
            (
                vec![&Interval::TRUE, &Interval::TRUE_OR_FALSE],
                vec![Interval::TRUE, Interval::FALSE],
            ),
            (
                vec![&Interval::TRUE_OR_FALSE, &Interval::TRUE],
                vec![Interval::FALSE, Interval::TRUE],
            ),
            (
                vec![&Interval::TRUE_OR_FALSE, &Interval::TRUE_OR_FALSE],
                // Empty means unchanged intervals.
                vec![],
            ),
            (vec![&Interval::FALSE, &Interval::TRUE_OR_FALSE], vec![]),
        ];
        for (children, result) in children_and_results_set {
            assert_eq!(
                expr.propagate_constraints(&parent, &children)?.unwrap(),
                result
            );
        }

        Ok(())
    }

    #[test]
    fn test_propagate_date_time_arithmetic_keeps_children() -> Result<()> {
        let day = 86_400_000;
        let hour = 3_600_000_000_000;
        let date32 = |v| ScalarValue::Date32(Some(v));
        let date64 = |v: i64| ScalarValue::Date64(Some(v * day));
        let time32 = |v: i32| ScalarValue::Time32Second(Some(v * 3_600));
        let time64 = |v: i64| ScalarValue::Time64Nanosecond(Some(v * hour));
        let interval = Interval::from(ScalarValue::new_interval_mdn(0, 1, 0));

        for (child, parent) in [
            (
                Interval::try_new(date32(1), date32(3))?,
                Interval::try_new(date32(2), date32(4))?,
            ),
            (
                Interval::try_new(date64(1), date64(3))?,
                Interval::try_new(date64(2), date64(4))?,
            ),
            (
                Interval::try_new(time32(1), time32(3))?,
                Interval::try_new(time32(5), time32(7))?,
            ),
            (
                Interval::try_new(time64(1), time64(3))?,
                Interval::try_new(time64(5), time64(7))?,
            ),
        ] {
            assert_eq!(
                propagate_arithmetic(&Operator::Plus, &parent, &child, &interval)?,
                Some((child.clone(), interval.clone())),
                "{} + interval",
                child.data_type()
            );
            assert_eq!(
                propagate_arithmetic(&Operator::Plus, &parent, &interval, &child)?,
                Some((interval.clone(), child.clone())),
                "interval + {}",
                child.data_type()
            );
        }

        // `Date - Date` is an `Int64` day count.
        let days = Interval::make(Some(0_i64), Some(1_i64))?;
        for dates in [
            Interval::try_new(date32(1), date32(3))?,
            Interval::try_new(date64(1), date64(3))?,
        ] {
            assert_eq!(
                propagate_arithmetic(&Operator::Minus, &days, &dates, &dates)?,
                Some((dates.clone(), dates.clone()))
            );
            assert_eq!(
                dates.sub(&dates)?,
                Interval::make_unbounded(&DataType::Int64)?
            );
        }
        Ok(())
    }

    #[test]
    fn test_evaluate_bounds_compares_signed_zeros_as_equal() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Float64, true),
        ]);
        let (a, b): (Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>) =
            (Arc::new(Column::new("a", 0)), Arc::new(Column::new("b", 1)));
        for (op, expected) in [
            (Operator::GtEq, Interval::TRUE),
            (Operator::LtEq, Interval::TRUE),
            (Operator::Eq, Interval::TRUE),
            (Operator::Gt, Interval::FALSE),
            (Operator::Lt, Interval::FALSE),
            (Operator::NotEq, Interval::FALSE),
        ] {
            for (left, right) in [(-0.0, 0.0), (0.0, -0.0)] {
                let expr = Arc::new(BinaryExpr::new(Arc::clone(&a), op, Arc::clone(&b)));
                let mut graph = ExprIntervalGraph::try_new(expr, &schema)?;
                let nodes = graph.gather_node_indices(&[Arc::clone(&a), Arc::clone(&b)]);
                graph.assign_intervals(&[
                    (nodes[0].1, Interval::make(Some(left), Some(left))?),
                    (nodes[1].1, Interval::make(Some(right), Some(right))?),
                ]);
                assert_eq!(
                    graph.evaluate_bounds()?,
                    &expected,
                    "{left:?} {op} {right:?}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_is_certainly_false_checks_both_signs_of_divisor() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Float64, true),
        ]);
        let (a, b) = (col("a", &schema)?, col("b", &schema)?);
        let binary = |l: &Arc<dyn PhysicalExpr>, op, r: &Arc<dyn PhysicalExpr>| {
            binary(Arc::clone(l), op, Arc::clone(r), &schema)
        };
        let ratio = binary(&a, Operator::Divide, &b)?;
        let inverse = binary(&b, Operator::Divide, &a)?;
        let window = |ratio| -> Result<_> {
            let lower = binary(ratio, Operator::GtEq, &lit(0.9))?;
            let upper = binary(ratio, Operator::LtEq, &lit(1.1))?;
            binary(&lower, Operator::And, &upper)
        };
        let near_one = window(&ratio)?;
        let shifted_b = binary(&b, Operator::Plus, &lit(1.0))?;
        let shifted = binary(&a, Operator::Divide, &shifted_b)?;
        let near_one_shifted = window(&shifted)?;
        let huge = binary(&ratio, Operator::Gt, &lit(1e300))?;
        let very_negative = binary(&ratio, Operator::Lt, &lit(-1000.0))?;
        let near_one_or_zero = binary(
            &near_one,
            Operator::Or,
            &binary(&b, Operator::Eq, &lit(0.0))?,
        )?;
        let two_divisors = binary(&near_one, Operator::And, &window(&inverse)?)?;

        // Two divisors where one depends on the other, in both orders.
        let offset_b = binary(&b, Operator::Plus, &lit(50.0))?;
        let offset_ratio = binary(&a, Operator::Divide, &offset_b)?;
        let and_bounded = |window, ratio| -> Result<_> {
            let bounded = binary(ratio, Operator::LtEq, &lit(1e300))?;
            Ok([
                binary(window, Operator::And, &bounded)?,
                binary(&bounded, Operator::And, window)?,
            ])
        };
        let near_one_offset = window(&offset_ratio)?;
        let [window_first, window_last] = and_bounded(&near_one, &offset_ratio)?;
        let [offset_first, offset_last] = and_bounded(&near_one_offset, &ratio)?;

        let point = |x| (Some(x), Some(x));
        let cases = [
            (&near_one, point(100.0), (None, Some(90.0)), true),
            (&near_one, point(100.0), (None, Some(100.0)), false),
            (&near_one, point(100.0), (Some(-90.0), None), false),
            (&near_one, point(-100.0), (Some(-90.0), None), true),
            (&near_one, point(-100.0), (Some(-100.0), None), false),
            (&near_one, (Some(100.0), None), (None, Some(90.0)), true),
            (&near_one_shifted, point(100.0), (None, Some(80.0)), true),
            (&near_one_shifted, point(100.0), (None, Some(90.0)), false),
            // The dividend can be close to zero as well.
            (
                &near_one,
                (Some(0.0), Some(100.0)),
                (None, Some(90.0)),
                false,
            ),
            (
                &near_one,
                (Some(-1.0), Some(100.0)),
                (None, Some(90.0)),
                false,
            ),
            // Only zero itself is left on one side.
            (&near_one, point(100.0), (Some(-5.0), Some(0.0)), true),
            (&near_one, point(100.0), point(0.0), true),
            (&near_one, point(100.0), point(-0.0), true),
            // Dividing by zero gives an infinity, whose sign depends on both operands.
            (&huge, point(1e-300), (Some(0.0), Some(1.0)), false),
            (&huge, point(1e-300), (Some(-1.0), Some(-0.0)), false),
            (&very_negative, point(1.0), (Some(0.0), Some(1.0)), false),
            (&very_negative, point(1.0), (Some(0.5), Some(1.0)), true),
            // The divisor keeps its zero for the rest of the filter.
            (&near_one_or_zero, point(100.0), (None, Some(90.0)), false),
            (&near_one_or_zero, point(100.0), (None, Some(-1.0)), true),
            // Every divisor is tried, but only one is split at a time.
            (&window_first, point(100.0), (None, Some(90.0)), true),
            (&window_last, point(100.0), (None, Some(90.0)), true),
            (
                &two_divisors,
                (Some(-100.0), Some(100.0)),
                (None, Some(90.0)),
                false,
            ),
            // True for b = 50, although b <= 0 alone would rule it out.
            (&offset_first, point(100.0), (None, Some(90.0)), false),
            (&offset_last, point(100.0), (None, Some(90.0)), false),
        ];
        for (expr, (a_lower, a_upper), (b_lower, b_upper), expected) in cases {
            let mut graph = ExprIntervalGraph::try_new(Arc::clone(expr), &schema)?;
            let nodes = graph.gather_node_indices(&[Arc::clone(&a), Arc::clone(&b)]);
            let b_interval = Interval::make(b_lower, b_upper)?;
            graph.assign_intervals(&[
                (nodes[0].1, Interval::make(a_lower, a_upper)?),
                (nodes[1].1, b_interval.clone()),
            ]);
            let case = format!(
                "{expr} with a in {a_lower:?}..{a_upper:?}, b in {b_lower:?}..{b_upper:?}"
            );
            assert_eq!(graph.is_certainly_false()?, expected, "{case}");
            let b_node = NodeIndex::from(nodes[1].1 as DefaultIx);
            assert_eq!(graph.graph[b_node].interval(), &b_interval, "{case}");
        }
        Ok(())
    }

    #[test]
    fn test_is_certainly_false_covers_nan_from_infinities() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Float64, true),
        ]);
        let (a, b) = (col("a", &schema)?, col("b", &schema)?);
        let binary = |l: &Arc<dyn PhysicalExpr>, op, r: &Arc<dyn PhysicalExpr>| {
            binary(Arc::clone(l), op, Arc::clone(r), &schema)
        };
        let ratio = binary(&a, Operator::Divide, &b)?;
        let scaled = binary(&ratio, Operator::Multiply, &lit(2.0))?;
        let product = binary(&a, Operator::Multiply, &b)?;
        let window = |ratio| -> Result<_> {
            let lower = binary(ratio, Operator::GtEq, &lit(0.9))?;
            let upper = binary(ratio, Operator::LtEq, &lit(1.1))?;
            binary(&lower, Operator::And, &upper)
        };
        let near_one = window(&ratio)?;
        let scaled_near_one = window(&scaled)?;
        let positive = binary(&ratio, Operator::Gt, &lit(0.0))?;
        let negative = binary(&ratio, Operator::Lt, &lit(0.0))?;
        let scaled_positive = binary(&scaled, Operator::Gt, &lit(0.0))?;
        let inverse = binary(&b, Operator::Divide, &a)?;
        let both_positive = binary(
            &positive,
            Operator::And,
            &binary(&inverse, Operator::Gt, &lit(0.0))?,
        )?;
        let positive_for_positive_b = binary(
            &positive,
            Operator::And,
            &binary(&b, Operator::Gt, &lit(0.0))?,
        )?;
        let product_positive = binary(&product, Operator::Gt, &lit(0.0))?;

        let to_neg_inf = (None, Some(-5.0));
        let to_inf = (Some(2.0), None);
        let cases = [
            // NaN can compare as greater or less than all other values.
            (&positive, to_neg_inf, to_inf, false),
            (&negative, (Some(5.0), None), to_inf, false),
            (&scaled_positive, to_neg_inf, to_inf, false),
            // It is never between two values.
            (&near_one, to_neg_inf, to_inf, true),
            (&scaled_near_one, to_neg_inf, to_inf, true),
            // Only one side can be infinite.
            (&positive, (Some(-9.0), Some(-5.0)), to_inf, true),
            (&positive, to_neg_inf, (Some(2.0), Some(3.0)), true),
            // Both quotients are NaN for the same row.
            (&both_positive, to_neg_inf, to_inf, false),
            // These need the sign of the divisor as well.
            (
                &positive_for_positive_b,
                to_neg_inf,
                (Some(-3.0), None),
                false,
            ),
            (&near_one, to_neg_inf, (Some(-3.0), None), true),
            // Multiplying either zero by an infinity gives NaN.
            (&product_positive, (Some(-5.0), Some(-0.0)), to_inf, false),
            (&product_positive, (Some(-5.0), Some(-1.0)), to_inf, true),
        ];
        for (expr, (a_lower, a_upper), (b_lower, b_upper), expected) in cases {
            let mut graph = ExprIntervalGraph::try_new(Arc::clone(expr), &schema)?;
            let nodes = graph.gather_node_indices(&[Arc::clone(&a), Arc::clone(&b)]);
            graph.assign_intervals(&[
                (nodes[0].1, Interval::make(a_lower, a_upper)?),
                (nodes[1].1, Interval::make(b_lower, b_upper)?),
            ]);
            assert_eq!(
                graph.is_certainly_false()?,
                expected,
                "{expr} with a in {a_lower:?}..{a_upper:?}, b in {b_lower:?}..{b_upper:?}"
            );
        }
        Ok(())
    }
}
