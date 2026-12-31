// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Reorder conjunctive (`AND`) predicates so that cheap predicates run before
//! expensive ones.
//!
//! DataFusion's `AND` evaluator short-circuits the right-hand side when the
//! left-hand side keeps few rows, so leading with a cheap predicate shrinks
//! the batch that expensive ones see.
//!
//! The cost of evaluating a predicate is assessed with a simple, conservative
//! heuristic: we define an allow-list of cheap operations, and consider an
//! expression to be cheap if it consists ONLY of cheap operations; everything
//! else is considered expensive. The sort of stable, so order within each
//! class is preserved.
//!
//! This reordering scheme is intentionally simple; many enhancements are
//! possible (e.g., consider both cost and selectivity, build a more complex
//! cost model, add estimated evaluation cost for individual UDFs).

use datafusion_common::ExprSchema;
use datafusion_common::tree_node::TreeNode;
use datafusion_expr::{BinaryExpr, Expr, Operator};

/// Stable partition of `predicates`: cheap first, then expensive.
///
/// Returns `(predicates, changed)`. When `changed` is `false` the input was
/// already cheap-first and the caller can skip rebuilding the conjunction.
pub(crate) fn reorder_predicates(
    predicates: Vec<Expr>,
    schema: &dyn ExprSchema,
) -> (Vec<Expr>, bool) {
    if predicates.len() <= 1 {
        return (predicates, false);
    }

    // Volatile predicates may have observable side-effects and reordering
    // conjuncts can change how many times they evaluate.  Preserve user order
    // if any predicate contains a volatile expression.
    if predicates.iter().any(Expr::is_volatile) {
        return (predicates, false);
    }

    let classes: Vec<bool> = predicates
        .iter()
        .map(|p| is_cheap_predicate(p) && !p.is_fallible(schema))
        .collect();

    // A reorder is needed iff an expensive predicate precedes a cheap one
    let needs_reorder = classes.array_windows().any(|&[a, b]| !a && b);
    if !needs_reorder {
        return (predicates, false);
    }

    let mut cheap = Vec::with_capacity(predicates.len());
    let mut expensive = Vec::new();
    for (p, is_cheap) in predicates.into_iter().zip(classes) {
        if is_cheap {
            cheap.push(p);
        } else {
            expensive.push(p);
        }
    }
    cheap.extend(expensive);
    (cheap, true)
}

/// Returns true if every node in `expr`'s tree is cheap.
fn is_cheap_predicate(expr: &Expr) -> bool {
    !expr
        .exists(|node| Ok(!is_cheap_node(node)))
        .expect("is_cheap_node is infallible")
}

/// Returns true if `expr` is itself cheap.
///
/// We use a simple, conservative heuristic to determine if an expression is
/// cheap to evaluate: we enumerate known-cheap operations (e.g., equality
/// comparisons, negations, casts), and consider anything outside this list to
/// be expensive. New/unrecognized expressions therefore default to being
/// expensive.
fn is_cheap_node(expr: &Expr) -> bool {
    match expr {
        // Direct reads and literals.
        Expr::Column(_)
        | Expr::Literal(_, _)
        | Expr::ScalarVariable(_, _)
        | Expr::Placeholder(_)
        | Expr::OuterReferenceColumn(_, _)
        | Expr::LambdaVariable(_)
        // Wrappers; children are walked separately by `is_cheap_predicate`.
        | Expr::Alias(_)
        // Single-row unary predicates and arithmetic negation.
        | Expr::Not(_)
        | Expr::Negative(_)
        | Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsNotUnknown(_)
        // Composite cheap forms; child expressions are walked separately.
        | Expr::Between(_)
        | Expr::Case(_)
        | Expr::Cast(_)
        | Expr::TryCast(_)
        | Expr::InList(_) => true,
        // BinaryExpr is cheap unless the operator is LIKE or regexp matching.
        Expr::BinaryExpr(BinaryExpr { op, .. }) => !matches!(
            op,
            Operator::LikeMatch
                | Operator::ILikeMatch
                | Operator::NotLikeMatch
                | Operator::NotILikeMatch
                | Operator::RegexMatch
                | Operator::RegexIMatch
                | Operator::RegexNotMatch
                | Operator::RegexNotIMatch
        ),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::DFSchema;
    use datafusion_expr::{col, lit};

    fn test_schema() -> DFSchema {
        DFSchema::try_from(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
            Field::new("c", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("kind", DataType::Utf8, true),
            Field::new("denom", DataType::Int32, true),
        ]))
        .unwrap()
    }

    #[test]
    fn like_predicate_moves_after_equality() {
        let schema = test_schema();
        let cheap = col("a").eq(lit(1));
        let expensive = col("b").like(lit("%foo%"));
        let (out, changed) =
            reorder_predicates(vec![expensive.clone(), cheap.clone()], &schema);
        assert_eq!(out, vec![cheap, expensive]);
        assert!(changed);
    }

    #[test]
    fn order_among_cheap_predicates_is_preserved() {
        let schema = test_schema();
        let p1 = col("a").eq(lit(1));
        let p2 = col("b").eq(lit(2));
        let p3 = col("c").eq(lit(3));
        let input = vec![p1.clone(), p2.clone(), p3.clone()];
        let (out, changed) = reorder_predicates(input.clone(), &schema);
        assert_eq!(out, input);
        assert!(!changed);
    }

    #[test]
    fn order_among_expensive_predicates_is_preserved() {
        let schema = test_schema();
        let p1 = col("a").like(lit("%a%"));
        let p2 = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(col("b")),
            Operator::RegexMatch,
            Box::new(lit("foo")),
        ));
        let p3 = col("c").like(lit("%c%"));
        let input = vec![p1.clone(), p2.clone(), p3.clone()];
        let (out, changed) = reorder_predicates(input.clone(), &schema);
        assert_eq!(out, input);
        assert!(!changed);
    }

    #[test]
    fn already_cheap_first_reports_no_change() {
        let schema = test_schema();
        let cheap = col("a").eq(lit(1));
        let expensive = col("b").like(lit("%a%"));
        let input = vec![cheap.clone(), expensive.clone()];
        let (out, changed) = reorder_predicates(input.clone(), &schema);
        assert_eq!(out, input);
        assert!(!changed);
    }

    #[test]
    fn nested_expensive_under_not_is_expensive() {
        let schema = test_schema();
        // The top node is `Not`, which is on the cheap allow-list. The walk
        // must descend into the `Like` to flag this predicate as expensive.
        let cheap = col("a").eq(lit(1));
        let nested = Expr::Not(Box::new(col("b").like(lit("%foo%"))));
        let (out, changed) =
            reorder_predicates(vec![nested.clone(), cheap.clone()], &schema);
        assert_eq!(out, vec![cheap, nested]);
        assert!(changed);
    }

    #[test]
    fn fallible_predicate_does_not_move_ahead_of_expensive_guard() {
        let schema = test_schema();
        let guard = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(col("s")),
            Operator::RegexMatch,
            Box::new(lit("^[0-9]+$")),
        ));
        let cast_pred = datafusion_expr::cast(col("s"), DataType::Int32).eq(lit(50));
        let input = vec![guard.clone(), cast_pred.clone()];
        let (out, changed) = reorder_predicates(input.clone(), &schema);
        assert_eq!(out, input);
        assert!(!changed);
    }

    #[test]
    fn lossless_widening_cast_still_moves_ahead_of_expensive_guard() {
        let schema = test_schema();
        let expensive = col("b").like(lit("%foo%"));
        let widening_cast =
            datafusion_expr::cast(col("a"), DataType::Int64).eq(lit(50_i64));
        let (out, changed) =
            reorder_predicates(vec![expensive.clone(), widening_cast.clone()], &schema);
        assert_eq!(out, vec![widening_cast, expensive]);
        assert!(changed);
    }

    #[test]
    fn cheap_infallible_moves_ahead_of_guard_and_fallible() {
        let schema = test_schema();
        let guard = col("s").like(lit("%5%"));
        let cheap = col("kind").eq(lit("num"));
        let fallible = (lit(100) / col("denom")).eq(lit(50));
        let (out, changed) = reorder_predicates(
            vec![guard.clone(), cheap.clone(), fallible.clone()],
            &schema,
        );
        assert_eq!(out, vec![cheap, guard, fallible]);
        assert!(changed);
    }
}
