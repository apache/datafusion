// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Utility functions for expression simplification

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, Hash, Hasher, RandomState};

use datafusion_common::cse::{HashNode, NormalizeEq, Normalizeable};
use datafusion_common::hash_utils::combine_hashes;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{
    Case, Expr, Like, Operator,
    expr::{Between, BinaryExpr, InList},
    expr_fn::{and, or},
};

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
pub fn expr_eq_fast(a: &Expr, b: &Expr) -> bool {
    if std::mem::discriminant(a) != std::mem::discriminant(b) {
        return false;
    }
    if let (Expr::BinaryExpr(l), Expr::BinaryExpr(r)) = (a, b) {
        // Check `op` before `left` so mismatched chains fail in O(1) without descending `left`.
        return l.op == r.op
            && expr_eq_fast(&l.left, &r.left)
            && expr_eq_fast(&l.right, &r.right);
    }
    a == b
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn normalized_expr_hash(expr: &Expr, random_state: &RandomState) -> u64 {
    let mut hasher = random_state.build_hasher();
    expr.hash_node(&mut hasher);
    let node_hash = hasher.finish();

    if expr.can_normalize()
        && let Expr::BinaryExpr(BinaryExpr { left, right, .. }) = expr
    {
        let h1 = normalized_expr_hash(left, random_state);
        let h2 = normalized_expr_hash(right, random_state);
        let (lo, hi) = if h1 <= h2 { (h1, h2) } else { (h2, h1) };
        return combine_hashes(combine_hashes(node_hash, lo), hi);
    }

    let mut acc = node_hash;
    let _ = expr.apply_children(|child| {
        acc = combine_hashes(acc, normalized_expr_hash(child, random_state));
        Ok(TreeNodeRecursion::Continue)
    });
    acc
}

struct NormalizedExprKey<'a> {
    hash: u64,
    expr: &'a Expr,
}

impl Hash for NormalizedExprKey<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

impl PartialEq for NormalizedExprKey<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.hash == other.hash && self.expr.normalize_eq(other.expr)
    }
}

impl Eq for NormalizedExprKey<'_> {}

enum PruneFrame {
    Visit(Expr),
    Combine,
}

/// Removes the leaves at `drop_indices` (sorted ascending, left-to-right leaf order)
/// from a maximal `target_op` tree while preserving the structure of surviving nodes.
fn prune_chain_leaves(
    expr: Expr,
    target_op: Operator,
    drop_indices: &[usize],
) -> Option<Expr> {
    let mut frames = vec![PruneFrame::Visit(expr)];
    let mut results: Vec<Option<Expr>> = Vec::new();
    let mut leaf_idx = 0usize;
    let mut drop_pos = 0usize;

    while let Some(frame) = frames.pop() {
        match frame {
            PruneFrame::Visit(node) => match node {
                Expr::BinaryExpr(BinaryExpr { left, op, right }) if op == target_op => {
                    frames.push(PruneFrame::Combine);
                    frames.push(PruneFrame::Visit(*right));
                    frames.push(PruneFrame::Visit(*left));
                }
                other => {
                    if drop_indices.get(drop_pos) == Some(&leaf_idx) {
                        drop_pos += 1;
                        results.push(None);
                    } else {
                        results.push(Some(other));
                    }
                    leaf_idx += 1;
                }
            },
            PruneFrame::Combine => {
                let right = results.pop().unwrap();
                let left = results.pop().unwrap();
                let combined = match (left, right) {
                    (Some(l), Some(r)) => Some(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(l),
                        target_op,
                        Box::new(r),
                    ))),
                    (Some(l), None) => Some(l),
                    (None, Some(r)) => Some(r),
                    (None, None) => None,
                };
                results.push(combined);
            }
        }
    }

    results.pop().flatten()
}

/// Deduplicates non-volatile leaves across a maximal chain of an idempotent binary
/// operator (`Or`, `And`, `BitwiseAnd`, `BitwiseOr`) in O(N) time using [`NormalizeEq`].
pub fn deduplicate_idempotent_chain(
    expr: Expr,
    target_op: Operator,
    random_state: &RandomState,
) -> Transformed<Expr> {
    let mut stack = vec![&expr];
    let mut seen: HashSet<NormalizedExprKey<'_>> = HashSet::new();
    let mut drop_indices: Vec<usize> = Vec::new();
    let mut leaf_idx = 0usize;

    while let Some(node) = stack.pop() {
        if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = node
            && *op == target_op
        {
            stack.push(right);
            stack.push(left);
        } else {
            let key = NormalizedExprKey {
                hash: normalized_expr_hash(node, random_state),
                expr: node,
            };
            if !seen.insert(key) && !node.is_volatile() {
                drop_indices.push(leaf_idx);
            }
            leaf_idx += 1;
        }
    }

    if drop_indices.is_empty() {
        return Transformed::no(expr);
    }

    Transformed::yes(
        prune_chain_leaves(expr, target_op, &drop_indices)
            .expect("idempotent deduplication keeps at least the first leaf"),
    )
}

#[derive(Clone, Copy)]
struct LeafOccurrence {
    idx: usize,
    depth: usize,
}

enum XorOccurrences {
    One(LeafOccurrence),
    Many(Vec<LeafOccurrence>),
}

/// Cancels pairs of identical non-nullable, non-volatile leaves across a maximal
/// `BitwiseXor` chain in O(N) time using [`NormalizeEq`].
pub fn cancel_xor_chain(
    expr: Expr,
    info: &SimplifyContext,
    random_state: &RandomState,
) -> Result<Transformed<Expr>> {
    let mut stack = vec![(&expr, 0usize)];
    let mut groups: HashMap<NormalizedExprKey<'_>, XorOccurrences> = HashMap::new();
    let mut leaf_idx = 0usize;

    while let Some((node, depth)) = stack.pop() {
        if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = node
            && *op == Operator::BitwiseXor
        {
            stack.push((right, depth + 1));
            stack.push((left, depth + 1));
        } else {
            let key = NormalizedExprKey {
                hash: normalized_expr_hash(node, random_state),
                expr: node,
            };
            let occurrence = LeafOccurrence {
                idx: leaf_idx,
                depth,
            };
            groups
                .entry(key)
                .and_modify(|occ| match occ {
                    XorOccurrences::One(prev) => {
                        *occ = XorOccurrences::Many(vec![*prev, occurrence]);
                    }
                    XorOccurrences::Many(list) => list.push(occurrence),
                })
                .or_insert(XorOccurrences::One(occurrence));
            leaf_idx += 1;
        }
    }

    let mut drop_indices: Vec<usize> = Vec::new();
    for (key, occ) in &groups {
        let XorOccurrences::Many(list) = occ else {
            continue;
        };
        if key.expr.is_volatile() || info.nullable(key.expr)? {
            continue;
        }
        if list.len() % 2 == 0 {
            drop_indices.extend(list.iter().map(|occ| occ.idx));
        } else {
            // Keep the shallowest occurrence so outer structure matches pairwise cancellation.
            let keep = list.iter().min_by_key(|occ| (occ.depth, occ.idx)).unwrap();
            drop_indices.extend(
                list.iter()
                    .filter(|occ| occ.idx != keep.idx)
                    .map(|occ| occ.idx),
            );
        }
    }

    if drop_indices.is_empty() {
        return Ok(Transformed::no(expr));
    }

    if drop_indices.len() == leaf_idx {
        let zero = ScalarValue::new_zero(&info.get_data_type(&expr)?)?;
        return Ok(Transformed::yes(Expr::Literal(zero, None)));
    }

    drop_indices.sort_unstable();
    let pruned = prune_chain_leaves(expr, Operator::BitwiseXor, &drop_indices)
        .expect("at least one leaf survives when drop_indices.len() < leaf_idx");
    Ok(Transformed::yes(pruned))
}

pub fn is_zero(s: &Expr) -> bool {
    if let Expr::Literal(sv, _) = s
        && sv.data_type().is_numeric()
    {
        // unwrap safe since numeric types always have a 0 value
        sv == &ScalarValue::new_zero(&sv.data_type()).unwrap()
    } else {
        false
    }
}

pub fn is_one(s: &Expr) -> bool {
    if let Expr::Literal(sv, _) = s
        && sv.data_type().is_numeric()
        // there are edge cases like negative scale decimals not being able to
        // create a one value so this can fail
        && let Ok(one) = ScalarValue::new_one(&sv.data_type())
    {
        sv == &one
    } else {
        false
    }
}

pub fn is_true(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(ScalarValue::Boolean(Some(v)), _) => *v,
        _ => false,
    }
}

/// returns true if expr is a
/// `Expr::Literal(ScalarValue::Boolean(v))` , false otherwise
pub fn is_bool_lit(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(ScalarValue::Boolean(_), _))
}

/// Return a literal NULL value of Boolean data type
pub fn lit_bool_null() -> Expr {
    Expr::Literal(ScalarValue::Boolean(None), None)
}

pub fn is_null(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(v, _) => v.is_null(),
        _ => false,
    }
}

pub fn is_false(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(ScalarValue::Boolean(Some(v)), _) => !(*v),
        _ => false,
    }
}

/// returns true if `haystack` looks like (needle OP X) or (X OP needle)
pub fn is_op_with(target_op: Operator, haystack: &Expr, needle: &Expr) -> bool {
    matches!(
        haystack,
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if op == &target_op
                && (expr_eq_fast(needle, left) || expr_eq_fast(needle, right))
                && !needle.is_volatile()
    )
}

pub fn can_reduce_to_equal_statement(haystack: &Expr, needle: &Expr) -> bool {
    match (haystack, needle) {
        // a >= constant and constant <= a => a = constant
        (
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::GtEq,
                right,
            }),
            Expr::BinaryExpr(BinaryExpr {
                left: n_left,
                op: Operator::LtEq,
                right: n_right,
            }),
        ) if left == n_left && right == n_right => true,
        _ => false,
    }
}

/// returns true if `not_expr` is !`expr` (not)
pub fn is_not_of(not_expr: &Expr, expr: &Expr) -> bool {
    matches!(not_expr, Expr::Not(inner) if expr == inner.as_ref())
}

/// returns the contained boolean value in `expr` as
/// `Expr::Literal(ScalarValue::Boolean(v))`.
pub fn as_bool_lit(expr: &Expr) -> Result<Option<bool>> {
    match expr {
        Expr::Literal(ScalarValue::Boolean(v), _) => Ok(*v),
        _ => internal_err!("Expected boolean literal, got {expr:?}"),
    }
}

pub fn is_case_with_literal_outputs(expr: &Expr) -> bool {
    match expr {
        Expr::Case(Case {
            expr: None,
            when_then_expr,
            else_expr,
        }) => {
            when_then_expr.iter().all(|(_, then)| is_lit(then))
                && else_expr.as_deref().is_none_or(is_lit)
        }
        _ => false,
    }
}

pub fn into_case(expr: Expr) -> Result<Case> {
    match expr {
        Expr::Case(case) => Ok(case),
        _ => internal_err!("Expected case, got {expr:?}"),
    }
}

pub fn is_lit(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(_, _))
}

/// Returns true if `expr` is already simplified when no column guarantees
/// apply.
///
/// Canonicalization, constant evaluation, algebraic simplification, and
/// IN-list shortening never rewrite a bare [`Expr::Column`] or
/// [`Expr::Literal`], so callers can skip schema building,
/// [`super::ExprSimplifier`] setup, and tree rewrites for them.
pub(super) fn is_trivially_simplified(expr: &Expr) -> bool {
    matches!(expr, Expr::Column(_) | Expr::Literal(_, _))
}

/// Checks if `eq_expr` is `A = L1` and `ne_expr` is `A != L2` where L1 != L2.
/// This pattern can be simplified to just `A = L1` since if A equals L1
/// and L1 is different from L2, then A is automatically not equal to L2.
pub fn is_eq_and_ne_with_different_literal(eq_expr: &Expr, ne_expr: &Expr) -> bool {
    fn literals_differ(left: &Expr, right: &Expr) -> bool {
        match (left, right) {
            (
                Expr::Literal(left_value, left_metadata),
                Expr::Literal(right_value, right_metadata),
            ) => {
                left_metadata != right_metadata
                    || left_value.clone().normalize() != right_value.clone().normalize()
            }
            _ => left != right,
        }
    }

    fn extract_var_and_literal(expr: &Expr) -> Option<(&Expr, &Expr)> {
        match expr {
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::Eq,
                right,
            })
            | Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::NotEq,
                right,
            }) => match (left.as_ref(), right.as_ref()) {
                (Expr::Literal(_, _), var) => Some((var, left)),
                (var, Expr::Literal(_, _)) => Some((var, right)),
                _ => None,
            },
            _ => None,
        }
    }
    match (eq_expr, ne_expr) {
        (
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::Eq, ..
            }),
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::NotEq,
                ..
            }),
        ) => {
            // Check if both compare the same expression against different literals
            if let (Some((var1, lit1)), Some((var2, lit2))) = (
                extract_var_and_literal(eq_expr),
                extract_var_and_literal(ne_expr),
            ) && var1 == var2
                && literals_differ(lit1, lit2)
            {
                return true;
            }
            false
        }
        _ => false,
    }
}

/// Returns `(operand, literal)` when `expr` is `operand = literal` or `literal = operand`.
pub(super) fn as_eq_literal(expr: &Expr) -> Option<(&Expr, &Expr)> {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => match (left.as_ref(), right.as_ref()) {
            (operand, lit @ Expr::Literal(..)) | (lit @ Expr::Literal(..), operand) => {
                Some((operand, lit))
            }
            _ => None,
        },
        _ => None,
    }
}

/// negate a Not clause
/// input is the clause to be negated.(args of Not clause)
/// For BinaryExpr, use the negation of op instead.
///    not ( A > B) ===> (A <= B)
/// For BoolExpr, not (A and B) ===> (not A) or (not B)
///     not (A or B) ===> (not A) and (not B)
///     not (not A) ===> A
/// For NullExpr, not (A is not null) ===> A is null
///     not (A is null) ===> A is not null
/// For InList, not (A not in (..)) ===> A in (..)
///     not (A in (..)) ===> A not in (..)
/// For Between, not (A between B and C) ===> (A not between B and C)
///     not (A not between B and C) ===> (A between B and C)
/// For others, use Not clause
pub fn negate_clause(expr: Expr) -> Expr {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            if let Some(negated_op) = op.negate() {
                return Expr::BinaryExpr(BinaryExpr::new(left, negated_op, right));
            }
            match op {
                // not (A and B) ===> (not A) or (not B)
                Operator::And => {
                    let left = negate_clause(*left);
                    let right = negate_clause(*right);

                    or(left, right)
                }
                // not (A or B) ===> (not A) and (not B)
                Operator::Or => {
                    let left = negate_clause(*left);
                    let right = negate_clause(*right);

                    and(left, right)
                }
                // use not clause
                _ => Expr::Not(Box::new(Expr::BinaryExpr(BinaryExpr::new(
                    left, op, right,
                )))),
            }
        }
        // not (not A) ===> A
        Expr::Not(expr) => *expr,
        // not (A is not null) ===> A is null
        Expr::IsNotNull(expr) => expr.is_null(),
        // not (A is null) ===> A is not null
        Expr::IsNull(expr) => expr.is_not_null(),
        // not (A not in (..)) ===> A in (..)
        // not (A in (..)) ===> A not in (..)
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) => expr.in_list(list, !negated),
        // not (A between B and C) ===> (A not between B and C)
        // not (A not between B and C) ===> (A between B and C)
        Expr::Between(between) => Expr::Between(Between::new(
            between.expr,
            !between.negated,
            between.low,
            between.high,
        )),
        // not (A like B) ===> A not like B
        Expr::Like(like) => Expr::Like(Like::new(
            !like.negated,
            like.expr,
            like.pattern,
            like.escape_char,
            like.case_insensitive,
        )),
        // use not clause
        _ => Expr::Not(Box::new(expr)),
    }
}

#[cfg(test)]
mod tests {
    use super::{is_one, is_zero};
    use arrow::datatypes::i256;
    use datafusion_common::ScalarValue;
    use datafusion_expr::lit;

    #[test]
    fn test_is_zero() {
        assert!(is_zero(&lit(ScalarValue::Int8(Some(0)))));
        assert!(is_zero(&lit(ScalarValue::Float32(Some(0.0)))));
        assert!(is_zero(&lit(ScalarValue::Decimal128(
            Some(i128::from(0)),
            9,
            0
        ))));
        assert!(is_zero(&lit(ScalarValue::Decimal128(
            Some(i128::from(0)),
            9,
            5
        ))));
        assert!(is_zero(&lit(ScalarValue::Decimal256(
            Some(i256::ZERO),
            9,
            0
        ))));
        assert!(is_zero(&lit(ScalarValue::Decimal256(
            Some(i256::ZERO),
            9,
            5
        ))));
    }

    #[test]
    fn test_is_one() {
        assert!(is_one(&lit(ScalarValue::Int8(Some(1)))));
        assert!(is_one(&lit(ScalarValue::Float32(Some(1.0)))));
        assert!(is_one(&lit(ScalarValue::Decimal128(
            Some(i128::from(1)),
            9,
            0
        ))));
        assert!(is_one(&lit(ScalarValue::Decimal128(
            Some(i128::from(10)),
            9,
            1
        ))));
        assert!(is_one(&lit(ScalarValue::Decimal128(
            Some(i128::from(100)),
            9,
            2
        ))));
        assert!(is_one(&lit(ScalarValue::Decimal256(
            Some(i256::from(1)),
            9,
            0
        ))));
        assert!(is_one(&lit(ScalarValue::Decimal256(
            Some(i256::from(10)),
            9,
            1
        ))));
        assert!(is_one(&lit(ScalarValue::Decimal256(
            Some(i256::from(100)),
            9,
            2
        ))));
        assert!(!is_one(&lit(ScalarValue::Decimal256(
            Some(i256::from(100)),
            9,
            -1
        ))));
    }
}
