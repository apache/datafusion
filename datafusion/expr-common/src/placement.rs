// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Expression placement information for optimization decisions.

/// Describes where in the query plan an expression is best evaluated.
/// Optimizer rules use it to decide whether to move an expression toward the
/// leaf nodes, for example through projections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExpressionPlacement {
    /// A constant literal value.
    Literal,
    /// A simple column reference.
    Column,
    /// Can be much cheaper to evaluate at the scan, and is never much more
    /// expensive. An example is struct field access with `get_field`.
    ///
    /// Optimizer rules may move this expression toward the leaf nodes. They
    /// may evaluate it more than once. They may also evaluate it for rows that
    /// a later filter or `CASE` branch excludes. An expression that can raise
    /// an error for some inputs should not return this variant.
    ///
    /// See [`ExpressionPlacement::should_push_to_leaves`] for details.
    MoveTowardsLeafNodes,
    /// No placement preference. This is the default. It says nothing about
    /// cost: the expression can be cheap or expensive. Examples include `CAST`
    /// and most UDFs.
    KeepInPlace,
}

impl ExpressionPlacement {
    /// Returns true if the expression can be pushed down to leaf nodes
    /// in the query plan.
    ///
    /// This returns true for:
    /// - [`ExpressionPlacement::Column`]: Simple column references can be pushed down. They do no compute and do not increase or
    ///   decrease the amount of data being processed.
    ///   A projection that reduces the number of columns can eliminate unnecessary data early,
    ///   but this method only considers one expression at a time, not a projection as a whole.
    /// - [`ExpressionPlacement::MoveTowardsLeafNodes`]: These expressions can be pushed down to leaves to take advantage of
    ///   early computation and potential optimizations at the data source level.
    ///   For example `struct_col['field']` is cheap to compute (just an Arc clone of the nested array for `'field'`)
    ///   and thus can reduce data early in the plan at very low compute cost.
    ///   It may even be possible to eliminate the expression entirely if the data source can project only the needed field
    ///   (as e.g. Parquet can).
    pub fn should_push_to_leaves(&self) -> bool {
        matches!(
            self,
            ExpressionPlacement::Column | ExpressionPlacement::MoveTowardsLeafNodes
        )
    }
}
