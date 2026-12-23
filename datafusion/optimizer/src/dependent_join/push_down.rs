// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Pushes a dependent join with the binding domain $D$ down its right input,
//! one operator at a time.

use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result};
use datafusion_expr::{
    Expr, Filter, LogicalPlan, LogicalPlanBuilder, MaterializedCteBuilder, Projection,
    Union,
};

use super::Removal;

/// The binding domain $D$ of a dependent join: the distinct values of the
/// columns of the left input that the right input reads.
pub(super) struct Domain<'a> {
    /// The materialized CTE that holds $D$.
    pub(super) cte: &'a MaterializedCteBuilder,
    /// For each binding, the column of the left input and the name of its
    /// column in $D$.
    pub(super) bindings: &'a [(Column, String)],
}

impl Domain<'_> {
    /// Returns the plan of $D \bowtie^{dep}$ `plan`: for each row of $D$, the
    /// rows of `plan` for that binding. Its columns are those of `plan`,
    /// followed by those of $D$.
    pub(super) fn push_down(&self, plan: LogicalPlan) -> Result<Removal> {
        // A dependent join with a right input that reads no binding is a
        // cross join.
        if !self.is_read_by(&plan)? {
            let plan = LogicalPlanBuilder::from(plan)
                .cross_join(self.cte.scan().into())?
                .build()?;
            return Ok(Removal::Removed(plan));
        }

        match plan {
            LogicalPlan::Filter(filter) => self.push_through_filter(filter),
            LogicalPlan::Projection(projection) => {
                self.push_through_projection(projection)
            }
            LogicalPlan::Union(union) => self.push_through_union(union),
            other => Ok(Removal::Declined(format!(
                "the dependent join can't be pushed through `{}`",
                other.display()
            ))),
        }
    }

    fn push_through_filter(&self, filter: Filter) -> Result<Removal> {
        let Filter {
            predicate, input, ..
        } = filter;
        let input = match self.push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        let predicate = self.replace_outer_references(predicate)?;
        let filter = Filter::try_new(predicate, Arc::new(input))?;
        Ok(Removal::Removed(LogicalPlan::Filter(filter)))
    }

    fn push_through_projection(&self, projection: Projection) -> Result<Removal> {
        let Projection {
            expr,
            input,
            schema,
            ..
        } = projection;
        let input = match self.push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        // Replacing an outer reference changes the name of an expression that
        // has no alias, and operators above read the column by that name.
        let expr = expr
            .into_iter()
            .zip(schema.iter())
            .map(|(expr, (qualifier, field))| {
                if !self.reads_binding(&expr)? {
                    return Ok(expr);
                }
                Ok(self
                    .replace_outer_references(expr)?
                    .unalias()
                    .alias_qualified(qualifier.cloned(), field.name()))
            })
            .chain(self.columns().map(Ok))
            .collect::<Result<Vec<_>>>()?;
        let projection = Projection::try_new(expr, Arc::new(input))?;
        Ok(Removal::Removed(LogicalPlan::Projection(projection)))
    }

    fn push_through_union(&self, union: Union) -> Result<Removal> {
        let mut inputs = Vec::with_capacity(union.inputs.len());
        for input in union.inputs {
            match self.push_down(Arc::unwrap_or_clone(input))? {
                Removal::Removed(input) => inputs.push(Arc::new(input)),
                declined @ Removal::Declined(_) => return Ok(declined),
            }
        }
        Ok(Removal::Removed(LogicalPlan::Union(Union::try_new(
            inputs,
        )?)))
    }

    /// The columns of $D$, as they appear in the output of [`Self::push_down`].
    fn columns(&self) -> impl Iterator<Item = Expr> + '_ {
        self.bindings
            .iter()
            .map(|(_, name)| Expr::Column(Column::new_unqualified(name)))
    }

    /// Replaces each outer reference to a binding in `expr` with the column of
    /// $D$ for that binding.
    fn replace_outer_references(&self, expr: Expr) -> Result<Expr> {
        expr.transform_up(|expr| match &expr {
            Expr::OuterReferenceColumn(_, column) => match self.name_of(column) {
                Some(name) => Ok(Transformed::yes(Expr::Column(
                    Column::new_unqualified(name),
                ))),
                None => Ok(Transformed::no(expr)),
            },
            _ => Ok(Transformed::no(expr)),
        })
        .map(|transformed| transformed.data)
    }

    /// Returns true if an expression of `plan` or of one of its inputs reads a
    /// binding.
    fn is_read_by(&self, plan: &LogicalPlan) -> Result<bool> {
        plan.exists(|node| {
            let mut reads = false;
            node.apply_expressions(|expr| {
                reads = self.reads_binding(expr)?;
                Ok(if reads {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })?;
            Ok(reads)
        })
    }

    fn reads_binding(&self, expr: &Expr) -> Result<bool> {
        expr.exists(|expr| {
            Ok(matches!(
                expr,
                Expr::OuterReferenceColumn(_, column) if self.name_of(column).is_some()
            ))
        })
    }

    fn name_of(&self, column: &Column) -> Option<&str> {
        self.bindings
            .iter()
            .find(|(binding, _)| binding == column)
            .map(|(_, name)| name.as_str())
    }
}
