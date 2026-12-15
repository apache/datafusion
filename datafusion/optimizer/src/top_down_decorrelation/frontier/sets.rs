// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion_expr::logical_plan::Extension;
use datafusion_expr::set_operation::SetOperation;

use super::*;

pub(in crate::top_down_decorrelation) fn operation(
    extension: &Extension,
) -> Option<&SetOperation> {
    extension.node.as_any().downcast_ref()
}

pub(super) fn has_set(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|plan| {
        Ok(match plan {
            LogicalPlan::Distinct(Distinct::All(_)) | LogicalPlan::Union(_) => true,
            LogicalPlan::Extension(extension) => operation(extension).is_some(),
            _ => false,
        })
    })
}

pub(in crate::top_down_decorrelation) fn total_set_comparisons(
    set: &SetOperation,
) -> bool {
    let (left, right) = set.sides();
    left.schema()
        .fields()
        .iter()
        .zip(right.schema().fields())
        .all(|(left, right)| {
            let (left, right) = (left.data_type(), right.data_type());
            left == right
                || matches!(
                    (left, right),
                    (DataType::Null, _)
                        | (_, DataType::Null)
                        | (DataType::Int32, DataType::Int64)
                        | (DataType::Int64, DataType::Int32)
                )
        })
}

// This shape already implements DISTINCT membership. Every join key still
// compares the corresponding visible value after analyzer coercion.
pub(super) fn distinct_set_keys(join: &Join) -> Result<bool> {
    let left = join.left.schema();
    let right = join.right.schema();
    if !matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
        || !matches!(join.left.as_ref(), LogicalPlan::Distinct(Distinct::All(_)))
        || join.null_equality != NullEquality::NullEqualsNull
        || join.null_aware
        || join.filter.is_some()
        || join.on.len() != left.fields().len()
        || join.on.len() != right.fields().len()
    {
        return Ok(false);
    }
    for (i, (lhs, rhs)) in join.on.iter().enumerate() {
        let key = |expr: &Expr| match expr {
            Expr::Cast(cast) => cast.expr.as_ref().clone(),
            expr => expr.clone(),
        };
        if key(lhs) != column_at(left, i)
            || key(rhs) != column_at(right, i)
            || !total(lhs, left, false)?
            || !total(rhs, right, false)?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Frontier<'_> {
    pub(super) fn distinct(
        &self,
        original: &LogicalPlan,
        input: &RewrittenSubtree,
    ) -> Result<RewrittenSubtree> {
        let source = align(original, input)?;
        checked(
            original,
            LogicalPlan::Distinct(Distinct::All(source.plan)),
            source.output.representatives,
        )
    }

    pub(super) fn union(
        &self,
        original: &LogicalPlan,
        union: &Union,
        inputs: &[RewrittenSubtree],
    ) -> Result<RewrittenSubtree> {
        let inputs = inputs
            .iter()
            .zip(&union.inputs)
            .map(|(input, original_input)| align(original_input, input))
            .collect::<Result<Vec<_>>>()?;
        let first = inputs
            .first()
            .ok_or_else(|| internal_datafusion_err!("UNION has no mapped input"))?;
        for input in &inputs[1..] {
            require_bindings(first, input)?;
        }
        let representatives = first.output.representatives.clone();
        let plans = inputs.into_iter().map(|input| input.plan).collect();
        checked(
            original,
            LogicalPlan::Union(Union::try_new(plans)?),
            representatives,
        )
    }

    pub(super) fn set_all(
        &self,
        original: &LogicalPlan,
        set: &SetOperation,
        left: &RewrittenSubtree,
        right: &RewrittenSubtree,
    ) -> Result<RewrittenSubtree> {
        require_bindings(left, right)?;
        let (original_left, original_right) = set.sides();
        let left = align(original_left, left)?;
        let right = align(original_right, right)?;
        let plan = set.lower_with_inputs(left.plan, right.plan, self.time_zone)?;
        checked(original, plan, left.output.representatives)
    }

    pub(super) fn set_distinct(
        &self,
        original: &LogicalPlan,
        join: &Join,
        left: &RewrittenSubtree,
        right: &RewrittenSubtree,
    ) -> Result<RewrittenSubtree> {
        require_bindings(left, right)?;
        let left = align(&join.left, left)?;
        let right = align(&join.right, right)?;
        let on = join
            .on
            .iter()
            .cloned()
            .chain(binding_keys(
                &left.plan,
                &right,
                &left.output.representatives,
            )?)
            .collect();
        let result = Join::try_new(
            left.plan,
            right.plan,
            on,
            None,
            join.join_type,
            JoinConstraint::On,
            NullEquality::NullEqualsNull,
            false,
        )?;
        checked(
            original,
            LogicalPlan::Join(result),
            left.output.representatives,
        )
    }
}

fn align(original: &LogicalPlan, input: &RewrittenSubtree) -> Result<RewrittenSubtree> {
    let expressions = input
        .output
        .visible
        .iter()
        .map(|&slot| column_at(input.plan.schema(), slot))
        .collect();
    project(original, expressions, input)
}

fn require_bindings(left: &RewrittenSubtree, right: &RewrittenSubtree) -> Result<()> {
    if left
        .output
        .representatives
        .keys()
        .ne(right.output.representatives.keys())
    {
        return internal_err!("set inputs carry different bindings");
    }
    Ok(())
}
