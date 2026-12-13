// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion_common::tree_node::{Transformed, TransformedResult};
use datafusion_common::{JoinType, NullHandling, ScalarValue, not_impl_err};
use datafusion_expr::table_function_expansion::{
    TableFunctionExpansion, TableFunctionKind,
};
use datafusion_expr::{Join, Unnest};

use super::*;

pub(super) fn lower_lateral_expansions(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|plan| {
        let replacement = match &plan {
            LogicalPlan::Unnest(unnest) => lower_correlated_unnest(unnest)?,
            LogicalPlan::Join(join) => lower_lateral_join(join)?,
            _ => None,
        };
        Ok(replacement.map_or_else(|| Transformed::no(plan), Transformed::yes))
    })
    .data()
}

fn lower_correlated_unnest(unnest: &Unnest) -> Result<Option<LogicalPlan>> {
    let LogicalPlan::Projection(arguments) = unnest.input.as_ref() else {
        return Ok(None);
    };
    let width = arguments.expr.len();
    if !matches!(arguments.input.as_ref(), LogicalPlan::EmptyRelation(empty)
        if empty.produce_one_row && empty.schema.fields().is_empty())
        || !arguments.expr.iter().any(Expr::contains_outer)
        || unnest.options.null_handling != NullHandling::Drop
        || !unnest.struct_type_columns.is_empty()
        || unnest.list_type_columns.len() != width
        || unnest.schema.fields().len() != width
        || !unnest.dependency_indices.iter().copied().eq(0..width)
    {
        return Ok(None);
    }

    // Preserve the unit projection's evaluation and output order. A pass-through
    // column or several recursion depths from one argument need a different law.
    for (slot, (input, list)) in unnest.list_type_columns.iter().enumerate() {
        if *input != slot
            || list.depth != 1
            || frontier::column_at(&unnest.schema, slot)
                != Expr::Column(list.output_column.clone())
        {
            return Ok(None);
        }
        let field = arguments.schema.field(slot);
        let (DataType::List(element)
        | DataType::LargeList(element)
        | DataType::FixedSizeList(element, _)
        | DataType::ListView(element)
        | DataType::LargeListView(element)) = field.data_type()
        else {
            return Ok(None);
        };
        if element.data_type() != unnest.schema.field(slot).data_type() {
            return Ok(None);
        }
    }

    let args = arguments
        .expr
        .iter()
        .map(|arg| frontier::unalias(arg).clone())
        .collect();
    let fields = unnest
        .schema
        .iter()
        .map(|(qualifier, field)| (qualifier.cloned(), Arc::clone(field)))
        .collect();
    let plan =
        TableFunctionExpansion::plan(TableFunctionKind::Unnest, args, fields, false)?;
    Ok((plan.schema() == &unnest.schema).then_some(plan))
}

fn lower_lateral_join(join: &Join) -> Result<Option<LogicalPlan>> {
    let Some(lateral) = lateral_subquery(&join.right) else {
        return Ok(None);
    };
    let Some(expansion) = TableFunctionExpansion::from_lateral(&lateral.subquery) else {
        return Ok(None);
    };
    if !matches!(join.join_type, JoinType::Inner | JoinType::Left)
        || !join.on.is_empty()
        || join.filter.as_ref().is_some_and(|filter| {
            filter
                .exists(|expr| Ok(subquery(expr).is_some()))
                .expect("infallible expression traversal")
        })
    {
        return not_impl_err!(
            "This lateral table-function join condition is not supported"
        );
    }

    let mut args = Vec::with_capacity(expansion.args().len());
    for arg in expansion.args() {
        let bound = arg.clone().transform_up(|expr| {
            let Expr::OuterReferenceColumn(field, column) = &expr else {
                return Ok(Transformed::no(expr));
            };
            let Some(slot) = demand::unique_capture(join.left.schema(), field, column) else {
                return not_impl_err!(
                    "LATERAL table-function argument must be bound by its left input: {column}"
                );
            };
            Ok(Transformed::yes(frontier::column_at(join.left.schema(), slot)))
        }).data()?;
        args.push(bound);
    }
    let filter = join.filter.as_ref().filter(|filter| {
        !matches!(filter, Expr::Literal(ScalarValue::Boolean(Some(true)), _))
    });
    Ok(Some(expansion.with_input(
        Arc::clone(&join.left),
        args,
        filter.cloned(),
        join.join_type == JoinType::Left,
        Arc::clone(&join.schema),
    )))
}
