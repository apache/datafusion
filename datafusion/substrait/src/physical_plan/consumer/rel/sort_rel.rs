// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::common::{not_impl_err, substrait_datafusion_err};
use datafusion::error::Result;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::sorts::sort::SortExec;
use substrait::proto::SortRel;
use substrait::proto::sort_field::SortDirection;
use substrait::proto::sort_field::SortKind::{ComparisonFunctionReference, Direction};

use super::df_schema;
use crate::physical_plan::consumer::{SubstraitConsumer, SubstraitConsumerContext};

/// Convert a Substrait [`SortRel`] into a [`SortExec`].
pub async fn from_sort_rel(
    consumer: &impl SubstraitConsumer,
    sort: &SortRel,
    context: &SubstraitConsumerContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input = consumer
        .consume_input(sort.input.as_deref(), "Sort", context)
        .await?;
    if sort.sorts.is_empty() {
        return not_impl_err!("Sort without sort fields is not valid");
    }
    let schema = df_schema(&input)?;

    let mut physical_sorts = Vec::with_capacity(sort.sorts.len());
    for sort_field in &sort.sorts {
        let Some(expr) = sort_field.expr.as_ref() else {
            return not_impl_err!("Sort field without an expression is not valid");
        };
        let physical = consumer.consume_expression(expr, &schema, context).await?;
        let (descending, nulls_first) = match &sort_field.sort_kind {
            Some(Direction(direction)) => {
                let Ok(direction) = SortDirection::try_from(*direction) else {
                    return not_impl_err!(
                        "Unsupported Substrait SortDirection value {direction}"
                    );
                };
                match direction {
                    SortDirection::AscNullsFirst => (false, true),
                    SortDirection::AscNullsLast => (false, false),
                    SortDirection::DescNullsFirst => (true, true),
                    SortDirection::DescNullsLast => (true, false),
                    SortDirection::Clustered => {
                        return not_impl_err!(
                            "Sort with direction clustered is not yet supported"
                        );
                    }
                    SortDirection::Unspecified => {
                        return not_impl_err!("Unspecified sort direction is invalid");
                    }
                }
            }
            Some(ComparisonFunctionReference(_)) => {
                return not_impl_err!(
                    "Sort using comparison function reference is not supported"
                );
            }
            None => return not_impl_err!("Sort without sort kind is invalid"),
        };
        physical_sorts.push(PhysicalSortExpr::new(
            physical,
            SortOptions {
                descending,
                nulls_first,
            },
        ));
    }
    let ordering = LexOrdering::new(physical_sorts).ok_or_else(|| {
        substrait_datafusion_err!("Sort requires at least one sort expression")
    })?;
    Ok(Arc::new(SortExec::new(ordering, input)))
}
