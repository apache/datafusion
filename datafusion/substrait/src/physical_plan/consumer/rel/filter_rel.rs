// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use datafusion::common::not_impl_err;
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use substrait::proto::FilterRel;

use super::df_schema;
use crate::physical_plan::consumer::{SubstraitConsumer, SubstraitConsumerContext};

/// Convert a Substrait [`FilterRel`] into a [`FilterExec`].
pub async fn from_filter_rel(
    consumer: &impl SubstraitConsumer,
    filter: &FilterRel,
    context: &SubstraitConsumerContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input = consumer
        .consume_input(filter.input.as_deref(), "Filter", context)
        .await?;
    let Some(condition) = filter.condition.as_deref() else {
        return not_impl_err!("Filter without a condition is not valid");
    };
    let schema = df_schema(&input)?;
    let predicate = consumer
        .consume_expression(condition, &schema, context)
        .await?;
    Ok(Arc::new(FilterExec::try_new(predicate, input)?))
}
