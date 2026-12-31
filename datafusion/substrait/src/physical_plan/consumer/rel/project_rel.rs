// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use substrait::proto::ProjectRel;

use super::df_schema;
use crate::physical_plan::consumer::{SubstraitConsumer, SubstraitConsumerContext};

/// Convert a Substrait [`ProjectRel`] into a [`ProjectionExec`].
pub async fn from_project_rel(
    consumer: &impl SubstraitConsumer,
    project: &ProjectRel,
    context: &SubstraitConsumerContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input = consumer
        .consume_input(project.input.as_deref(), "Project", context)
        .await?;
    let schema = df_schema(&input)?;
    let input_schema = input.schema();

    let mut exprs =
        Vec::with_capacity(input_schema.fields().len() + project.expressions.len());
    for (idx, field) in input_schema.fields().iter().enumerate() {
        exprs.push((
            Arc::new(datafusion::physical_expr::expressions::Column::new(
                field.name(),
                idx,
            )) as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            field.name().clone(),
        ));
    }
    for expr in &project.expressions {
        let physical = consumer.consume_expression(expr, &schema, context).await?;
        let name = physical
            .return_field(input_schema.as_ref())
            .map(|field| field.name().clone())
            .unwrap_or_else(|_| format!("expr_{}", exprs.len()));
        exprs.push((physical, name));
    }

    Ok(Arc::new(ProjectionExec::try_new(exprs, input)?))
}
