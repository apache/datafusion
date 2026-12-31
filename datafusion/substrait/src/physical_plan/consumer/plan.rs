// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use datafusion::common::{not_impl_err, plan_err};
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;

use super::rel::project_by_indices;
use super::{DefaultSubstraitConsumer, SubstraitConsumer, SubstraitConsumerContext};
use crate::extensions::Extensions;
use substrait::proto::{Plan, plan_rel};

/// Convert a Substrait [`Plan`] into a DataFusion [`ExecutionPlan`].
///
/// The consumer maps each supported relation directly to a physical operator
/// and does not run the logical optimizer or physical planner.
pub async fn from_substrait_plan(
    ctx: &SessionContext,
    plan: &Plan,
) -> Result<Arc<dyn ExecutionPlan>> {
    let extensions = Extensions::try_from(&plan.extensions)?;
    if !extensions.type_variations.is_empty() {
        return not_impl_err!("Type variation extensions are not supported");
    }

    let state = ctx.state();
    let consumer = DefaultSubstraitConsumer::new(&extensions, &state);
    from_substrait_plan_with_consumer(&consumer, plan).await
}

/// Convert a Substrait [`Plan`] into a DataFusion [`ExecutionPlan`] using
/// `consumer`.
pub async fn from_substrait_plan_with_consumer(
    consumer: &impl SubstraitConsumer,
    plan: &Plan,
) -> Result<Arc<dyn ExecutionPlan>> {
    match plan.relations.len() {
        1 => match plan.relations[0].rel_type.as_ref() {
            Some(plan_rel::RelType::Rel(rel)) => {
                consumer
                    .consume_rel(rel, &SubstraitConsumerContext::default())
                    .await
            }
            Some(plan_rel::RelType::Root(root)) => {
                let input = root.input.as_ref().ok_or_else(|| {
                    datafusion::common::DataFusionError::Substrait(
                        "Substrait Plan Root is missing input".to_string(),
                    )
                })?;
                let physical = consumer
                    .consume_rel(input, &SubstraitConsumerContext::default())
                    .await?;
                apply_root_names(physical, &root.names)
            }
            None => plan_err!("Cannot parse plan relation: None"),
        },
        n => not_impl_err!(
            "Substrait plan with more than 1 relation trees not supported. Number of relation trees: {n:?}"
        ),
    }
}

fn apply_root_names(
    plan: Arc<dyn ExecutionPlan>,
    names: &[String],
) -> Result<Arc<dyn ExecutionPlan>> {
    if names.is_empty() {
        return Ok(plan);
    }
    let schema = plan.schema();
    if names.len() != schema.fields().len() {
        return plan_err!(
            "Root names length {} does not match output schema length {}",
            names.len(),
            schema.fields().len()
        );
    }
    if names
        .iter()
        .zip(schema.fields())
        .all(|(name, field)| name == field.name())
    {
        return Ok(plan);
    }
    project_by_indices(
        plan,
        &(0..schema.fields().len()).collect::<Vec<_>>(),
        Some(names),
    )
}
