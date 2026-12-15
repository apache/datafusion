// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::consumer::{
    SubstraitConsumer, SubstraitConsumerContext, consume_subquery_rel,
};
use super::input::{InputSchema, Qualifier};
use super::producer::{SubstraitProducer, produce_subquery_rel};
use datafusion::common::{
    DFSchema, DFSchemaRef, Result, Spans, substrait_datafusion_err, substrait_err,
};
use datafusion::logical_expr::{
    LogicalPlan, LogicalPlanBuilder, Subquery, SubqueryAlias, requalify_sides_if_needed,
};
use pbjson_types::Any;
use prost::Message;
use std::sync::Arc;
use substrait::proto::{ExtensionSingleRel, Rel, rel};

const TYPE_URL: &str = "type.googleapis.com/datafusion.substrait.v1.Lateral";

#[derive(Clone, PartialEq, Message)]
struct Lateral {
    #[prost(message, optional, tag = "1")]
    output: Option<InputSchema>,
    #[prost(message, optional, tag = "2")]
    alias: Option<Qualifier>,
}

pub(super) fn is_lateral(right: &Rel) -> bool {
    matches!(
        &right.rel_type,
        Some(rel::RelType::ExtensionSingle(rel))
            if rel.detail.as_ref().is_some_and(|detail| detail.type_url == TYPE_URL)
    )
}

// Only a subquery in the right operand introduces a scope. Ordinary joins
// inside a correlated query still see the same enclosing query.
pub(super) fn produce_right(
    producer: &mut impl SubstraitProducer,
    left: &DFSchemaRef,
    right: &LogicalPlan,
) -> Result<Box<Rel>> {
    let (input, alias) = match right {
        LogicalPlan::SubqueryAlias(alias) if !alias.has_scalar_occurrence() => {
            (alias.input.as_ref(), Some(&alias.alias))
        }
        _ => (right, None),
    };
    let LogicalPlan::Subquery(query) = input else {
        return producer.handle_plan(right);
    };
    let input = produce_subquery_rel(producer, &query.subquery, left)?;
    let lateral = Lateral {
        output: Some(InputSchema::from_schema(producer, query.subquery.schema())?),
        alias: alias.map(|name| Qualifier {
            parts: name.to_vec(),
        }),
    };
    Ok(Box::new(Rel {
        rel_type: Some(rel::RelType::ExtensionSingle(Box::new(
            ExtensionSingleRel {
                common: None,
                input: Some(input),
                detail: Some(Any {
                    type_url: TYPE_URL.into(),
                    value: lateral.encode_to_vec().into(),
                }),
            },
        ))),
    }))
}

pub(super) async fn consume_join_inputs(
    consumer: &impl SubstraitConsumer,
    left: Option<&Rel>,
    right: Option<&Rel>,
    context: &SubstraitConsumerContext,
) -> Result<(LogicalPlanBuilder, LogicalPlanBuilder)> {
    let (Some(left), Some(right)) = (left, right) else {
        return substrait_err!("Missing join input");
    };
    let left = consumer.consume_rel(left, context).await?;
    let right = consume_right(consumer, left.schema(), right, context).await?;
    let (left, right, _) = requalify_sides_if_needed(
        LogicalPlanBuilder::from(left),
        LogicalPlanBuilder::from(right),
    )?;
    Ok((left, right))
}

pub(super) async fn consume_right(
    consumer: &impl SubstraitConsumer,
    left: &DFSchema,
    right: &Rel,
    context: &SubstraitConsumerContext,
) -> Result<LogicalPlan> {
    let Some(rel::RelType::ExtensionSingle(extension)) = &right.rel_type else {
        return consumer.consume_rel(right, context).await;
    };
    let Some(detail) = extension.detail.as_ref().filter(|d| d.type_url == TYPE_URL)
    else {
        return consumer.consume_rel(right, context).await;
    };
    let lateral = Lateral::decode(detail.value.clone())
        .map_err(|e| substrait_datafusion_err!("Invalid lateral operand: {e}"))?;
    let (Some(input), Some(schema)) = (&extension.input, lateral.output) else {
        return substrait_err!("Lateral operand requires an input and its output schema");
    };
    if extension.common.as_ref().is_some_and(|c| {
        matches!(
            c.emit_kind,
            Some(substrait::proto::rel_common::EmitKind::Emit(_))
        )
    }) {
        return substrait_err!("Lateral operand must expose the subquery in order");
    }
    let plan = consume_subquery_rel(consumer, input, left, context).await?;
    let subquery = schema.bind(consumer, plan)?;
    let query = LogicalPlan::Subquery(Subquery {
        outer_ref_columns: subquery.all_out_ref_exprs(),
        subquery,
        spans: Spans::new(),
    });
    match lateral.alias {
        None => Ok(query),
        Some(alias) => {
            let name = alias
                .table()?
                .ok_or_else(|| substrait_datafusion_err!("Missing lateral alias"))?;
            Ok(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(query),
                name,
            )?))
        }
    }
}
