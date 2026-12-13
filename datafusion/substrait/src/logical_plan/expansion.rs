// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::consumer::{SubstraitConsumer, SubstraitConsumerContext};
use super::input::InputSchema;
use super::producer::SubstraitProducer;
use datafusion::common::{Result, substrait_datafusion_err, substrait_err};
use datafusion::logical_expr::table_function_expansion::{
    TableFunctionExpansion, TableFunctionKind,
};
use datafusion::logical_expr::{LogicalPlan, UserDefinedLogicalNodeCore};
use pbjson_types::Any;
use prost::Message;
use substrait::proto::{Expression, ExtensionSingleRel, Rel, rel};

pub(super) const TYPE_URL: &str =
    "type.googleapis.com/datafusion.substrait.v1.TableFunctionExpansion";

#[derive(Clone, PartialEq, Message)]
struct Expansion {
    #[prost(enumeration = "Function", tag = "1")]
    function: i32,
    #[prost(message, optional, tag = "2")]
    input: Option<InputSchema>,
    #[prost(message, optional, tag = "3")]
    output: Option<InputSchema>,
    #[prost(message, repeated, tag = "4")]
    arguments: Vec<Expression>,
    #[prost(bool, tag = "5")]
    ordinality: bool,
    #[prost(bool, tag = "6")]
    preserve_empty: bool,
    #[prost(message, optional, tag = "7")]
    filter: Option<Expression>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
enum Function {
    Unspecified = 0,
    GenerateSeries = 1,
    Range = 2,
    Unnest = 3,
}

pub(super) fn produce(
    producer: &mut impl SubstraitProducer,
    expansion: &TableFunctionExpansion,
) -> Result<Box<Rel>> {
    let input = expansion.inputs()[0];
    let function = match expansion.kind() {
        TableFunctionKind::GenerateSeries => Function::GenerateSeries,
        TableFunctionKind::Range => Function::Range,
        TableFunctionKind::Unnest => Function::Unnest,
    };
    let detail = Expansion {
        function: function as i32,
        input: Some(InputSchema::from_schema(producer, input.schema())?),
        output: Some(InputSchema::from_schema(producer, expansion.schema())?),
        arguments: expansion
            .args()
            .iter()
            .map(|arg| producer.handle_expr(arg, input.schema()))
            .collect::<Result<_>>()?,
        ordinality: expansion.ordinality(),
        preserve_empty: expansion.preserve_empty(),
        filter: expansion
            .filter()
            .map(|expr| producer.handle_expr(expr, &expansion.predicate_schema()?))
            .transpose()?,
    };
    Ok(Box::new(Rel {
        rel_type: Some(rel::RelType::ExtensionSingle(Box::new(
            ExtensionSingleRel {
                common: None,
                input: Some(producer.handle_plan(input)?),
                detail: Some(Any {
                    type_url: TYPE_URL.into(),
                    value: detail.encode_to_vec().into(),
                }),
            },
        ))),
    }))
}

pub(super) async fn consume(
    consumer: &impl SubstraitConsumer,
    rel: &ExtensionSingleRel,
    bytes: &[u8],
    context: &SubstraitConsumerContext,
) -> Result<LogicalPlan> {
    let detail = Expansion::decode(bytes).map_err(|e| {
        substrait_datafusion_err!("Invalid table function expansion: {e}")
    })?;
    let kind = match detail.function() {
        Function::GenerateSeries => TableFunctionKind::GenerateSeries,
        Function::Range => TableFunctionKind::Range,
        Function::Unnest => TableFunctionKind::Unnest,
        Function::Unspecified => {
            return substrait_err!("Unknown table function {}", detail.function);
        }
    };
    let (Some(input), Some(schema), Some(output)) =
        (&rel.input, detail.input, detail.output)
    else {
        return substrait_err!(
            "Table function expansion requires an input and both schemas"
        );
    };
    let input = schema.bind(consumer, consumer.consume_rel(input, context).await?)?;
    let output = output.into_schema(consumer)?;
    let mut args = Vec::with_capacity(detail.arguments.len());
    for arg in detail.arguments {
        args.push(
            consumer
                .consume_expression(&arg, input.schema(), context)
                .await?,
        );
    }
    // The predicate addresses the generated fields, including the ordinal.
    // The constructor checks it against the schema before LEFT padding.
    let filter = match detail.filter {
        Some(expr) => Some(consumer.consume_expression(&expr, &output, context).await?),
        None => None,
    };
    TableFunctionExpansion::try_from_encoded(
        kind,
        input,
        args,
        (detail.ordinality, detail.preserve_empty),
        filter,
        output,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical_plan::consumer::from_substrait_plan;
    use crate::logical_plan::producer::to_substrait_plan;
    use datafusion::prelude::SessionContext;
    use substrait::proto::plan_rel;

    #[tokio::test]
    async fn expansion_rejects_swapped_input_owners() -> Result<()> {
        let ctx = SessionContext::new();
        ctx.sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
            .await?;
        let plan = ctx
            .sql(
                "SELECT a.v, b.v, s.n FROM (VALUES (1)) a(v) CROSS JOIN (VALUES (3)) b(v)
             CROSS JOIN LATERAL generate_series(a.v, b.v) s(n)",
            )
            .await?
            .into_optimized_plan()?;
        let mut wire = to_substrait_plan(&plan, &ctx.state())?;
        from_substrait_plan(&ctx.state(), &wire).await?;
        let Some(plan_rel::RelType::Root(root)) = &mut wire.relations[0].rel_type else {
            panic!()
        };
        let mut input = root.input.as_mut().unwrap();
        let rel = loop {
            match &mut input.rel_type {
                Some(rel::RelType::Project(p)) => input = p.input.as_deref_mut().unwrap(),
                Some(rel::RelType::ExtensionSingle(rel)) => break rel,
                _ => panic!(),
            }
        };
        let detail = rel.detail.as_mut().unwrap();
        assert_eq!(detail.type_url, TYPE_URL);
        let mut expansion = Expansion::decode(detail.value.clone()).unwrap();
        let owners = &mut expansion.output.as_mut().unwrap().qualifiers;
        assert_ne!(owners[0], owners[1]);
        owners.swap(0, 1);
        detail.value = expansion.encode_to_vec().into();
        let error = from_substrait_plan(&ctx.state(), &wire).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("retain the input fields in order"),
            "{error}"
        );
        Ok(())
    }
}
