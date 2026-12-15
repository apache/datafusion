// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::consumer::{SubstraitConsumer, SubstraitConsumerContext};
use super::input::InputSchema;
use super::producer::{DefaultSubstraitProducer, SubstraitProducer};
use datafusion::common::{DFSchemaRef, Result, substrait_datafusion_err, substrait_err};
use datafusion::logical_expr::{
    LogicalPlan, MaterializedCteBuilder, MaterializedCteId, MaterializedCtePlan,
    MaterializedCteScan,
};
use pbjson_types::Any;
use prost::Message;
use std::sync::Arc;
use substrait::proto::{ExtensionLeafRel, ExtensionMultiRel, Rel, rel};

pub(super) const CTE_TYPE: &str =
    "type.googleapis.com/datafusion.substrait.v1.MaterializedCte";
pub(super) const SCAN_TYPE: &str =
    "type.googleapis.com/datafusion.substrait.v1.MaterializedCteScan";

#[derive(Clone, PartialEq, Message)]
struct Definition {
    #[prost(uint64, optional, tag = "1")]
    id: Option<u64>,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(message, optional, tag = "3")]
    body: Option<InputSchema>,
}

#[derive(Clone, PartialEq, Message)]
struct Scan {
    #[prost(uint64, optional, tag = "1")]
    id: Option<u64>,
    // An empty projection still reads every row, e.g. for COUNT(*).
    #[prost(uint32, repeated, tag = "2")]
    projection: Vec<u32>,
}

// A cloned plan can repeat a DataFusion ID. Each declaration in the
// Substrait tree needs a distinct ID, visible only in its continuation.
#[derive(Default)]
pub(crate) struct CteScopes {
    next: u64,
    // The body needs its aliases but cannot read its own definition.
    stack: Vec<Option<CteBinding>>,
}

struct CteBinding {
    source: MaterializedCteId,
    wire_id: u64,
    body: DFSchemaRef,
}

impl CteScopes {
    pub(super) fn in_definition(&self) -> bool {
        !self.stack.is_empty()
    }
}

pub(super) fn produce(
    producer: &mut DefaultSubstraitProducer,
    plan: &MaterializedCtePlan,
) -> Result<Box<Rel>> {
    let rel_type = match plan {
        MaterializedCtePlan::Cte(cte) => {
            producer.cte_scopes.stack.push(None);
            let body = producer.handle_plan(cte.body());
            producer.cte_scopes.stack.pop();
            let body = body?;
            let id = producer.cte_scopes.next;
            producer.cte_scopes.next += 1;
            producer.cte_scopes.stack.push(Some(CteBinding {
                source: cte.id(),
                wire_id: id,
                body: Arc::clone(cte.body().schema()),
            }));
            let continuation = producer.handle_plan(cte.continuation());
            producer.cte_scopes.stack.pop();
            let definition = Definition {
                id: Some(id),
                name: cte.name().to_owned(),
                body: Some(InputSchema::from_schema(producer, cte.body().schema())?),
            };
            rel::RelType::ExtensionMulti(ExtensionMultiRel {
                common: None,
                inputs: vec![*body, *continuation?],
                detail: Some(Any {
                    type_url: CTE_TYPE.into(),
                    value: definition.encode_to_vec().into(),
                }),
            })
        }
        MaterializedCtePlan::Scan(scan) => {
            let Some(binding) = producer
                .cte_scopes
                .stack
                .iter()
                .rev()
                .flatten()
                .find(|binding| binding.source == scan.id())
            else {
                return substrait_err!(
                    "Materialized CTE scan has no enclosing definition"
                );
            };
            let body = &binding.body;
            let width = scan.schema().fields().len();
            if scan.projection().is_none() && width != body.fields().len() {
                return substrait_err!("Materialized CTE scan has the wrong width");
            }
            let mut projection = Vec::with_capacity(width);
            for (index, field) in scan.schema().iter().enumerate() {
                let position = scan.projection().map_or(index, |p| p[index]);
                if position >= body.fields().len()
                    || body.qualified_field(position) != field
                {
                    return substrait_err!(
                        "Materialized CTE scan field {index} does not match body position {position}"
                    );
                }
                projection.push(u32::try_from(position).map_err(|_| {
                    substrait_datafusion_err!("CTE position exceeds uint32")
                })?);
            }
            let read = Scan {
                id: Some(binding.wire_id),
                projection,
            };
            rel::RelType::ExtensionLeaf(ExtensionLeafRel {
                common: None,
                detail: Some(Any {
                    type_url: SCAN_TYPE.into(),
                    value: read.encode_to_vec().into(),
                }),
            })
        }
    };
    Ok(Box::new(Rel {
        rel_type: Some(rel_type),
    }))
}

struct VisibleCte {
    id: u64,
    scan: MaterializedCteScan,
    parent: Option<Arc<Self>>,
}

pub(super) async fn consume(
    consumer: &impl SubstraitConsumer,
    inputs: &[Rel],
    bytes: &[u8],
    context: &SubstraitConsumerContext,
) -> Result<LogicalPlan> {
    let [body, continuation] = inputs else {
        return substrait_err!("Materialized CTE requires a body and continuation");
    };
    let definition = Definition::decode(bytes)
        .map_err(|e| substrait_datafusion_err!("Invalid materialized CTE: {e}"))?;
    let (Some(id), Some(schema)) = (definition.id, definition.body) else {
        return substrait_err!("Missing materialized CTE ID or body schema");
    };
    if !context.declared_ctes.lock().unwrap().insert(id) {
        return substrait_err!("Duplicate materialized CTE ID {id}");
    }
    let body = schema.bind(consumer, consumer.consume_rel(body, context).await?)?;
    let builder =
        MaterializedCteBuilder::new(definition.name, Arc::unwrap_or_clone(body));
    let child = context.with_extension(Arc::new(VisibleCte {
        id,
        scan: builder.scan(),
        parent: context.get_extension(),
    }));
    let continuation = consumer.consume_rel(continuation, &child).await?;
    Ok(builder.build(continuation)?.into())
}

pub(super) fn consume_scan(
    bytes: &[u8],
    context: &SubstraitConsumerContext,
) -> Result<LogicalPlan> {
    let read = Scan::decode(bytes)
        .map_err(|e| substrait_datafusion_err!("Invalid materialized CTE scan: {e}"))?;
    let Some(id) = read.id else {
        return substrait_err!("Missing materialized CTE scan ID");
    };
    let scope = context.get_extension::<VisibleCte>();
    let mut visible = scope.as_deref();
    while let Some(cte) = visible {
        if cte.id == id {
            let projection = read
                .projection
                .iter()
                .map(|&p| p as usize)
                .collect::<Vec<_>>();
            if projection
                .iter()
                .any(|&index| index >= cte.scan.schema().fields().len())
            {
                return substrait_err!("Invalid materialized CTE projection for ID {id}");
            }
            return Ok(cte.scan.with_projection(&projection)?.into());
        }
        visible = cte.parent.as_deref();
    }
    substrait_err!("Materialized CTE ID {id} is outside this scope")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::extensions::Extensions;
    use crate::logical_plan::consumer::{
        DefaultSubstraitConsumer, from_substrait_plan_with_consumer,
    };
    use crate::logical_plan::producer::to_substrait_plan;
    use datafusion::prelude::SessionContext;
    use substrait::proto::{Plan, plan_rel};

    fn declaration(plan: &mut Plan) -> &mut ExtensionMultiRel {
        let Some(plan_rel::RelType::Root(root)) = &mut plan.relations[0].rel_type else {
            panic!()
        };
        let Some(rel::RelType::ExtensionMulti(rel)) =
            &mut root.input.as_mut().unwrap().rel_type
        else {
            panic!()
        };
        rel
    }

    #[tokio::test]
    async fn materialized_ids_are_lexical_and_local_to_each_decode() -> Result<()> {
        let writer = SessionContext::new();
        let body = writer.sql("SELECT 7 AS v").await?.into_unoptimized_plan();
        let builder = MaterializedCteBuilder::new("shared", body);
        let scan = builder.scan();
        let source = LogicalPlan::from(builder.build(scan.into())?);
        let mut wire = to_substrait_plan(&source, &writer.state())?;
        let reader = SessionContext::new().state();
        let extensions = Extensions::try_from(&wire.extensions)?;
        let consumer = DefaultSubstraitConsumer::new(&extensions, &reader);
        let valid = declaration(&mut wire).clone();
        let definition =
            Definition::decode(valid.detail.as_ref().unwrap().value.clone()).unwrap();
        let id = definition.id.unwrap();

        let reject = async |invalid: &Plan, reason: &str| {
            let err = from_substrait_plan_with_consumer(&consumer, invalid)
                .await
                .unwrap_err();
            assert!(err.to_string().contains(reason), "{err}");
        };
        for (owner, position, reason) in [
            (None, 0, "Missing materialized CTE scan ID"),
            (Some(id + 1), 0, "outside this scope"),
            (Some(id), 1, "Invalid materialized CTE projection"),
        ] {
            let mut bad = wire.clone();
            let Some(rel::RelType::ExtensionLeaf(leaf)) =
                &mut declaration(&mut bad).inputs[1].rel_type
            else {
                panic!()
            };
            leaf.detail.as_mut().unwrap().value = Scan {
                id: owner,
                projection: vec![position],
            }
            .encode_to_vec()
            .into();
            reject(&bad, reason).await;
        }
        let mut malformed = wire.clone();
        declaration(&mut malformed).detail.as_mut().unwrap().value =
            vec![0x08, 0x80].into();
        reject(&malformed, "Invalid materialized CTE").await;

        let mut missing = wire.clone();
        declaration(&mut missing).detail.as_mut().unwrap().value = Definition {
            id: None,
            ..definition
        }
        .encode_to_vec()
        .into();
        reject(&missing, "Missing materialized CTE ID").await;

        let mut duplicate = wire.clone();
        declaration(&mut duplicate).inputs[1].rel_type =
            Some(rel::RelType::ExtensionMulti(valid));
        reject(&duplicate, "Duplicate materialized CTE ID").await;

        let mut recursive = wire.clone();
        declaration(&mut recursive).inputs.swap(0, 1);
        reject(&recursive, "outside this scope").await;

        let mut ids = vec![];
        for _ in 0..2 {
            let plan = from_substrait_plan_with_consumer(&consumer, &wire).await?;
            let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = plan else {
                panic!()
            };
            assert_eq!(cte.scans()?[0].id(), cte.id());
            ids.push(cte.id());
        }
        assert_ne!(ids[0], ids[1]);
        Ok(())
    }
}
