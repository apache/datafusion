// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::logical_plan::producer::{
    DefaultSubstraitProducer, SubstraitProducer, to_substrait_named_struct,
};
use crate::logical_plan::{SCALAR_OCCURRENCE_TYPE, ScalarOccurrence};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{LogicalPlan, SubqueryAlias};
use pbjson_types::Any;
use prost::Message;
use substrait::proto::{ExtensionSingleRel, Plan, PlanRel, Rel, RelRoot, plan_rel, rel};
use substrait::version;

/// Convert DataFusion LogicalPlan to Substrait Plan
pub fn to_substrait_plan(
    plan: &LogicalPlan,
    state: &SessionState,
) -> datafusion::common::Result<Box<Plan>> {
    // Parse relation nodes
    // Generate PlanRel(s)
    // Note: Only 1 relation tree is currently supported

    let mut producer = DefaultSubstraitProducer::new(state);
    producer.index_sql_references(plan)?;
    let input = producer.handle_plan(plan)?;
    let schema = to_substrait_named_struct(&mut producer, plan.schema())?;
    let advanced_extensions = crate::logical_plan::input::root_hint(plan, &schema);
    let plan_rels = vec![PlanRel {
        rel_type: Some(plan_rel::RelType::Root(RelRoot {
            input: Some(*input),
            names: schema.names,
        })),
    }];

    // Return parsed plan
    let extensions = producer.get_extensions();
    Ok(Box::new(Plan {
        version: Some(version::version_with_producer("datafusion")),
        extension_urns: vec![],
        extensions: extensions.into(),
        relations: plan_rels,
        advanced_extensions,
        expected_type_urls: vec![],
        parameter_bindings: vec![],
        type_aliases: vec![],
    }))
}

pub fn from_subquery_alias(
    producer: &mut impl SubstraitProducer,
    alias: &SubqueryAlias,
) -> datafusion::common::Result<Box<Rel>> {
    let input = producer.handle_plan(alias.input.as_ref())?;
    let Some(id) = alias.scalar_occurrence() else {
        return Ok(input);
    };
    // Losing the occurrence can make a decoder merge separate observable calls.
    let occurrence = ScalarOccurrence {
        id: Some(id),
        alias: alias.alias.to_string(),
    };
    Ok(Box::new(Rel {
        rel_type: Some(rel::RelType::ExtensionSingle(Box::new(
            ExtensionSingleRel {
                common: None,
                input: Some(input),
                detail: Some(Any {
                    type_url: SCALAR_OCCURRENCE_TYPE.to_owned(),
                    value: occurrence.encode_to_vec().into(),
                }),
            },
        ))),
    }))
}
