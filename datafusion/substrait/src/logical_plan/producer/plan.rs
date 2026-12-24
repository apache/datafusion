// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::logical_plan::producer::{
    DefaultSubstraitProducer, SubstraitProducer, to_substrait_named_struct,
};
use datafusion::common::not_impl_err;
use datafusion::execution::SessionState;
#[expect(deprecated)]
use datafusion::logical_expr::SubqueryAlias;
use datafusion::logical_expr::{LogicalPlan, Subquery};
use substrait::proto::{Plan, PlanRel, Rel, RelRoot, plan_rel};
use substrait::version;

/// Convert DataFusion LogicalPlan to Substrait Plan
pub fn to_substrait_plan(
    plan: &LogicalPlan,
    state: &SessionState,
) -> datafusion::common::Result<Box<Plan>> {
    // Parse relation nodes
    // Generate PlanRel(s)
    // Note: Only 1 relation tree is currently supported

    let mut producer: DefaultSubstraitProducer = DefaultSubstraitProducer::new(state);
    let plan_rels = vec![PlanRel {
        rel_type: Some(plan_rel::RelType::Root(RelRoot {
            input: Some(*producer.handle_plan(plan)?),
            names: to_substrait_named_struct(&mut producer, plan.schema())?.names,
        })),
    }];

    // Return parsed plan
    let extensions = producer.get_extensions();
    Ok(Box::new(Plan {
        version: Some(version::version_with_producer("datafusion")),
        extension_urns: vec![],
        extensions: extensions.into(),
        relations: plan_rels,
        advanced_extensions: None,
        expected_type_urls: vec![],
        parameter_bindings: vec![],
        type_aliases: vec![],
    }))
}

/// Convert a [`LogicalPlan::Subquery`] plan node to a Substrait [`Rel`].
///
/// Uncorrelated subqueries pass through to their inner plan because Substrait
/// has no corresponding alias relation. Correlated subqueries return an error.
pub fn from_subquery(
    producer: &mut impl SubstraitProducer,
    subquery: &Subquery,
) -> datafusion::common::Result<Box<Rel>> {
    if subquery.is_correlated() {
        return not_impl_err!("Unsupported plan type: {subquery:?}");
    }
    producer.handle_plan(subquery.subquery.as_ref())
}

#[deprecated(since = "57.0.0", note = "Use `from_subquery` instead.")]
#[expect(deprecated)]
pub fn from_subquery_alias(
    producer: &mut impl SubstraitProducer,
    alias: &SubqueryAlias,
) -> datafusion::common::Result<Box<Rel>> {
    // Do nothing if encounters SubqueryAlias
    // since there is no corresponding relation type in Substrait
    producer.handle_plan(alias.input.as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::{Column, Result};
    use datafusion::logical_expr::{Expr, LogicalPlanBuilder, lit};
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    #[test]
    fn to_substrait_plan_correlated_subquery_rejected() -> Result<()> {
        let state = SessionContext::new().state();
        let inner = LogicalPlanBuilder::empty(false)
            .project(vec![lit(1_i32).alias("a")])?
            .build()?;
        let outer_ref = Expr::OuterReferenceColumn(
            Arc::new(Field::new("x", DataType::Int32, false)),
            Column::from_name("x"),
        );
        let correlated = LogicalPlan::Subquery(Subquery::try_new_with_alias(
            Arc::new(inner),
            vec![outer_ref],
            "s",
        )?);
        let err = to_substrait_plan(&correlated, &state).unwrap_err();
        assert!(err.to_string().contains("Unsupported plan type"), "{err}");
        Ok(())
    }
}
