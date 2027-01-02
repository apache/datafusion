// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

mod fetch_rel;
mod filter_rel;
mod project_rel;
mod read_rel;
mod sort_rel;

pub use fetch_rel::*;
pub use filter_rel::*;
pub use project_rel::*;
pub use read_rel::*;
pub use sort_rel::*;

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::{
    DFSchema, not_impl_err, substrait_datafusion_err, substrait_err,
};
use datafusion::error::Result;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::prelude::SessionContext;

use super::{DefaultSubstraitConsumer, SubstraitConsumer, SubstraitConsumerContext};
use crate::extensions::Extensions;

use substrait::proto::rel::RelType;
use substrait::proto::rel_common::{Emit, EmitKind};
use substrait::proto::{Rel, RelCommon};

/// Convert Substrait Rel to DataFusion ExecutionPlan.
///
/// This keeps the historical `HashMap` extension argument used by existing
/// tests. New callers should prefer [`super::from_substrait_plan`].
pub async fn from_substrait_rel(
    ctx: &SessionContext,
    rel: &Rel,
    extensions: &HashMap<u32, &String>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut decoded = Extensions::default();
    for (anchor, name) in extensions {
        decoded.functions.insert(*anchor, (*name).clone());
    }
    let state = ctx.state();
    let consumer = DefaultSubstraitConsumer::new(&decoded, &state);
    from_substrait_rel_with_consumer(&consumer, rel, &SubstraitConsumerContext::default())
        .await
}

/// Convert a Substrait [`Rel`] into a DataFusion [`ExecutionPlan`] using
/// `consumer`.
pub async fn from_substrait_rel_with_consumer(
    consumer: &impl SubstraitConsumer,
    relation: &Rel,
    context: &SubstraitConsumerContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = match &relation.rel_type {
        Some(rel_type) => match rel_type {
            RelType::Read(rel) => consumer.consume_read(rel, context).await,
            RelType::Filter(rel) => consumer.consume_filter(rel, context).await,
            RelType::Fetch(rel) => consumer.consume_fetch(rel, context).await,
            RelType::Aggregate(rel) => consumer.consume_aggregate(rel, context).await,
            RelType::Sort(rel) => consumer.consume_sort(rel, context).await,
            RelType::Join(rel) => consumer.consume_join(rel, context).await,
            RelType::Project(rel) => consumer.consume_project(rel, context).await,
            RelType::Set(rel) => consumer.consume_set(rel, context).await,
            RelType::ExtensionSingle(rel) => {
                consumer.consume_extension_single(rel, context).await
            }
            RelType::ExtensionMulti(rel) => {
                consumer.consume_extension_multi(rel, context).await
            }
            RelType::ExtensionLeaf(rel) => {
                consumer.consume_extension_leaf(rel, context).await
            }
            RelType::Cross(rel) => consumer.consume_cross(rel, context).await,
            RelType::HashJoin(rel) => consumer.consume_hash_join(rel, context).await,
            RelType::MergeJoin(rel) => consumer.consume_merge_join(rel, context).await,
            RelType::NestedLoopJoin(rel) => {
                consumer.consume_nested_loop_join(rel, context).await
            }
            RelType::Window(rel) => {
                consumer
                    .consume_consistent_partition_window(rel, context)
                    .await
            }
            RelType::Exchange(rel) => consumer.consume_exchange(rel, context).await,
            other => not_impl_err!("Unsupported Reltype: {other:?}"),
        },
        None => return substrait_err!("rel must set rel_type"),
    };
    apply_emit_kind(retrieve_rel_common(relation), plan?)
}

pub(super) fn df_schema(plan: &Arc<dyn ExecutionPlan>) -> Result<DFSchema> {
    DFSchema::try_from(plan.schema().as_ref().clone())
}

fn apply_emit_kind(
    rel_common: Option<&RelCommon>,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    match retrieve_emit_kind(rel_common) {
        EmitKind::Direct(_) => Ok(plan),
        EmitKind::Emit(Emit { output_mapping }) => {
            let indices = output_mapping
                .into_iter()
                .map(|idx| idx as usize)
                .collect::<Vec<_>>();
            project_by_indices(plan, &indices, None)
        }
    }
}

pub(super) fn project_by_indices(
    plan: Arc<dyn ExecutionPlan>,
    indices: &[usize],
    names: Option<&[String]>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = plan.schema();
    let mut exprs = Vec::with_capacity(indices.len());
    for (output_idx, input_idx) in indices.iter().enumerate() {
        let field = schema.fields().get(*input_idx).ok_or_else(|| {
            substrait_datafusion_err!(
                "Emit/projection index {input_idx} is out of range for schema with {} fields",
                schema.fields().len()
            )
        })?;
        let alias = names
            .and_then(|names| names.get(output_idx).cloned())
            .unwrap_or_else(|| field.name().clone());
        exprs.push((
            Arc::new(Column::new(field.name(), *input_idx))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            alias,
        ));
    }
    Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
}

fn retrieve_rel_common(rel: &Rel) -> Option<&RelCommon> {
    match rel.rel_type.as_ref() {
        None => None,
        Some(rt) => match rt {
            RelType::Read(r) => r.common.as_ref(),
            RelType::Filter(f) => f.common.as_ref(),
            RelType::Fetch(f) => f.common.as_ref(),
            RelType::Aggregate(a) => a.common.as_ref(),
            RelType::Sort(s) => s.common.as_ref(),
            RelType::Join(j) => j.common.as_ref(),
            RelType::Project(p) => p.common.as_ref(),
            RelType::Set(s) => s.common.as_ref(),
            RelType::ExtensionSingle(e) => e.common.as_ref(),
            RelType::ExtensionMulti(e) => e.common.as_ref(),
            RelType::ExtensionLeaf(e) => e.common.as_ref(),
            RelType::Cross(c) => c.common.as_ref(),
            RelType::Reference(_) => None,
            RelType::Write(w) => w.common.as_ref(),
            RelType::Ddl(d) => d.common.as_ref(),
            RelType::HashJoin(j) => j.common.as_ref(),
            RelType::MergeJoin(j) => j.common.as_ref(),
            RelType::NestedLoopJoin(j) => j.common.as_ref(),
            RelType::Window(w) => w.common.as_ref(),
            RelType::Exchange(e) => e.common.as_ref(),
            RelType::Expand(e) => e.common.as_ref(),
            RelType::Update(_) => None,
        },
    }
}

fn retrieve_emit_kind(rel_common: Option<&RelCommon>) -> EmitKind {
    let default = EmitKind::Direct(substrait::proto::rel_common::Direct {});
    rel_common
        .and_then(|rc| rc.emit_kind.as_ref())
        .cloned()
        .unwrap_or(default)
}
