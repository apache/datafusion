// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, RecordBatch};
use arrow::datatypes::SchemaRef;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::utils::memory::estimate_memory_size;
use datafusion_common::{HashMap, Result, ScalarValue, exec_err};
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_physical_expr::PhysicalExpr;
use futures::TryStreamExt;
use hashbrown::hash_map::Entry;

use crate::execution_plan::{CardinalityEffect, PlanProperties};
use crate::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use crate::statistics::ChildStats;
use crate::{
    DisplayAs, DisplayFormatType, ExecutionPlan, SendableRecordBatchStream,
    execute_stream,
};

/// The fallback and optional independent key/payload build for a dependent scalar.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
#[derive(Debug)]
pub struct ScalarLookupExec {
    fallback: Arc<dyn ExecutionPlan>,
    build: Arc<dyn ExecutionPlan>,
    probe: Arc<dyn PhysicalExpr>,
    bindings: SchemaRef,
    metrics: ExecutionPlanMetricsSet,
    builds: Count,
    probes: Count,
}

impl ScalarLookupExec {
    /// Attaches the optional lookup to a bound template over the same snapshot.
    #[doc(hidden)]
    pub fn new(
        fallback: Arc<dyn ExecutionPlan>,
        build: Arc<dyn ExecutionPlan>,
        probe: Arc<dyn PhysicalExpr>,
        bindings: SchemaRef,
    ) -> Self {
        let metrics = ExecutionPlanMetricsSet::new();
        let builds = MetricBuilder::new(&metrics).global_counter("scalar_lookup_builds");
        let probes = MetricBuilder::new(&metrics).global_counter("scalar_lookup_probes");
        Self {
            fallback,
            build,
            probe,
            bindings,
            metrics,
            builds,
            probes,
        }
    }

    pub(super) fn fallback(&self) -> &Arc<dyn ExecutionPlan> {
        &self.fallback
    }

    pub(super) fn keys(&self, binding: &ArrayRef) -> Result<ArrayRef> {
        let batch =
            RecordBatch::try_new(Arc::clone(&self.bindings), vec![Arc::clone(binding)])?;
        self.probe.evaluate(&batch)?.into_array(batch.num_rows())
    }

    pub(super) async fn build(
        &self,
        context: Arc<TaskContext>,
    ) -> Result<Option<ScalarLookup>> {
        self.builds.add(1);
        let mut entries = HashMap::default();
        let reservation =
            MemoryConsumer::new(self.name()).register(context.memory_pool());
        let mut hash_bytes = 0;
        let mut input = execute_stream(Arc::clone(&self.build), context)?;
        while let Some(batch) = input.try_next().await? {
            tokio::task::consume_budget().await;
            let needed = entries.len() + batch.num_rows();
            if needed > entries.capacity() {
                let bytes =
                    estimate_memory_size::<(ScalarValue, Match)>(needed.max(3), 64)?;
                if !reserve(&reservation, bytes)
                    || entries.try_reserve(needed - entries.len()).is_err()
                {
                    return Ok(None);
                }
                reservation.shrink(hash_bytes);
                hash_bytes = bytes;
            }
            let keys = batch.column(0);
            // A key-only build answers SELECT true LIMIT 1. Additional matches
            // cannot change that result or raise a scalar cardinality error.
            let values = batch.columns().get(1);
            for row in 0..batch.num_rows() {
                if keys.is_null(row) {
                    continue;
                }
                let key = ScalarValue::try_from_array(keys, row)?;
                let key_bytes = key.size() - size_of::<ScalarValue>();
                match entries.entry(key) {
                    Entry::Occupied(_) if values.is_none() => {}
                    Entry::Occupied(mut entry) => {
                        if let Match::One(value) = entry.insert(Match::Many) {
                            reservation.shrink(value.size() - size_of::<ScalarValue>());
                        }
                    }
                    Entry::Vacant(entry) => {
                        let value = match values {
                            Some(values) => ScalarValue::try_from_array(values, row)?,
                            None => ScalarValue::Boolean(Some(true)),
                        };
                        let bytes = key_bytes + value.size() - size_of::<ScalarValue>();
                        if !reserve(&reservation, bytes) {
                            return Ok(None);
                        }
                        entry.insert(Match::One(value));
                    }
                }
            }
        }
        let missing = ScalarValue::try_from(self.schema().field(0).data_type())?;
        Ok(Some(ScalarLookup {
            entries,
            missing,
            _reservation: reservation,
        }))
    }

    pub(super) fn probe(
        &self,
        lookup: &ScalarLookup,
        keys: &dyn Array,
    ) -> Result<ArrayRef> {
        let mut values = Vec::with_capacity(keys.len());
        for row in 0..keys.len() {
            if keys.is_null(row) {
                values.push(lookup.missing.clone());
                continue;
            }
            let key = ScalarValue::try_from_array(keys, row)?;
            let value = match lookup.entries.get(&key) {
                Some(Match::One(value)) => value,
                Some(Match::Many) => {
                    return exec_err!("Scalar subquery returned more than one row");
                }
                None => &lookup.missing,
            };
            values.push(value.clone());
        }
        self.probes.add(keys.len());
        ScalarValue::iter_to_array(values)
    }
}

fn reserve(reservation: &MemoryReservation, bytes: usize) -> bool {
    // Limit the optional index even if execution uses the unbounded pool.
    const MAX_LOOKUP_SIZE: usize = 32 * 1024 * 1024;
    bytes <= MAX_LOOKUP_SIZE - reservation.size()
        && (bytes == 0 || reservation.try_grow(bytes).is_ok())
}

#[derive(Debug)]
enum Match {
    One(ScalarValue),
    Many,
}

#[derive(Debug)]
pub(super) struct ScalarLookup {
    entries: HashMap<ScalarValue, Match>,
    missing: ScalarValue,
    _reservation: MemoryReservation,
}

impl DisplayAs for ScalarLookupExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ScalarLookupExec")
    }
}

impl ExecutionPlan for ScalarLookupExec {
    fn name(&self) -> &'static str {
        "ScalarLookupExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.fallback.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.fallback, &self.build]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [fallback, build] = children.try_into().map_err(|_| {
            datafusion_common::internal_datafusion_err!(
                "ScalarLookupExec expects two inputs"
            )
        })?;
        Ok(Arc::new(Self::new(
            fallback,
            build,
            Arc::clone(&self.probe),
            Arc::clone(&self.bindings),
        )))
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true, false]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false, false]
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition), ChildStats::Skip]
    }

    fn statistics_from_inputs(
        &self,
        inputs: &[Arc<datafusion_common::Statistics>],
        _: &crate::statistics::StatisticsArgs,
    ) -> Result<Arc<datafusion_common::Statistics>> {
        Ok(Arc::clone(&inputs[0]))
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.fallback.execute(partition, context)
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        _: &crate::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalPlanNode>> {
        datafusion_common::not_impl_err!("serialization of dependent scalar demand")
    }
}
