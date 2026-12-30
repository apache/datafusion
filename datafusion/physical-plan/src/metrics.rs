// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Metrics live in `datafusion-physical-expr-common`; this module re-exports
//! them to keep the public APIs stable.

pub use datafusion_physical_expr_common::metrics::*;

use datafusion_common::memory_tracking::MemoryAccount;
use std::any::Any;
use std::fmt::{self, Display};
use std::sync::Arc;

/// Each execution gets its own counters, even when the partition number repeats.
pub(crate) fn track_memory(
    metrics: &ExecutionPlanMetricsSet,
    partition: usize,
) -> MemoryAccount {
    let account = MemoryAccount::default();
    MetricBuilder::new(metrics)
        .with_category(MetricCategory::Bytes)
        .with_partition(partition)
        .build(MetricValue::Custom {
            name: "tracked_memory".into(),
            value: Arc::new(AllocationMetric(account.clone())),
        });
    account
}

#[derive(Default, Debug)]
struct AllocationMetric(MemoryAccount);

#[cfg(test)]
pub(crate) fn allocation_stats(
    metrics: &MetricsSet,
) -> Vec<datafusion_common::memory_tracking::AllocationStats> {
    metrics
        .iter()
        .filter_map(|metric| match metric.value() {
            MetricValue::Custom { name, value } if name == "tracked_memory" => Some(
                value
                    .as_any()
                    .downcast_ref::<AllocationMetric>()
                    .unwrap()
                    .0
                    .stats(),
            ),
            _ => None,
        })
        .collect()
}

impl Display for AllocationMetric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let stats = self.0.stats();
        write!(
            f,
            "[allocated_bytes={}, freed_bytes={}, net_bytes={}]",
            stats.allocated,
            stats.freed,
            stats.net_bytes()
        )
    }
}

impl CustomMetricValue for AllocationMetric {
    fn new_empty(&self) -> Arc<dyn CustomMetricValue> {
        Arc::new(Self::default())
    }
    fn aggregate(&self, other: Arc<dyn CustomMetricValue>) {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .expect("tracked_memory metric");
        self.0.add(other.0.stats());
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn is_eq(&self, other: &Arc<dyn CustomMetricValue>) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| self.0.stats() == other.0.stats())
    }
}
