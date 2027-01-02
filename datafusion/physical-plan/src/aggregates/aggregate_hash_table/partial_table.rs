// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::marker::PhantomData;
use std::sync::Arc;

use crate::aggregates::aggregate_argument::{AggregateFilter, AggregateSelection};
use crate::aggregates::group_values::{AccumulatorPhase, new_group_values};
use crate::aggregates::order::GroupClustering;
use crate::aggregates::{AggregateExec, evaluate_group_by};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::{Result, assert_eq_or_internal_err};

use super::common::{
    AggregateHashTable, AggregateHashTableBuffer, AggregateHashTableState,
    HashAggregateAccumulator, PartialMarker, PartialSkipMarker,
};
use crate::metrics::BaselineMetrics;

/// Implementation specific to partial aggregation, where the table stores
/// partial aggregate states and the input rows are raw rows.
///
/// Example: `AVG(x) GROUP BY k`
///
/// - Aggregate table stores: `k, sum(x), count(x)`
/// - Input rows: `k, x`
impl AggregateHashTable<PartialMarker> {
    pub(in crate::aggregates) fn new(
        agg: &AggregateExec,
        partition: usize,
        output_schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        Self::new_with_filters(
            agg,
            partition,
            Arc::clone(&output_schema),
            output_schema,
            batch_size,
            agg.aggregate_filters(),
        )
    }

    /// Emits the next batch of aggregated group keys and aggregate states.
    ///
    /// The output batch size is determined by `self.batch_size`.
    ///
    /// Returns `Some(batch)` for each emitted batch, `None` when output is
    /// exhausted, and an internal error if polled in the `Building` state.
    pub(in crate::aggregates) fn next_output_batch(
        &mut self,
        baseline_metrics: &BaselineMetrics,
    ) -> Result<Option<RecordBatch>> {
        self.next_output_batch_inner(
            HashAggregateAccumulator::state,
            AccumulatorPhase::State,
            baseline_metrics,
        )
    }

    /// In skip-partial-aggregation optimization, when a decision has been made to skip
    /// partial stage, build a typed hash table only for aggregation state conversion
    /// row-by-row.
    pub(in crate::aggregates) fn partial_skip_table(
        &self,
    ) -> Result<AggregateHashTable<PartialSkipMarker>> {
        let state = self.state.building();
        let group_schema = state.group_by.group_schema(&self.input_schema)?;
        let group_values = new_group_values(group_schema, &GroupClustering::None)?;
        let accumulators = state
            .accumulators
            .iter()
            .map(HashAggregateAccumulator::empty_like)
            .collect::<Result<Vec<_>>>()?;

        Ok(AggregateHashTable {
            group_by_metrics: self.group_by_metrics.clone(),
            aggregate_argument_metrics: self.aggregate_argument_metrics.clone(),
            aggregate_accumulator_metrics: Arc::clone(
                &self.aggregate_accumulator_metrics,
            ),
            aggregate_submetrics: self.aggregate_submetrics.clone(),
            input_schema: Arc::clone(&self.input_schema),
            output_schema: Arc::clone(&self.output_schema),
            state_schema: Arc::clone(&self.state_schema),
            batch_size: self.batch_size,
            state: AggregateHashTableState::Building(AggregateHashTableBuffer {
                group_by: Arc::clone(&state.group_by),
                group_values,
                batch_group_indices: Default::default(),
                accumulators,
                filters: state.filters.clone(),
            }),
            _mode: PhantomData,
        })
    }

    /// Partial aggregation consumes raw input rows and updates the table's
    /// partial-state accumulators.
    pub(in crate::aggregates) fn aggregate_batch(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<()> {
        self.aggregate_batch_inner(
            batch,
            HashAggregateAccumulator::update_batch,
            AccumulatorPhase::Update,
        )
    }

    pub(in crate::aggregates) fn start_output(&mut self) -> Result<()> {
        self.init_empty_grouping_sets()?;
        self.start_outputting();
        Ok(())
    }
}

impl AggregateHashTable<PartialSkipMarker> {
    pub(in crate::aggregates) fn convert_batch_to_state(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<RecordBatch> {
        let state = self.state.building_mut();
        let grouping_set_args = self
            .group_by_metrics
            .time_group_key_preparation(|| evaluate_group_by(&state.group_by, batch))?;

        assert_eq_or_internal_err!(
            grouping_set_args.len(),
            1,
            "group_values expected to have single element"
        );
        let mut output = grouping_set_args.into_iter().next().unwrap_or_default();

        let accumulator_metrics = Arc::clone(&self.aggregate_accumulator_metrics);

        let convert = |idx: usize,
                       acc: &mut HashAggregateAccumulator,
                       selection: &AggregateSelection,
                       selected: Option<&RecordBatch>| {
            let values = self.group_by_metrics.time_aggregate_arguments(|| {
                self.aggregate_argument_metrics.time(idx, || {
                    acc.evaluate_row_aligned_args(batch, selection, selected)
                })
            })?;
            accumulator_metrics.time(idx, AccumulatorPhase::ConvertToState, || {
                acc.convert_to_state(&values)
            })
        };

        if state.filters.is_empty() {
            for (idx, acc) in state.accumulators.iter_mut().enumerate() {
                output.extend(convert(idx, acc, &AggregateSelection::All, Some(batch))?);
            }
        } else {
            // One aggregate may produce several state columns. Append them in
            // output order after visiting aggregates in filter order.
            let mut states = vec![Vec::new(); state.accumulators.len()];
            AggregateFilter::for_each(
                &mut state.filters,
                batch,
                &self.aggregate_argument_metrics,
                |idx, selection, selected| {
                    states[idx] =
                        convert(idx, &mut state.accumulators[idx], selection, selected)?;
                    Ok(())
                },
            )?;
            output.extend(states.into_iter().flatten());
        }

        Ok(RecordBatch::try_new(
            Arc::clone(&self.output_schema),
            output,
        )?)
    }
}
