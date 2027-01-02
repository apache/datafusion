// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Lazily built copy of a residual filter's build columns, in group order.
//!
//! Expanding a duplicate group yields build rows scattered over the build side,
//! so gathering filter input costs about one cache miss per candidate pair once
//! the build side outgrows the CPU caches. [`ClusteredFilter`] stores those
//! columns in the order of the index's group rows, which makes each group's
//! values contiguous. Row IDs are then needed only for pairs that pass.
//!
//! Each group is copied when probing first reaches it, which has to gather its
//! values anyway. What remains to be repaid is mostly page faults on the new
//! memory, so the copy goes into the index's build scratch where possible.

use std::any::Any;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, BooleanBufferBuilder, PrimitiveArray,
    RecordBatch, UInt32Array, UInt64Array, downcast_array, downcast_primitive_array,
};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute;
use arrow::datatypes::Schema;
use datafusion_common::cast::as_boolean_array;
use datafusion_common::{JoinSide, Result, internal_datafusion_err, internal_err};
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use parking_lot::Mutex;

use super::exec::RegularBuildData;
use super::group_values::GroupValues;
use super::probe_cursor::BuildRun;
use crate::joins::join_index::{
    GroupRows, GroupScratch, JoinIndexMap, RowId, ScratchMemory,
};
use crate::joins::utils::JoinFilter;

/// Average build rows per duplicate key below which group order does not pay for
/// tracking which groups are copied.
const MIN_ROWS_PER_GROUP: usize = 64;

/// Candidate pairs per grouped build row to see before copying into the build
/// scratch. Bounds the loss when probing ends before groups are visited again.
const PAIRS_BEFORE_REUSE: usize = 2;

/// Like [`PAIRS_BEFORE_REUSE`], for new memory, whose page faults cost more.
const PAIRS_BEFORE_ALLOCATION: usize = 16;

/// Whether the groups of `index` are large enough for a [`ClusteredFilter`].
pub(super) fn worth_clustering(index: &JoinIndexMap) -> bool {
    let groups = index.num_groups();
    groups > 0 && grouped_rows(index) / groups >= MIN_ROWS_PER_GROUP
}

/// Whether the values `filter` reads from the build side fit the build scratch.
pub(super) fn can_reuse_scratch(filter: &JoinFilter, build_schema: &Schema) -> bool {
    matches!(
        build_column_widths(filter, build_schema).as_deref(),
        Some([width]) if *width <= size_of::<(u32, u32)>()
    )
}

/// Whether `scratch` has room for a value of [`can_reuse_scratch`] per grouped row.
pub(super) fn scratch_fits(scratch: &GroupScratch, index: &JoinIndexMap) -> bool {
    scratch.reservation.size() >= grouped_rows(index) * size_of::<(u32, u32)>()
}

/// Keeping the scratch is optional, so do not keep the pool's last memory from
/// allocations that the query needs.
pub(super) fn has_headroom(scratch: &GroupScratch) -> bool {
    let probe = scratch.reservation.new_empty();
    probe.try_grow(scratch.reservation.size()).is_ok()
}

fn grouped_rows(index: &JoinIndexMap) -> usize {
    match index.group_rows() {
        GroupRows::U32(rows) => rows.len(),
        GroupRows::U64(rows) => rows.len(),
    }
}

/// Bytes per value of each build column that `filter` reads. `None` if there are
/// none or one of them is not a primitive.
fn build_column_widths(filter: &JoinFilter, build_schema: &Schema) -> Option<Vec<usize>> {
    let mut widths = vec![];
    for column in filter.column_indices() {
        match column.side {
            JoinSide::Left => {
                let data_type = build_schema.field(column.index).data_type();
                widths.push(data_type.primitive_width()?);
            }
            JoinSide::Right => {}
            JoinSide::None => return None,
        }
    }
    (!widths.is_empty()).then_some(widths)
}

/// A [`ClusteredFilter`] shared by all probe partitions of one join, started by
/// whichever partition sees the threshold crossed.
pub(super) struct LazyClusteredFilter {
    /// The probing query's pool. A prepared build's own reservation belongs to a
    /// longer-lived pool that must not pay for one query's copy.
    pool: Arc<dyn MemoryPool>,
    scratch: Mutex<Option<GroupScratch>>,
    /// Candidate pairs to see first, or `None` to never cluster.
    start_after: Option<usize>,
    candidate_pairs: AtomicUsize,
    /// `None` inside the cell means the memory was refused, and is not retried.
    filter: OnceLock<Option<ClusteredFilter>>,
}

impl LazyClusteredFilter {
    pub(super) fn new(
        filter: Option<&JoinFilter>,
        build: &RegularBuildData,
        scratch: Option<GroupScratch>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Self {
        let supported = filter.is_some_and(|filter| {
            build_column_widths(filter, build.batch.schema_ref()).is_some()
        });
        let start_after = (supported && worth_clustering(&build.map)).then(|| {
            let pairs_per_row = match scratch {
                Some(_) => PAIRS_BEFORE_REUSE,
                None => PAIRS_BEFORE_ALLOCATION,
            };
            grouped_rows(&build.map).saturating_mul(pairs_per_row)
        });
        Self {
            pool: Arc::clone(pool),
            scratch: Mutex::new(scratch.filter(|_| start_after.is_some())),
            start_after,
            candidate_pairs: AtomicUsize::new(0),
            filter: OnceLock::new(),
        }
    }

    pub(super) fn get(&self) -> Option<&ClusteredFilter> {
        self.filter.get()?.as_ref()
    }

    /// Count candidate pairs from the unclustered path. Returns the bytes newly
    /// reserved if this call started the copy.
    pub(super) fn record_pairs(
        &self,
        pairs: usize,
        filter: &JoinFilter,
        build: &RegularBuildData,
    ) -> usize {
        let Some(start_after) = self.start_after else {
            return 0;
        };
        if self.filter.get().is_some() {
            return 0;
        }
        let before = self.candidate_pairs.fetch_add(pairs, Ordering::Relaxed);
        // Exactly one caller sees its own pairs cross the threshold.
        if before >= start_after || before + pairs < start_after {
            return 0;
        }
        let scratch = self.scratch.lock().take();
        let started = ClusteredFilter::try_new(filter, build, scratch, &self.pool);
        let reserved = started.as_ref().map_or(0, |new| new.reservation.size());
        let _ = self.filter.set(started);
        reserved
    }
}

/// See the [module documentation](self).
pub(super) struct ClusteredFilter {
    /// Aligned with [`JoinFilter::column_indices`]; `None` for probe columns,
    /// otherwise a [`GroupValues`] of the column's native type.
    columns: Vec<Option<Box<dyn Any + Send + Sync>>>,
    // Drop the columns before releasing their reservations.
    reservation: MemoryReservation,
    _scratch: Option<MemoryReservation>,
}

impl ClusteredFilter {
    /// Returns `None` if the memory pool cannot fit the copy.
    fn try_new(
        filter: &JoinFilter,
        build: &RegularBuildData,
        scratch: Option<GroupScratch>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Option<Self> {
        let num_rows = grouped_rows(&build.map);
        let widths = build_column_widths(filter, build.batch.schema_ref())?;
        let mut bytes = widths.len() * GroupValues::<u8>::state_bytes(num_rows);
        if scratch.is_none() {
            bytes += num_rows * widths.iter().sum::<usize>();
        }
        let reservation = MemoryConsumer::new("HashJoinClusteredFilter").register(pool);
        // As in `has_headroom`, leave as much again for the rest of the query.
        reservation.try_grow(2 * bytes).ok()?;
        reservation.shrink(bytes);

        let (mut memory, scratch) = match scratch {
            Some(scratch) => (Some(scratch.memory), Some(scratch.reservation)),
            None => (None, None),
        };
        let mut columns = Vec::with_capacity(filter.column_indices().len());
        for column in filter.column_indices() {
            columns.push(match column.side {
                JoinSide::Left => {
                    let column = build.batch.column(column.index);
                    Some(group_values(column, memory.take(), num_rows)?)
                }
                _ => None,
            });
        }
        Some(Self {
            columns,
            reservation,
            _scratch: scratch,
        })
    }

    /// Evaluate `filter` over the candidate pairs described by `runs` and
    /// `probe_rows`, returning the build and probe rows of those that pass.
    ///
    /// # Safety
    ///
    /// `runs` must come from the index of the build that `self` was created for.
    pub(super) unsafe fn apply(
        &self,
        filter: &JoinFilter,
        build: &RegularBuildData,
        probe_batch: &RecordBatch,
        runs: &[BuildRun],
        probe_rows: &UInt32Array,
    ) -> Result<(UInt64Array, UInt32Array)> {
        let columns = filter
            .column_indices()
            .iter()
            .zip(&self.columns)
            .map(|(column, clustered)| match clustered {
                Some(clustered) => {
                    let original = build.batch.column(column.index);
                    let len = probe_rows.len();
                    let clustered = clustered.as_ref();
                    // SAFETY: guaranteed by the caller.
                    unsafe {
                        match build.map.group_rows() {
                            GroupRows::U32(rows) => {
                                copy_runs(clustered, original, rows, runs, len)
                            }
                            GroupRows::U64(rows) => {
                                copy_runs(clustered, original, rows, runs, len)
                            }
                        }
                    }
                }
                None => {
                    let column = probe_batch.column(column.index);
                    Ok(compute::take(column, probe_rows, None)?)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let input = RecordBatch::try_new(Arc::clone(filter.schema()), columns)?;
        let result = filter
            .expression()
            .evaluate(&input)?
            .into_array(input.num_rows())?;
        let mask = as_boolean_array(&result)?;
        let probe_rows = compute::filter(probe_rows, mask)?;
        let selected = match mask.nulls() {
            Some(nulls) => mask.values() & nulls.inner(),
            None => mask.values().clone(),
        };
        let build_rows = match build.map.group_rows() {
            GroupRows::U32(rows) => selected_rows(&selected, runs, rows),
            GroupRows::U64(rows) => selected_rows(&selected, runs, rows),
        };
        Ok((build_rows, downcast_array(probe_rows.as_ref())))
    }
}

/// An empty [`GroupValues`] for `column`, in `memory` if given.
fn group_values(
    column: &ArrayRef,
    memory: Option<ScratchMemory>,
    num_rows: usize,
) -> Option<Box<dyn Any + Send + Sync>> {
    fn new<T: ArrowPrimitiveType>(
        _column: &PrimitiveArray<T>,
        memory: Option<ScratchMemory>,
        num_rows: usize,
    ) -> Option<Box<dyn Any + Send + Sync>> {
        let values = match memory {
            Some(ScratchMemory::U32(memory)) => GroupValues::new(memory, num_rows),
            Some(ScratchMemory::U64(memory)) => GroupValues::new(memory, num_rows),
            None => {
                let mut memory = Vec::<MaybeUninit<T::Native>>::new();
                memory.try_reserve_exact(num_rows).ok()?;
                GroupValues::new(memory, num_rows)
            }
        };
        Some(Box::new(values? as GroupValues<T::Native>))
    }
    downcast_primitive_array!(
        column => new(column, memory, num_rows),
        _ => None
    )
}

/// Materialize one filter column for the pairs in `runs`.
///
/// # Safety
///
/// The groups in all `runs` used with `clustered` must come from one index, where
/// they are disjoint and have at least two rows.
unsafe fn copy_runs<R: RowId>(
    clustered: &(dyn Any + Send + Sync),
    original: &ArrayRef,
    group_rows: &[R],
    runs: &[BuildRun],
    len: usize,
) -> Result<ArrayRef> {
    // SAFETY: same contract as `copy_runs`.
    unsafe fn copy<T: ArrowPrimitiveType, R: RowId>(
        clustered: &(dyn Any + Send + Sync),
        original: &PrimitiveArray<T>,
        group_rows: &[R],
        runs: &[BuildRun],
        len: usize,
    ) -> Result<ArrayRef> {
        let clustered = clustered
            .downcast_ref::<GroupValues<T::Native>>()
            .ok_or_else(|| internal_datafusion_err!("Clustered column type changed"))?;
        let source = original.values();
        let value = |position: usize| source[group_rows[position].as_index()];
        let mut values = Vec::with_capacity(len);
        for run in runs {
            match run {
                BuildRun::Group { group, rows } => {
                    // SAFETY: guaranteed by the caller.
                    match unsafe { clustered.get_or_fill(group.clone(), value) } {
                        Some(group_values) => values.extend_from_slice(
                            &group_values
                                [rows.start - group.start..rows.end - group.start],
                        ),
                        None => values.extend(rows.clone().map(value)),
                    }
                }
                BuildRun::Row(row) => values.push(source[*row]),
            }
        }
        // Not clustered: at one bit per row, validity rarely misses the caches.
        let nulls = original.nulls().filter(|nulls| nulls.null_count() > 0);
        let nulls = nulls.map(|nulls| {
            let mut valid = BooleanBufferBuilder::new(len);
            for run in runs {
                match run {
                    BuildRun::Group { rows, .. } => {
                        for row in &group_rows[rows.clone()] {
                            valid.append(nulls.is_valid(row.as_index()));
                        }
                    }
                    BuildRun::Row(row) => valid.append(nulls.is_valid(*row)),
                }
            }
            NullBuffer::new(valid.finish())
        });
        let column = PrimitiveArray::<T>::new(values.into(), nulls);
        Ok(Arc::new(
            column.with_data_type(original.data_type().clone()),
        ))
    }
    downcast_primitive_array!(
        // SAFETY: guaranteed by the caller.
        original => unsafe { copy(clustered, original, group_rows, runs, len) },
        data_type => internal_err!("Clustered filter column has type {data_type}")
    )
}

/// Resolve selected pair positions to build rows.
fn selected_rows<R: RowId>(
    selected: &BooleanBuffer,
    runs: &[BuildRun],
    group_rows: &[R],
) -> UInt64Array {
    let mut build_rows = Vec::with_capacity(selected.count_set_bits());
    let mut runs = runs.iter();
    let mut run = &BuildRun::Row(0);
    let (mut run_start, mut run_end) = (0, 0);
    for position in selected.set_indices() {
        while position >= run_end {
            run = runs.next().expect("runs cover every candidate pair");
            run_start = run_end;
            run_end += run.len();
        }
        build_rows.push(match run {
            BuildRun::Group { rows, .. } => {
                group_rows[rows.start + position - run_start].as_u64()
            }
            BuildRun::Row(row) => *row as u64,
        });
    }
    build_rows.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::{AsArray, Int32Array};
    use arrow::compute::cast;
    use arrow::datatypes::{DataType, Field, Int32Type, Schema, TimeUnit};
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::{JoinType, NullEquality, resources_err};
    use datafusion_common_runtime::SpawnedTask;
    use datafusion_execution::TaskContext;
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::memory_pool::UnboundedMemoryPool;
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_expr::Operator;
    use datafusion_physical_expr::PhysicalExprRef;
    use datafusion_physical_expr::expressions::{BinaryExpr, Column, lit};
    use rstest::rstest;

    use crate::joins::utils::ColumnIndex;
    use crate::joins::{HashJoinExec, PartitionMode};
    use crate::test::TestMemoryExec;
    use crate::{ExecutionPlan, ExecutionPlanProperties, common};

    type Row = (Option<i32>, Option<i32>);
    type Joined = (Option<i32>, Option<i32>, Option<i32>, Option<i32>);

    const KEY: usize = 0;
    const VALUE: usize = 1;

    /// Keys 0..6 have `rows_per_key` rows each and form groups. Keys 100..108 have
    /// one row each and stay outside the grouped storage.
    fn build_rows(rows_per_key: i32) -> Vec<Row> {
        let grouped = 6 * rows_per_key;
        (0..grouped + 8)
            .map(|i| {
                let key = if i < grouped {
                    i % 6
                } else {
                    100 + i - grouped
                };
                (Some(key), (i % 5 != 0).then_some((i * 7) % 20))
            })
            .collect()
    }

    /// Two bits per two grouped rows of `build_rows(64)`.
    const STATE_BYTES: usize = (6 * 64) / 8;
    /// `STATE_BYTES` plus the grouped `Int32` values, when not reusing scratch.
    const ALLOCATED_BYTES: usize = STATE_BYTES + 6 * 64 * 4;
    /// Capacity of the build scratch for the 392 rows of `build_rows(64)`.
    const SCRATCH_BYTES: usize = 392 * 8;

    /// Mixes grouped keys, single-row keys (103 has a NULL build value), misses,
    /// and NULLs.
    fn probe_rows(len: i32) -> Vec<Row> {
        (0..len)
            .map(|i| {
                let key = match i % 13 {
                    10 => Some(100),
                    11 => Some(103),
                    12 => None,
                    k => Some(k),
                };
                (key, (i % 11 != 0).then_some(i % 20))
            })
            .collect()
    }

    fn value_from_i32(values: Int32Array, value_type: &DataType) -> ArrayRef {
        let values = cast(&values, &DataType::Int64).unwrap();
        cast(&values, value_type).unwrap()
    }

    fn table(
        rows: &[Row],
        key_type: &DataType,
        value_type: &DataType,
        batch_rows: usize,
        partitions: usize,
        hashed: bool,
    ) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", key_type.clone(), true),
            Field::new("v", value_type.clone(), true),
        ]));
        let mut batches = vec![vec![]; partitions];
        for (i, rows) in rows.chunks(batch_rows).enumerate() {
            let factor = if hashed { HASHED_KEY_FACTOR } else { 1 };
            let keys = rows.iter().map(|row| row.0.map(|key| key * factor));
            let keys = keys.collect::<Int32Array>();
            let values = rows.iter().map(|row| row.1).collect::<Int32Array>();
            let columns = vec![
                cast(&keys, key_type).unwrap(),
                value_from_i32(values, value_type),
            ];
            batches[i % partitions]
                .push(RecordBatch::try_new(Arc::clone(&schema), columns).unwrap());
        }
        TestMemoryExec::try_new_exec(&batches, schema, None).unwrap()
    }

    struct Join {
        build: Vec<Row>,
        probe: Vec<Row>,
        join_type: JoinType,
        batch_size: usize,
        value_type: DataType,
        probe_partitions: usize,
        /// Build column of the filter `build.column < probe.v`.
        filter_column: usize,
        /// Spread the keys, so the index hashes them and has build scratch.
        hashed: bool,
        key_type: DataType,
        /// Also filter on `build.k < 5`.
        low_keys: bool,
    }

    impl Join {
        fn new(rows_per_key: i32, probe_len: i32) -> Self {
            Self {
                build: build_rows(rows_per_key),
                probe: probe_rows(probe_len),
                join_type: JoinType::Inner,
                batch_size: 8192,
                value_type: DataType::Int32,
                probe_partitions: 1,
                filter_column: VALUE,
                hashed: false,
                key_type: DataType::Int32,
                low_keys: false,
            }
        }

        fn plan(&self) -> Result<HashJoinExec> {
            let mut expression: PhysicalExprRef = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("build", 0)),
                Operator::Lt,
                Arc::new(Column::new("probe", 1)),
            ));
            let mut indices = vec![
                ColumnIndex {
                    index: self.filter_column,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: VALUE,
                    side: JoinSide::Right,
                },
            ];
            let mut fields = vec![
                Field::new("build", self.value_type.clone(), true),
                Field::new("probe", self.value_type.clone(), true),
            ];
            if self.low_keys {
                expression = Arc::new(BinaryExpr::new(
                    expression,
                    Operator::And,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("key", 2)),
                        Operator::Lt,
                        lit(5),
                    )),
                ));
                indices.push(ColumnIndex {
                    index: KEY,
                    side: JoinSide::Left,
                });
                fields.push(Field::new("key", self.key_type.clone(), true));
            }
            let schema = Arc::new(Schema::new(fields));
            let filter = JoinFilter::new(expression, indices, schema);
            let key = || Arc::new(Column::new("k", KEY)) as PhysicalExprRef;
            HashJoinExec::try_new(
                table(
                    &self.build,
                    &self.key_type,
                    &self.value_type,
                    7,
                    1,
                    self.hashed,
                ),
                table(
                    &self.probe,
                    &self.key_type,
                    &self.value_type,
                    50,
                    self.probe_partitions,
                    self.hashed,
                ),
                vec![(key(), key())],
                Some(filter),
                &self.join_type,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
        }

        /// Nested-loop reference, in probe order and then build order.
        fn reference(&self) -> Vec<Joined> {
            let mut build_matched = vec![false; self.build.len()];
            let mut rows = vec![];
            for &(pk, pv) in &self.probe {
                let mut matched = false;
                for (i, &(bk, bv)) in self.build.iter().enumerate() {
                    let left = if self.filter_column == KEY { bk } else { bv };
                    let key_equal = pk.is_some() && pk == bk;
                    let key_equal = key_equal && (!self.low_keys || bk < Some(5));
                    if key_equal && left.zip(pv).is_some_and(|(b, p)| b < p) {
                        rows.push((bk, bv, pk, pv));
                        matched = true;
                        build_matched[i] = true;
                    }
                }
                if !matched && matches!(self.join_type, JoinType::Right | JoinType::Full)
                {
                    rows.push((None, None, pk, pv));
                }
            }
            if matches!(self.join_type, JoinType::Left | JoinType::Full) {
                let build = self.build.iter().zip(build_matched);
                for (&(bk, bv), _) in build.filter(|(_, matched)| !matched) {
                    rows.push((bk, bv, None, None));
                }
            }
            rows
        }
    }

    const HASHED_KEY_FACTOR: i32 = 100_003;

    /// Run every probe partition concurrently and concatenate their rows.
    async fn collect(
        join: &Join,
        plan: HashJoinExec,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<(Vec<Joined>, Arc<HashJoinExec>)> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .build_arc()?;
        let hashed = join.hashed;
        let config = SessionConfig::default().with_batch_size(join.batch_size);
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(config)
                .with_runtime(runtime),
        );
        let plan = Arc::new(plan);
        let partitions = plan.right().output_partitioning().partition_count();
        let tasks: Vec<_> = (0..partitions)
            .map(|partition| {
                let stream = plan.execute(partition, Arc::clone(&context))?;
                Ok(SpawnedTask::spawn(common::collect(stream)))
            })
            .collect::<Result<_>>()?;
        let mut rows = vec![];
        for task in tasks {
            for batch in task.join().await.unwrap()? {
                let columns: Vec<_> = batch
                    .columns()
                    .iter()
                    .map(|column| {
                        let column = cast(column, &DataType::Int64).unwrap();
                        cast(&column, &DataType::Int32).unwrap()
                    })
                    .collect();
                let value = |c: usize, r: usize| {
                    let column = columns[c].as_primitive::<Int32Type>();
                    let factor = if hashed && c.is_multiple_of(2) {
                        HASHED_KEY_FACTOR
                    } else {
                        1
                    };
                    column.is_valid(r).then(|| column.value(r) / factor)
                };
                rows.extend(
                    (0..batch.num_rows())
                        .map(|r| (value(0, r), value(1, r), value(2, r), value(3, r))),
                );
            }
        }
        Ok((rows, plan))
    }

    fn unbounded() -> Arc<dyn MemoryPool> {
        Arc::new(UnboundedMemoryPool::default())
    }

    fn metric(plan: &HashJoinExec, name: &str) -> String {
        let metrics = plan.metrics().unwrap().aggregate_by_name();
        let metric = metrics.iter().find(|m| m.value().name() == name);
        metric.unwrap().value().to_string()
    }

    fn build_memory(plan: &HashJoinExec) -> usize {
        let metrics = plan.metrics().unwrap();
        metrics.sum_by_name("build_mem_used").unwrap().as_usize()
    }

    /// Bytes added by clustering, relative to a probe too short to trigger it.
    async fn clustered_bytes(join: &Join, plan: &HashJoinExec) -> Result<usize> {
        let short = Join {
            build: join.build.clone(),
            probe: probe_rows(5),
            value_type: join.value_type.clone(),
            key_type: join.key_type.clone(),
            ..*join
        };
        let (_, short) = collect(&short, short.plan()?, unbounded()).await?;
        Ok(build_memory(plan) - build_memory(&short))
    }

    #[rstest]
    #[tokio::test]
    async fn clustered_filter_matches_nested_loop(
        #[values(JoinType::Inner, JoinType::Left, JoinType::Right, JoinType::Full)]
        join_type: JoinType,
        // 3 splits groups across chunks.
        #[values(3, 8192)] batch_size: usize,
        #[values(false, true)] hashed: bool,
    ) -> Result<()> {
        let mut join = Join::new(64, 1000);
        join.join_type = join_type;
        join.batch_size = batch_size;
        join.hashed = hashed;
        let (mut actual, plan) = collect(&join, join.plan()?, unbounded()).await?;
        let expected = if hashed { STATE_BYTES } else { ALLOCATED_BYTES };
        assert_eq!(clustered_bytes(&join, &plan).await?, expected);

        // Outer joins may place unmatched rows differently, never the pairs.
        let mut expected = join.reference();
        let pairs = |rows: &[Joined]| -> Vec<Joined> {
            let matched = rows.iter().filter(|r| r.0.is_some() && r.2.is_some());
            matched.copied().collect()
        };
        assert_eq!(pairs(&actual), pairs(&expected));
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected);
        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn clustered_filter_keeps_parameterized_types(
        #[values(
            DataType::Timestamp(TimeUnit::Second, Some("+02:00".into())),
            DataType::Decimal128(12, 3)
        )]
        value_type: DataType,
    ) -> Result<()> {
        let mut join = Join::new(64, 1000);
        join.value_type = value_type;
        let (actual, plan) = collect(&join, join.plan()?, unbounded()).await?;
        assert!(clustered_bytes(&join, &plan).await? > 0);
        assert_eq!(actual, join.reference());
        Ok(())
    }

    #[test]
    fn resolves_wide_row_ids() -> Result<()> {
        let group_rows = [4u64, 1, 3, 0];
        let group = |group, rows| BuildRun::Group { group, rows };
        let runs = [group(0..4, 1..3), BuildRun::Row(2), group(0..4, 0..4)];
        let column: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(10),
            None,
            Some(12),
            Some(13),
            Some(14),
        ]));
        let expected = [None, Some(13), Some(12), Some(14), None, Some(13), Some(10)];
        for memory in [None, Some(ScratchMemory::U64(Vec::with_capacity(4)))] {
            let clustered = group_values(&column, memory, 4).unwrap();
            for _ in 0..2 {
                let actual =
                    // SAFETY: `runs` has a single group of four rows.
                    unsafe { copy_runs(clustered.as_ref(), &column, &group_rows, &runs, 7)? };
                assert_eq!(actual.as_primitive(), &Int32Array::from(expected.to_vec()));
            }
        }

        let selected =
            BooleanBuffer::from(vec![false, true, true, false, false, true, true]);
        let rows = selected_rows(&selected, &runs, &group_rows);
        assert_eq!(rows, UInt64Array::from(vec![3, 2, 3, 0]));
        Ok(())
    }

    #[tokio::test]
    async fn clusters_every_build_column_of_the_filter() -> Result<()> {
        let mut join = Join::new(64, 1000);
        join.low_keys = true;
        let (actual, plan) = collect(&join, join.plan()?, unbounded()).await?;
        assert_eq!(clustered_bytes(&join, &plan).await?, 2 * ALLOCATED_BYTES);
        assert_eq!(actual, join.reference());
        Ok(())
    }

    #[tokio::test]
    async fn clusters_string_keys_in_the_build_scratch() -> Result<()> {
        let mut join = Join::new(64, 1000);
        join.key_type = DataType::Utf8;
        let (actual, plan) = collect(&join, join.plan()?, unbounded()).await?;
        assert_eq!(clustered_bytes(&join, &plan).await?, STATE_BYTES);
        assert_eq!(actual, join.reference());
        Ok(())
    }

    /// One key with `rows` build rows, and `unique` keys with one row each.
    fn one_group(rows: i32, unique: i32) -> Join {
        let mut join = Join::new(0, 1000);
        let keys = std::iter::repeat_n(0, rows as usize).chain(100..100 + unique);
        join.build = keys.map(|key| (Some(key), Some(key % 20))).collect();
        join.hashed = true;
        join
    }

    #[tokio::test]
    async fn allocates_when_the_scratch_cannot_hold_every_group() -> Result<()> {
        // 64 duplicates fill the scratch exactly, without room for the first row.
        let mut join = one_group(65, 1000);
        join.value_type = DataType::Int64;
        let (actual, plan) = collect(&join, join.plan()?, unbounded()).await?;
        assert_eq!(clustered_bytes(&join, &plan).await?, 2 * 8 + 65 * 8);
        assert_eq!(actual, join.reference());
        Ok(())
    }

    #[tokio::test]
    async fn small_groups_are_not_clustered() -> Result<()> {
        let join = Join::new(63, 1000);
        let (actual, plan) = collect(&join, join.plan()?, unbounded()).await?;
        assert_eq!(clustered_bytes(&join, &plan).await?, 0);
        assert_eq!(actual, join.reference());
        Ok(())
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn probe_partitions_share_one_clustered_filter(
        #[values(false, true)] hashed: bool,
    ) -> Result<()> {
        let expected = if hashed { STATE_BYTES } else { ALLOCATED_BYTES };
        let mut join = Join::new(64, 4000);
        join.join_type = JoinType::Full;
        join.batch_size = 8;
        join.probe_partitions = 4;
        join.hashed = hashed;
        let (mut actual, plan) = collect(&join, join.plan()?, unbounded()).await?;
        assert_eq!(clustered_bytes(&join, &plan).await?, expected);
        let mut expected = join.reference();
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected);
        Ok(())
    }

    /// Refuses only reservations of `bytes`.
    #[derive(Debug, Default)]
    struct RefusingPool {
        bytes: usize,
        inner: UnboundedMemoryPool,
        refused: AtomicUsize,
    }

    impl std::fmt::Display for RefusingPool {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "RefusingPool")
        }
    }

    impl MemoryPool for RefusingPool {
        fn name(&self) -> &str {
            "RefusingPool"
        }

        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.inner.grow(reservation, additional)
        }

        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.inner.shrink(reservation, shrink)
        }

        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> Result<()> {
            if additional == self.bytes {
                self.refused.fetch_add(1, Ordering::Relaxed);
                return resources_err!("no room to cluster");
            }
            self.inner.try_grow(reservation, additional)
        }

        fn reserved(&self) -> usize {
            self.inner.reserved()
        }
    }

    #[rstest]
    #[tokio::test]
    async fn join_completes_when_the_pool_refuses_clustering(
        #[values(false, true)] hashed: bool,
    ) -> Result<()> {
        let mut join = Join::new(64, 1000);
        join.hashed = hashed;
        let pool = Arc::new(RefusingPool {
            // Asks for as much again, to leave that for the rest of the query.
            bytes: 2 * if hashed { STATE_BYTES } else { ALLOCATED_BYTES },
            ..Default::default()
        });
        let (actual, plan) = collect(&join, join.plan()?, Arc::clone(&pool) as _).await?;
        assert_eq!(
            pool.refused.load(Ordering::Relaxed),
            1,
            "asked exactly once"
        );
        assert_eq!(actual, join.reference());

        let (_, clustered) = collect(&join, join.plan()?, unbounded()).await?;
        for name in ["probe_hit_rate", "avg_fanout"] {
            assert_eq!(metric(&plan, name), metric(&clustered, name), "{name}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn scratch_is_released_when_the_pool_is_nearly_full() -> Result<()> {
        let mut join = Join::new(64, 1000);
        join.hashed = true;
        let pool = Arc::new(RefusingPool {
            bytes: SCRATCH_BYTES,
            ..Default::default()
        });
        let (actual, released) =
            collect(&join, join.plan()?, Arc::clone(&pool) as _).await?;
        assert_eq!(pool.refused.load(Ordering::Relaxed), 1);
        assert_eq!(actual, join.reference());
        let (_, kept) = collect(&join, join.plan()?, unbounded()).await?;
        assert_eq!(
            build_memory(&released) + SCRATCH_BYTES + STATE_BYTES,
            build_memory(&kept) + ALLOCATED_BYTES,
        );
        Ok(())
    }

    #[tokio::test]
    async fn prepared_build_clusters_per_join_in_the_query_pool() -> Result<()> {
        let mut join = Join::new(64, 1000);
        let cache_pool = Arc::new(RefusingPool {
            bytes: 2 * ALLOCATED_BYTES,
            ..Default::default()
        });
        let plan = join.plan()?;
        let input = plan.left().execute(0, Arc::new(TaskContext::default()))?;
        let prepared = plan
            .prepare_build(
                input,
                Arc::clone(&cache_pool) as _,
                Arc::new(ConfigOptions::default()),
            )
            .await?;
        for filter_column in [VALUE, KEY] {
            join.filter_column = filter_column;
            let plan = join
                .plan()?
                .builder()
                .with_prepared_build(Arc::clone(&prepared))
                .build()?;
            let (actual, plan) = collect(&join, plan, unbounded()).await?;
            assert_eq!(actual, join.reference());
            assert_eq!(build_memory(&plan), ALLOCATED_BYTES);
        }
        assert_eq!(cache_pool.refused.load(Ordering::Relaxed), 0);
        Ok(())
    }
}
