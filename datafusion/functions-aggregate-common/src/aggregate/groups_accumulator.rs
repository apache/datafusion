// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Utilities for implementing GroupsAccumulator
//! Adapter that makes [`GroupsAccumulator`] out of [`Accumulator`]

pub mod accumulate;
pub mod bool_op;
pub mod nulls;
pub mod prim_op;

use std::alloc::Layout;
use std::mem::size_of;
use std::ptr::NonNull;
use std::sync::{Arc, OnceLock};

use allocator_api2::alloc::{AllocError, Allocator, Global};
use allocator_api2::vec::Vec as AllocVec;
use arrow::array::new_empty_array;
use arrow::{
    array::{ArrayRef, AsArray, BooleanArray, PrimitiveArray},
    buffer::ScalarBuffer,
    compute,
    compute::take_arrays,
    datatypes::UInt32Type,
};
use datafusion_common::{Result, ScalarValue, arrow_datafusion_err};
use datafusion_expr_common::accumulator::{
    Accumulator, AggregateMetric, AggregateMetricRecorder, AggregateMetrics,
};
use datafusion_expr_common::groups_accumulator::{
    EmitTo, GroupSelection, GroupsAccumulator,
};

/// An adapter that implements [`GroupsAccumulator`] for any [`Accumulator`]
///
/// While [`Accumulator`] are simpler to implement and can support
/// more general calculations (like retractable window functions),
/// they are not as fast as a specialized `GroupsAccumulator`. This
/// interface bridges the gap so the group by operator only operates
/// in terms of [`Accumulator`].
///
/// Internally, this adapter creates a new [`Accumulator`] for each group which
/// stores the state for that group. This both requires an allocation for each
/// Accumulator, internal indices, as well as whatever internal allocations the
/// Accumulator itself requires.
///
/// For example, a `MinAccumulator` that computes the minimum string value with
/// a [`ScalarValue::Utf8`]. That will require at least two allocations per group
/// (one for the `MinAccumulator` and one for the `ScalarValue::Utf8`).
///
/// ```text
///                       ┌─────────────────────────────────┐
///                       │MinAccumulator {                 │
///                ┌─────▶│ min: ScalarValue::Utf8("A")     │───────┐
///                │      │}                                │       │
///                │      └─────────────────────────────────┘       └───────▶   "A"
///    ┌─────┐     │      ┌─────────────────────────────────┐
///    │  0  │─────┘      │MinAccumulator {                 │
///    ├─────┤     ┌─────▶│ min: ScalarValue::Utf8("Z")     │───────────────▶   "Z"
///    │  1  │─────┘      │}                                │
///    └─────┘            └─────────────────────────────────┘                   ...
///      ...                 ...
///    ┌─────┐            ┌────────────────────────────────┐
///    │ N-2 │            │MinAccumulator {                │
///    ├─────┤            │  min: ScalarValue::Utf8("A")   │────────────────▶   "A"
///    │ N-1 │─────┐      │}                               │
///    └─────┘     │      └────────────────────────────────┘
///                │      ┌────────────────────────────────┐        ┌───────▶   "Q"
///                │      │MinAccumulator {                │        │
///                └─────▶│  min: ScalarValue::Utf8("Q")   │────────┘
///                       │}                               │
///                       └────────────────────────────────┘
///
///
///  Logical group         Current Min/Max value for that group stored
///     number             as a ScalarValue which points to an
///                        individually allocated String
/// ```
///
/// # Optimizations
///
/// The adapter minimizes the number of calls to [`Accumulator::update_batch`]
/// by first collecting the input rows for each group into a contiguous array
/// using [`compute::take`]
pub struct GroupsAccumulatorAdapter {
    /// state for each group, stored in group_index order
    states: TrackedVec<AccumulatorState>,

    /// Incrementally maintained part of `size()`: the memory the group
    /// accumulators report for their own state.
    ///
    /// Note this is incrementally updated with deltas to avoid the
    /// call to size() being a bottleneck. We saw size() being a
    /// bottleneck in earlier implementations when there were many
    /// distinct groups.
    allocation_bytes: usize,

    /// Metrics supplied by the aggregate execution operator.
    metrics: Option<Arc<dyn AggregateMetrics>>,

    /// Optional aggregate-owned metric timed once for a grouped update batch.
    grouped_update_metric: OnceLock<Option<Arc<dyn AggregateMetric>>>,

    /// Buffers reused by every call to `invoke_per_accumulator`
    scratch: Scratch,

    factory: Box<dyn Fn() -> Result<Box<dyn Accumulator>> + Send>,

    /// Shared allocator and live byte count of the buffers the adapter owns:
    /// the row indices of each group and the scratch buffers.
    allocator: PublishOnDrop,
}

/// Buffer whose capacity is charged to the adapter's [`TrackedAllocator`] for
/// as long as the buffer is alive.
type TrackedVec<T> = AllocVec<T, IdAllocator>;

struct IndicesOwner {
    indices: Option<TrackedVec<u32>>,
    allocator: TrackedAllocator,
}

impl AsRef<[u32]> for IndicesOwner {
    fn as_ref(&self) -> &[u32] {
        self.indices.as_deref().unwrap_or_default()
    }
}

impl Drop for IndicesOwner {
    fn drop(&mut self) {
        if self.indices.is_some() {
            drop(self.indices.take());
            self.allocator.publish_release();
        }
    }
}

/// Per-batch buffers of [`GroupsAccumulatorAdapter`], kept between batches so
/// that each batch does not allocate them again. Their capacity is part of the
/// size the adapter reports.
struct Scratch {
    /// Group indexes that have rows in the batch, in order of first
    /// appearance in the batch
    groups_with_rows: TrackedVec<usize>,

    /// `offsets[i]` is the index into `batch_indices` where the rows for
    /// `groups_with_rows[i]` start
    offsets: TrackedVec<usize>,

    /// Indices into the batch rows, with the rows of each group contiguous
    batch_indices: TrackedVec<u32>,
}

/// A scratch buffer keeps its capacity after a batch unless that capacity is
/// more than this many entries and more than [`SCRATCH_RETAIN_RATIO`] times
/// what the batch used. Then it shrinks to the smaller of the two. This stops
/// one unusually large batch from holding memory for all the batches after it.
const MAX_RETAINED_SCRATCH_ENTRIES: usize = 64 * 1024;

/// See [`MAX_RETAINED_SCRATCH_ENTRIES`]
const SCRATCH_RETAIN_RATIO: usize = 4;

impl Scratch {
    fn new(allocator: IdAllocator) -> Self {
        Self {
            groups_with_rows: TrackedVec::new_in(allocator),
            offsets: TrackedVec::new_in(allocator),
            batch_indices: TrackedVec::new_in(allocator),
        }
    }

    /// Size of the retained capacity, for tests that check the accounting
    /// against the capacities rather than the tracker itself
    #[cfg(test)]
    fn allocated_size(&self) -> usize {
        self.groups_with_rows.capacity() * size_of::<usize>()
            + self.offsets.capacity() * size_of::<usize>()
            + self.batch_indices.capacity() * size_of::<u32>()
    }

    /// Shrink each buffer that is much larger than the batch that just used
    /// it. Call this after the batch, before the buffers are cleared for the
    /// next batch.
    fn release_oversized(&mut self) {
        fn release_if_oversized<T>(buffer: &mut TrackedVec<T>) {
            let keep = SCRATCH_RETAIN_RATIO * buffer.len();
            if buffer.capacity() > MAX_RETAINED_SCRATCH_ENTRIES
                && buffer.capacity() > keep
            {
                // The batch is done with the contents, so clear them first
                // and the shrink has nothing to copy
                buffer.clear();
                buffer.shrink_to(MAX_RETAINED_SCRATCH_ENTRIES.min(keep));
            }
        }
        release_if_oversized(&mut self.groups_with_rows);
        release_if_oversized(&mut self.offsets);
        release_if_oversized(&mut self.batch_indices);
    }
}

/// Maximum number of prepared group inputs retained while timing an
/// aggregate-owned grouped subphase.
const GROUPED_METRIC_PREPARATION_CHUNK_SIZE: usize = 64;

struct AccumulatorState {
    /// scratch space: indexes in the input array that will be fed to
    /// this accumulator. Stores indexes as `u32` to match the arrow
    /// `take` kernel input.
    ///
    /// Its capacity is charged to the adapter's allocator while the buffer is
    /// held, including while it is lent to the `take` kernels.
    indices: TrackedVec<u32>,

    /// [`Accumulator`] that stores the per-group state
    accumulator: Box<dyn Accumulator>,
}

impl AccumulatorState {
    fn new(accumulator: Box<dyn Accumulator>, allocator: IdAllocator) -> Self {
        Self {
            accumulator,
            indices: TrackedVec::new_in(allocator),
        }
    }

    /// Returns the memory the accumulator reports for this group.
    ///
    /// The state slot itself belongs to the `states` buffer and the indices to
    /// the adapter's allocator, so neither is counted here.
    fn size(&self) -> usize {
        self.accumulator.size()
    }
}

mod tracking;
use tracking::{IdAllocator, PublishOnDrop};

/// Shared accounting for adapter-owned buffers.
///
/// # Public Only for Internal Use:
///
/// This is not a public API; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub use tracking::TrackedAllocator;

// SAFETY: every request is forwarded to `Global`, so a block is only reported
// as allocated when `Global` allocated it, and the pointer and layout passed
// back to each method are the ones `Global` produced.
unsafe impl Allocator for IdAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = Global.allocate(layout)?;
        self.charge(layout.size());
        Ok(ptr)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        unsafe { Global.deallocate(ptr, layout) };
        self.release(layout.size());
    }

    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = unsafe { Global.grow(ptr, old_layout, new_layout)? };
        // `Allocator::grow` requires the new layout to be the larger one
        self.charge(new_layout.size() - old_layout.size());
        Ok(ptr)
    }

    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = unsafe { Global.shrink(ptr, old_layout, new_layout)? };
        // `Allocator::shrink` requires the new layout to be the smaller one
        self.release(old_layout.size() - new_layout.size());
        Ok(ptr)
    }
}

impl GroupsAccumulatorAdapter {
    /// Create a new adapter that will create a new [`Accumulator`]
    /// for each group, using the specified factory function
    pub fn new<F>(factory: F) -> Self
    where
        F: Fn() -> Result<Box<dyn Accumulator>> + Send + 'static,
    {
        Self::new_with_tracker_inner(factory, TrackedAllocator::default(), false)
    }

    /// Create an adapter whose buffer account is owned by the execution layer.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn new_with_shared_tracker<F>(factory: F, allocator: TrackedAllocator) -> Self
    where
        F: Fn() -> Result<Box<dyn Accumulator>> + Send + 'static,
    {
        Self::new_with_tracker_inner(factory, allocator, true)
    }

    #[cfg(test)]
    fn new_with_tracker<F>(factory: F, allocator: TrackedAllocator) -> Self
    where
        F: Fn() -> Result<Box<dyn Accumulator>> + Send + 'static,
    {
        Self::new_with_tracker_inner(factory, allocator, false)
    }

    fn new_with_tracker_inner<F>(
        factory: F,
        allocator: TrackedAllocator,
        shared: bool,
    ) -> Self
    where
        F: Fn() -> Result<Box<dyn Accumulator>> + Send + 'static,
    {
        let scratch = Scratch::new(allocator.id());
        Self {
            factory: Box::new(factory),
            states: TrackedVec::new_in(allocator.id()),
            allocation_bytes: 0,
            metrics: None,
            grouped_update_metric: OnceLock::new(),
            scratch,
            allocator: PublishOnDrop(allocator, !shared),
        }
    }

    /// Creates an accumulator with this adapter's optional metrics.
    fn create_accumulator(&self) -> Result<Box<dyn Accumulator>> {
        let mut accumulator = (self.factory)()?;
        if let Some(metrics) = &self.metrics {
            accumulator.set_metrics(Arc::clone(metrics));
        }
        self.grouped_update_metric
            .get_or_init(|| accumulator.grouped_update_batch_metric());
        Ok(accumulator)
    }

    /// Returns the aggregate-owned grouped-update metric, if the first
    /// accumulator this adapter created exposed one.
    ///
    /// The cell is seeded by [`Self::create_accumulator`], so this returns
    /// `None` until at least one accumulator has been built.
    fn grouped_metric(&self) -> Option<Arc<dyn AggregateMetric>> {
        self.grouped_update_metric.get().and_then(Clone::clone)
    }

    /// Ensure that self.accumulators has total_num_groups
    fn make_accumulators_if_needed(&mut self, total_num_groups: usize) -> Result<()> {
        // can't shrink
        assert!(total_num_groups >= self.states.len());

        // instantiate new accumulators
        let new_accumulators = total_num_groups - self.states.len();
        for _ in 0..new_accumulators {
            let accumulator = self.create_accumulator()?;
            let state = AccumulatorState::new(accumulator, self.allocator.id());
            self.add_allocation(state.size());
            self.states.push(state);
        }

        Ok(())
    }

    /// invokes f(accumulator, values) for each group that has values
    /// in group_indices.
    ///
    /// This function first reorders the input and filter so that
    /// values for each group_index are contiguous and then invokes f
    /// on the contiguous ranges, to minimize per-row overhead
    ///
    /// ```text
    /// ┌─────────┐   ┌─────────┐   ┌ ─ ─ ─ ─ ┐                       ┌─────────┐   ┌ ─ ─ ─ ─ ┐
    /// │ ┌─────┐ │   │ ┌─────┐ │     ┌─────┐              ┏━━━━━┓    │ ┌─────┐ │     ┌─────┐
    /// │ │  2  │ │   │ │ 200 │ │   │ │  t  │ │            ┃  0  ┃    │ │ 200 │ │   │ │  t  │ │
    /// │ ├─────┤ │   │ ├─────┤ │     ├─────┤              ┣━━━━━┫    │ ├─────┤ │     ├─────┤
    /// │ │  2  │ │   │ │ 100 │ │   │ │  f  │ │            ┃  0  ┃    │ │ 300 │ │   │ │  t  │ │
    /// │ ├─────┤ │   │ ├─────┤ │     ├─────┤              ┣━━━━━┫    │ ├─────┤ │     ├─────┤
    /// │ │  0  │ │   │ │ 200 │ │   │ │  t  │ │            ┃  1  ┃    │ │ 200 │ │   │ │NULL │ │
    /// │ ├─────┤ │   │ ├─────┤ │     ├─────┤   ────────▶  ┣━━━━━┫    │ ├─────┤ │     ├─────┤
    /// │ │  1  │ │   │ │ 200 │ │   │ │NULL │ │            ┃  2  ┃    │ │ 200 │ │   │ │  t  │ │
    /// │ ├─────┤ │   │ ├─────┤ │     ├─────┤              ┣━━━━━┫    │ ├─────┤ │     ├─────┤
    /// │ │  0  │ │   │ │ 300 │ │   │ │  t  │ │            ┃  2  ┃    │ │ 100 │ │   │ │  f  │ │
    /// │ └─────┘ │   │ └─────┘ │     └─────┘              ┗━━━━━┛    │ └─────┘ │     └─────┘
    /// └─────────┘   └─────────┘   └ ─ ─ ─ ─ ┘                       └─────────┘   └ ─ ─ ─ ─ ┘
    ///
    /// logical group   values      opt_filter           logical group  values       opt_filter
    /// ```
    fn invoke_per_accumulator<F>(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
        f: F,
    ) -> Result<()>
    where
        F: Fn(&mut dyn Accumulator, &[ArrayRef]) -> Result<()>,
    {
        let _publish = self
            .allocator
            .1
            .then(|| PublishOnDrop::new(&self.allocator));
        self.make_accumulators_if_needed(total_num_groups)?;

        assert_eq!(values[0].len(), group_indices.len());

        let grouped_update_metric = self.grouped_metric();
        let states = &mut self.states;
        let Scratch {
            groups_with_rows,
            offsets,
            batch_indices,
        } = &mut self.scratch;

        // groups_with_rows holds a list of group indexes that have any rows
        // that need to be accumulated, stored in order of first appearance in
        // this batch
        groups_with_rows.clear();
        batch_indices.clear();

        // Reserve before collecting any group's rows: a failed reservation
        // then leaves every group exactly as it was.
        if let Err(error) = batch_indices.try_reserve(group_indices.len()) {
            return Err(arrow_datafusion_err!(
                arrow::error::ArrowError::MemoryError(error.to_string())
            ));
        }

        // figure out which input rows correspond to which groups.
        // Note that states[*].indices starts empty for all groups (it is
        // cleared out below), so an empty one is exactly a group that this
        // batch has not reached yet. Growing the buffers is charged to the
        // shared allocator.
        for (idx, group_index) in group_indices.iter().enumerate() {
            let indices = &mut states[*group_index].indices;
            if indices.is_empty() {
                groups_with_rows.push(*group_index);
            }
            indices.push(idx as u32);
        }

        // offsets[i] is index into batch_indices where the rows for
        // groups_with_rows[i] start
        offsets.clear();
        offsets.push(0);

        for &group_index in groups_with_rows.iter() {
            batch_indices.append(&mut states[group_index].indices);
            offsets.push(batch_indices.len());
        }

        // Move the buffer into an array without a copy, for the take kernels.
        // The kernels only borrow it, so it comes back at the end of the batch
        // and the next batch reuses its capacity.
        let empty = TrackedVec::new_in(*batch_indices.allocator());
        let indices_owner = IndicesOwner {
            indices: Some(std::mem::replace(batch_indices, empty)),
            allocator: (*self.allocator).clone(),
        };
        let indices_buffer = ScalarBuffer::<u32>::from_owner(indices_owner);
        let indices_array = PrimitiveArray::<UInt32Type>::new(indices_buffer, None);

        // reorder the values and opt_filter by batch_indices so that
        // all values for each group are contiguous, then invoke the
        // accumulator once per group with values
        let values = take_arrays(values, &indices_array, None);
        let opt_filter = if values.is_ok() {
            get_filter_at_indices(opt_filter, &indices_array)
        } else {
            Ok(None)
        };

        // Take the buffer back before an error propagates, so the scratch
        // keeps the capacity it already owns
        let (_, indices_buffer, _) = indices_array.into_parts();
        if let Ok(mut owner) =
            indices_buffer.into_inner().try_into_owner::<IndicesOwner>()
        {
            *batch_indices = owner.indices.take().unwrap();
        }

        let mut sizes_pre = 0;
        let mut sizes_post = 0;
        let result: Result<()> = (|| {
            let values = values?;
            let opt_filter = opt_filter?;

            // The recorder only exists once the batch was prepared, so a failed
            // take or filter does not record an aggregate-owned metric.
            let has_grouped_update_metric = grouped_update_metric.is_some();
            let mut metric_recorder = AggregateMetricRecorder::new(grouped_update_metric);
            if !has_grouped_update_metric {
                // Keep the pre-metrics single-pass path for accumulators that
                // do not expose an aggregate-owned submetric.
                for (&group_idx, offsets) in
                    groups_with_rows.iter().zip(offsets.windows(2))
                {
                    sizes_pre += states[group_idx].size();
                    let values_to_accumulate = match slice_and_maybe_filter(
                        &values,
                        opt_filter.as_ref().map(|f| f.as_boolean()),
                        offsets,
                    ) {
                        Ok(values) => values,
                        Err(error) => {
                            sizes_post += states[group_idx].size();
                            return Err(error);
                        }
                    };
                    let update_result = f(
                        states[group_idx].accumulator.as_mut(),
                        &values_to_accumulate,
                    );
                    sizes_post += states[group_idx].size();
                    update_result?;
                }
                return Ok(());
            }

            // Keep preparation bounded to avoid retaining one filtered array per
            // group. Time only accumulator invocation: slicing and filtering
            // are adapter work, not aggregate-owned subphase work.
            for (chunk_index, groups) in groups_with_rows
                .chunks(GROUPED_METRIC_PREPARATION_CHUNK_SIZE)
                .enumerate()
            {
                let first_offset = chunk_index * GROUPED_METRIC_PREPARATION_CHUNK_SIZE;
                let values_to_accumulate = groups
                    .iter()
                    .enumerate()
                    .map(|(index, &group_idx)| {
                        let values = slice_and_maybe_filter(
                            &values,
                            opt_filter.as_ref().map(|f| f.as_boolean()),
                            &offsets[first_offset + index..first_offset + index + 2],
                        )?;
                        Ok((group_idx, values))
                    })
                    .collect::<Result<Vec<_>>>()?;

                // Size accounting is adapter work: keep it out of the timer.
                for (group_idx, _) in &values_to_accumulate {
                    sizes_pre += states[*group_idx].size();
                }

                let chunk_result = {
                    let _timer = metric_recorder.timer();
                    values_to_accumulate
                        .iter()
                        .try_for_each(|(group_idx, values)| {
                            f(states[*group_idx].accumulator.as_mut(), values)
                        })
                };
                for (group_idx, _) in &values_to_accumulate {
                    sizes_post += states[*group_idx].size();
                }
                chunk_result?;
            }
            Ok(())
        })();

        self.adjust_allocation(sizes_pre, sizes_post);
        self.scratch.release_oversized();
        result
    }

    /// Increment the allocation by `n`
    ///
    /// See [`Self::allocation_bytes`] for rationale.
    fn add_allocation(&mut self, size: usize) {
        self.allocation_bytes += size;
    }

    /// Decrease the allocation by `n`
    ///
    /// See [`Self::allocation_bytes`] for rationale.
    fn free_allocation(&mut self, size: usize) {
        // use saturating sub to avoid errors if the accumulators
        // report erroneous sizes
        self.allocation_bytes = self.allocation_bytes.saturating_sub(size)
    }

    /// Takes out the states to emit and releases their charge.
    ///
    /// All taken states are dropped by the caller, even if the emit fails, so
    /// their whole charge is released here.
    fn take_states(&mut self, emit_to: EmitTo) -> TrackedVec<AccumulatorState> {
        let states = match emit_to {
            EmitTo::All => std::mem::replace(
                &mut self.states,
                TrackedVec::new_in(self.allocator.id()),
            ),
            EmitTo::First(n) if n <= self.states.len() / 2 => {
                let mut taken = TrackedVec::with_capacity_in(n, self.allocator.id());
                taken.extend(self.states.drain(..n));
                taken
            }
            EmitTo::First(n) => {
                let remaining = self.states.split_off(n);
                std::mem::replace(&mut self.states, remaining)
            }
        };
        if self.states.is_empty() {
            self.allocation_bytes = 0;
            self.free_scratch();
        } else {
            self.free_allocation(states.iter().map(AccumulatorState::size).sum());
        }
        states
    }

    /// Release the scratch buffers. The next batch allocates them again.
    fn free_scratch(&mut self) {
        self.scratch = Scratch::new(self.allocator.id());
    }

    /// Adjusts the allocation for something that started with
    /// start_size and now has new_size avoiding overflow
    ///
    /// See [`Self::allocation_bytes`] for rationale.
    fn adjust_allocation(&mut self, old_size: usize, new_size: usize) {
        if new_size > old_size {
            self.add_allocation(new_size - old_size)
        } else {
            self.free_allocation(old_size - new_size)
        }
    }
}

impl GroupsAccumulator for GroupsAccumulatorAdapter {
    fn set_metrics(&mut self, metrics: Arc<dyn AggregateMetrics>) {
        self.metrics = Some(metrics);
    }

    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.invoke_per_accumulator(
            values,
            group_indices,
            opt_filter,
            total_num_groups,
            |accumulator, values_to_accumulate| {
                accumulator.update_batch_grouped(values_to_accumulate)
            },
        )?;
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let _publish = self
            .allocator
            .1
            .then(|| PublishOnDrop::new(&self.allocator));
        let states = self.take_states(emit_to);

        let results: Vec<ScalarValue> = states
            .into_iter()
            .map(|mut state| state.accumulator.evaluate())
            .collect::<Result<_>>()?;

        ScalarValue::iter_to_array(results)
    }

    fn evaluate_preserving(&mut self, selection: GroupSelection<'_>) -> Result<ArrayRef> {
        selection.validate_num_groups(self.states.len())?;
        let selected_len = selection.len();
        if selected_len == 0 {
            // ScalarValue::iter_to_array needs at least one value to infer the
            // output type, so evaluate a temporary empty accumulator.
            let mut accumulator = self.create_accumulator()?;
            return Ok(ScalarValue::iter_to_array([accumulator.evaluate()?])?.slice(0, 0));
        }

        let mut results = Vec::with_capacity(selected_len);
        for group_index in selection.iter() {
            let state = &mut self.states[group_index];
            let size_pre = state.size();
            let result = state.accumulator.evaluate();
            let size_post = state.size();
            // Reconcile before propagating an error, so a failed evaluation
            // cannot leave a group charged for memory it no longer holds
            self.adjust_allocation(size_pre, size_post);
            results.push(result?);
        }
        ScalarValue::iter_to_array(results)
    }

    fn supports_evaluate_preserving(&self) -> bool {
        true
    }

    // filtered_null_mask(opt_filter, &values);
    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let _publish = self
            .allocator
            .1
            .then(|| PublishOnDrop::new(&self.allocator));
        let states = self.take_states(emit_to);
        let num_states = states.len();

        // each accumulator produces a potential vector of values
        // which we need to form into columns
        let mut results: Vec<Vec<ScalarValue>> = vec![];
        for mut state in states {
            let accumulator_state = state.accumulator.state()?;
            results
                .resize_with(accumulator_state.len(), || Vec::with_capacity(num_states));
            for (idx, state_val) in accumulator_state.into_iter().enumerate() {
                results[idx].push(state_val);
            }
        }

        // create an array for each intermediate column
        let arrays = results
            .into_iter()
            .map(ScalarValue::iter_to_array)
            .collect::<Result<Vec<_>>>()?;

        // double check each array has the same length (aka the
        // accumulator was implemented correctly
        if let Some(first_col) = arrays.first() {
            for arr in &arrays {
                assert_eq!(arr.len(), first_col.len())
            }
        }
        Ok(arrays)
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.invoke_per_accumulator(
            values,
            group_indices,
            None,
            total_num_groups,
            |accumulator, values_to_accumulate| {
                accumulator.merge_batch_grouped(values_to_accumulate)
            },
        )?;
        Ok(())
    }

    fn size(&self) -> usize {
        self.allocation_bytes
            + if self.allocator.1 {
                self.allocator.requested()
            } else {
                0
            }
    }

    fn shrink_to_fit(&mut self) {
        let _publish = self
            .allocator
            .1
            .then(|| PublishOnDrop::new(&self.allocator));
        self.free_scratch();
        // Each group keeps the capacity of its row indices after a batch, so
        // a group that had many rows in the last batch still holds them
        for state in &mut self.states {
            state.indices.shrink_to_fit();
        }
        self.states.shrink_to_fit();
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let num_rows = values[0].len();

        // If there are no rows, return empty arrays
        if num_rows == 0 {
            // create empty accumulator to get the state types
            let empty_state = self.create_accumulator()?.state()?;
            let empty_arrays = empty_state
                .into_iter()
                .map(|state_val| new_empty_array(&state_val.data_type()))
                .collect::<Vec<_>>();

            return Ok(empty_arrays);
        }

        // Each row has its respective group
        let mut results = vec![];
        let mut metric_recorder = None;
        let mut prepared =
            Vec::with_capacity(GROUPED_METRIC_PREPARATION_CHUNK_SIZE.min(num_rows));
        for chunk_start in (0..num_rows).step_by(GROUPED_METRIC_PREPARATION_CHUNK_SIZE) {
            let chunk_end =
                (chunk_start + GROUPED_METRIC_PREPARATION_CHUNK_SIZE).min(num_rows);
            prepared.clear();

            for row_idx in chunk_start..chunk_end {
                // Create the empty accumulator and prepare adapter-owned input
                // outside the aggregate submetric.
                let accumulator = self.create_accumulator()?;
                // `create_accumulator` resolves the metric, so the recorder can
                // only be built once the first accumulator exists.
                metric_recorder.get_or_insert_with(|| {
                    AggregateMetricRecorder::new(self.grouped_metric())
                });
                let values_to_accumulate =
                    slice_and_maybe_filter(values, opt_filter, &[row_idx, row_idx + 1])?;
                prepared.push((accumulator, values_to_accumulate));
            }

            // Time only aggregate-owned deduplication, once per bounded chunk.
            let update_result: Result<()> = {
                let _timer = metric_recorder
                    .as_mut()
                    .and_then(AggregateMetricRecorder::timer);
                prepared
                    .iter_mut()
                    .try_for_each(|(accumulator, values_to_accumulate)| {
                        accumulator.update_batch_grouped(values_to_accumulate)
                    })
            };
            update_result?;

            for (mut accumulator, _) in prepared.drain(..) {
                let states = accumulator.state()?;

                // Resize results to have enough columns according to the converted states
                results.resize_with(states.len(), || Vec::with_capacity(num_rows));

                // Add the states to results
                for (idx, state_val) in states.into_iter().enumerate() {
                    results[idx].push(state_val);
                }
            }
        }

        let arrays = results
            .into_iter()
            .map(ScalarValue::iter_to_array)
            .collect::<Result<Vec<_>>>()?;

        Ok(arrays)
    }
}

/// Extension trait for [`Vec`] to account for allocations.
pub trait VecAllocExt {
    /// Item type.
    type T;
    /// Return the amount of memory allocated by this Vec (not
    /// recursively counting any heap allocations contained within the
    /// structure). Does not include the size of `self`
    fn allocated_size(&self) -> usize;
}

impl<T> VecAllocExt for Vec<T> {
    type T = T;
    fn allocated_size(&self) -> usize {
        size_of::<T>() * self.capacity()
    }
}

fn get_filter_at_indices(
    opt_filter: Option<&BooleanArray>,
    indices: &PrimitiveArray<UInt32Type>,
) -> Result<Option<ArrayRef>> {
    opt_filter
        .map(|filter| {
            compute::take(
                &filter, indices, None, // None: no index check
            )
        })
        .transpose()
        .map_err(|e| arrow_datafusion_err!(e))
}

// Copied from physical-plan
pub(crate) fn slice_and_maybe_filter(
    aggr_array: &[ArrayRef],
    filter_opt: Option<&BooleanArray>,
    offsets: &[usize],
) -> Result<Vec<ArrayRef>> {
    let (offset, length) = (offsets[0], offsets[1] - offsets[0]);
    let sliced_arrays: Vec<ArrayRef> = aggr_array
        .iter()
        .map(|array| array.slice(offset, length))
        .collect();

    if let Some(f) = filter_opt {
        let filter = f.slice(offset, length);

        sliced_arrays
            .iter()
            .map(|array| {
                compute::filter(&array, &filter).map_err(|e| arrow_datafusion_err!(e))
            })
            .collect()
    } else {
        Ok(sliced_arrays)
    }
}

#[cfg(test)]
mod tests {
    use std::mem::size_of_val;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::min_max::MaxAccumulator;
    use arrow::array::{AsArray, BooleanArray, Int64Array};
    use arrow::datatypes::{DataType, Int64Type};

    /// Bytes the adapter must report: the state slots it holds, the memory the
    /// accumulators report, the row indices it keeps per group and the scratch
    /// buffers. Computed from capacities so it does not read the tracker it
    /// checks.
    fn expected_size(adapter: &GroupsAccumulatorAdapter) -> usize {
        adapter.states.capacity() * size_of::<AccumulatorState>()
            + adapter
                .states
                .iter()
                .map(|state| {
                    state.accumulator.size() + state.indices.capacity() * size_of::<u32>()
                })
                .sum::<usize>()
            + adapter.scratch.allocated_size()
    }

    #[derive(Debug)]
    struct CountingMetric(Arc<AtomicUsize>);

    impl AggregateMetric for CountingMetric {
        fn add_duration(&self, _duration: Duration) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[derive(Debug)]
    struct CountingMetrics(Arc<AtomicUsize>);

    impl AggregateMetrics for CountingMetrics {
        fn metric(&self, _subphase: &'static str) -> Arc<dyn AggregateMetric> {
            Arc::new(CountingMetric(Arc::clone(&self.0)))
        }
    }

    #[derive(Debug)]
    struct DurationMetric(Arc<AtomicU64>);

    impl AggregateMetric for DurationMetric {
        fn add_duration(&self, duration: Duration) {
            self.0
                .fetch_add(duration.as_nanos() as u64, Ordering::Relaxed);
        }
    }

    #[derive(Debug)]
    struct TimedAccumulator {
        metric: Arc<dyn AggregateMetric>,
    }

    impl Accumulator for TimedAccumulator {
        fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<()> {
            self.metric.add_duration(Duration::ZERO);
            Ok(())
        }

        fn grouped_update_batch_metric(&self) -> Option<Arc<dyn AggregateMetric>> {
            Some(Arc::clone(&self.metric))
        }

        fn update_batch_grouped(&mut self, _values: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(None))
        }

        fn size(&self) -> usize {
            size_of_val(self)
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            Ok(vec![ScalarValue::Int64(None)])
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Debug)]
    struct MetricsAwareAccumulator {
        metric: Option<Arc<dyn AggregateMetric>>,
    }

    impl Accumulator for MetricsAwareAccumulator {
        fn set_metrics(&mut self, metrics: Arc<dyn AggregateMetrics>) {
            self.metric = Some(metrics.metric("update"));
        }

        fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<()> {
            self.metric
                .as_ref()
                .expect("adapter must supply metrics to every group")
                .add_duration(Duration::ZERO);
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(None))
        }

        fn size(&self) -> usize {
            size_of_val(self)
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            Ok(vec![ScalarValue::Int64(None)])
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn adapter_supplies_metrics_to_every_group() -> Result<()> {
        let metric_updates = Arc::new(AtomicUsize::new(0));
        let mut adapter = GroupsAccumulatorAdapter::new(|| {
            Ok(Box::new(MetricsAwareAccumulator { metric: None })
                as Box<dyn Accumulator>)
        });
        adapter.set_metrics(Arc::new(CountingMetrics(Arc::clone(&metric_updates))));

        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        adapter.update_batch(&[values], &[0, 1], None, 2)?;

        assert_eq!(metric_updates.load(Ordering::Relaxed), 2);
        Ok(())
    }

    #[test]
    fn adapter_grouped_update_records_one_metric_after_filtering() -> Result<()> {
        let metric_updates = Arc::new(AtomicUsize::new(0));
        let mut accumulator = GroupsAccumulatorAdapter::new({
            let metric_updates = Arc::clone(&metric_updates);
            move || {
                Ok(Box::new(TimedAccumulator {
                    metric: Arc::new(CountingMetric(Arc::clone(&metric_updates))),
                }) as Box<dyn Accumulator>)
            }
        });

        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
        let filter = BooleanArray::from(vec![true, false, true, false]);
        accumulator.update_batch(&[values], &[0, 0, 1, 1], Some(&filter), 2)?;

        assert_eq!(metric_updates.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[test]
    fn adapter_grouped_update_records_zero_duration_for_empty_batch() -> Result<()> {
        let metric_updates = Arc::new(AtomicUsize::new(0));
        let mut accumulator = GroupsAccumulatorAdapter::new({
            let metric_updates = Arc::clone(&metric_updates);
            move || {
                Ok(Box::new(TimedAccumulator {
                    metric: Arc::new(CountingMetric(Arc::clone(&metric_updates))),
                }) as Box<dyn Accumulator>)
            }
        });

        let values: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        accumulator.update_batch(&[values], &[0], None, 1)?;
        metric_updates.store(0, Ordering::Relaxed);

        let empty_values: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
        accumulator.update_batch(&[empty_values], &[], None, 1)?;

        assert_eq!(metric_updates.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[test]
    fn adapter_convert_to_state_records_metric_once() -> Result<()> {
        let metric_updates = Arc::new(AtomicUsize::new(0));
        let accumulator = GroupsAccumulatorAdapter::new({
            let metric_updates = Arc::clone(&metric_updates);
            move || {
                Ok(Box::new(TimedAccumulator {
                    metric: Arc::new(CountingMetric(Arc::clone(&metric_updates))),
                }) as Box<dyn Accumulator>)
            }
        });

        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        accumulator.convert_to_state(&[values], None)?;

        assert_eq!(metric_updates.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[derive(Debug)]
    struct SlowStateAccumulator {
        metric: Arc<dyn AggregateMetric>,
    }

    impl Accumulator for SlowStateAccumulator {
        fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn grouped_update_batch_metric(&self) -> Option<Arc<dyn AggregateMetric>> {
            Some(Arc::clone(&self.metric))
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(None))
        }

        fn size(&self) -> usize {
            size_of_val(self)
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            std::thread::sleep(Duration::from_millis(50));
            Ok(vec![ScalarValue::Int64(None)])
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn adapter_convert_to_state_excludes_state_materialization_from_metric() -> Result<()>
    {
        let recorded_nanos = Arc::new(AtomicU64::new(0));
        let accumulator = GroupsAccumulatorAdapter::new({
            let recorded_nanos = Arc::clone(&recorded_nanos);
            move || {
                Ok(Box::new(SlowStateAccumulator {
                    metric: Arc::new(DurationMetric(Arc::clone(&recorded_nanos))),
                }) as Box<dyn Accumulator>)
            }
        });

        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let filter = BooleanArray::from(vec![true, false]);
        accumulator.convert_to_state(&[values], Some(&filter))?;

        assert!(
            recorded_nanos.load(Ordering::Relaxed)
                < Duration::from_millis(25).as_nanos() as u64,
            "internal metric must exclude state materialization"
        );
        Ok(())
    }

    #[derive(Debug)]
    struct SlowSizeAccumulator {
        metric: Arc<dyn AggregateMetric>,
    }

    impl Accumulator for SlowSizeAccumulator {
        fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn grouped_update_batch_metric(&self) -> Option<Arc<dyn AggregateMetric>> {
            Some(Arc::clone(&self.metric))
        }

        fn update_batch_grouped(&mut self, _values: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(None))
        }

        fn size(&self) -> usize {
            std::thread::sleep(Duration::from_millis(50));
            size_of_val(self)
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            Ok(vec![ScalarValue::Int64(None)])
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn adapter_grouped_update_excludes_size_accounting_from_metric() -> Result<()> {
        let recorded_nanos = Arc::new(AtomicU64::new(0));
        let mut accumulator = GroupsAccumulatorAdapter::new({
            let recorded_nanos = Arc::clone(&recorded_nanos);
            move || {
                Ok(Box::new(SlowSizeAccumulator {
                    metric: Arc::new(DurationMetric(Arc::clone(&recorded_nanos))),
                }) as Box<dyn Accumulator>)
            }
        });

        let values: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        accumulator.update_batch(&[values], &[0], None, 1)?;

        assert!(
            recorded_nanos.load(Ordering::Relaxed)
                < Duration::from_millis(25).as_nanos() as u64,
            "grouped-update metric must exclude size accounting"
        );
        Ok(())
    }

    #[derive(Debug)]
    struct FailOnceAccumulator {
        fail_first_update: bool,
        successful_group_rows: Option<Arc<AtomicUsize>>,
        allocation_bytes: usize,
        metric: Option<Arc<dyn AggregateMetric>>,
    }

    impl Accumulator for FailOnceAccumulator {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
            if self.fail_first_update {
                self.fail_first_update = false;
                return datafusion_common::internal_err!("injected update failure");
            }
            if let Some(rows) = &self.successful_group_rows {
                rows.fetch_add(values[0].len(), Ordering::Relaxed);
                self.allocation_bytes = 1024;
            }
            Ok(())
        }

        fn grouped_update_batch_metric(&self) -> Option<Arc<dyn AggregateMetric>> {
            self.metric.clone()
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(None))
        }

        fn size(&self) -> usize {
            size_of_val(self) + self.allocation_bytes
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            Ok(vec![ScalarValue::Int64(None)])
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn adapter_charges_each_state_slot_once() -> Result<()> {
        const NUM_GROUPS: usize = 2;
        // Heap an accumulator owns, which `Accumulator::size` reports on top
        // of the accumulator itself
        const ACCUMULATOR_HEAP_BYTES: usize = 1024;

        let mut adapter = GroupsAccumulatorAdapter::new(|| {
            Ok(Box::new(FailOnceAccumulator {
                fail_first_update: false,
                successful_group_rows: None,
                allocation_bytes: ACCUMULATOR_HEAP_BYTES,
                metric: None,
            }) as Box<dyn Accumulator>)
        });

        adapter.make_accumulators_if_needed(NUM_GROUPS)?;

        let slot_bytes = adapter.states.capacity() * size_of::<AccumulatorState>();
        let accumulator_bytes =
            NUM_GROUPS * (size_of::<FailOnceAccumulator>() + ACCUMULATOR_HEAP_BYTES);
        assert_eq!(
            adapter.size(),
            slot_bytes + accumulator_bytes,
            "the states buffer already owns the state slots"
        );
        Ok(())
    }

    #[test]
    fn adapter_keeps_tail_and_surviving_groups_after_error() -> Result<()> {
        let created = Arc::new(AtomicUsize::new(0));
        let successful_group_rows = Arc::new(AtomicUsize::new(0));
        let mut accumulator = GroupsAccumulatorAdapter::new({
            let created = Arc::clone(&created);
            let successful_group_rows = Arc::clone(&successful_group_rows);
            move || {
                let group = created.fetch_add(1, Ordering::Relaxed);
                Ok(Box::new(FailOnceAccumulator {
                    fail_first_update: group == 1,
                    successful_group_rows: Some(Arc::clone(&successful_group_rows)),
                    allocation_bytes: 0,
                    metric: None,
                }) as Box<dyn Accumulator>)
            }
        });

        accumulator.make_accumulators_if_needed(3)?;
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        // Group 1 fails, so group 0 was updated and the tail group 2 was not
        // reached. Both keep their state and their index buffers.
        assert!(
            accumulator
                .update_batch(&[Arc::clone(&values)], &[0, 1, 2], None, 3)
                .is_err()
        );
        assert_eq!(accumulator.states.len(), 3);
        assert_eq!(accumulator.size(), expected_size(&accumulator));
        assert!(
            accumulator
                .states
                .iter()
                .all(|state| state.indices.is_empty())
        );
        assert!(
            accumulator
                .states
                .iter()
                .all(|state| state.indices.capacity() > 0)
        );

        accumulator.update_batch(&[values], &[0, 1, 2], None, 3)?;
        // One row for the group that survived the failed batch plus one for
        // each of the three groups in the second batch.
        assert_eq!(successful_group_rows.load(Ordering::Relaxed), 4);
        Ok(())
    }

    #[test]
    fn adapter_reconciles_allocation_after_later_error_with_grouped_metric() -> Result<()>
    {
        let created = Arc::new(AtomicUsize::new(0));
        let successful_group_rows = Arc::new(AtomicUsize::new(0));
        let metric: Arc<dyn AggregateMetric> =
            Arc::new(CountingMetric(Arc::new(AtomicUsize::new(0))));
        let mut accumulator = GroupsAccumulatorAdapter::new({
            let created = Arc::clone(&created);
            let successful_group_rows = Arc::clone(&successful_group_rows);
            move || {
                let group = created.fetch_add(1, Ordering::Relaxed);
                Ok(Box::new(FailOnceAccumulator {
                    fail_first_update: group == 1,
                    successful_group_rows: (group == 0)
                        .then(|| Arc::clone(&successful_group_rows)),
                    allocation_bytes: 0,
                    metric: Some(Arc::clone(&metric)),
                }) as Box<dyn Accumulator>)
            }
        });

        accumulator.make_accumulators_if_needed(2)?;
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        assert!(
            accumulator
                .update_batch(&[values], &[0, 1], None, 2)
                .is_err()
        );
        assert_eq!(accumulator.size(), expected_size(&accumulator));
        Ok(())
    }

    #[test]
    fn adapter_convert_to_state_records_metric_on_update_error() -> Result<()> {
        let created = Arc::new(AtomicUsize::new(0));
        let metric_updates = Arc::new(AtomicUsize::new(0));
        let metric: Arc<dyn AggregateMetric> =
            Arc::new(CountingMetric(Arc::clone(&metric_updates)));
        let accumulator = GroupsAccumulatorAdapter::new({
            let created = Arc::clone(&created);
            move || {
                let group = created.fetch_add(1, Ordering::Relaxed);
                Ok(Box::new(FailOnceAccumulator {
                    fail_first_update: group == 1,
                    successful_group_rows: None,
                    allocation_bytes: 0,
                    metric: Some(Arc::clone(&metric)),
                }) as Box<dyn Accumulator>)
            }
        });

        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        assert!(accumulator.convert_to_state(&[values], None).is_err());
        assert_eq!(metric_updates.load(Ordering::Relaxed), 1);
        Ok(())
    }

    /// One large batch must not make the adapter keep its scratch capacity
    /// for the smaller batches after it.
    #[test]
    fn adapter_releases_oversized_scratch() -> Result<()> {
        const NUM_GROUPS: usize = 2 * MAX_RETAINED_SCRATCH_ENTRIES;
        let mut adapter = GroupsAccumulatorAdapter::new(|| {
            Ok(Box::new(MaxAccumulator::try_new(&DataType::Int64)?)
                as Box<dyn Accumulator>)
        });

        // every row is a different group, so the scratch buffers need one
        // entry for each row
        let group_indices: Vec<usize> = (0..NUM_GROUPS).collect();
        let values: ArrayRef =
            Arc::new(Int64Array::from_iter_values(0..NUM_GROUPS as i64));
        adapter.update_batch(&[values], &group_indices, None, NUM_GROUPS)?;
        let large_scratch = adapter.scratch.allocated_size();
        assert!(large_scratch >= NUM_GROUPS * size_of::<usize>());
        let size_after_large_batch = adapter.size();

        // a batch with one row shrinks each large buffer to
        // SCRATCH_RETAIN_RATIO times what it used: one group, two offsets and
        // one row index
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        adapter.update_batch(&[values], &[0], None, NUM_GROUPS)?;
        let small_scratch = adapter.scratch.allocated_size();
        assert!(small_scratch < large_scratch);
        assert_eq!(
            adapter.scratch.groups_with_rows.capacity(),
            SCRATCH_RETAIN_RATIO
        );
        assert_eq!(adapter.scratch.offsets.capacity(), 2 * SCRATCH_RETAIN_RATIO);
        assert_eq!(
            adapter.scratch.batch_indices.capacity(),
            SCRATCH_RETAIN_RATIO
        );
        assert_eq!(
            adapter.size(),
            size_after_large_batch - large_scratch + small_scratch
        );
        Ok(())
    }

    #[test]
    fn adapter_preserving_evaluation_uses_accumulator_contract() -> Result<()> {
        let mut accumulator = GroupsAccumulatorAdapter::new(|| {
            Ok(Box::new(MaxAccumulator::try_new(&DataType::Int64)?)
                as Box<dyn Accumulator>)
        });
        let values = Arc::new(Int64Array::from(vec![Some(1), Some(5), Some(2), None]));
        accumulator.update_batch(&[values], &[0, 0, 1, 2], None, 4)?;

        let selection = GroupSelection::try_from_indices(&[1, 0, 3, 1], 4)?;
        let expected = Int64Array::from(vec![Some(2), Some(5), None, Some(2)]);
        for _ in 0..2 {
            assert_eq!(
                accumulator
                    .evaluate_preserving(selection)?
                    .as_primitive::<Int64Type>(),
                &expected
            );
        }

        let empty =
            accumulator.evaluate_preserving(GroupSelection::try_from_indices(&[], 4)?)?;
        assert_eq!(empty.data_type(), &DataType::Int64);
        assert!(empty.is_empty());

        let values = Arc::new(Int64Array::from(vec![7, 4, 9]));
        accumulator.update_batch(&[values], &[0, 2, 3], None, 4)?;
        assert_eq!(
            accumulator
                .evaluate_preserving(GroupSelection::all(4))?
                .as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(7), Some(2), Some(4), Some(9)])
        );
        assert!(accumulator.supports_evaluate_preserving());
        assert!(!accumulator.supports_state_preserving());
        Ok(())
    }

    /// The row indices of each group and the scratch buffer are charged once
    /// and reused by the next batch.
    #[test]
    fn adapter_reuses_batch_indices_buffer_across_batches() -> Result<()> {
        let mut adapter = GroupsAccumulatorAdapter::new(|| {
            Ok(Box::new(MaxAccumulator::try_new(&DataType::Int64)?)
                as Box<dyn Accumulator>)
        });
        adapter.make_accumulators_if_needed(2)?;
        let allocation_before_update = adapter.size();
        let values: ArrayRef = Arc::new(Int64Array::from(vec![3, 9, 4, 7]));
        let num_rows = values.len();
        let group_indices = [0, 0, 1, 1];

        adapter.update_batch(&[Arc::clone(&values)], &group_indices, None, 2)?;
        let retained_indices = adapter
            .states
            .iter()
            .map(|state| state.indices.capacity() * size_of::<u32>())
            .sum::<usize>();
        assert!(retained_indices > 0);
        assert!(adapter.states.iter().all(|state| state.indices.is_empty()));
        // The indices buffer comes back from the take kernels without a copy
        let indices_ptr = adapter.scratch.batch_indices.as_ptr();
        let indices_capacity = adapter.scratch.batch_indices.capacity();
        assert!(indices_capacity >= num_rows);
        let retained_scratch = adapter.scratch.allocated_size();
        assert!(retained_scratch > 0);
        assert_eq!(
            adapter.size(),
            allocation_before_update + retained_indices + retained_scratch
        );
        assert_eq!(adapter.size(), expected_size(&adapter));

        // The take kernels only lend the buffer, so the next batch of the same
        // size reuses the same allocation instead of charging a new one
        let size_after_first_batch = adapter.size();
        adapter.update_batch(&[values], &group_indices, None, 2)?;
        assert_eq!(adapter.scratch.batch_indices.as_ptr(), indices_ptr);
        assert_eq!(adapter.scratch.batch_indices.capacity(), indices_capacity);
        assert_eq!(adapter.size(), size_after_first_batch);
        assert_eq!(
            adapter.evaluate(EmitTo::All)?.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(9), Some(7)])
        );
        assert_eq!(adapter.size(), 0);
        Ok(())
    }

    /// A buffer that cannot be taken back because another owner still holds it
    /// stays charged until that last owner is dropped.
    #[test]
    fn tracked_indices_stay_charged_until_the_last_shared_owner() {
        let allocator = TrackedAllocator::default();
        let mut indices: TrackedVec<u32> = TrackedVec::new_in(allocator.id());
        indices.try_reserve(4).expect("reserve the row indices");
        indices.extend_from_slice(&[0, 1, 2, 3]);
        let charged = allocator.requested();
        assert_eq!(charged, indices.capacity() * size_of::<u32>());

        let buffer = ScalarBuffer::<u32>::from_owner(IndicesOwner {
            indices: Some(indices),
            allocator: allocator.clone(),
        });
        let shared = buffer.clone();
        let Err(buffer) = buffer.try_into_owner::<IndicesOwner>() else {
            panic!("a shared buffer must not be taken back");
        };
        assert_eq!(
            allocator.requested(),
            charged,
            "a failed take-back keeps the allocation charged"
        );

        drop(shared);
        assert_eq!(
            allocator.requested(),
            charged,
            "the remaining owner keeps the allocation charged"
        );
        drop(buffer);
        assert_eq!(allocator.requested(), 0);
    }

    #[test]
    fn adapters_share_tracking_across_threads_and_release_exactly() -> Result<()> {
        fn make_adapter(allocator: TrackedAllocator) -> GroupsAccumulatorAdapter {
            GroupsAccumulatorAdapter::new_with_tracker(
                || {
                    Ok(Box::new(MaxAccumulator::try_new(&DataType::Int64)?)
                        as Box<dyn Accumulator>)
                },
                allocator,
            )
        }

        fn capacity(adapter: &GroupsAccumulatorAdapter) -> usize {
            adapter.states.capacity() * size_of::<AccumulatorState>()
                + adapter
                    .states
                    .iter()
                    .map(|state| state.indices.capacity() * size_of::<u32>())
                    .sum::<usize>()
                + adapter.scratch.allocated_size()
        }

        let tracker = TrackedAllocator::default();
        let mut first = make_adapter(tracker.clone());
        let mut second = make_adapter(tracker.clone());
        let first_thread = std::thread::spawn(move || -> Result<_> {
            let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6]));
            first.update_batch(&[values], &[0, 0, 1, 1, 2, 2], None, 3)?;
            Ok((capacity(&first), first))
        });
        let second_thread = std::thread::spawn(move || -> Result<_> {
            let values: ArrayRef = Arc::new(Int64Array::from(vec![9, 8, 7, 6]));
            second.update_batch(&[values], &[0, 1, 2, 3], None, 4)?;
            Ok((capacity(&second), second))
        });
        let (first_bytes, mut first) = first_thread.join().unwrap()?;
        let (second_bytes, second) = second_thread.join().unwrap()?;
        assert!(first_bytes > 0);
        assert!(second_bytes > 0);
        assert_eq!(tracker.requested(), first_bytes + second_bytes);
        assert_eq!(
            tracker.signed_requested(),
            (first_bytes + second_bytes) as isize
        );

        first.shrink_to_fit();
        let first_shrunk = capacity(&first);
        assert!(first_shrunk < first_bytes);
        assert_eq!(tracker.requested(), first_shrunk + second_bytes);
        assert_eq!(
            tracker.signed_requested(),
            (first_shrunk + second_bytes) as isize
        );
        drop(first);
        assert_eq!(tracker.requested(), second_bytes);
        assert_eq!(tracker.signed_requested(), second_bytes as isize);
        drop(second);
        assert_eq!(tracker.requested(), 0);
        assert_eq!(tracker.signed_requested(), 0);
        Ok(())
    }

    #[test]
    fn adapter_publishes_before_a_live_writer_hands_it_off() {
        let tracker = TrackedAllocator::default();
        let producer_tracker = tracker.clone();
        let (adapter_tx, adapter_rx) = std::sync::mpsc::channel();
        let (exit_tx, exit_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let mut adapter = GroupsAccumulatorAdapter::new_with_tracker(
                || {
                    Ok(Box::new(MaxAccumulator::try_new(&DataType::Int64)?)
                        as Box<dyn Accumulator>)
                },
                producer_tracker,
            );
            let values: ArrayRef = Arc::new(Int64Array::from(vec![5, 1, 8, 2]));
            adapter
                .update_batch(&[values], &[0, 1, 2, 3], None, 4)
                .unwrap();
            adapter_tx
                .send(adapter)
                .unwrap_or_else(|_| panic!("handoff failed"));
            let _ = exit_rx.recv();
        });
        let mut adapter = adapter_rx.recv().unwrap();
        assert!(adapter.states.capacity() > 0);
        assert_eq!(
            tracker.requested(),
            expected_size(&adapter) - adapter.allocation_bytes
        );
        assert_eq!(
            adapter
                .evaluate(EmitTo::First(2))
                .unwrap()
                .as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(5), Some(1)])
        );
        assert_eq!(
            tracker.requested(),
            expected_size(&adapter) - adapter.allocation_bytes
        );
        assert_eq!(
            adapter
                .evaluate(EmitTo::All)
                .unwrap()
                .as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(8), Some(2)])
        );
        assert_eq!(tracker.signed_requested(), 0);
        drop(adapter);
        assert_eq!(tracker.signed_requested(), 0);
        exit_tx.send(()).unwrap();
        writer.join().unwrap();
    }

    #[test]
    fn adapter_publishes_after_failed_update_before_writer_exits() {
        let tracker = TrackedAllocator::default();
        let producer_tracker = tracker.clone();
        let (adapter_tx, adapter_rx) = std::sync::mpsc::channel();
        let (exit_tx, exit_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let mut adapter = GroupsAccumulatorAdapter::new_with_tracker(
                || {
                    Ok(Box::new(FailOnceAccumulator {
                        fail_first_update: true,
                        successful_group_rows: None,
                        allocation_bytes: 0,
                        metric: None,
                    }) as Box<dyn Accumulator>)
                },
                producer_tracker,
            );
            let values: ArrayRef = Arc::new(Int64Array::from(vec![1]));
            assert!(adapter.update_batch(&[values], &[0], None, 1).is_err());
            adapter_tx
                .send(adapter)
                .unwrap_or_else(|_| panic!("handoff failed"));
            let _ = exit_rx.recv();
        });
        let adapter = adapter_rx.recv().unwrap();
        assert!(adapter.states.capacity() > 0);
        assert_eq!(
            tracker.signed_requested(),
            (expected_size(&adapter) - adapter.allocation_bytes) as isize
        );
        drop(adapter);
        assert_eq!(tracker.signed_requested(), 0);
        exit_tx.send(()).unwrap();
        writer.join().unwrap();
    }

    #[test]
    fn shared_tracker_adapter_reports_only_accumulator_state() -> Result<()> {
        let tracker = TrackedAllocator::default();
        let mut adapter = GroupsAccumulatorAdapter::new_with_shared_tracker(
            || {
                Ok(Box::new(MaxAccumulator::try_new(&DataType::Int64)?)
                    as Box<dyn Accumulator>)
            },
            tracker.clone(),
        );
        let values: ArrayRef = Arc::new(Int64Array::from(vec![5, 1, 8, 2]));
        adapter.update_batch(&[values], &[0, 1, 2, 3], None, 4)?;
        assert!(tracker.requested() > 0);
        assert_eq!(adapter.size(), adapter.allocation_bytes);
        assert_eq!(
            expected_size(&adapter),
            adapter.size() + tracker.requested()
        );
        drop(adapter);
        assert_eq!(tracker.requested(), 0);
        Ok(())
    }

    #[test]
    fn shared_indices_owner_publishes_last_drop_on_another_live_thread() -> Result<()> {
        let tracker = TrackedAllocator::default();
        let mut adapter = GroupsAccumulatorAdapter::new_with_tracker(
            || {
                Ok(Box::new(MaxAccumulator::try_new(&DataType::Int64)?)
                    as Box<dyn Accumulator>)
            },
            tracker.clone(),
        );
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
        adapter.update_batch(&[values], &[0, 1, 2, 3], None, 4)?;
        let indices = std::mem::replace(
            &mut adapter.scratch.batch_indices,
            TrackedVec::new_in(tracker.id()),
        );
        let bytes = indices.capacity() * size_of::<u32>();
        let buffer = ScalarBuffer::<u32>::from_owner(IndicesOwner {
            indices: Some(indices),
            allocator: tracker.clone(),
        });
        let shared = buffer.clone();
        drop(buffer);
        drop(adapter);
        assert!(bytes > 0);
        assert_eq!(tracker.requested(), bytes);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let (exit_tx, exit_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            drop(shared);
            done_tx.send(()).unwrap();
            let _ = exit_rx.recv();
        });
        done_rx.recv().unwrap();
        assert_eq!(tracker.signed_requested(), 0);
        exit_tx.send(()).unwrap();
        writer.join().unwrap();
        Ok(())
    }

    #[test]
    fn shared_owner_release_invokes_callback_on_final_thread() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let mut tracker = TrackedAllocator::default();
        let observed = Arc::new(AtomicUsize::new(usize::MAX));
        let captured = Arc::clone(&observed);
        tracker.set_on_release(Arc::new(move |tracker| {
            captured.store(tracker.requested(), Ordering::SeqCst);
        }));
        let mut indices: TrackedVec<u32> = TrackedVec::new_in(tracker.id());
        indices.extend_from_slice(&[1, 2, 3, 4]);
        let bytes = tracker.requested();
        assert!(bytes > 0);
        let buffer = ScalarBuffer::<u32>::from_owner(IndicesOwner {
            indices: Some(indices),
            allocator: tracker.clone(),
        });
        let shared = buffer.clone();
        drop(buffer);
        assert_eq!(observed.load(Ordering::SeqCst), usize::MAX);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let (exit_tx, exit_rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            drop(shared);
            done_tx.send(()).unwrap();
            exit_rx.recv().unwrap();
        });
        done_rx.recv().unwrap();
        assert_eq!(observed.load(Ordering::SeqCst), 0);
        assert_eq!(tracker.requested(), 0);
        exit_tx.send(()).unwrap();
        thread.join().unwrap();
    }

    #[test]
    fn adapter_partial_emit_releases_only_the_emitted_groups() -> Result<()> {
        let mut adapter = GroupsAccumulatorAdapter::new(|| {
            Ok(Box::new(MaxAccumulator::try_new(&DataType::Int64)?)
                as Box<dyn Accumulator>)
        });
        let values: ArrayRef = Arc::new(Int64Array::from(vec![5, 1, 8, 2]));
        adapter.update_batch(&[values], &[0, 1, 2, 3], None, 4)?;
        assert!(adapter.scratch.allocated_size() > 0);
        let size_before = adapter.size();

        let emitted = adapter.evaluate(EmitTo::First(2))?;
        assert_eq!(
            emitted.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(5), Some(1)])
        );
        assert_eq!(adapter.states.len(), 2);
        // Only the state slots that are left, their accumulators and row
        // indices, and the scratch buffers are still charged
        assert_eq!(adapter.size(), expected_size(&adapter));
        assert!(adapter.size() < size_before);

        // The states buffer kept room for the groups that were emitted
        let states_capacity = adapter.states.capacity();
        adapter.shrink_to_fit();
        assert!(adapter.states.capacity() < states_capacity);
        assert_eq!(adapter.scratch.allocated_size(), 0);
        assert!(
            adapter
                .states
                .iter()
                .all(|state| state.indices.capacity() == 0)
        );
        assert_eq!(adapter.size(), expected_size(&adapter));

        assert_eq!(
            adapter.evaluate(EmitTo::All)?.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(8), Some(2)])
        );
        assert_eq!(adapter.size(), 0);
        Ok(())
    }

    /// Fails `evaluate` and `state` of one group and counts every emit call.
    #[derive(Debug)]
    struct FailOnEvaluate {
        group: i64,
        fail: bool,
        calls: Arc<AtomicUsize>,
    }

    impl Accumulator for FailOnEvaluate {
        fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if self.fail {
                datafusion_common::internal_err!("injected evaluate failure")
            } else {
                Ok(ScalarValue::Int64(Some(self.group)))
            }
        }

        fn size(&self) -> usize {
            size_of_val(self)
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if self.fail {
                datafusion_common::internal_err!("injected state failure")
            } else {
                Ok(vec![ScalarValue::Int64(Some(self.group))])
            }
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
            Ok(())
        }
    }

    /// An adapter whose group `fail_group` fails to emit, with the groups it
    /// emits counted in `calls`.
    fn failing_adapter(
        fail_group: usize,
        calls: &Arc<AtomicUsize>,
    ) -> GroupsAccumulatorAdapter {
        let created = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(calls);
        GroupsAccumulatorAdapter::new(move || {
            let group = created.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(FailOnEvaluate {
                group: group as i64,
                fail: group == fail_group,
                calls: Arc::clone(&calls),
            }) as Box<dyn Accumulator>)
        })
    }

    #[test]
    fn adapter_releases_dropped_groups_when_emit_fails() -> Result<()> {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));

        // `evaluate`: group 1 fails after group 0 was emitted, the tail group
        // 2 is dropped without being emitted, and group 3 stays.
        let calls = Arc::new(AtomicUsize::new(0));
        let mut adapter = failing_adapter(1, &calls);
        adapter.update_batch(&[Arc::clone(&values)], &[0, 1, 2, 3], None, 4)?;
        assert!(adapter.evaluate(EmitTo::First(3)).is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(adapter.states.len(), 1);
        assert_eq!(adapter.size(), expected_size(&adapter));
        assert_eq!(
            adapter.evaluate(EmitTo::All)?.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(3)])
        );
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        assert_eq!(adapter.size(), 0);

        // `state`: the same groups through the other emit path.
        let calls = Arc::new(AtomicUsize::new(0));
        let mut adapter = failing_adapter(1, &calls);
        adapter.update_batch(&[Arc::clone(&values)], &[0, 1, 2, 3], None, 4)?;
        assert!(adapter.state(EmitTo::First(3)).is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(adapter.states.len(), 1);
        assert_eq!(adapter.size(), expected_size(&adapter));
        let surviving = adapter.state(EmitTo::All)?;
        assert_eq!(surviving.len(), 1);
        assert_eq!(
            surviving[0].as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(3)])
        );
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        assert_eq!(adapter.size(), 0);

        // Emitting every group releases all of them, including the group that
        // was emitted before the failure.
        let calls = Arc::new(AtomicUsize::new(0));
        let mut adapter = failing_adapter(1, &calls);
        adapter.update_batch(&[values], &[0, 1, 2, 3], None, 4)?;
        assert!(adapter.evaluate(EmitTo::All).is_err());
        assert_eq!(adapter.size(), 0);
        Ok(())
    }
}
