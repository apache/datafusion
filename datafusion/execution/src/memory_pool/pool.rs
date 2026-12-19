// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, human_readable_size,
};
use datafusion_common::HashMap;
use datafusion_common::{DataFusionError, Result, resources_datafusion_err};
use log::debug;
use parking_lot::{Mutex, RwLock};
use std::fmt::{Display, Formatter};
use std::{
    num::NonZeroUsize,
    sync::atomic::{AtomicUsize, Ordering},
};

/// A [`MemoryPool`] that enforces no limit
#[derive(Debug, Default)]
pub struct UnboundedMemoryPool {
    used: AtomicUsize,
}

impl MemoryPool for UnboundedMemoryPool {
    fn name(&self) -> &str {
        "unbounded"
    }

    fn grow(&self, _reservation: &MemoryReservation, additional: usize) {
        self.used.fetch_add(additional, Ordering::Relaxed);
    }

    fn shrink(&self, _reservation: &MemoryReservation, shrink: usize) {
        self.used.fetch_sub(shrink, Ordering::Relaxed);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.grow(reservation, additional);
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Infinite
    }
}

impl Display for UnboundedMemoryPool {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let used = self.used.load(Ordering::Relaxed);
        write!(f, "{}(used: {})", self.name(), human_readable_size(used))
    }
}

/// A [`MemoryPool`] that implements a greedy first-come first-serve limit.
///
/// This pool works well for queries that do not need to spill or have
/// a single spillable operator. See [`FairSpillPool`] if there are
/// multiple spillable operators that all will spill.
#[derive(Debug)]
pub struct GreedyMemoryPool {
    pool_size: usize,
    used: AtomicUsize,
}

impl GreedyMemoryPool {
    /// Create a new pool that can allocate up to `pool_size` bytes
    pub fn new(pool_size: usize) -> Self {
        debug!("Created new GreedyMemoryPool(pool_size={pool_size})");
        Self {
            pool_size,
            used: AtomicUsize::new(0),
        }
    }
}

impl MemoryPool for GreedyMemoryPool {
    fn name(&self) -> &str {
        "greedy"
    }

    fn grow(&self, _reservation: &MemoryReservation, additional: usize) {
        self.used.fetch_add(additional, Ordering::Relaxed);
    }

    fn shrink(&self, _reservation: &MemoryReservation, shrink: usize) {
        self.used.fetch_sub(shrink, Ordering::Relaxed);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                let new_used = used + additional;
                (new_used <= self.pool_size).then_some(new_used)
            })
            .map_err(|used| {
                insufficient_capacity_err(
                    reservation,
                    additional,
                    self.pool_size.saturating_sub(used),
                    self,
                )
            })?;
        Ok(())
    }

    fn transfer(
        &self,
        _from: &MemoryReservation,
        _to: &MemoryReservation,
        _bytes: usize,
    ) {
        // Only the total is tracked, and a transfer keeps it
    }

    fn reserved(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.pool_size)
    }
}

impl Display for GreedyMemoryPool {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let used = self.used.load(Ordering::Relaxed);
        write!(
            f,
            "{}(used: {}, pool_size: {})",
            self.name(),
            human_readable_size(used),
            human_readable_size(self.pool_size)
        )
    }
}

/// A [`MemoryPool`] that prevents spillable consumers from using more than
/// an even fraction of the available memory sans any unspillable reservations
/// (i.e. `(pool_size - unspillable_memory) / num_spillable_consumers`),
/// across all sibling reservations belonging to the same consumer, while also
/// respecting the remaining total pool capacity.
///
/// This pool works best when you know beforehand the query has
/// multiple spillable operators that will likely all need to
/// spill. Sometimes it will cause spills even when there was
/// sufficient memory (reserved for other operators) to avoid doing
/// so.
///
/// ```text
///    ┌───────────────────────z──────────────────────z───────────────┐
///    │                       z                      z               │
///    │                       z                      z               │
///    │       Spillable       z       Unspillable    z     Free      │
///    │        Memory         z        Memory        z    Memory     │
///    │                       z                      z               │
///    │                       z                      z               │
///    └───────────────────────z──────────────────────z───────────────┘
/// ```
///
/// Unspillable memory is allocated in a first-come, first-serve fashion
#[derive(Debug)]
pub struct FairSpillPool {
    /// The total memory limit
    pool_size: usize,

    state: Mutex<FairSpillPoolState>,
}

#[derive(Debug)]
struct FairSpillPoolState {
    /// Reserved bytes per registered spillable consumer, keyed by [`MemoryConsumer::id`].
    ///
    /// Its length is the number of registered spillable consumers.
    spillable_consumers: HashMap<usize, usize>,

    /// The total amount of memory reserved that can be spilled
    spillable: usize,

    /// The total amount of memory reserved by consumers that cannot spill
    unspillable: usize,
}

impl FairSpillPool {
    /// Allocate up to `limit` bytes
    pub fn new(pool_size: usize) -> Self {
        debug!("Created new FairSpillPool(pool_size={pool_size})");
        Self {
            pool_size,
            state: Mutex::new(FairSpillPoolState {
                spillable_consumers: HashMap::new(),
                spillable: 0,
                unspillable: 0,
            }),
        }
    }
}

impl MemoryPool for FairSpillPool {
    fn name(&self) -> &str {
        "fair"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        if consumer.can_spill {
            let mut state = self.state.lock();
            let existing = state.spillable_consumers.insert(consumer.id(), 0);
            debug_assert!(
                existing.is_none(),
                "register was called twice on the same consumer"
            );
        }
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        if consumer.can_spill {
            let mut state = self.state.lock();
            let removed = state
                .spillable_consumers
                .remove(&consumer.id())
                .expect("unregister called for unregistered spillable consumer");
            debug_assert_eq!(
                removed, 0,
                "unregister called with non-zero reserved bytes"
            );
        }
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        let mut state = self.state.lock();
        match reservation.registration.consumer.can_spill {
            true => {
                state.spillable += additional;
                if let Some(used) = state
                    .spillable_consumers
                    .get_mut(&reservation.registration.consumer.id)
                {
                    *used += additional;
                }
            }
            false => state.unspillable += additional,
        }
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        let mut state = self.state.lock();
        match reservation.registration.consumer.can_spill {
            true => {
                state.spillable -= shrink;
                if let Some(used) = state
                    .spillable_consumers
                    .get_mut(&reservation.registration.consumer.id)
                {
                    *used -= shrink;
                }
            }
            false => state.unspillable -= shrink,
        }
    }

    fn transfer(&self, from: &MemoryReservation, to: &MemoryReservation, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let from_spills = from.registration.consumer.can_spill;
        let to_spills = to.registration.consumer.can_spill;
        if !from_spills && !to_spills {
            return;
        }
        let from_id = from.registration.consumer.id;
        let to_id = to.registration.consumer.id;
        if from_spills && to_spills && from_id == to_id {
            return;
        }
        let mut state = self.state.lock();
        if from_spills != to_spills {
            if from_spills {
                state.spillable -= bytes;
                state.unspillable += bytes;
            } else {
                state.unspillable -= bytes;
                state.spillable += bytes;
            }
        }
        if from_spills && let Some(used) = state.spillable_consumers.get_mut(&from_id) {
            *used -= bytes;
        }
        if to_spills && let Some(used) = state.spillable_consumers.get_mut(&to_id) {
            *used += bytes;
        }
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        let mut state = self.state.lock();
        let pool_remaining = self
            .pool_size
            .saturating_sub(state.unspillable.saturating_add(state.spillable));

        match reservation.registration.consumer.can_spill {
            true => {
                // The total amount of memory available to spilling consumers
                let spill_available = self.pool_size.saturating_sub(state.unspillable);

                // No spiller may use more than their fraction of the memory available
                let fair_share = spill_available
                    .checked_div(state.spillable_consumers.len())
                    .unwrap_or(spill_available);

                let consumer_id = reservation.registration.consumer.id;
                let consumer_entry = state.spillable_consumers.get_mut(&consumer_id);
                let consumer_used = consumer_entry
                    .as_deref()
                    .copied()
                    .unwrap_or_else(|| reservation.size());

                let fair_remaining = fair_share.saturating_sub(consumer_used);
                let available = fair_remaining.min(pool_remaining);

                if available < additional {
                    return Err(insufficient_capacity_err(
                        reservation,
                        additional,
                        available,
                        self,
                    ));
                }
                if let Some(used) = consumer_entry {
                    *used += additional;
                }
                state.spillable += additional;
            }
            false => {
                if pool_remaining < additional {
                    return Err(insufficient_capacity_err(
                        reservation,
                        additional,
                        pool_remaining,
                        self,
                    ));
                }
                state.unspillable += additional;
            }
        }
        Ok(())
    }

    fn reserved(&self) -> usize {
        let state = self.state.lock();
        state.spillable + state.unspillable
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.pool_size)
    }
}

impl Display for FairSpillPool {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}(pool_size: {})",
            self.name(),
            human_readable_size(self.pool_size),
        )
    }
}

/// Constructs a resources error based upon the individual [`MemoryReservation`].
///
/// The error references the `bytes already allocated` for the reservation,
/// and not the total within the collective [`MemoryPool`],
/// nor the total across multiple reservations with the same [`MemoryConsumer`].
#[inline(always)]
fn insufficient_capacity_err(
    reservation: &MemoryReservation,
    additional: usize,
    available: usize,
    pool: &impl MemoryPool,
) -> DataFusionError {
    resources_datafusion_err!(
        "Failed to allocate additional {} for {} with {} already allocated for this reservation - {} remain available for the total memory pool: {}",
        human_readable_size(additional),
        reservation.registration.consumer.name,
        human_readable_size(reservation.size()),
        human_readable_size(available),
        pool
    )
}

#[derive(Debug)]
struct TrackedConsumer {
    name: String,
    can_spill: bool,
    reserved: AtomicUsize,
    peak: AtomicUsize,
    #[cfg(test)]
    grow_pause: Mutex<Option<GrowPause>>,
}

#[cfg(test)]
const TEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

#[cfg(test)]
#[derive(Debug)]
struct GrowPause {
    entered: std::sync::mpsc::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

impl TrackedConsumer {
    /// Shorthand to return the currently reserved value
    fn reserved(&self) -> usize {
        self.reserved.load(Ordering::Relaxed)
    }

    /// Return the peak value
    fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    /// Grows the tracked consumer's reserved size,
    /// should be called after the pool has successfully performed the grow().
    fn grow(&self, additional: usize) {
        let reserved =
            self.reserved.fetch_add(additional, Ordering::Relaxed) + additional;
        #[cfg(test)]
        if let Some(pause) = self.grow_pause.lock().take() {
            pause.entered.send(()).unwrap();
            pause.resume.recv_timeout(TEST_TIMEOUT).unwrap();
        }
        self.peak.fetch_max(reserved, Ordering::Relaxed);
    }

    /// Reduce the tracked consumer's reserved size,
    /// should be called after the pool has successfully performed the shrink().
    fn shrink(&self, shrink: usize) {
        self.reserved.fetch_sub(shrink, Ordering::Relaxed);
    }
}

/// A point-in-time snapshot of a tracked memory consumer's state.
///
/// Returned by [`TrackConsumersPool::metrics()`].
#[derive(Debug, Clone)]
pub struct MemoryConsumerMetrics {
    /// The name of the memory consumer
    pub name: String,
    /// Whether this consumer can spill to disk
    pub can_spill: bool,
    /// The number of bytes currently reserved by this consumer
    pub reserved: usize,
    /// The peak number of bytes reserved by this consumer
    pub peak: usize,
}

impl From<&TrackedConsumer> for MemoryConsumerMetrics {
    fn from(tracked: &TrackedConsumer) -> Self {
        Self {
            name: tracked.name.clone(),
            can_spill: tracked.can_spill,
            reserved: tracked.reserved(),
            peak: tracked.peak(),
        }
    }
}

/// A [`MemoryPool`] that tracks the consumers that have
/// reserved memory within the inner memory pool.
///
/// By tracking memory reservations more carefully this pool
/// can provide better error messages on the largest memory users
/// when memory allocation fails.
///
/// Tracking is per hashed [`MemoryConsumer`], not per [`MemoryReservation`].
/// The same consumer can have multiple reservations.
///
/// # Automatic Usage via [`RuntimeEnvBuilder`]
///
/// The easiest way to use `TrackConsumersPool` is via
/// [`RuntimeEnvBuilder::with_memory_limit()`].
///
/// [`RuntimeEnvBuilder`]: crate::runtime_env::RuntimeEnvBuilder
/// [`RuntimeEnvBuilder::with_memory_limit()`]: crate::runtime_env::RuntimeEnvBuilder::with_memory_limit
///
/// # Usage Examples
///
/// For more examples of using `TrackConsumersPool`, see the [memory_pool_tracking.rs] example
///
/// [memory_pool_tracking.rs]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/execution_monitoring/memory_pool_tracking.rs
/// [memory_pool_execution_plan.rs]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/execution_monitoring/memory_pool_execution_plan.rs
#[derive(Debug)]
pub struct TrackConsumersPool<I> {
    /// The wrapped memory pool that actually handles reservation logic
    inner: I,
    /// The amount of consumers to report(ordered top to bottom by reservation size)
    top: NonZeroUsize,
    /// Maps consumer_id --> TrackedConsumer.
    ///
    /// Reservation updates only read the map and update the atomics in
    /// `TrackedConsumer`. Structural changes and snapshots take the exclusive
    /// write lock so reports cannot observe a partially updated consumer.
    tracked_consumers: RwLock<HashMap<usize, TrackedConsumer>>,
}

impl<I: MemoryPool> Display for TrackConsumersPool<I> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "track_consumers(inner_pool: {}, num_of_top_consumers: {})",
            self.inner, self.top,
        )
    }
}

impl<I: MemoryPool> TrackConsumersPool<I> {
    /// Creates a new [`TrackConsumersPool`].
    ///
    /// # Arguments
    /// * `inner` - The underlying memory pool that handles actual memory allocation
    /// * `top` - The number of top memory consumers to include in error messages
    ///
    /// # Note
    /// In most cases, you should use [`RuntimeEnvBuilder::with_memory_limit()`](crate::runtime_env::RuntimeEnvBuilder::with_memory_limit)
    /// instead of creating this pool manually, as it automatically sets up tracking with
    /// sensible defaults (top 5 consumers).
    ///
    /// # Example
    ///
    /// ```rust
    /// use datafusion_execution::memory_pool::{
    ///     FairSpillPool, GreedyMemoryPool, TrackConsumersPool,
    /// };
    /// use std::num::NonZeroUsize;
    ///
    /// // Create with a greedy pool backend, reporting top 3 consumers in error messages
    /// let tracked_greedy = TrackConsumersPool::new(
    ///     GreedyMemoryPool::new(1024 * 1024), // 1MB limit
    ///     NonZeroUsize::new(3).unwrap(),
    /// );
    ///
    /// // Create with a fair spill pool backend, reporting top 5 consumers in error messages
    /// let tracked_fair = TrackConsumersPool::new(
    ///     FairSpillPool::new(2 * 1024 * 1024), // 2MB limit
    ///     NonZeroUsize::new(5).unwrap(),
    /// );
    /// ```
    ///
    /// # Impact on Error Messages
    ///
    /// The `top` determines how many Top K [`MemoryConsumer`]s to include
    /// in the reported [`DataFusionError::ResourcesExhausted`].
    pub fn new(inner: I, top: NonZeroUsize) -> Self {
        Self {
            inner,
            top,
            tracked_consumers: Default::default(),
        }
    }

    /// Returns a reference to the wrapped inner [`MemoryPool`].
    pub fn inner(&self) -> &I {
        &self.inner
    }

    /// Returns a snapshot of all currently tracked consumers.
    pub fn metrics(&self) -> Vec<MemoryConsumerMetrics> {
        self.tracked_consumers
            .write()
            .values()
            .map(Into::into)
            .collect()
    }

    /// Returns a formatted string with the top memory consumers.
    pub fn report_top(&self, top: usize) -> String {
        let mut consumers = self
            .tracked_consumers
            .write()
            .iter()
            .map(|(consumer_id, tracked_consumer)| {
                (
                    (
                        *consumer_id,
                        tracked_consumer.name.to_owned(),
                        tracked_consumer.can_spill,
                        tracked_consumer.peak(),
                    ),
                    tracked_consumer.reserved(),
                )
            })
            .collect::<Vec<_>>();
        consumers.sort_by_key(|consumer| std::cmp::Reverse(consumer.1));

        consumers[0..std::cmp::min(top, consumers.len())]
            .iter()
            .map(|((id, name, can_spill, peak), size)| {
                format!(
                    "  {name}#{id}(can spill: {can_spill}) consumed {}, peak {}",
                    human_readable_size(*size),
                    human_readable_size(*peak),
                )
            })
            .collect::<Vec<_>>()
            .join(",\n")
            + "."
    }
}

impl<I: MemoryPool> MemoryPool for TrackConsumersPool<I> {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);

        let mut guard = self.tracked_consumers.write();
        let existing = guard.insert(
            consumer.id(),
            TrackedConsumer {
                name: consumer.name().to_string(),
                can_spill: consumer.can_spill(),
                reserved: Default::default(),
                peak: Default::default(),
                #[cfg(test)]
                grow_pause: Default::default(),
            },
        );

        debug_assert!(
            existing.is_none(),
            "Registered was called twice on the same consumer"
        );
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
        self.tracked_consumers.write().remove(&consumer.id());
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        if let Some(tracked_consumer) = self
            .tracked_consumers
            .read()
            .get(&reservation.consumer().id())
        {
            tracked_consumer.grow(additional);
        }
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
        if let Some(tracked_consumer) = self
            .tracked_consumers
            .read()
            .get(&reservation.consumer().id())
        {
            tracked_consumer.shrink(shrink);
        }
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.inner
            .try_grow(reservation, additional)
            .map_err(|e| match e {
                DataFusionError::ResourcesExhausted(e) => {
                    // wrap OOM message in top consumers
                    DataFusionError::ResourcesExhausted(
                        provide_top_memory_consumers_to_error_msg(
                            &reservation.consumer().name,
                            &e,
                            &self.report_top(self.top.into()),
                        ),
                    )
                }
                _ => e,
            })?;

        if let Some(tracked_consumer) = self
            .tracked_consumers
            .read()
            .get(&reservation.consumer().id())
        {
            tracked_consumer.grow(additional);
        }
        Ok(())
    }

    fn transfer(&self, from: &MemoryReservation, to: &MemoryReservation, bytes: usize) {
        self.inner.transfer(from, to, bytes);
        let tracked = self.tracked_consumers.read();
        if let Some(to) = tracked.get(&to.consumer().id()) {
            to.grow(bytes);
        }
        if let Some(from) = tracked.get(&from.consumer().id()) {
            from.shrink(bytes);
        }
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

fn provide_top_memory_consumers_to_error_msg(
    consumer_name: &str,
    error_msg: &str,
    top_consumers: &str,
) -> String {
    format!(
        "Additional allocation failed for {consumer_name} with top memory consumers (across reservations) as:\n{top_consumers}\nError: {error_msg}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use insta::{Settings, allow_duplicates, assert_snapshot, with_settings};
    use std::sync::Arc;

    fn make_settings() -> Settings {
        let mut settings = Settings::clone_current();
        settings.add_filter(
            r"([^\s]+)\#\d+\(can spill: (true|false)\)",
            "$1#[ID](can spill: $2)",
        );
        settings
    }

    #[test]
    fn test_fair() {
        let pool = Arc::new(FairSpillPool::new(100)) as _;

        let r1 = MemoryConsumer::new("unspillable").register(&pool);
        // Can grow beyond capacity of pool
        r1.grow(2000);
        assert_eq!(pool.reserved(), 2000);

        let r2 = MemoryConsumer::new("r2")
            .with_can_spill(true)
            .register(&pool);
        // Can grow beyond capacity of pool
        r2.grow(2000);

        assert_eq!(pool.reserved(), 4000);

        let err = r2.try_grow(1).unwrap_err().strip_backtrace();
        assert_snapshot!(err, @"Resources exhausted: Failed to allocate additional 1.0 B for r2 with 2000.0 B already allocated for this reservation - 0.0 B remain available for the total memory pool: fair(pool_size: 100.0 B)");

        let err = r2.try_grow(1).unwrap_err().strip_backtrace();
        assert_snapshot!(err, @"Resources exhausted: Failed to allocate additional 1.0 B for r2 with 2000.0 B already allocated for this reservation - 0.0 B remain available for the total memory pool: fair(pool_size: 100.0 B)");

        r1.shrink(1990);
        r2.shrink(2000);

        assert_eq!(pool.reserved(), 10);

        r1.try_grow(10).unwrap();
        assert_eq!(pool.reserved(), 20);

        // Can grow r2 to 80 as only spilling consumer
        r2.try_grow(80).unwrap();
        assert_eq!(pool.reserved(), 100);

        r2.shrink(70);

        assert_eq!(r1.size(), 20);
        assert_eq!(r2.size(), 10);
        assert_eq!(pool.reserved(), 30);

        let r3 = MemoryConsumer::new("r3")
            .with_can_spill(true)
            .register(&pool);

        let err = r3.try_grow(70).unwrap_err().strip_backtrace();
        assert_snapshot!(err, @"Resources exhausted: Failed to allocate additional 70.0 B for r3 with 0.0 B already allocated for this reservation - 40.0 B remain available for the total memory pool: fair(pool_size: 100.0 B)");

        //Shrinking r2 to zero doesn't allow a3 to allocate more than 45
        r2.free();
        let err = r3.try_grow(70).unwrap_err().strip_backtrace();
        assert_snapshot!(err, @"Resources exhausted: Failed to allocate additional 70.0 B for r3 with 0.0 B already allocated for this reservation - 40.0 B remain available for the total memory pool: fair(pool_size: 100.0 B)");

        // But dropping r2 does
        drop(r2);
        assert_eq!(pool.reserved(), 20);
        r3.try_grow(80).unwrap();

        assert_eq!(pool.reserved(), 100);
        r1.free();
        assert_eq!(pool.reserved(), 80);

        let r4 = MemoryConsumer::new("s4").register(&pool);
        let err = r4.try_grow(30).unwrap_err().strip_backtrace();
        assert_snapshot!(err, @"Resources exhausted: Failed to allocate additional 30.0 B for s4 with 0.0 B already allocated for this reservation - 20.0 B remain available for the total memory pool: fair(pool_size: 100.0 B)");
    }

    #[test]
    fn test_transfer_to_tracked_fair_pool() {
        // A fair pool keeps separate totals for consumers that can spill, and
        // the tracking pool keeps one for each consumer
        let tracked = Arc::new(TrackConsumersPool::new(
            FairSpillPool::new(100),
            NonZeroUsize::new(3).unwrap(),
        ));
        let pool = Arc::clone(&tracked) as Arc<dyn MemoryPool>;
        let unspillable = MemoryConsumer::new("unspillable").register(&pool);
        let a = MemoryConsumer::new("a")
            .with_can_spill(true)
            .register(&pool);
        let b = MemoryConsumer::new("b")
            .with_can_spill(true)
            .register(&pool);
        // Bytes that become spillable leave 100 - 20 to share between a and b
        unspillable.try_grow(40).unwrap();
        unspillable.transfer_to(&a, 20).unwrap();
        a.try_grow(20).unwrap();
        assert!(a.try_grow(1).is_err());
        // Bytes that stay spillable leave the shares as they are
        a.transfer_to(&b, 30).unwrap();
        b.try_grow(10).unwrap();
        assert!(b.try_grow(1).is_err());
        // Bytes that become unspillable leave 100 - 50 to share
        b.transfer_to(&unspillable, 30).unwrap();
        a.try_grow(15).unwrap();
        assert!(a.try_grow(1).is_err());

        assert_eq!(pool.reserved(), 85);
        let setting = make_settings();
        let _bound = setting.bind_to_scope();
        assert_snapshot!(tracked.report_top(3), @r"
        unspillable#[ID](can spill: false) consumed 50.0 B, peak 50.0 B,
        a#[ID](can spill: true) consumed 25.0 B, peak 40.0 B,
        b#[ID](can spill: true) consumed 10.0 B, peak 40.0 B.
        ");
    }

    #[test]
    fn test_fair_transfer_per_consumer_accounting() {
        let pool = Arc::new(FairSpillPool::new(100)) as Arc<dyn MemoryPool>;
        let unspillable = MemoryConsumer::new("u").register(&pool);
        let a = MemoryConsumer::new("a")
            .with_can_spill(true)
            .register(&pool);
        let b = MemoryConsumer::new("b")
            .with_can_spill(true)
            .register(&pool);
        let b_sib = b.new_empty();

        // Split creates a sibling reservation under consumer `a` (fair share = 50 B).
        a.try_grow(40).unwrap();
        let a_sib = a.split(15);
        a_sib.try_grow(10).unwrap();
        assert!(a.try_grow(1).is_err());
        assert!(a_sib.try_grow(1).is_err());

        // Transfer between distinct spillable consumers moves per-consumer accounting,
        // including when `b` exceeds its fair share (60 B > 50 B).
        b.try_grow(40).unwrap();
        a.transfer_to(&b, 20).unwrap(); // a=30 (5+25), b=60, total=90
        assert!(b_sib.try_grow(1).is_err());
        a_sib.try_grow(10).unwrap(); // a=40 (5+35), b=60, total=100
        assert!(a.try_grow(1).is_err());

        // Spillable -> unspillable updates both totals and per-consumer usage.
        b.transfer_to(&unspillable, 40).unwrap(); // unspillable=40, a=40, b=20, fair_share=30
        a_sib.shrink(10); // a=30, b=20, unspillable=40, total=90
        assert!(a.try_grow(1).is_err());
        b_sib.try_grow(10).unwrap(); // b=30, total=100
        assert!(b.try_grow(1).is_err());

        // Unspillable -> spillable updates both totals and per-consumer usage.
        unspillable.transfer_to(&a, 20).unwrap(); // unspillable=20, a=50, b=30, fair_share=40
        assert!(a_sib.try_grow(1).is_err());
        a_sib.shrink(20); // a=30, b=30, unspillable=20, total=80
        b_sib.try_grow(10).unwrap(); // b=40, total=90
        assert!(b.try_grow(1).is_err());

        drop((a, a_sib, b, b_sib, unspillable));
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn test_fair_sibling_reservations() {
        let pool = Arc::new(FairSpillPool::new(100)) as Arc<dyn MemoryPool>;

        // Single spillable consumer: sibling reservations share the 100 B limit.
        let mut r1 = MemoryConsumer::new("c1")
            .with_can_spill(true)
            .register(&pool);
        r1.try_grow(60).unwrap();

        let r2 = r1.new_empty();
        assert!(r2.try_grow(41).is_err());
        assert_eq!(pool.reserved(), 60);
        r2.try_grow(40).unwrap();
        assert_eq!(pool.reserved(), 100);
        assert!(r1.try_grow(1).is_err());

        // `split` and `take` transfer bytes between siblings without changing consumer total.
        let r3 = r1.split(20);
        let r4 = r1.take();
        assert_eq!(r1.size(), 0);
        assert_eq!(r3.size(), 20);
        assert_eq!(r4.size(), 40);
        assert_eq!(pool.reserved(), 100);
        assert!(r1.try_grow(1).is_err());

        // Dropping some siblings frees their bytes for remaining siblings, keeping consumer registered.
        drop(r2);
        drop(r4);
        assert_eq!(pool.reserved(), 20);

        // Register a second spillable consumer: fair share drops to 50 B each.
        let c2 = MemoryConsumer::new("c2")
            .with_can_spill(true)
            .register(&pool);
        assert!(r1.try_grow(31).is_err());
        r1.try_grow(30).unwrap();
        assert_eq!(r1.size() + r3.size(), 50);
        assert!(r3.try_grow(1).is_err());

        c2.try_grow(50).unwrap();
        assert_eq!(pool.reserved(), 100);
        assert!(c2.try_grow(1).is_err());

        // Dropping all siblings of c1 unregisters c1 so c2 gets the full pool.
        drop(r1);
        drop(r3);
        assert_eq!(pool.reserved(), 50);
        c2.try_grow(50).unwrap();
        assert_eq!(pool.reserved(), 100);
    }

    #[test]
    fn test_fair_respects_pool_total_limit_and_overflow() {
        let pool = Arc::new(FairSpillPool::new(100)) as Arc<dyn MemoryPool>;

        // c1 registers alone and grows to 80 B.
        let c1 = MemoryConsumer::new("c1")
            .with_can_spill(true)
            .register(&pool);
        c1.try_grow(80).unwrap();
        assert_eq!(pool.reserved(), 80);

        // c2 registers later: its fair share is 50 B, but only 20 B remain in the pool.
        let c2 = MemoryConsumer::new("c2")
            .with_can_spill(true)
            .register(&pool);
        assert!(c2.try_grow(50).is_err());
        assert_eq!(pool.reserved(), 80);
        c2.try_grow(20).unwrap();
        assert_eq!(pool.reserved(), 100);
        assert!(c2.try_grow(1).is_err());

        // Once c1 shrinks back to its fair share, c2 can claim the rest of its 50 B share.
        c1.shrink(30);
        c2.try_grow(30).unwrap();
        assert_eq!(pool.reserved(), 100);
        assert!(c1.try_grow(1).is_err());
        assert!(c2.try_grow(1).is_err());

        // Huge request on a non-empty reservation returns Err without overflowing.
        assert!(c1.try_grow(usize::MAX).is_err());
        assert_eq!(pool.reserved(), 100);
    }

    #[test]
    fn test_fair_concurrent_sibling_try_grow() {
        let pool = Arc::new(FairSpillPool::new(100)) as Arc<dyn MemoryPool>;
        let base = MemoryConsumer::new("c1")
            .with_can_spill(true)
            .register(&pool);
        let _other = MemoryConsumer::new("c2")
            .with_can_spill(true)
            .register(&pool);

        // Fair share for c1 is 50 B across all 8 concurrent sibling reservations.
        let siblings: Vec<_> = (0..8).map(|_| base.new_empty()).collect();
        std::thread::scope(|scope| {
            for sibling in &siblings {
                scope.spawn(|| {
                    for _ in 0..50 {
                        let _ = sibling.try_grow(1);
                    }
                });
            }
        });

        let total: usize = siblings.iter().map(MemoryReservation::size).sum();
        assert_eq!(total, 50);
        assert_eq!(pool.reserved(), 50);
    }

    #[test]
    fn test_tracked_consumers_pool() {
        let setting = make_settings();
        let _bound = setting.bind_to_scope();
        let pool: Arc<dyn MemoryPool> = Arc::new(TrackConsumersPool::new(
            GreedyMemoryPool::new(100),
            NonZeroUsize::new(3).unwrap(),
        ));

        // Test: use all the different interfaces to change reservation size

        // set r1=50, using grow and shrink
        let r1 = MemoryConsumer::new("r1").register(&pool);
        r1.grow(50);
        r1.grow(20);
        r1.shrink(20);

        // set r2=15 using try_grow
        let r2 = MemoryConsumer::new("r2").register(&pool);
        r2.try_grow(15)
            .expect("should succeed in memory allotment for r2");

        // set r3=20 using try_resize
        let r3 = MemoryConsumer::new("r3").register(&pool);
        r3.try_resize(25)
            .expect("should succeed in memory allotment for r3");
        r3.try_resize(20)
            .expect("should succeed in memory allotment for r3");

        // set r4=10
        // this should not be reported in top 3
        let r4 = MemoryConsumer::new("r4").register(&pool);
        r4.grow(10);

        // Test: reports if new reservation causes error
        // using the previously set sizes for other consumers
        let r5 = MemoryConsumer::new("r5").register(&pool);
        let res = r5.try_grow(150);
        assert!(res.is_err());
        let error = res.unwrap_err().strip_backtrace();
        assert_snapshot!(error, @r"
        Resources exhausted: Additional allocation failed for r5 with top memory consumers (across reservations) as:
          r1#[ID](can spill: false) consumed 50.0 B, peak 70.0 B,
          r3#[ID](can spill: false) consumed 20.0 B, peak 25.0 B,
          r2#[ID](can spill: false) consumed 15.0 B, peak 15.0 B.
        Error: Failed to allocate additional 150.0 B for r5 with 0.0 B already allocated for this reservation - 5.0 B remain available for the total memory pool: greedy(used: 95.0 B, pool_size: 100.0 B)
        ");
    }

    #[test]
    fn test_tracked_consumers_pool_register() {
        let setting = make_settings();
        let _bound = setting.bind_to_scope();
        let pool: Arc<dyn MemoryPool> = Arc::new(TrackConsumersPool::new(
            GreedyMemoryPool::new(100),
            NonZeroUsize::new(3).unwrap(),
        ));

        let same_name = "foo";

        // Test: see error message when no consumers recorded yet
        let r0 = MemoryConsumer::new(same_name).register(&pool);
        let res = r0.try_grow(150);
        assert!(res.is_err());
        let error = res.unwrap_err().strip_backtrace();
        assert_snapshot!(error, @r"
        Resources exhausted: Additional allocation failed for foo with top memory consumers (across reservations) as:
          foo#[ID](can spill: false) consumed 0.0 B, peak 0.0 B.
        Error: Failed to allocate additional 150.0 B for foo with 0.0 B already allocated for this reservation - 100.0 B remain available for the total memory pool: greedy(used: 0.0 B, pool_size: 100.0 B)
        ");

        // API: multiple registrations using the same hashed consumer,
        // will be recognized *differently* in the TrackConsumersPool.

        r0.grow(10); // make r0=10, pool available=90
        let new_consumer_same_name = MemoryConsumer::new(same_name);
        let r1 = new_consumer_same_name.register(&pool);
        // TODO: the insufficient_capacity_err() message is per reservation, not per consumer.
        // a followup PR will clarify this message "0 bytes already allocated for this reservation"
        let res = r1.try_grow(150);
        assert!(res.is_err());
        let error = res.unwrap_err().strip_backtrace();
        assert_snapshot!(error, @r"
        Resources exhausted: Additional allocation failed for foo with top memory consumers (across reservations) as:
          foo#[ID](can spill: false) consumed 10.0 B, peak 10.0 B,
          foo#[ID](can spill: false) consumed 0.0 B, peak 0.0 B.
        Error: Failed to allocate additional 150.0 B for foo with 0.0 B already allocated for this reservation - 90.0 B remain available for the total memory pool: greedy(used: 10.0 B, pool_size: 100.0 B)
        ");

        // Test: will accumulate size changes per consumer, not per reservation
        r1.grow(20);

        let res = r1.try_grow(150);
        assert!(res.is_err());
        let error = res.unwrap_err().strip_backtrace();
        assert_snapshot!(error, @r"
        Resources exhausted: Additional allocation failed for foo with top memory consumers (across reservations) as:
          foo#[ID](can spill: false) consumed 20.0 B, peak 20.0 B,
          foo#[ID](can spill: false) consumed 10.0 B, peak 10.0 B.
        Error: Failed to allocate additional 150.0 B for foo with 20.0 B already allocated for this reservation - 70.0 B remain available for the total memory pool: greedy(used: 30.0 B, pool_size: 100.0 B)
        ");

        // Test: different hashed consumer, (even with the same name),
        // will be recognized as different in the TrackConsumersPool
        let consumer_with_same_name_but_different_hash =
            MemoryConsumer::new(same_name).with_can_spill(true);
        let r2 = consumer_with_same_name_but_different_hash.register(&pool);
        let res = r2.try_grow(150);
        assert!(res.is_err());
        let error = res.unwrap_err().strip_backtrace();
        assert_snapshot!(error, @r"
        Resources exhausted: Additional allocation failed for foo with top memory consumers (across reservations) as:
          foo#[ID](can spill: false) consumed 20.0 B, peak 20.0 B,
          foo#[ID](can spill: false) consumed 10.0 B, peak 10.0 B,
          foo#[ID](can spill: true) consumed 0.0 B, peak 0.0 B.
        Error: Failed to allocate additional 150.0 B for foo with 0.0 B already allocated for this reservation - 70.0 B remain available for the total memory pool: greedy(used: 30.0 B, pool_size: 100.0 B)
        ");
    }

    #[test]
    fn test_tracked_consumers_pool_deregister() {
        fn test_per_pool_type<P: MemoryPool + 'static>(pool: Arc<TrackConsumersPool<P>>) {
            // `snapshot_suffix` ties each insta snapshot to this pool's inner backend; filters
            // normalize inner pool `Display` so fair vs greedy share the same `@` reference text.
            with_settings!({
                snapshot_suffix => pool.inner().name().to_string(),
                filters => vec![
                    (
                        r"([^\s]+)\#\d+\(can spill: (true|false)\)",
                        "$1#[ID](can spill: $2)",
                    ),
                    (
                        r"for the total memory pool: [^\n]+",
                        "for the total memory pool: [INNER_POOL]",
                    ),
                ],
            }, {
                let memory_pool: Arc<dyn MemoryPool> = Arc::<TrackConsumersPool<P>>::clone(&pool);
                let r0 = MemoryConsumer::new("r0").register(&memory_pool);
                r0.grow(10);
                let r1 = MemoryConsumer::new("r1").register(&memory_pool);
                r1.grow(20);

                // Baseline: see the 2 memory consumers
                let error = r0.try_grow(150).unwrap_err().strip_backtrace();
                assert_snapshot!(error, @r"
                Resources exhausted: Additional allocation failed for r0 with top memory consumers (across reservations) as:
                  r1#[ID](can spill: false) consumed 20.0 B, peak 20.0 B,
                  r0#[ID](can spill: false) consumed 10.0 B, peak 10.0 B.
                Error: Failed to allocate additional 150.0 B for r0 with 10.0 B already allocated for this reservation - 70.0 B remain available for the total memory pool: [INNER_POOL]
                ");

                // Test: unregister one — only the remaining consumer should be listed
                drop(r1);
                let error = r0.try_grow(150).unwrap_err().strip_backtrace();
                assert_snapshot!(error, @r"
                Resources exhausted: Additional allocation failed for r0 with top memory consumers (across reservations) as:
                  r0#[ID](can spill: false) consumed 10.0 B, peak 10.0 B.
                Error: Failed to allocate additional 150.0 B for r0 with 10.0 B already allocated for this reservation - 90.0 B remain available for the total memory pool: [INNER_POOL]
                ");

                // Test: actual message we see is the `available is 70`. When it should be `available is 90`.
                // This is because the pool.shrink() does not automatically occur within the inner_pool.deregister().
                let error = r0.try_grow(150).unwrap_err().strip_backtrace();
                assert_snapshot!(error, @r"
                Resources exhausted: Additional allocation failed for r0 with top memory consumers (across reservations) as:
                  r0#[ID](can spill: false) consumed 10.0 B, peak 10.0 B.
                Error: Failed to allocate additional 150.0 B for r0 with 10.0 B already allocated for this reservation - 90.0 B remain available for the total memory pool: [INNER_POOL]
                ");

                // Test: the registration needs to free itself (or be dropped),
                // for the proper error message
                let error = r0.try_grow(150).unwrap_err().strip_backtrace();
                assert_snapshot!(error, @r"
                Resources exhausted: Additional allocation failed for r0 with top memory consumers (across reservations) as:
                  r0#[ID](can spill: false) consumed 10.0 B, peak 10.0 B.
                Error: Failed to allocate additional 150.0 B for r0 with 10.0 B already allocated for this reservation - 90.0 B remain available for the total memory pool: [INNER_POOL]
                ");
                }
            );
        }

        allow_duplicates! {
            let tracked_spill_pool = Arc::new(TrackConsumersPool::new(
                FairSpillPool::new(100),
                NonZeroUsize::new(3).unwrap(),
            ));
            test_per_pool_type(tracked_spill_pool);

            let tracked_greedy_pool = Arc::new(TrackConsumersPool::new(
                GreedyMemoryPool::new(100),
                NonZeroUsize::new(3).unwrap(),
            ));
            test_per_pool_type(tracked_greedy_pool);
        }
    }

    #[test]
    fn test_track_consumers_pool_metrics() {
        let track_consumers_pool = Arc::new(TrackConsumersPool::new(
            GreedyMemoryPool::new(1000),
            NonZeroUsize::new(3).unwrap(),
        ));
        let memory_pool: Arc<dyn MemoryPool> = Arc::clone(&track_consumers_pool) as _;

        // Empty pool has no metrics
        assert!(track_consumers_pool.metrics().is_empty());

        // Register consumers with different spill settings
        let r1 = MemoryConsumer::new("spilling")
            .with_can_spill(true)
            .register(&memory_pool);
        let r2 = MemoryConsumer::new("non-spilling").register(&memory_pool);

        // Grow r1 in two steps to verify peak tracking
        r1.grow(100);
        r1.grow(50);
        r1.shrink(50); // reserved=100, peak=150

        r2.grow(200); // reserved=200, peak=200

        let mut metrics = track_consumers_pool.metrics();
        metrics.sort_by_key(|m| m.name.clone());

        assert_eq!(metrics.len(), 2);

        let m_non = &metrics[0];
        assert_eq!(m_non.name, "non-spilling");
        assert!(!m_non.can_spill);
        assert_eq!(m_non.reserved, 200);
        assert_eq!(m_non.peak, 200);

        let m_spill = &metrics[1];
        assert_eq!(m_spill.name, "spilling");
        assert!(m_spill.can_spill);
        assert_eq!(m_spill.reserved, 100);
        assert_eq!(m_spill.peak, 150);

        // Unregistered consumers are removed from metrics
        drop(r2);
        let metrics = track_consumers_pool.metrics();
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics[0].name, "spilling");
    }

    #[test]
    fn test_track_consumers_pool_concurrent_peak() {
        let track_consumers_pool = Arc::new(TrackConsumersPool::new(
            GreedyMemoryPool::new(100),
            NonZeroUsize::new(1).unwrap(),
        ));
        let memory_pool: Arc<dyn MemoryPool> = Arc::clone(&track_consumers_pool) as _;
        let reservation_a = MemoryConsumer::new("shared").register(&memory_pool);
        let reservation_b = reservation_a.new_empty();

        reservation_b.grow(10);

        // Pause A after the shared counter grows, then release B before A records the peak.
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        track_consumers_pool
            .tracked_consumers
            .write()
            .get_mut(&reservation_a.consumer().id())
            .unwrap()
            .grow_pause
            .get_mut()
            .replace(GrowPause {
                entered: entered_tx,
                resume: resume_rx,
            });

        std::thread::scope(|scope| {
            let grow = scope.spawn(|| reservation_a.grow(10));
            entered_rx.recv_timeout(TEST_TIMEOUT).unwrap();
            reservation_b.shrink(10);
            resume_tx.send(()).unwrap();
            grow.join().unwrap();
        });
        reservation_a.shrink(10);

        let metrics = track_consumers_pool.metrics();
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics[0].reserved, 0);
        assert_eq!(metrics[0].peak, 20);
    }

    #[test]
    fn test_tracked_consumers_pool_use_beyond_errors() {
        let setting = make_settings();
        let _bound = setting.bind_to_scope();
        let upcasted: Arc<dyn std::any::Any + Send + Sync> =
            Arc::new(TrackConsumersPool::new(
                GreedyMemoryPool::new(100),
                NonZeroUsize::new(3).unwrap(),
            ));
        let pool: Arc<dyn MemoryPool> = Arc::clone(&upcasted)
            .downcast::<TrackConsumersPool<GreedyMemoryPool>>()
            .unwrap();
        // set r1=20
        let r1 = MemoryConsumer::new("r1").register(&pool);
        r1.grow(20);
        // set r2=15
        let r2 = MemoryConsumer::new("r2").register(&pool);
        r2.grow(15);
        // set r3=45
        let r3 = MemoryConsumer::new("r3").register(&pool);
        r3.grow(45);

        let downcasted = upcasted
            .downcast::<TrackConsumersPool<GreedyMemoryPool>>()
            .unwrap();

        // Test: can get runtime metrics, even without an error thrown
        let res = downcasted.report_top(2);
        assert_snapshot!(res, @r"
        r3#[ID](can spill: false) consumed 45.0 B, peak 45.0 B,
        r1#[ID](can spill: false) consumed 20.0 B, peak 20.0 B.
        ");
    }

    #[test]
    fn test_memory_pool_display_fmt() {
        let top = NonZeroUsize::new(5).unwrap();

        // UnboundedMemoryPool Display with default allocation: 0.0B
        let unbounded = UnboundedMemoryPool::default();
        assert_eq!(
            unbounded.to_string(),
            "unbounded(used: 0.0 B)",
            "UnboundedMemoryPool Display"
        );

        // UnboundedMemoryPool Display with reservations
        let unbounded_arc: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let r = MemoryConsumer::new("u").register(&unbounded_arc);
        r.grow(2048);
        assert_eq!(
            unbounded_arc.as_ref().to_string(),
            "unbounded(used: 2.0 KB)",
            "UnboundedMemoryPool Display with reservations"
        );

        // GreedyMemoryPool Display with default allocation: 100.0B
        let greedy = GreedyMemoryPool::new(100);
        assert_eq!(
            greedy.to_string(),
            "greedy(used: 0.0 B, pool_size: 100.0 B)",
            "GreedyMemoryPool Display"
        );

        // GreedyMemoryPool Display with reservations
        let greedy_arc: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let r = MemoryConsumer::new("g").register(&greedy_arc);
        r.grow(50);
        assert_eq!(
            greedy_arc.as_ref().to_string(),
            "greedy(used: 50.0 B, pool_size: 100.0 B)",
            "GreedyMemoryPool Display with reservations"
        );

        // FairSpillPool Display with default allocation: 4.0KB and without reservations
        let fair = FairSpillPool::new(4096);
        assert_eq!(
            fair.to_string(),
            "fair(pool_size: 4.0 KB)",
            "FairSpillPool Display"
        );

        // TrackConsumersPool<GreedyMemoryPool> Display with default allocation: 128.0B and without reservations
        let tracked_greedy = TrackConsumersPool::new(GreedyMemoryPool::new(128), top);
        assert_eq!(
            tracked_greedy.to_string(),
            "track_consumers(inner_pool: greedy(used: 0.0 B, pool_size: 128.0 B), num_of_top_consumers: 5)",
            "TrackConsumersPool<GreedyMemoryPool> Display"
        );

        // TrackConsumersPool<FairSpillPool> Display with default allocation: 256.0B and without reservations
        let tracked_fair = TrackConsumersPool::new(FairSpillPool::new(256), top);
        assert_eq!(
            tracked_fair.to_string(),
            "track_consumers(inner_pool: fair(pool_size: 256.0 B), num_of_top_consumers: 5)",
            "TrackConsumersPool<FairSpillPool> Display"
        );

        // TrackConsumersPool<UnboundedMemoryPool> Display without reservations
        let tracked_unbounded =
            TrackConsumersPool::new(UnboundedMemoryPool::default(), top);
        assert_eq!(
            tracked_unbounded.to_string(),
            "track_consumers(inner_pool: unbounded(used: 0.0 B), num_of_top_consumers: 5)",
            "TrackConsumersPool<UnboundedMemoryPool> Display"
        );
    }
}
