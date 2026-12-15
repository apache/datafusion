// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Shares reserved workspace across merge reservations and temporary loans.

use std::fmt::{self, Display, Formatter};
use std::sync::Arc;

use datafusion_common::{Result, internal_err, resources_err};
use parking_lot::Mutex;

use super::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};

/// Shares reserved merge workspace across child reservations and temporary loans.
///
/// This pool charges a single reservation to its parent [`MemoryPool`]. After
/// acquiring workspace through a child [`MemoryReservation`], call [`Self::retain`]
/// to keep that capacity available even when children release their reservations.
/// Children and [`WorkspaceLoan`]s share this capacity; only usage above the
/// existing parent reservation requires additional parent memory. Call
/// [`Self::release_unused`] when no further merge needs the idle workspace.
/// Live children and loans keep the pool and their reserved memory alive.
///
/// A producer can also hand memory it holds in the parent over to the next
/// growth of a child with [`WorkspaceLoan::hand_off`], so that the memory never
/// looks free to the parent's other consumers on its way, as a sorted run does
/// when a merge takes its batch.
///
/// All parent accounting and allocation policy uses the [`MemoryConsumer`]
/// supplied to [`Self::new`]. Child consumers are not registered with the parent,
/// so their names and [`MemoryConsumer::can_spill`] flags do not affect the
/// parent's accounting or fair shares. Consumers that need a separate parent
/// allocation policy should register directly with the parent. They can borrow
/// already-acquired workspace with [`Self::borrow`] and request any additional
/// capacity through their own reservation.
///
/// # Example
///
/// ```
/// # use std::sync::Arc;
/// # use datafusion_common::Result;
/// # use datafusion_execution::memory_pool::{
/// #     GreedyMemoryPool, MemoryConsumer, MemoryPool, MergeMemoryPool,
/// # };
/// # fn main() -> Result<()> {
/// let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
/// let workspace = Arc::new(MergeMemoryPool::new(
///     Arc::clone(&parent),
///     MemoryConsumer::new("merge workspace"),
/// ));
/// let pool: Arc<dyn MemoryPool> = Arc::clone(&workspace) as _;
/// let reservation = MemoryConsumer::new("merge children").register(&pool);
/// reservation.try_grow(60)?;
/// workspace.retain(60);
/// reservation.free();
///
/// // Another operator can use only the space outside the retained workspace.
/// let contender = MemoryConsumer::new("contender").register(&parent);
/// contender.try_grow(40)?;
/// assert_eq!(parent.reserved(), 100);
///
/// // Children and loans reuse that workspace without another parent grant.
/// let cursor = reservation.new_empty();
/// cursor.try_grow(20)?;
/// let loan = workspace.borrow(60);
/// assert_eq!(loan.size(), 40);
/// workspace.release_unused();
/// assert_eq!(parent.reserved(), 100); // Both the cursor and loan remain charged.
/// drop(loan);
/// assert_eq!(parent.reserved(), 60); // Only the cursor and contender remain.
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct MergeMemoryPool {
    parent: Arc<dyn MemoryPool>,
    state: Mutex<MergeMemoryState>,
}

#[derive(Debug)]
struct MergeMemoryState {
    /// The only reservation charged to the execution pool.
    reservation: MemoryReservation,
    /// Total usage of all reservations and workspace loans in this pool,
    /// including siblings created with `new_empty` or `split`.
    used: usize,
    /// Workspace already acquired for the next merge. It is reusable by any
    /// child reservation, but unavailable to other execution-pool consumers.
    retained: usize,
    /// Bytes charged to the parent for the next growths of children, which use
    /// them before asking the parent. See [`WorkspaceLoan::hand_off`] and
    /// [`MergeMemoryPool::hold_releases`].
    credit: usize,
    /// Live [`ReleaseHold`]s, see [`MergeMemoryPool::hold_releases`]
    holds: usize,
}

impl MergeMemoryState {
    /// Resizes the parent reservation to what children, loans and credit use,
    /// but at least to the retained workspace
    fn resize(&mut self) {
        let target = (self.used + self.credit).max(self.retained);
        self.reservation.resize(target);
    }

    /// Returns the credit that no child used to the parent
    fn release_credit(&mut self) {
        self.credit = 0;
        self.resize();
    }
}

/// A temporary claim on workspace already reserved by a [`MergeMemoryPool`].
///
/// Created by [`MergeMemoryPool::borrow`]. The loan shares capacity with child
/// reservations and keeps the pool alive until it is dropped. Shrinking or
/// dropping the loan returns its bytes to the pool; the parent reservation is
/// reduced only when those bytes are no longer retained as workspace.
#[derive(Debug)]
pub struct WorkspaceLoan {
    pool: Arc<MergeMemoryPool>,
    size: usize,
}

impl WorkspaceLoan {
    /// Returns the number of bytes currently held by this loan.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Returns `size` bytes to the pool.
    ///
    /// # Panics
    ///
    /// Panics if `size` exceeds [`Self::size`].
    pub fn shrink(&mut self, size: usize) {
        self.size = self
            .size
            .checked_sub(size)
            .expect("workspace loan underflow");
        if size != 0 {
            self.pool.release(size);
        }
    }

    /// Hands `size` bytes that a producer holds over to the next growths of the
    /// pool's children, as a sorted run does when it gives a batch, and the
    /// memory for the keys of the cursor over it, to a merge whose reservations
    /// are children of the pool. The bytes never return to the parent pool in
    /// between, so another consumer of the parent cannot take them while the
    /// merge reserves the batch.
    ///
    /// Up to `size` bytes come from this loan, and the rest from `from`, a
    /// reservation in the parent pool.
    ///
    /// Returns an error, and then moves nothing, if `from` is not in the parent
    /// pool or holds less than its share, or if no releases are held: only a
    /// [`ReleaseHold`] returns the credit that no child uses to the parent, see
    /// [`MergeMemoryPool::hold_releases`].
    pub fn hand_off(&mut self, from: &MemoryReservation, size: usize) -> Result<()> {
        let mut state = self.pool.state.lock();
        if state.holds == 0 {
            return internal_err!("Cannot hand off memory while no releases are held");
        }
        let loaned = size.min(self.size);
        from.transfer_to(&state.reservation, size - loaned)?;
        self.size -= loaned;
        state.used -= loaned;
        state.credit += size;
        Ok(())
    }
}

impl Drop for WorkspaceLoan {
    fn drop(&mut self) {
        self.shrink(self.size);
    }
}

/// Keeps what the children of a [`MergeMemoryPool`] release as credit for their
/// next growths, instead of returning it to the parent.
///
/// Created by [`MergeMemoryPool::hold_releases`]. Dropping the last hold
/// returns the credit that no child used to the parent.
#[derive(Debug)]
pub struct ReleaseHold {
    pool: Arc<MergeMemoryPool>,
}

impl ReleaseHold {
    /// Returns all credit that no child used to the parent, and keeps holding.
    pub fn release_credit(&self) {
        self.pool.state.lock().release_credit();
    }

    /// Moves up to `size` bytes of the credit that no child used to `to`, a
    /// reservation in the parent pool, and returns how many bytes moved. The
    /// bytes never look free to the parent's other consumers on their way.
    /// What children use and the retained workspace stay, so fewer bytes may
    /// move.
    ///
    /// Returns an error, and then moves nothing, if `to` is not in the parent
    /// pool.
    pub fn reclaim(&self, to: &MemoryReservation, size: usize) -> Result<usize> {
        let mut state = self.pool.state.lock();
        let unused = state.reservation.size() - state.used.max(state.retained);
        let size = size.min(state.credit).min(unused);
        state.reservation.transfer_to(to, size)?;
        state.credit -= size;
        Ok(size)
    }
}

impl Drop for ReleaseHold {
    fn drop(&mut self) {
        let mut state = self.pool.state.lock();
        state.holds -= 1;
        if state.holds == 0 {
            state.release_credit();
        }
    }
}

impl MergeMemoryPool {
    /// Creates a pool whose memory is charged to `consumer` in `parent`.
    ///
    /// Registers the consumer without reserving any memory. The consumer's
    /// allocation policy applies to the combined usage of all children and loans.
    pub fn new(parent: Arc<dyn MemoryPool>, consumer: MemoryConsumer) -> Self {
        let reservation = consumer.register(&parent);
        Self {
            parent,
            state: Mutex::new(MergeMemoryState {
                reservation,
                used: 0,
                retained: 0,
                credit: 0,
                holds: 0,
            }),
        }
    }

    /// Sets the amount of acquired workspace to retain when children release it.
    ///
    /// The workspace must first be acquired through a child reservation. This
    /// method sets the retained floor without changing the parent reservation.
    /// Use [`Self::release_unused`] to stop retaining idle workspace immediately.
    ///
    /// # Panics
    ///
    /// Panics if `size` exceeds this pool's current reservation in the parent,
    /// as reported by its [`MemoryPool::reserved`] method.
    pub fn retain(&self, size: usize) {
        let mut state = self.state.lock();
        assert!(size <= state.reservation.size());
        state.retained = size;
    }

    /// Lends up to `size` unused bytes without acquiring more parent memory.
    ///
    /// Returns a smaller loan if less workspace is available, including an empty
    /// loan if all capacity is in use. Unused credit is lent first, see
    /// [`Self::hold_releases`]. The loan is counted alongside child
    /// reservations so they cannot spend the same credit. Dropping it returns
    /// any outstanding bytes.
    pub fn borrow(self: &Arc<Self>, size: usize) -> WorkspaceLoan {
        let mut state = self.state.lock();
        let size = size.min(state.reservation.size() - state.used);
        state.credit = state.credit.saturating_sub(size);
        state.used += size;
        WorkspaceLoan {
            pool: Arc::clone(self),
            size,
        }
    }

    /// Stops retaining idle workspace and returns unused capacity to the parent.
    ///
    /// Live child reservations and loans remain charged. Their future releases
    /// also return memory to the parent, unless [`Self::retain`] is called again.
    pub fn release_unused(&self) {
        let mut state = self.state.lock();
        state.retained = 0;
        state.resize();
    }

    /// While any returned [`ReleaseHold`] is alive, what children release
    /// stays credit for the next growths of children, instead of returning to
    /// the parent. A sorter holds releases while it merges its runs, which hand
    /// their batches over with [`WorkspaceLoan::hand_off`]. What the merge then
    /// releases, such as the batches it copied to an output batch or the keys
    /// of a cursor it finished, covers what it reserves next, and
    /// [`ReleaseHold::release_credit`] returns the rest as each output batch
    /// leaves the sorter. The memory never passes through the parent.
    pub fn hold_releases(self: &Arc<Self>) -> ReleaseHold {
        self.state.lock().holds += 1;
        ReleaseHold {
            pool: Arc::clone(self),
        }
    }

    fn release(&self, size: usize) {
        let mut state = self.state.lock();
        state.used = state.used.checked_sub(size).expect("memory underflow");
        if state.holds > 0 {
            state.credit += size;
        }
        state.resize();
    }
}

impl Display for MergeMemoryPool {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "MergeMemoryPool")
    }
}

impl MemoryPool for MergeMemoryPool {
    fn name(&self) -> &str {
        "MergeMemoryPool"
    }

    fn grow(&self, _reservation: &MemoryReservation, additional: usize) {
        let mut state = self.state.lock();
        let used = state.used.checked_add(additional).expect("memory overflow");
        // Growth uses credit before the parent
        let credit = state.credit.saturating_sub(additional);
        if used + credit > state.reservation.size() {
            state.reservation.resize(used + credit);
        }
        state.used = used;
        state.credit = credit;
    }

    fn try_grow(
        &self,
        _reservation: &MemoryReservation,
        additional: usize,
    ) -> Result<()> {
        let mut state = self.state.lock();
        let Some(used) = state.used.checked_add(additional) else {
            return resources_err!("Sort merge memory reservation overflow");
        };
        let credit = state.credit.saturating_sub(additional);
        if used + credit > state.reservation.size() {
            state.reservation.try_resize(used + credit)?;
        }
        state.used = used;
        state.credit = credit;
        Ok(())
    }

    fn transfer(
        &self,
        _from: &MemoryReservation,
        _to: &MemoryReservation,
        _bytes: usize,
    ) {
        // Both are children, and the parent is charged for their total
    }

    fn shrink(&self, _reservation: &MemoryReservation, subtractive: usize) {
        self.release(subtractive);
    }

    fn reserved(&self) -> usize {
        self.state.lock().reservation.size()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.parent.memory_limit()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_pool::GreedyMemoryPool;

    fn reservation(
        parent: &Arc<dyn MemoryPool>,
    ) -> (Arc<MergeMemoryPool>, MemoryReservation) {
        let pool = Arc::new(MergeMemoryPool::new(
            Arc::clone(parent),
            MemoryConsumer::new("merge workspace"),
        ));
        let reservation = MemoryConsumer::new("merge children")
            .register(&(Arc::clone(&pool) as Arc<dyn MemoryPool>));
        (pool, reservation)
    }

    #[test]
    fn reuses_workspace_across_child_reservations() -> Result<()> {
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let (pool, reservation) = reservation(&parent);
        reservation.try_grow(60)?;
        pool.retain(60);
        reservation.free();

        let contender = MemoryConsumer::new("contender").register(&parent);
        contender.try_grow(40)?;
        assert_eq!(parent.reserved(), 100);

        let cursor = reservation.new_empty();
        let rows = reservation.new_empty();
        cursor.try_grow(20)?;
        rows.try_grow(40)?;
        assert!(rows.try_grow(1).is_err());
        assert_eq!(rows.size(), 40);
        assert_eq!(parent.reserved(), 100);

        drop(cursor);
        drop(rows);
        assert_eq!(pool.reserved(), 60);
        reservation.try_grow(60)?; // Workspace for the next spill needs no new grant.
        assert_eq!(parent.reserved(), 100);

        drop(reservation);
        drop(pool);
        assert_eq!(parent.reserved(), 40);
        drop(contender);
        assert_eq!(parent.reserved(), 0);
        Ok(())
    }

    #[test]
    fn child_keeps_workspace_alive_after_sorter_drops() -> Result<()> {
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let (pool, mut reservation) = reservation(&parent);
        reservation.try_grow(60)?;
        pool.retain(60);
        let child = reservation.take();
        let sibling = child.split(20);
        drop(reservation);
        drop(pool);
        assert_eq!(parent.reserved(), 60);

        child.free();
        assert_eq!(parent.reserved(), 60);
        child.try_grow(40)?;
        drop(child);
        assert_eq!(parent.reserved(), 60);
        drop(sibling);
        assert_eq!(parent.reserved(), 0);
        Ok(())
    }

    #[test]
    fn releases_excess_capacity_but_retains_workspace() -> Result<()> {
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let (pool, reservation) = reservation(&parent);
        reservation.try_grow(40)?;
        pool.retain(40);
        reservation.try_grow(50)?;
        assert_eq!(parent.reserved(), 90);
        reservation.shrink(60);
        assert_eq!(parent.reserved(), 40);
        let loan = pool.borrow(10);
        assert_eq!(loan.size(), 10);
        pool.release_unused();
        assert_eq!(parent.reserved(), 40); // Live loans remain charged.
        drop(loan);
        assert_eq!(parent.reserved(), 30);
        drop(reservation);
        assert_eq!(parent.reserved(), 0);
        Ok(())
    }

    #[test]
    fn does_not_reserve_workspace_implicitly() -> Result<()> {
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8));
        let (pool, reservation) = reservation(&parent);
        reservation.grow(0);
        reservation.try_grow(0)?;
        assert_eq!(parent.reserved(), 0);
        reservation.try_grow(8)?;
        assert!(reservation.try_grow(1).is_err());
        assert!(reservation.try_grow(usize::MAX).is_err());
        assert_eq!(reservation.size(), 8);
        assert_eq!(pool.reserved(), 8);
        reservation.free();
        assert_eq!(parent.reserved(), 0);
        Ok(())
    }

    #[test]
    fn delegates_infallible_growth_to_parent() {
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8));
        let (pool, reservation) = reservation(&parent);
        reservation.grow(16);
        assert_eq!(parent.reserved(), 16);
        assert_eq!(pool.reserved(), 16);
        drop(reservation);
        assert_eq!(parent.reserved(), 0);
    }

    #[test]
    fn workspace_loans_share_credit_with_cursors() -> Result<()> {
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let (pool, reservation) = reservation(&parent);
        reservation.try_grow(60)?;
        pool.retain(60);
        reservation.free();
        let contender = MemoryConsumer::new("contender").register(&parent);
        contender.try_grow(40)?;
        let cursor = reservation.new_empty();
        cursor.try_grow(20)?;

        // Both loans stay alive until after both requests complete. Together they
        // may claim only the 40 bytes not already assigned to the cursor.
        let gate = std::sync::Barrier::new(2);
        let (mut first, second) = std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                gate.wait();
                pool.borrow(30)
            });
            let second = scope.spawn(|| {
                gate.wait();
                pool.borrow(30)
            });
            (first.join().unwrap(), second.join().unwrap())
        });
        assert_eq!(first.size() + second.size(), 40);
        assert!(matches!((first.size(), second.size()), (30, 10) | (10, 30)));
        assert_eq!(pool.borrow(1).size(), 0);
        assert_eq!(parent.reserved(), 100);

        first.shrink(5);
        cursor.try_grow(5)?;
        assert_eq!(first.size() + second.size() + cursor.size(), 60);
        assert_eq!(pool.borrow(1).size(), 0);
        assert!(cursor.try_grow(1).is_err());
        assert_eq!(cursor.size(), 25);
        assert_eq!(parent.reserved(), 100);

        let returned = first.size();
        drop(first);
        let replacement = pool.borrow(usize::MAX);
        assert_eq!(replacement.size(), returned);
        assert_eq!(parent.reserved(), 100);

        // The final loan owns the workspace even after the sorter and its child
        // reservations are gone; dropping it releases the parent allocation once.
        drop(reservation);
        drop(pool);
        drop(cursor);
        drop(second);
        assert_eq!(parent.reserved(), 100);
        drop(replacement);
        assert_eq!(parent.reserved(), 40);
        drop(contender);
        assert_eq!(parent.reserved(), 0);
        Ok(())
    }

    #[test]
    fn workspace_loan_preserves_ordinary_consumer_fair_share() -> Result<()> {
        use crate::memory_pool::{FairSpillPool, TrackConsumersPool};
        use std::num::NonZeroUsize;

        let tracked = Arc::new(TrackConsumersPool::new(
            FairSpillPool::new(100),
            NonZeroUsize::new(3).unwrap(),
        ));
        let parent: Arc<dyn MemoryPool> = Arc::clone(&tracked) as Arc<dyn MemoryPool>;
        let (pool, reservation) = reservation(&parent);
        reservation.try_grow(20)?;
        pool.retain(20);
        reservation.free();
        let ordinary = MemoryConsumer::new("ordinary sort")
            .with_can_spill(true)
            .register(&parent);
        let contender = MemoryConsumer::new("other spillable sort")
            .with_can_spill(true)
            .register(&parent);
        ordinary.try_grow(40)?;
        assert_eq!(parent.reserved(), 60);

        let snapshot = || {
            let mut metrics = tracked
                .metrics()
                .into_iter()
                .map(|m| (m.name, m.can_spill, m.reserved, m.peak))
                .collect::<Vec<_>>();
            metrics.sort_unstable();
            metrics
        };
        let before = snapshot();
        assert_eq!(before.len(), 3);

        // Although 40 bytes remain globally free, the ordinary consumer's share
        // is (100 - 20) / 2 = 40. Only the acquired 20 bytes may be borrowed;
        // the remaining 5 must be denied under the original consumer's policy.
        let result: Result<()> = (|| {
            let sorted_size = 65;
            let loan = pool.borrow(sorted_size - ordinary.size());
            assert_eq!(loan.size(), 20);
            ordinary.try_resize(sorted_size - loan.size())?;
            Ok(())
        })();
        assert!(result.is_err());
        assert_eq!(ordinary.size(), 40);
        assert_eq!(parent.reserved(), 60);
        assert_eq!(snapshot(), before);

        // Failed resize returned its loan, so a smaller expansion can now use
        // existing credit without a new grant or a different parent consumer.
        let loan = pool.borrow(55 - ordinary.size());
        assert_eq!(loan.size(), 15);
        ordinary.try_resize(55 - loan.size())?;
        assert_eq!(ordinary.size(), 40);
        assert_eq!(parent.reserved(), 60);
        assert_eq!(snapshot(), before);

        drop(loan);
        drop(ordinary);
        drop(contender);
        drop(reservation);
        drop(pool);
        assert_eq!(parent.reserved(), 0);
        assert!(tracked.metrics().is_empty());
        Ok(())
    }

    #[test]
    fn failed_sorted_resize_returns_workspace_loan() -> Result<()> {
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let (pool, reservation) = reservation(&parent);
        assert_eq!(pool.borrow(usize::MAX).size(), 0);
        assert_eq!(parent.reserved(), 0);
        reservation.try_grow(60)?;
        pool.retain(60);
        reservation.free();
        let ordinary = MemoryConsumer::new("ordinary sort")
            .with_can_spill(true)
            .register(&parent);
        ordinary.try_grow(40)?;

        let result: Result<()> = (|| {
            let sorted_size = 120;
            let loan = pool.borrow(sorted_size - ordinary.size());
            assert_eq!(loan.size(), 60);
            ordinary.try_resize(sorted_size - loan.size())?;
            Ok(())
        })();
        assert!(result.is_err());
        assert_eq!(ordinary.size(), 40);
        assert_eq!(parent.reserved(), 100);
        let restored = pool.borrow(usize::MAX);
        assert_eq!(restored.size(), 60);
        assert_eq!(parent.reserved(), 100);

        drop(restored);
        drop(ordinary);
        drop(reservation);
        drop(pool);
        assert_eq!(parent.reserved(), 0);
        Ok(())
    }

    /// A run hands batches to a merge while another consumer holds the rest of
    /// the parent. The merge reserves each batch from the handed-over credit and
    /// what it released, and the parent's total goes down only when the credit
    /// is released.
    #[test]
    fn hand_off_moves_bytes_past_a_full_parent() -> Result<()> {
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let (pool, merge) = reservation(&parent);
        let run = MemoryConsumer::new("run").register(&parent);
        run.try_grow(60)?;
        let contender = MemoryConsumer::new("contender").register(&parent);
        contender.try_grow(40)?;

        let hold = pool.hold_releases();
        let mut no_loan = pool.borrow(0);
        no_loan.hand_off(&run, 25)?;
        assert_eq!(
            (run.size(), pool.reserved(), parent.reserved()),
            (35, 25, 100)
        );
        // The contender cannot take the handed-over bytes, but the merge can
        assert!(contender.try_grow(1).is_err());
        merge.try_grow(20)?;
        assert_eq!(parent.reserved(), 100);

        // The merge reserves its next batch from the next hand-off and from
        // what it released, such as the keys of a finished cursor
        merge.shrink(5);
        no_loan.hand_off(&run, 10)?;
        assert_eq!(
            (run.size(), pool.reserved(), parent.reserved()),
            (25, 35, 100)
        );
        merge.try_grow(15)?;
        assert_eq!(parent.reserved(), 100);
        hold.release_credit();
        assert_eq!(parent.reserved(), 95);

        // Without the hold, releasing the batches lowers the total
        drop(hold);
        merge.shrink(30);
        assert_eq!((pool.reserved(), parent.reserved()), (0, 65));
        Ok(())
    }

    #[test]
    fn hand_off_uses_a_loan_and_releases_unused_credit() -> Result<()> {
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let (pool, merge) = reservation(&parent);
        // 30 bytes of workspace, which a run borrows as part of its output
        merge.try_grow(30)?;
        pool.retain(30);
        merge.free();
        let mut loan = pool.borrow(30);
        let run = MemoryConsumer::new("run").register(&parent);
        run.try_grow(20)?;
        assert_eq!(parent.reserved(), 50);

        // 30 bytes come from the loan and 20 from the run
        let hold = pool.hold_releases();
        loan.hand_off(&run, 50)?;
        assert_eq!((loan.size(), run.size(), parent.reserved()), (0, 0, 50));
        merge.try_grow(45)?;
        assert_eq!(parent.reserved(), 50);
        // A run sorted later can borrow the credit the merge did not use
        assert_eq!(pool.borrow(10).size(), 5);
        assert_eq!(parent.reserved(), 50);
        // Dropping the hold returns that credit
        drop(hold);
        assert_eq!(parent.reserved(), 45);
        // Without retained workspace, released batches go back to the parent
        pool.release_unused();
        merge.free();
        assert_eq!(parent.reserved(), 0);

        // Nothing moves when the run holds less than its share
        assert!(loan.hand_off(&run, 1).is_err());
        assert_eq!(parent.reserved(), 0);
        Ok(())
    }

    /// Releases stay credit while any hold is alive, and a hand-off needs one
    #[test]
    fn overlapping_holds() -> Result<()> {
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let (pool, merge) = reservation(&parent);
        let run = MemoryConsumer::new("run").register(&parent);
        run.try_grow(10)?;
        assert!(pool.borrow(0).hand_off(&run, 10).is_err());
        assert_eq!(run.size(), 10);

        merge.try_grow(30)?;
        let first = pool.hold_releases();
        let second = pool.hold_releases();
        drop(first);
        merge.shrink(10);
        assert_eq!(parent.reserved(), 40);
        drop(second);
        assert_eq!(parent.reserved(), 30);
        Ok(())
    }

    /// The infallible `grow` also uses credit before the parent, and
    /// `reclaim` moves what is left above the workspace back without freeing it
    #[test]
    fn grow_uses_credit_and_reclaim_takes_the_rest() -> Result<()> {
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let (pool, merge) = reservation(&parent);
        let run = MemoryConsumer::new("run").register(&parent);
        run.try_grow(20)?;
        let hold = pool.hold_releases();
        pool.borrow(0).hand_off(&run, 20)?;
        merge.grow(15);
        assert_eq!(parent.reserved(), 20);
        pool.retain(18);
        assert_eq!(hold.reclaim(&run, 10)?, 2);
        assert_eq!(
            (run.size(), pool.reserved(), parent.reserved()),
            (2, 18, 20)
        );
        Ok(())
    }
}
