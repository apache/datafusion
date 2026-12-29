// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::alloc::Layout;
use std::cell::{Cell, UnsafeCell};
use std::fmt;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use allocator_api2::alloc::{AllocError, Allocator, Global};
use allocator_api2::vec::Vec as AllocVec;

struct Account {
    id: usize,
    published: AtomicIsize,
}

enum Slot {
    Live(Weak<Account>),
    Free(Option<usize>),
}

#[derive(Default)]
struct Registry {
    slots: Vec<Slot>,
    free: Option<usize>,
}

fn slots() -> &'static Mutex<Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(Registry::default()))
}

fn account(id: TrackAlloc) -> Option<Arc<Account>> {
    let registry = slots().lock().unwrap_or_else(|error| error.into_inner());
    match registry.slots.get(id.0) {
        Some(Slot::Live(account)) => account.upgrade(),
        _ => None,
    }
}

impl Drop for Account {
    fn drop(&mut self) {
        let mut registry = slots().lock().unwrap_or_else(|error| error.into_inner());
        let next = registry.free;
        let old = std::mem::replace(&mut registry.slots[self.id], Slot::Free(next));
        registry.free = Some(self.id);
        drop(registry);
        drop(old);
    }
}

/// Shared owner of an account for tracked allocations.
///
/// All allocations and thread-local deltas must be settled before the last
/// account owner is dropped. Allocator handles do not extend its lifetime.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
#[derive(Clone)]
pub struct MemoryAccount {
    account: Arc<Account>,
}

impl fmt::Debug for MemoryAccount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Runtime account state must not affect execution plan debug output.
        f.debug_struct("MemoryAccount").finish_non_exhaustive()
    }
}

impl Default for MemoryAccount {
    fn default() -> Self {
        let mut spare = Vec::new();
        loop {
            let mut registry = slots().lock().unwrap_or_else(|error| error.into_inner());
            if let Some(id) = registry.free {
                let Slot::Free(next) = registry.slots[id] else {
                    unreachable!();
                };
                registry.free = next;
                drop(registry);
                let account = Arc::new(Account {
                    id,
                    published: AtomicIsize::new(0),
                });
                let mut registry =
                    slots().lock().unwrap_or_else(|error| error.into_inner());
                registry.slots[id] = Slot::Live(Arc::downgrade(&account));
                return Self { account };
            }
            if registry.slots.len() == registry.slots.capacity() {
                if spare.capacity() > registry.slots.len() {
                    spare.append(&mut registry.slots);
                    std::mem::swap(&mut registry.slots, &mut spare);
                } else {
                    let needed = registry.slots.len().saturating_add(1).saturating_mul(2);
                    drop(registry);
                    spare = Vec::with_capacity(needed);
                    continue;
                }
            }
            let id = registry.slots.len();
            registry.slots.push(Slot::Free(None));
            drop(registry);
            let account = Arc::new(Account {
                id,
                published: AtomicIsize::new(0),
            });
            let mut registry = slots().lock().unwrap_or_else(|error| error.into_inner());
            registry.slots[id] = Slot::Live(Arc::downgrade(&account));
            return Self { account };
        }
    }
}

impl Drop for MemoryAccount {
    fn drop(&mut self) {
        self.publish();
    }
}

impl MemoryAccount {
    /// Returns a copyable allocator handle that does not keep this account alive.
    ///
    /// All allocations using the handle must be released and every thread-local
    /// delta published before the last account owner is dropped.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn allocator(&self) -> TrackAlloc {
        TrackAlloc(self.account.id)
    }

    /// Publishes the current thread’s delta for this account.
    ///
    /// Returns the signed delta published by this call, not the account total.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn publish(&self) -> isize {
        let delta = self.allocator().take_delta();
        if delta != 0 {
            self.account.published.fetch_add(delta, Ordering::Relaxed);
        }
        delta
    }

    /// Returns the published allocation total, including the current thread’s delta.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn requested(&self) -> usize {
        // Unpublished concurrent deltas are not part of this snapshot.
        self.signed_requested().max(0) as usize
    }

    /// Returns the account identifier for tracing.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn account_id(&self) -> usize {
        self.account.id
    }

    fn signed_requested(&self) -> isize {
        self.publish();
        self.account.published.load(Ordering::Relaxed)
    }
}

/// Copyable allocation handle for a [`MemoryAccount`].
///
/// The handle does not extend the account lifetime. All allocations made
/// through it must be released and every thread-local delta published before
/// the last account owner is dropped.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct TrackAlloc(usize);

/// Vector whose allocation capacity is charged to a [`MemoryAccount`].
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub type TrackVec<T> = AllocVec<T, TrackAlloc>;

thread_local! {
    static LOCAL: UnsafeCell<Vec<isize>> = const { UnsafeCell::new(Vec::new()) };
    static TICKS: Cell<usize> = const { Cell::new(0) };
}

/// Publishes between opportunistic trims of the thread-local delta vector.
const TRIM_INTERVAL: usize = 4096;

/// Entries kept above the last non-zero delta, so that a nearby account id does
/// not immediately regrow the vector.
const TRIM_HEADROOM: usize = 64;

/// Unused capacity, in entries, worth a reallocation.
const TRIM_THRESHOLD: usize = 1024;

impl TrackAlloc {
    #[inline(always)]
    fn charge(self, bytes: usize) {
        self.record(bytes as isize);
    }

    #[inline(always)]
    fn release(self, bytes: usize) {
        self.record((bytes as isize).wrapping_neg());
    }

    #[inline(always)]
    fn record(self, delta: isize) {
        if LOCAL
            .try_with(|local| {
                let found = unsafe {
                    let entries = &mut *local.get();
                    if let Some(balance) = entries.get_mut(self.0) {
                        *balance = balance.wrapping_add(delta);
                        true
                    } else {
                        false
                    }
                };
                if !found {
                    self.record_cold(local, delta);
                }
            })
            .is_err()
        {
            self.record_tls_destroyed(delta);
        }
    }

    #[cold]
    #[inline(never)]
    fn record_tls_destroyed(self, delta: isize) {
        let account =
            account(self).expect("tracked allocator owner must outlive its allocations");
        account.published.fetch_add(delta, Ordering::Relaxed);
    }

    #[cold]
    #[inline(never)]
    fn record_cold(self, local: &UnsafeCell<Vec<isize>>, delta: isize) {
        let mut entries = unsafe { std::mem::take(&mut *local.get()) };
        entries.resize(self.0 + 1, 0);
        entries[self.0] = delta;
        unsafe { *local.get() = entries };
    }

    fn take_delta(self) -> isize {
        LOCAL
            .try_with(|local| unsafe {
                if (&*local.get()).capacity() >= TRIM_THRESHOLD && trim_due() {
                    trim_tail(local);
                }
                (&mut *local.get())
                    .get_mut(self.0)
                    .map_or(0, std::mem::take)
            })
            .unwrap_or(0)
    }
}

#[inline]
fn trim_due() -> bool {
    TICKS
        .try_with(|ticks| {
            let next = ticks.get().wrapping_add(1);
            ticks.set(next);
            next.is_multiple_of(TRIM_INTERVAL)
        })
        .unwrap_or(false)
}

#[cold]
#[inline(never)]
fn trim_tail(local: &UnsafeCell<Vec<isize>>) {
    let mut entries = unsafe { std::mem::take(&mut *local.get()) };
    let live = entries
        .iter()
        .rposition(|balance| *balance != 0)
        .map_or(0, |index| index + 1);
    let keep = live.saturating_add(TRIM_HEADROOM);
    let capacity = entries.capacity();
    let unused = capacity.saturating_sub(keep);
    if unused >= TRIM_THRESHOLD && unused >= keep {
        entries.truncate(keep);
        entries.shrink_to(keep);
    }
    unsafe { *local.get() = entries };
}

// SAFETY: every request is forwarded to `Global`, so a block is only reported
// as allocated when `Global` allocated it, and the pointer and layout passed
// back to each method are the ones `Global` produced.
unsafe impl Allocator for TrackAlloc {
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

#[cfg(test)]
mod tests {
    use super::{LOCAL, MemoryAccount, TRIM_INTERVAL, TrackAlloc, TrackVec};

    #[test]
    fn dropping_account_publishes_allocation_before_live_writer_exits() {
        let tracker = MemoryAccount::default();
        let writer_account = tracker.clone();
        let (values_tx, values_rx) = std::sync::mpsc::channel();
        let (exit_tx, exit_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let values = TrackVec::<u8>::with_capacity_in(64, writer_account.allocator());
            drop(writer_account);
            values_tx.send(values).unwrap();
            let _ = exit_rx.recv();
        });

        let values = values_rx.recv().unwrap();
        assert!(values.capacity() > 0);
        assert_eq!(tracker.requested(), values.capacity());
        drop(values);
        assert_eq!(tracker.requested(), 0);
        exit_tx.send(()).unwrap();
        writer.join().unwrap();
    }

    #[test]
    fn take_delta_trims_zero_tail_after_interval() {
        std::thread::spawn(|| {
            let capacity = || LOCAL.with(|local| unsafe { (&*local.get()).capacity() });
            let drain = TrackAlloc(0);
            let pending_up = TrackAlloc(1);
            let pending_down = TrackAlloc(3);
            let high = TrackAlloc(2048);
            pending_up.charge(256);
            pending_down.release(16);
            high.charge(128);
            let large = capacity();
            assert!(large > 2048);

            assert_eq!(high.take_delta(), 128);

            for _ in 1..TRIM_INTERVAL - 1 {
                drain.take_delta();
            }
            assert_eq!(capacity(), large);
            drain.take_delta();
            assert!(capacity() < large);

            assert_eq!(pending_up.take_delta(), 256);
            assert_eq!(pending_down.take_delta(), -16);
            assert_eq!(high.take_delta(), 0);
            high.charge(8);
            assert!(capacity() > 2048);
            assert_eq!(high.take_delta(), 8);
        })
        .join()
        .unwrap();
    }
}
