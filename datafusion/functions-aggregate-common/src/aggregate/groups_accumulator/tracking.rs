// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::cell::{Cell, UnsafeCell};
use std::panic::RefUnwindSafe;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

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

fn account(id: IdAllocator) -> Option<Arc<Account>> {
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

type ReleaseCallback = Arc<dyn Fn(&TrackedAllocator) + Send + Sync + RefUnwindSafe>;

#[derive(Clone)]
pub struct TrackedAllocator {
    account: Arc<Account>,
    on_release: Option<ReleaseCallback>,
}

impl Default for TrackedAllocator {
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
                return Self {
                    account,
                    on_release: None,
                };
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
            return Self {
                account,
                on_release: None,
            };
        }
    }
}

impl TrackedAllocator {
    pub(super) fn id(&self) -> IdAllocator {
        IdAllocator(self.account.id)
    }

    pub fn publish(&self) {
        let delta = self.id().take_delta();
        if delta != 0 {
            self.account.published.fetch_add(delta, Ordering::Relaxed);
        }
    }

    pub fn requested(&self) -> usize {
        // Unpublished concurrent deltas are not part of this snapshot.
        self.signed_requested().max(0) as usize
    }

    pub fn account_id(&self) -> usize {
        self.account.id
    }

    pub fn set_on_release(&mut self, callback: ReleaseCallback) {
        self.on_release = Some(callback);
    }

    pub(super) fn publish_release(&self) {
        if let Some(callback) = &self.on_release {
            callback(self);
        } else {
            self.publish();
        }
    }

    pub(super) fn signed_requested(&self) -> isize {
        self.publish();
        self.account.published.load(Ordering::Relaxed)
    }
}

#[derive(Clone, Copy)]
pub(super) struct IdAllocator(usize);

struct Local {
    entries: UnsafeCell<Vec<isize>>,
    in_cold: Cell<bool>,
}

thread_local! {
    static LOCAL: Local = const { Local {
        entries: UnsafeCell::new(Vec::new()),
        in_cold: Cell::new(false),
    } };
}

impl IdAllocator {
    #[inline(always)]
    pub(super) fn charge(self, bytes: usize) {
        self.record(bytes as isize);
    }

    #[inline(always)]
    pub(super) fn release(self, bytes: usize) {
        self.record((bytes as isize).wrapping_neg());
    }

    #[inline(always)]
    fn record(self, delta: isize) {
        if LOCAL
            .try_with(|local| {
                // No operation between this read and write can reenter the allocator.
                let found = unsafe {
                    let entries = &mut *local.entries.get();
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
            self.record_reentrant(delta);
        }
    }

    #[cold]
    #[inline(never)]
    fn record_reentrant(self, delta: isize) {
        let account =
            account(self).expect("tracked allocator owner must outlive its allocations");
        account.published.fetch_add(delta, Ordering::Relaxed);
    }

    #[cold]
    #[inline(never)]
    fn record_cold(self, local: &Local, delta: isize) {
        if local.in_cold.replace(true) {
            self.record_reentrant(delta);
            return;
        }
        struct ColdGuard<'a>(&'a Cell<bool>);
        impl Drop for ColdGuard<'_> {
            fn drop(&mut self) {
                self.0.set(false);
            }
        }
        let _guard = ColdGuard(&local.in_cold);
        // Move the table out before any operation that can allocate or drop.
        let mut entries = unsafe { std::mem::take(&mut *local.entries.get()) };
        if entries.len() <= self.0 {
            entries.resize(self.0 + 1, 0);
        }
        let displaced = unsafe { std::mem::replace(&mut *local.entries.get(), entries) };
        drop(displaced);
        // Any reentrant update during table growth went directly to the account.
        unsafe {
            let balance = &mut (&mut *local.entries.get())[self.0];
            *balance = balance.wrapping_add(delta);
        }
    }

    fn take_delta(self) -> isize {
        LOCAL
            .try_with(|local| {
                // Take the delta before publishing, so reentry cannot overwrite it.
                unsafe {
                    (&mut *local.entries.get())
                        .get_mut(self.0)
                        .map_or(0, std::mem::take)
                }
            })
            .unwrap_or(0)
    }
}

#[derive(Clone)]
pub(super) struct PublishOnDrop(pub(super) TrackedAllocator, pub(super) bool);

impl PublishOnDrop {
    pub(super) fn new(allocator: &TrackedAllocator) -> Self {
        Self(allocator.clone(), true)
    }
}

impl std::ops::Deref for PublishOnDrop {
    type Target = TrackedAllocator;

    fn deref(&self) -> &TrackedAllocator {
        &self.0
    }
}

impl Drop for PublishOnDrop {
    fn drop(&mut self) {
        if self.1 {
            self.0.publish();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Weak};

    use super::{Slot, TrackedAllocator, slots};

    #[test]
    fn dropped_account_releases_its_registry_slot() {
        let allocator = TrackedAllocator::default();
        let id = allocator.id().0;
        let old = Arc::downgrade(&allocator.account);
        drop(allocator);

        let registry = slots().lock().unwrap_or_else(|error| error.into_inner());
        if let Slot::Live(current) = &registry.slots[id] {
            assert!(!Weak::ptr_eq(current, &old));
        }
        assert_eq!(old.strong_count(), 0);
    }

    #[test]
    fn negative_snapshot_is_clamped_after_summing_shards() {
        let allocator = TrackedAllocator::default();
        allocator.id().release(64);
        assert_eq!(allocator.signed_requested(), -64);
        assert_eq!(allocator.requested(), 0);
        allocator.id().charge(64);
        assert_eq!(allocator.signed_requested(), 0);
        assert_eq!(allocator.requested(), 0);
    }
}
