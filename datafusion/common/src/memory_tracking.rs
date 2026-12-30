// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::alloc::Layout;
use std::cell::Cell;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use allocator_api2::alloc::{AllocError, Allocator, Global};
use allocator_api2::vec::Vec as AllocVec;

/// Requested capacity changes, not physical allocator traffic. A resize
/// contributes only its successful increase or decrease.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct AllocationStats {
    /// New allocations and growth.
    pub allocated: usize,
    /// Deallocations and shrinkage.
    pub freed: usize,
}

impl AllocationStats {
    /// Releases count where they happen. This is not spillable memory.
    pub fn net_bytes(self) -> isize {
        self.allocated.wrapping_sub(self.freed) as isize
    }
}

#[derive(Debug, Default)]
struct Counters {
    allocated: AtomicUsize,
    freed: AtomicUsize,
}

/// A pair of cumulative counters shared by executions of a tracked operator.
#[derive(Clone, Default, Debug)]
pub struct MemoryAccount(Arc<Counters>);

impl MemoryAccount {
    /// Completed calls only. Concurrent reads are not an atomic snapshot.
    pub fn stats(&self) -> AllocationStats {
        AllocationStats {
            allocated: self.0.allocated.load(Ordering::Relaxed),
            freed: self.0.freed.load(Ordering::Relaxed),
        }
    }

    /// Signed contribution of this account, not a reservation.
    pub fn net_bytes(&self) -> isize {
        self.stats().net_bytes()
    }

    /// Merge once per synchronous call or metric aggregation, never per allocation.
    pub fn add(&self, stats: AllocationStats) {
        if stats.allocated != 0 {
            self.0
                .allocated
                .fetch_add(stats.allocated, Ordering::Relaxed);
        }
        if stats.freed != 0 {
            self.0.freed.fetch_add(stats.freed, Ordering::Relaxed);
        }
    }
}

thread_local! {
    static DELTA: Cell<Option<AllocationStats>> = const { Cell::new(None) };
}

/// Synchronous execution boundary for a state tree. The tree may move between
/// workers. Move individual buffers only between tracked calls in the same task:
/// the allocator has no identity and cannot infer a task from a pointer.
pub struct Tracked<T> {
    account: MemoryAccount,
    net: isize,
    value: Option<T>,
}

impl<T> Tracked<T> {
    /// Include construction and destruction in the same account as mutations.
    pub fn new(account: MemoryAccount, build: impl FnOnce() -> T) -> Self {
        let mut net = 0;
        let value = run(&account, &mut net, build);
        Self {
            account,
            net,
            value: Some(value),
        }
    }

    /// Local contribution, not the shared account total. Only for a closed
    /// collection tree (no incoming or outgoing buffers) is this its live size.
    pub fn net_bytes(&self) -> isize {
        self.net
    }

    /// Read state without allocating or freeing tracked storage.
    pub fn get(&self) -> &T {
        self.value.as_ref().expect("value is present until drop")
    }

    /// Nested calls charge only their own account. No guard spans a yield.
    pub fn with_mut<R>(&mut self, f: impl FnOnce(&mut T) -> R) -> R {
        run(&self.account, &mut self.net, || {
            f(self.value.as_mut().expect("value is present until drop"))
        })
    }
}

impl<T> Drop for Tracked<T> {
    fn drop(&mut self) {
        run(&self.account, &mut self.net, || drop(self.value.take()));
    }
}

fn run<R>(account: &MemoryAccount, net: &mut isize, f: impl FnOnce() -> R) -> R {
    struct Restore<'a>(&'a MemoryAccount, &'a mut isize, Option<AllocationStats>);
    impl Drop for Restore<'_> {
        fn drop(&mut self) {
            let delta = DELTA.replace(self.2).expect("active tracking scope");
            *self.1 = self.1.wrapping_add(delta.net_bytes());
            self.0.add(delta);
        }
    }
    let _restore = Restore(
        account,
        net,
        DELTA.replace(Some(AllocationStats::default())),
    );
    f()
}

/// Stateless allocator for collections used inside tracked calls.
#[derive(Clone, Copy, Default, Debug)]
pub struct TrackingAllocator;

/// Hash table with tracked bucket storage.
pub type HashMap<K, V, S = hashbrown::DefaultHashBuilder> =
    hashbrown::HashMap<K, V, S, TrackingAllocator>;
/// Tracked boxed storage.
pub type Box<T> = allocator_api2::boxed::Box<T, TrackingAllocator>;
/// Tracked vector with no per-vector accounting fields.
pub type Vec<T> = AllocVec<T, TrackingAllocator>;

/// An empty tracked vector.
pub fn vec<T>() -> Vec<T> {
    Vec::new_in(TrackingAllocator)
}

/// A tracked vector with room for `capacity` elements.
pub fn vec_with_capacity<T>(capacity: usize) -> Vec<T> {
    Vec::with_capacity_in(capacity, TrackingAllocator)
}

/// Copy a slice to a fixed-size tracked allocation.
pub fn boxed_slice<T: Copy>(slice: &[T]) -> Box<[T]> {
    let mut v = vec_with_capacity(slice.len());
    v.extend_from_slice(slice);
    v.into_boxed_slice()
}

fn check_scope() {
    assert!(DELTA.get().is_some(), "allocation outside a tracking scope");
}

// Never unwind after a successful realloc or during deallocation.
fn record(delta: isize) {
    DELTA.set(DELTA.get().map(|mut stats| {
        if delta >= 0 {
            stats.allocated = stats.allocated.wrapping_add(delta as usize);
        } else {
            stats.freed = stats.freed.wrapping_add(delta.unsigned_abs());
        }
        stats
    }));
}

// SAFETY: every request is forwarded to `Global`, so a block is only reported
// as allocated when `Global` allocated it, and the pointer and layout passed
// back to each method are the ones `Global` produced.
unsafe impl Allocator for TrackingAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        check_scope();
        let ptr = Global.allocate(layout)?;
        record(layout.size() as isize);
        Ok(ptr)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        unsafe { Global.deallocate(ptr, layout) };
        record(-(layout.size() as isize));
    }

    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let delta = new_layout.size() as isize - old_layout.size() as isize;
        check_scope();
        let ptr = unsafe { Global.grow(ptr, old_layout, new_layout)? };
        record(delta);
        Ok(ptr)
    }

    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let delta = new_layout.size() as isize - old_layout.size() as isize;
        check_scope();
        let ptr = unsafe { Global.shrink(ptr, old_layout, new_layout)? };
        record(delta);
        Ok(ptr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_net_does_not_hide_allocation_traffic() {
        let account = MemoryAccount::default();
        let mut state = Tracked::new(account.clone(), || ());
        state.with_mut(|_| {
            let mut v = vec_with_capacity::<u8>(64);
            v.reserve_exact(100);
            v.shrink_to(16);
        });
        assert_eq!(
            account.stats(),
            AllocationStats {
                allocated: 100,
                freed: 100
            }
        );
    }

    #[test]
    fn release_counts_at_the_receiver_without_rebalancing() {
        let a = MemoryAccount::default();
        let b = MemoryAccount::default();
        let mut source = Tracked::new(a.clone(), || Some(vec_with_capacity::<u8>(16)));
        let buffer = source.with_mut(Option::take).unwrap();
        drop(source);
        let mut sink = Tracked::new(b.clone(), || ());
        std::thread::spawn(move || sink.with_mut(|_| drop(buffer)))
            .join()
            .unwrap();
        assert_eq!(a.net_bytes(), 16);
        assert_eq!(b.net_bytes(), -16);
    }

    #[test]
    fn nested_scopes_restore_the_outer_delta_on_unwind() {
        let a = MemoryAccount::default();
        let b = MemoryAccount::default();
        let mut outer = Tracked::new(a.clone(), vec::<u8>);
        let mut inner = Tracked::new(b.clone(), vec::<u8>);
        outer.with_mut(|v| {
            v.reserve_exact(16);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                inner.with_mut(|w| {
                    w.reserve_exact(32);
                    panic!("unwind inner scope");
                });
            }));
            assert!(result.is_err());
            assert_eq!(b.net_bytes(), 32);
            assert_eq!(a.net_bytes(), 0);
            v.reserve_exact(64);
        });
        assert_eq!(a.net_bytes(), 64);
        std::thread::spawn(move || drop(outer)).join().unwrap();
        assert_eq!(a.net_bytes(), 0);
        drop(inner);
        assert_eq!(b.net_bytes(), 0);
    }
}
