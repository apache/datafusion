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

impl MemoryAccount {
    /// Charge one synchronous execution step. Nested operators publish to their
    /// own counters, never to the caller. No guard can span a yield.
    pub fn measure<R>(&self, f: impl FnOnce() -> R) -> R {
        struct Restore<'a>(&'a MemoryAccount, Option<AllocationStats>);
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                self.0
                    .add(DELTA.replace(self.1).expect("active tracking scope"));
            }
        }
        let _restore = Restore(self, DELTA.replace(Some(AllocationStats::default())));
        f()
    }
}

/// Stateless allocator for collections used inside tracked calls.
#[derive(Clone, Copy, Default, Debug)]
pub struct TrackingAllocator;

/// Hash table with tracked bucket storage.
pub type HashMap<K, V, S = hashbrown::DefaultHashBuilder> =
    hashbrown::HashMap<K, V, S, TrackingAllocator>;
/// Tracked vector with no per-vector accounting fields.
pub type Vec<T> = AllocVec<T, TrackingAllocator>;

/// Constructors for collection aliases whose inherent constructors use `Global`.
pub trait CollectionInit: Sized {
    /// Create an empty collection without allocating.
    fn new() -> Self;

    /// Create a collection with room for at least `capacity` entries.
    fn with_capacity(capacity: usize) -> Self;
}

impl<T> CollectionInit for Vec<T> {
    fn new() -> Self {
        Self::new_in(TrackingAllocator)
    }

    fn with_capacity(capacity: usize) -> Self {
        Self::with_capacity_in(capacity, TrackingAllocator)
    }
}

impl<K, V> CollectionInit for HashMap<K, V> {
    fn new() -> Self {
        Self::new_in(TrackingAllocator)
    }

    fn with_capacity(capacity: usize) -> Self {
        Self::with_capacity_in(capacity, TrackingAllocator)
    }
}

/// Import in the scope that owns the tracked collections. `vec!` still
/// constructs a standard vector, as do explicit `std::vec::Vec` imports.
pub mod prelude {
    pub use super::{CollectionInit, HashMap, Vec};
}

// Standalone collection users (including tests and benchmarks) may run
// without a stream. Outside a measured call, forward to Global as usual.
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
        let ptr = unsafe { Global.shrink(ptr, old_layout, new_layout)? };
        record(delta);
        Ok(ptr)
    }
}

#[cfg(test)]
mod tests {
    use super::prelude::*;
    use super::{AllocationStats, MemoryAccount};

    #[test]
    fn prelude_tracks_nested_collections() {
        let account = MemoryAccount::default();
        let (groups, bytes) = account.measure(|| {
            let mut groups = HashMap::new();
            let mut indices = Vec::new();
            indices.push(42_u32);
            let bytes = indices.capacity() * size_of::<u32>();
            groups.insert(7, indices);
            (groups, bytes)
        });
        assert_eq!(account.stats().allocated, bytes + groups.allocation_size());
        account.measure(|| drop(groups));
        assert_eq!(account.net_bytes(), 0);
    }

    #[test]
    fn zero_net_does_not_hide_allocation_traffic() {
        let account = MemoryAccount::default();
        account.measure(|| {
            let mut v = Vec::<u8>::with_capacity(64);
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
        let buffer = a.measure(|| Vec::<u8>::with_capacity(16));
        let sink = b.clone();
        std::thread::spawn(move || sink.measure(|| drop(buffer)))
            .join()
            .unwrap();
        assert_eq!(a.net_bytes(), 16);
        assert_eq!(b.net_bytes(), -16);
    }

    #[test]
    fn nested_scopes_restore_the_outer_delta_on_unwind() {
        let a = MemoryAccount::default();
        let b = MemoryAccount::default();
        a.measure(|| {
            let mut v = Vec::<u8>::with_capacity(16);
            let result = std::panic::catch_unwind(|| {
                b.measure(|| {
                    let _scratch = Vec::<u8>::with_capacity(32);
                    panic!("unwind inner operator");
                });
            });
            assert!(result.is_err());
            v.reserve_exact(64);
        });
        assert_eq!(
            a.stats(),
            AllocationStats {
                allocated: 64,
                freed: 64
            }
        );
        assert_eq!(
            b.stats(),
            AllocationStats {
                allocated: 32,
                freed: 32
            }
        );
    }
}
