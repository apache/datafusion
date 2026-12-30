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
    #[inline]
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

    /// Attribute one synchronous call to this account, excluding nested calls.
    pub fn measure<R>(&self, f: impl FnOnce() -> R) -> R {
        let _scope = Measurement {
            account: self,
            outer: DELTA.take(),
        };
        f()
    }
}

thread_local! {
    // Unscoped activity is never published: each measurement starts at zero.
    static DELTA: Cell<AllocationStats> = const {
        Cell::new(AllocationStats { allocated: 0, freed: 0 })
    };
}

struct Measurement<'a> {
    account: &'a MemoryAccount,
    outer: AllocationStats,
}

impl Drop for Measurement<'_> {
    #[inline]
    fn drop(&mut self) {
        // Restore the caller's counters even if the operator panics.
        let measured = DELTA.replace(self.outer);
        self.account.add(measured);
    }
}

/// Update retained capacity without consuming the enclosing stream's metrics.
/// The closure must only change tracked buffers owned by this counter. In
/// particular, do not call into a user accumulator inside it.
#[inline]
pub fn update_capacity(bytes: &mut usize, f: impl FnOnce()) {
    let before = DELTA.get().net_bytes();
    f();
    let delta = DELTA.get().net_bytes().wrapping_sub(before);
    *bytes = bytes
        .checked_add_signed(delta)
        .expect("unbalanced tracked capacity");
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

#[inline]
fn record_allocated(bytes: usize) {
    DELTA.with(|delta| {
        let mut stats = delta.get();
        stats.allocated = stats.allocated.wrapping_add(bytes);
        delta.set(stats);
    });
}

#[inline]
fn record_freed(bytes: usize) {
    DELTA.with(|delta| {
        let mut stats = delta.get();
        stats.freed = stats.freed.wrapping_add(bytes);
        delta.set(stats);
    });
}

// SAFETY: every request is forwarded to `Global`, so a block is only reported
// as allocated when `Global` allocated it, and the pointer and layout passed
// back to each method are the ones `Global` produced.
unsafe impl Allocator for TrackingAllocator {
    #[inline]
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = Global.allocate(layout)?;
        record_allocated(layout.size());
        Ok(ptr)
    }

    #[inline]
    fn allocate_zeroed(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = Global.allocate_zeroed(layout)?;
        record_allocated(layout.size());
        Ok(ptr)
    }

    #[inline]
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        unsafe { Global.deallocate(ptr, layout) };
        record_freed(layout.size());
    }

    #[inline]
    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = unsafe { Global.grow(ptr, old_layout, new_layout)? };
        record_allocated(new_layout.size() - old_layout.size());
        Ok(ptr)
    }

    #[inline]
    unsafe fn grow_zeroed(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = unsafe { Global.grow_zeroed(ptr, old_layout, new_layout)? };
        record_allocated(new_layout.size() - old_layout.size());
        Ok(ptr)
    }

    #[inline]
    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = unsafe { Global.shrink(ptr, old_layout, new_layout)? };
        record_freed(old_layout.size() - new_layout.size());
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
    fn unscoped_activity_does_not_leak_into_later_measurements() {
        let account = MemoryAccount::default();
        let v = Vec::<u8>::with_capacity(64);
        account.measure(|| drop(v));
        let _outside = Vec::<u8>::with_capacity(32);
        account.measure(|| {});
        assert_eq!(
            account.stats(),
            AllocationStats {
                allocated: 0,
                freed: 64
            }
        );
    }

    #[test]
    fn zeroed_growth_counts_only_the_capacity_increase() {
        use super::{Allocator, Layout, TrackingAllocator};

        let account = MemoryAccount::default();
        account.measure(|| {
            let small = Layout::new::<[u8; 16]>();
            let large = Layout::new::<[u8; 64]>();
            let ptr = TrackingAllocator.allocate_zeroed(small).unwrap();
            // SAFETY: both calls use the live block and its current layout.
            unsafe {
                let grown = TrackingAllocator
                    .grow_zeroed(ptr.cast(), small, large)
                    .unwrap();
                TrackingAllocator.deallocate(grown.cast(), large);
            }
        });
        assert_eq!(
            account.stats(),
            AllocationStats {
                allocated: 64,
                freed: 64
            }
        );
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
