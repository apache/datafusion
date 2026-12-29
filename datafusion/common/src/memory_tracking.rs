// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::alloc::Layout;
use std::cell::Cell;
use std::fmt;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};

use allocator_api2::alloc::{AllocError, Allocator, Global};
use allocator_api2::vec::Vec as AllocVec;

/// Opt-in imports for operators. `Vec` and `vec!` keep their standard meaning.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub mod prelude {
    pub use super::{
        MemoryAccount, SCOPED, ScopedBox, ScopedHashMap, ScopedVec, TrackAlloc, Tracked,
        TrackedVec,
    };
}

/// Total requested bytes published by the owners sharing this account.
#[derive(Clone, Default)]
pub struct MemoryAccount(Arc<AtomicIsize>);

impl fmt::Debug for MemoryAccount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryAccount").finish_non_exhaustive()
    }
}

impl MemoryAccount {
    /// Excludes changes in scopes that have not returned yet.
    pub fn requested(&self) -> usize {
        self.0.load(Ordering::Relaxed).max(0) as usize
    }
}

thread_local! {
    static DELTA: Cell<Option<isize>> = const { Cell::new(None) };
}

/// A collection tree with one scope per synchronous mutation. Private
/// [`ScopedVec`] buffers must never leave the tree. Use [`TrackedVec`] for
/// buffers that can outlive it, be shared, or be released by another worker.
pub struct Tracked<T> {
    owner: TrackAlloc,
    value: Option<T>,
}

impl<T> Tracked<T> {
    /// Construct the tree inside its first scope. The allocator passed to the
    /// factory gives escaping buffers the same attribution as private ones.
    pub fn new(account: MemoryAccount, build: impl FnOnce(TrackAlloc) -> T) -> Self {
        let owner = TrackAlloc::new(account);
        let value = owner.scope(|| build(owner.clone()));
        Self {
            owner,
            value: Some(value),
        }
    }

    /// This owner's share, including its independently retained buffers.
    pub fn requested(&self) -> usize {
        self.owner.0.bytes.load(Ordering::Relaxed).max(0) as usize
    }

    /// Borrow without changing any scoped allocation through interior mutability.
    pub fn get(&self) -> &T {
        self.value.as_ref().expect("value is present until drop")
    }

    /// Run synchronously, publishing on return or unwind. Do not move scoped
    /// allocations to another owner or capture them in a future.
    pub fn with_mut<R>(&mut self, f: impl FnOnce(&mut T) -> R) -> R {
        self.owner
            .scope(|| f(self.value.as_mut().expect("value is present until drop")))
    }
}

impl<T> Drop for Tracked<T> {
    fn drop(&mut self) {
        self.owner.scope(|| drop(self.value.take()));
    }
}

/// Per-owner balance, shared only with buffers which can escape.
#[doc(hidden)]
pub struct Owner {
    account: MemoryAccount,
    bytes: AtomicIsize,
}

impl Owner {
    fn record(&self, delta: isize) {
        if delta != 0 {
            self.bytes.fetch_add(delta, Ordering::Relaxed);
            self.account.0.fetch_add(delta, Ordering::Relaxed);
        }
    }
}

/// An allocator that carries its original owner across threads and scopes.
pub type TrackAlloc = TrackingAllocator<Arc<Owner>>;

impl TrackAlloc {
    /// Start an independently attributed set of allocations.
    pub fn new(account: MemoryAccount) -> Self {
        Self(Arc::new(Owner {
            account,
            bytes: AtomicIsize::new(0),
        }))
    }

    fn scope<R>(&self, f: impl FnOnce() -> R) -> R {
        struct Restore<'a>(&'a Owner, Option<isize>);
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                let delta = DELTA.replace(self.1).expect("active tracking scope");
                self.0.record(delta);
            }
        }
        let _restore = Restore(&self.0, DELTA.replace(Some(0)));
        f()
    }
}

/// Allocation policy fixed at compile time: scoped or explicit.
#[derive(Clone, Copy, Default)]
pub struct TrackingAllocator<A>(A);

/// Zero-sized allocator for private collections inside [`Tracked`].
pub const SCOPED: TrackingAllocator<()> = TrackingAllocator(());

/// A hash map whose buckets belong to the current scope.
pub type ScopedHashMap<K, V, S = hashbrown::DefaultHashBuilder> =
    hashbrown::HashMap<K, V, S, TrackingAllocator<()>>;
/// Private boxed data, including fixed-length encoded keys.
pub type ScopedBox<T> = allocator_api2::boxed::Box<T, TrackingAllocator<()>>;
/// A private vector charged to the current synchronous scope.
pub type ScopedVec<T> = AllocVec<T, TrackingAllocator<()>>;
/// A movable vector that keeps charging its original owner, not the caller.
pub type TrackedVec<T> = AllocVec<T, TrackAlloc>;

// Check preconditions before handing memory to Global. Once a resize has
// succeeded, applying the delta must not unwind: the old pointer may be gone.
trait Attribution {
    fn check(&self) {}
    fn apply(&self, delta: isize);
}

impl Attribution for () {
    fn check(&self) {
        assert!(DELTA.get().is_some(), "allocation outside a tracking scope");
    }
    fn apply(&self, delta: isize) {
        DELTA.set(DELTA.get().map(|old| old.wrapping_add(delta)));
    }
}

impl Attribution for Arc<Owner> {
    fn apply(&self, delta: isize) {
        self.record(delta);
    }
}

// SAFETY: every request is forwarded to `Global`, so a block is only reported
// as allocated when `Global` allocated it, and the pointer and layout passed
// back to each method are the ones `Global` produced.
unsafe impl<A: Attribution> Allocator for TrackingAllocator<A> {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        self.0.check();
        let ptr = Global.allocate(layout)?;
        self.0.apply(layout.size() as isize);
        Ok(ptr)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        unsafe { Global.deallocate(ptr, layout) };
        self.0.apply(-(layout.size() as isize));
    }

    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let delta = new_layout.size() as isize - old_layout.size() as isize;
        self.0.check();
        let ptr = unsafe { Global.grow(ptr, old_layout, new_layout)? };
        self.0.apply(delta);
        Ok(ptr)
    }

    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let delta = new_layout.size() as isize - old_layout.size() as isize;
        self.0.check();
        let ptr = unsafe { Global.shrink(ptr, old_layout, new_layout)? };
        self.0.apply(delta);
        Ok(ptr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_buffer_follows_its_owner_across_scopes() {
        let a = MemoryAccount::default();
        let b = MemoryAccount::default();
        let mut source = Tracked::new(a.clone(), |alloc| {
            Some(TrackedVec::<u8>::with_capacity_in(16, alloc))
        });
        let mut buffer = source.with_mut(Option::take).unwrap();
        let mut other = Tracked::new(b.clone(), |_| ScopedVec::<u8>::new_in(SCOPED));
        other.with_mut(|private| {
            private.reserve_exact(64);
            buffer.reserve_exact(32);
        });
        assert_eq!(source.requested(), 32);
        assert_eq!(other.requested(), 64);
        drop(source);
        assert_eq!(a.requested(), 32);
        std::thread::spawn(move || drop(buffer)).join().unwrap();
        assert_eq!(a.requested(), 0);
        assert_eq!(b.requested(), 64);
    }

    #[test]
    fn nested_scopes_restore_the_outer_delta_on_unwind() {
        let a = MemoryAccount::default();
        let b = MemoryAccount::default();
        let mut outer = Tracked::new(a.clone(), |_| ScopedVec::<u8>::new_in(SCOPED));
        let mut inner = Tracked::new(b.clone(), |_| ScopedVec::<u8>::new_in(SCOPED));
        outer.with_mut(|v| {
            v.reserve_exact(16);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                inner.with_mut(|w| {
                    w.reserve_exact(32);
                    panic!("unwind inner scope");
                });
            }));
            assert!(result.is_err());
            assert_eq!(b.requested(), 32);
            assert_eq!(a.requested(), 0);
            v.reserve_exact(64);
        });
        assert_eq!(a.requested(), 64);
        std::thread::spawn(move || drop(outer)).join().unwrap();
        assert_eq!(a.requested(), 0);
        drop(inner);
        assert_eq!(b.requested(), 0);
    }
}
