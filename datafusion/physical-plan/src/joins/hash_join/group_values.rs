// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Storage for one column in group order, filled one group at a time by
//! concurrent readers.
//!
//! All `unsafe` code of the clustered join filter that touches raw memory is
//! here, and depends only on `std` so that Miri can run its tests in isolation.

use std::any::Any;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};

/// One value per grouped build row, uninitialized until its group is first read.
///
/// The first thread to read a group fills it. Threads that arrive meanwhile are
/// told to read the original column instead of waiting.
pub(super) struct GroupValues<N> {
    /// Points into `_memory`, with room for `len` values.
    values: *mut N,
    len: usize,
    /// Two bits per two positions: claimed, then ready. Groups have at least two
    /// rows, so rounding a group's start down to even still identifies it.
    state: Vec<AtomicU64>,
    _memory: Box<dyn Any + Send + Sync>,
}

// SAFETY: `values` points into memory owned by `self`. Groups are disjoint, see
// `get_or_fill`. A group is written only by the thread that set its claimed bit,
// and read only after its ready bit, which is set once after the last write.
unsafe impl<N: Send + Sync> Send for GroupValues<N> {}
// SAFETY: as above.
unsafe impl<N: Send + Sync> Sync for GroupValues<N> {}

impl<N: Copy + Send + Sync> GroupValues<N> {
    /// Use the whole capacity of `memory` for the values of `num_rows` grouped
    /// rows. Groups that do not fit are never stored.
    ///
    /// Returns `None` if `memory` is not aligned for `N`.
    pub(super) fn new<M: Copy + Send + Sync + 'static>(
        memory: Vec<M>,
        num_rows: usize,
    ) -> Option<Self> {
        let mut memory = Box::new(memory);
        let values = memory.as_mut_ptr().cast::<N>();
        if !values.is_aligned() {
            return None;
        }
        let len = (memory.capacity() * size_of::<M>()).checked_div(size_of::<N>())?;
        let mut state = Vec::new();
        state.resize_with(num_rows.div_ceil(64), AtomicU64::default);
        Some(Self {
            values,
            len,
            state,
            _memory: memory,
        })
    }

    /// Bytes [`Self::new`] allocates besides `memory`.
    pub(super) fn state_bytes(num_rows: usize) -> usize {
        num_rows.div_ceil(64) * size_of::<AtomicU64>()
    }

    /// Return the values of `group`, calling `value` for each of its positions if
    /// it is not stored yet. Returns `None` if the group does not fit or another
    /// thread is filling it.
    ///
    /// # Safety
    ///
    /// The groups passed to all calls on `self` must have at least two positions,
    /// and any two of them must be either equal or disjoint.
    #[inline]
    pub(super) unsafe fn get_or_fill(
        &self,
        group: Range<usize>,
        value: impl Fn(usize) -> N,
    ) -> Option<&[N]> {
        debug_assert!(group.len() >= 2);
        if group.end > self.len {
            return None;
        }
        let (word, claimed) = self.state(group.start);
        let ready = claimed << 1;
        // Pairs with the Release in `fill`.
        if word.load(Ordering::Acquire) & ready == 0 && !self.fill(group.clone(), value) {
            return None;
        }
        // SAFETY: the range is in bounds as checked above. Its ready bit is set, so
        // it is initialized, visible to this thread, and never written again.
        Some(unsafe {
            std::slice::from_raw_parts(self.values.add(group.start), group.len())
        })
    }

    fn state(&self, start: usize) -> (&AtomicU64, u64) {
        (&self.state[start / 64], 1 << ((start % 64) & !1))
    }

    /// Fill `group`, which must be in bounds, unless another thread claimed it.
    /// Returns whether it is ready.
    #[cold]
    #[inline(never)]
    fn fill(&self, group: Range<usize>, value: impl Fn(usize) -> N) -> bool {
        let (word, claimed) = self.state(group.start);
        let ready = claimed << 1;
        let before = word.fetch_or(claimed, Ordering::Acquire);
        if before & claimed != 0 {
            return before & ready != 0;
        }
        // If `value` panics, the group stays claimed and is never read.
        for position in group {
            // SAFETY: in bounds. This thread won the claim and the ready bit is not
            // set, so no other thread accesses the group.
            unsafe { self.values.add(position).write(value(position)) };
        }
        word.fetch_or(ready, Ordering::Release);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::mem::MaybeUninit;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Barrier;
    use std::sync::atomic::AtomicUsize;

    /// Groups with even and odd starts, sharing and crossing state words.
    const GROUPS: [Range<usize>; 5] = [0..2, 2..5, 5..63, 63..65, 65..70];

    fn fresh(num_rows: usize) -> GroupValues<u64> {
        let memory = Vec::<MaybeUninit<u64>>::with_capacity(num_rows);
        GroupValues::new(memory, num_rows).unwrap()
    }

    fn square(position: usize) -> u64 {
        (position * position) as u64
    }

    #[test]
    fn fills_each_group_once() {
        let values = fresh(70);
        let calls = AtomicUsize::new(0);
        for _ in 0..3 {
            for group in GROUPS {
                // SAFETY: `GROUPS` are disjoint and have at least two positions.
                let actual = unsafe {
                    values.get_or_fill(group.clone(), |position| {
                        calls.fetch_add(1, Ordering::Relaxed);
                        square(position)
                    })
                };
                assert_eq!(actual.unwrap(), group.map(square).collect::<Vec<_>>());
            }
        }
        assert_eq!(calls.into_inner(), 70);
    }

    #[test]
    fn reuses_memory_of_another_type() {
        // Room for 34 values of eight bytes.
        let mut memory = Vec::with_capacity(34);
        memory.extend((0..30).map(|i| (i, i)));
        let aligned = memory.as_ptr().addr().is_multiple_of(align_of::<u64>());
        let memory: Vec<(u32, u32)> = memory;
        let Some(values) = GroupValues::<u64>::new(memory, 70) else {
            // The allocator may return memory aligned for `u32` only.
            assert!(!aligned);
            return;
        };
        // SAFETY: the groups are disjoint and have at least two positions.
        unsafe {
            assert_eq!(
                values.get_or_fill(31..34, square),
                Some(&[961, 1024, 1089][..])
            );
            assert_eq!(values.get_or_fill(34..70, square), None, "does not fit");
        }
    }

    #[test]
    fn panic_while_filling_leaves_the_group_unread() {
        let values = fresh(70);
        // SAFETY: the groups are disjoint and have at least two positions.
        unsafe {
            let fail = |position| if position == 3 { panic!() } else { 0 };
            let result = catch_unwind(AssertUnwindSafe(|| {
                values.get_or_fill(2..5, fail).is_some()
            }));
            assert!(result.is_err());
            assert_eq!(values.get_or_fill(2..5, square), None);
            assert_eq!(values.get_or_fill(0..2, square), Some(&[0, 1][..]));
        }
    }

    #[test]
    fn concurrent_readers_see_complete_groups() {
        let rounds = if cfg!(miri) { 8 } else { 2000 };
        for _ in 0..rounds {
            let values = fresh(70);
            let filled = AtomicUsize::new(0);
            let start = Barrier::new(3);
            std::thread::scope(|scope| {
                for _ in 0..3 {
                    scope.spawn(|| {
                        start.wait();
                        for group in GROUPS.into_iter().chain(GROUPS) {
                            // SAFETY: as in `fills_each_group_once`.
                            let actual = unsafe {
                                values.get_or_fill(group.clone(), |position| {
                                    filled.fetch_add(1, Ordering::Relaxed);
                                    square(position)
                                })
                            };
                            if let Some(actual) = actual {
                                let expected: Vec<_> = group.map(square).collect();
                                assert_eq!(actual, expected);
                            }
                        }
                    });
                }
            });
            assert_eq!(filled.into_inner(), 70);
        }
    }
}
