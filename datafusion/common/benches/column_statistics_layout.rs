// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Compares candidate layouts for the per-column statistics of a `Statistics`.
//!
//! Every layout implements the same logical type: an ordered list of `len`
//! column slots, where a slot that holds no entry means "all fields unknown".
//! The harness prints CSV rows (`layout,op,width,pattern,ns,heap_bytes`) to
//! stdout. Set `LAYOUT_QUICK=1` to run a reduced sweep.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::{BTreeMap, HashMap};
use std::hint::black_box;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::Duration;

use datafusion_common::instant::Instant;

use datafusion_common::stats::Precision;
use datafusion_common::{ColumnStatistics, ColumnStatisticsMap, ScalarValue};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};

// ---------------------------------------------------------------------------
// Allocation counter for memory measurement
// ---------------------------------------------------------------------------

struct Counting;
static LIVE: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size() as isize, Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        LIVE.fetch_add(n as isize - l.size() as isize, Ordering::Relaxed);
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn live() -> isize {
    LIVE.load(Ordering::Relaxed)
}

// ---------------------------------------------------------------------------
// The logical interface every layout implements
// ---------------------------------------------------------------------------

static UNKNOWN: ColumnStatistics = ColumnStatistics {
    null_count: Precision::Absent,
    max_value: Precision::Absent,
    min_value: Precision::Absent,
    sum_value: Precision::Absent,
    distinct_count: Precision::Absent,
    byte_size: Precision::Absent,
};

fn is_unknown(c: &ColumnStatistics) -> bool {
    matches!(c.null_count, Precision::Absent)
        && matches!(c.max_value, Precision::Absent)
        && matches!(c.min_value, Precision::Absent)
        && matches!(c.sum_value, Precision::Absent)
        && matches!(c.distinct_count, Precision::Absent)
        && matches!(c.byte_size, Precision::Absent)
}

/// Same per-column work for every layout. Unknown on either side gives unknown.
fn merge_col(a: &ColumnStatistics, b: &ColumnStatistics) -> ColumnStatistics {
    ColumnStatistics {
        null_count: a.null_count.add(&b.null_count),
        max_value: a.max_value.max(&b.max_value),
        min_value: a.min_value.min(&b.min_value),
        sum_value: Precision::Absent,
        distinct_count: Precision::Absent,
        byte_size: a.byte_size.add(&b.byte_size),
    }
}

trait ColStats: Clone + Sized {
    const NAME: &'static str;
    fn new_unknown(n: usize) -> Self;
    /// Builds from a dense list. Unknown slots may be dropped.
    fn from_dense(v: Vec<ColumnStatistics>) -> Self;
    /// Builds `n` slots from sorted `(index, stats)` pairs.
    fn from_sparse(n: usize, v: Vec<(usize, ColumnStatistics)>) -> Self;
    fn len(&self) -> usize;
    fn get(&self, i: usize) -> &ColumnStatistics;
    fn set(&mut self, i: usize, c: ColumnStatistics);
    /// Output slot `j` holds input slot `proj[j]`. `proj` may be unsorted
    /// and may repeat an index.
    fn project(self, proj: &[usize]) -> Self;
    /// Visits all slots that hold an entry, in index order.
    fn for_each_known(&self, f: impl FnMut(usize, &ColumnStatistics));
    /// Applies `f` to every slot that holds an entry.
    fn map_known(self, f: impl FnMut(ColumnStatistics) -> ColumnStatistics) -> Self;
    /// Visits every slot in index order. The default reads by index.
    fn for_each_slot(&self, mut f: impl FnMut(&ColumnStatistics)) {
        (0..self.len()).for_each(|i| f(self.get(i)))
    }
    /// Slot-wise merge of two lists of equal length.
    fn merge(&self, other: &Self) -> Self;
    /// Appends the slots of `other` after the slots of `self`.
    fn concat(self, other: Self) -> Self;
}

// --- 1. Dense Vec (current) -------------------------------------------------

#[derive(Clone)]
struct DenseVec(Vec<ColumnStatistics>);

impl ColStats for DenseVec {
    const NAME: &'static str = "dense_vec";
    fn new_unknown(n: usize) -> Self {
        Self(vec![ColumnStatistics::new_unknown(); n])
    }
    fn from_dense(v: Vec<ColumnStatistics>) -> Self {
        Self(v)
    }
    fn from_sparse(n: usize, v: Vec<(usize, ColumnStatistics)>) -> Self {
        let mut s = Self::new_unknown(n);
        for (i, c) in v {
            s.0[i] = c;
        }
        s
    }
    fn len(&self) -> usize {
        self.0.len()
    }
    fn get(&self, i: usize) -> &ColumnStatistics {
        &self.0[i]
    }
    fn set(&mut self, i: usize, c: ColumnStatistics) {
        self.0[i] = c;
    }
    /// Copy of `Statistics::project_impl`.
    fn project(self, proj: &[usize]) -> Self {
        #[expect(clippy::large_enum_variant)]
        enum Slot {
            Taken(usize),
            Present(ColumnStatistics),
        }
        let mut cols: Vec<_> = self.0.into_iter().map(Slot::Present).collect();
        let mut out: Vec<ColumnStatistics> = Vec::with_capacity(proj.len());
        for &idx in proj {
            let next = out.len();
            match std::mem::replace(&mut cols[idx], Slot::Taken(next)) {
                Slot::Present(c) => out.push(c),
                Slot::Taken(p) => out.push(out[p].clone()),
            }
        }
        Self(out)
    }
    fn for_each_known(&self, mut f: impl FnMut(usize, &ColumnStatistics)) {
        self.0.iter().enumerate().for_each(|(i, c)| f(i, c))
    }
    fn map_known(self, f: impl FnMut(ColumnStatistics) -> ColumnStatistics) -> Self {
        Self(self.0.into_iter().map(f).collect())
    }
    fn for_each_slot(&self, f: impl FnMut(&ColumnStatistics)) {
        self.0.iter().for_each(f)
    }
    fn merge(&self, o: &Self) -> Self {
        Self(
            self.0
                .iter()
                .zip(&o.0)
                .map(|(a, b)| merge_col(a, b))
                .collect(),
        )
    }
    fn concat(mut self, o: Self) -> Self {
        self.0.extend(o.0);
        self
    }
}

// --- 2. Dense Vec<Option<Box>> ----------------------------------------------

#[derive(Clone)]
struct DenseBoxed(Vec<Option<Box<ColumnStatistics>>>);

impl ColStats for DenseBoxed {
    const NAME: &'static str = "dense_boxed";
    fn new_unknown(n: usize) -> Self {
        Self(vec![None; n])
    }
    fn from_dense(v: Vec<ColumnStatistics>) -> Self {
        Self(
            v.into_iter()
                .map(|c| (!is_unknown(&c)).then(|| Box::new(c)))
                .collect(),
        )
    }
    fn from_sparse(n: usize, v: Vec<(usize, ColumnStatistics)>) -> Self {
        let mut s = Self::new_unknown(n);
        for (i, c) in v {
            s.0[i] = Some(Box::new(c));
        }
        s
    }
    fn len(&self) -> usize {
        self.0.len()
    }
    fn get(&self, i: usize) -> &ColumnStatistics {
        self.0[i].as_deref().unwrap_or(&UNKNOWN)
    }
    fn set(&mut self, i: usize, c: ColumnStatistics) {
        self.0[i] = (!is_unknown(&c)).then(|| Box::new(c));
    }
    fn project(self, proj: &[usize]) -> Self {
        Self(proj.iter().map(|&i| self.0[i].clone()).collect())
    }
    fn for_each_known(&self, mut f: impl FnMut(usize, &ColumnStatistics)) {
        for (i, c) in self.0.iter().enumerate() {
            if let Some(c) = c {
                f(i, c)
            }
        }
    }
    fn map_known(self, mut f: impl FnMut(ColumnStatistics) -> ColumnStatistics) -> Self {
        Self(
            self.0
                .into_iter()
                .map(|c| c.map(|b| Box::new(f(*b))))
                .collect(),
        )
    }
    fn merge(&self, o: &Self) -> Self {
        Self(
            self.0
                .iter()
                .zip(&o.0)
                .map(|(a, b)| match (a, b) {
                    (Some(a), Some(b)) => Some(Box::new(merge_col(a, b))),
                    _ => None,
                })
                .collect(),
        )
    }
    fn concat(mut self, o: Self) -> Self {
        self.0.extend(o.0);
        self
    }
}

// --- 3. Sorted Vec<(u32, ColumnStatistics)> ---------------------------------

#[derive(Clone)]
struct SortedVec {
    len: usize,
    entries: Vec<(u32, ColumnStatistics)>,
}

impl SortedVec {
    fn find(&self, i: usize) -> Result<usize, usize> {
        self.entries.binary_search_by_key(&(i as u32), |(k, _)| *k)
    }
}

impl ColStats for SortedVec {
    const NAME: &'static str = "sorted_vec";
    fn new_unknown(n: usize) -> Self {
        Self {
            len: n,
            entries: vec![],
        }
    }
    fn from_dense(v: Vec<ColumnStatistics>) -> Self {
        let len = v.len();
        let entries = v
            .into_iter()
            .enumerate()
            .filter(|(_, c)| !is_unknown(c))
            .map(|(i, c)| (i as u32, c))
            .collect();
        Self { len, entries }
    }
    fn from_sparse(n: usize, v: Vec<(usize, ColumnStatistics)>) -> Self {
        Self {
            len: n,
            entries: v.into_iter().map(|(i, c)| (i as u32, c)).collect(),
        }
    }
    fn len(&self) -> usize {
        self.len
    }
    fn get(&self, i: usize) -> &ColumnStatistics {
        assert!(i < self.len);
        match self.find(i) {
            Ok(p) => &self.entries[p].1,
            Err(_) => &UNKNOWN,
        }
    }
    fn set(&mut self, i: usize, c: ColumnStatistics) {
        match (self.find(i), is_unknown(&c)) {
            (Ok(p), false) => self.entries[p].1 = c,
            (Ok(p), true) => {
                self.entries.remove(p);
            }
            (Err(p), false) => self.entries.insert(p, (i as u32, c)),
            (Err(_), true) => {}
        }
    }
    fn project(mut self, proj: &[usize]) -> Self {
        // `moved[p]` records the output slot that took entry `p`, so a
        // repeated index clones from the output instead of the input.
        let mut moved: Vec<u32> = vec![u32::MAX; self.entries.len()];
        let mut out: Vec<(u32, ColumnStatistics)> =
            Vec::with_capacity(proj.len().min(self.entries.len()));
        for (j, &i) in proj.iter().enumerate() {
            assert!(i < self.len);
            if let Ok(p) = self.find(i) {
                let c = if moved[p] == u32::MAX {
                    moved[p] = out.len() as u32;
                    std::mem::take(&mut self.entries[p].1)
                } else {
                    out[moved[p] as usize].1.clone()
                };
                out.push((j as u32, c));
            }
        }
        Self {
            len: proj.len(),
            entries: out,
        }
    }
    fn for_each_known(&self, mut f: impl FnMut(usize, &ColumnStatistics)) {
        self.entries.iter().for_each(|(i, c)| f(*i as usize, c))
    }
    fn map_known(
        mut self,
        mut f: impl FnMut(ColumnStatistics) -> ColumnStatistics,
    ) -> Self {
        self.entries = self.entries.into_iter().map(|(i, c)| (i, f(c))).collect();
        self
    }
    fn merge(&self, o: &Self) -> Self {
        let (mut a, mut b) =
            (self.entries.iter().peekable(), o.entries.iter().peekable());
        let mut out = Vec::with_capacity(self.entries.len().min(o.entries.len()));
        while let (Some((ia, ca)), Some((ib, cb))) = (a.peek(), b.peek()) {
            match ia.cmp(ib) {
                std::cmp::Ordering::Less => {
                    a.next();
                }
                std::cmp::Ordering::Greater => {
                    b.next();
                }
                std::cmp::Ordering::Equal => {
                    out.push((*ia, merge_col(ca, cb)));
                    a.next();
                    b.next();
                }
            }
        }
        Self {
            len: self.len,
            entries: out,
        }
    }
    fn concat(mut self, o: Self) -> Self {
        let off = self.len as u32;
        self.entries
            .extend(o.entries.into_iter().map(|(i, c)| (i + off, c)));
        self.len += o.len;
        self
    }
}

// --- 4. BTreeMap ------------------------------------------------------------

#[derive(Clone)]
struct BTree {
    len: usize,
    map: BTreeMap<u32, ColumnStatistics>,
}

impl ColStats for BTree {
    const NAME: &'static str = "btree_map";
    fn new_unknown(n: usize) -> Self {
        Self {
            len: n,
            map: BTreeMap::new(),
        }
    }
    fn from_dense(v: Vec<ColumnStatistics>) -> Self {
        let len = v.len();
        let map = v
            .into_iter()
            .enumerate()
            .filter(|(_, c)| !is_unknown(c))
            .map(|(i, c)| (i as u32, c))
            .collect();
        Self { len, map }
    }
    fn from_sparse(n: usize, v: Vec<(usize, ColumnStatistics)>) -> Self {
        Self {
            len: n,
            map: v.into_iter().map(|(i, c)| (i as u32, c)).collect(),
        }
    }
    fn len(&self) -> usize {
        self.len
    }
    fn get(&self, i: usize) -> &ColumnStatistics {
        assert!(i < self.len);
        self.map.get(&(i as u32)).unwrap_or(&UNKNOWN)
    }
    fn set(&mut self, i: usize, c: ColumnStatistics) {
        if is_unknown(&c) {
            self.map.remove(&(i as u32));
        } else {
            self.map.insert(i as u32, c);
        }
    }
    fn project(mut self, proj: &[usize]) -> Self {
        let mut taken: HashMap<u32, u32> = HashMap::new();
        let mut out = BTreeMap::new();
        for (j, &i) in proj.iter().enumerate() {
            assert!(i < self.len);
            let k = i as u32;
            if let Some(c) = self.map.remove(&k) {
                taken.insert(k, j as u32);
                out.insert(j as u32, c);
            } else if let Some(prev) = taken.get(&k) {
                let c = out[prev].clone();
                out.insert(j as u32, c);
            }
        }
        Self {
            len: proj.len(),
            map: out,
        }
    }
    fn for_each_known(&self, mut f: impl FnMut(usize, &ColumnStatistics)) {
        self.map.iter().for_each(|(i, c)| f(*i as usize, c))
    }
    fn map_known(
        mut self,
        mut f: impl FnMut(ColumnStatistics) -> ColumnStatistics,
    ) -> Self {
        self.map = self.map.into_iter().map(|(i, c)| (i, f(c))).collect();
        self
    }
    fn merge(&self, o: &Self) -> Self {
        let map = self
            .map
            .iter()
            .filter_map(|(i, a)| o.map.get(i).map(|b| (*i, merge_col(a, b))))
            .collect();
        Self { len: self.len, map }
    }
    fn concat(mut self, o: Self) -> Self {
        let off = self.len as u32;
        self.map
            .extend(o.map.into_iter().map(|(i, c)| (i + off, c)));
        self.len += o.len;
        self
    }
}

// --- 5. HashMap -------------------------------------------------------------

#[derive(Clone)]
struct Hash {
    len: usize,
    map: HashMap<u32, ColumnStatistics>,
}

impl ColStats for Hash {
    const NAME: &'static str = "hash_map";
    fn new_unknown(n: usize) -> Self {
        Self {
            len: n,
            map: HashMap::new(),
        }
    }
    fn from_dense(v: Vec<ColumnStatistics>) -> Self {
        let len = v.len();
        let map = v
            .into_iter()
            .enumerate()
            .filter(|(_, c)| !is_unknown(c))
            .map(|(i, c)| (i as u32, c))
            .collect();
        Self { len, map }
    }
    fn from_sparse(n: usize, v: Vec<(usize, ColumnStatistics)>) -> Self {
        Self {
            len: n,
            map: v.into_iter().map(|(i, c)| (i as u32, c)).collect(),
        }
    }
    fn len(&self) -> usize {
        self.len
    }
    fn get(&self, i: usize) -> &ColumnStatistics {
        assert!(i < self.len);
        self.map.get(&(i as u32)).unwrap_or(&UNKNOWN)
    }
    fn set(&mut self, i: usize, c: ColumnStatistics) {
        if is_unknown(&c) {
            self.map.remove(&(i as u32));
        } else {
            self.map.insert(i as u32, c);
        }
    }
    fn project(mut self, proj: &[usize]) -> Self {
        let mut taken: HashMap<u32, u32> = HashMap::new();
        let mut out = HashMap::with_capacity(proj.len().min(self.map.len()));
        for (j, &i) in proj.iter().enumerate() {
            assert!(i < self.len);
            let k = i as u32;
            if let Some(c) = self.map.remove(&k) {
                taken.insert(k, j as u32);
                out.insert(j as u32, c);
            } else if let Some(prev) = taken.get(&k) {
                let c = out[prev].clone();
                out.insert(j as u32, c);
            }
        }
        Self {
            len: proj.len(),
            map: out,
        }
    }
    /// Index order costs a sort, like any caller that needs ordered output.
    fn for_each_known(&self, mut f: impl FnMut(usize, &ColumnStatistics)) {
        let mut keys: Vec<_> = self.map.keys().copied().collect();
        keys.sort_unstable();
        for k in keys {
            f(k as usize, &self.map[&k])
        }
    }
    fn map_known(
        mut self,
        mut f: impl FnMut(ColumnStatistics) -> ColumnStatistics,
    ) -> Self {
        self.map = self.map.into_iter().map(|(i, c)| (i, f(c))).collect();
        self
    }
    fn merge(&self, o: &Self) -> Self {
        let map = self
            .map
            .iter()
            .filter_map(|(i, a)| o.map.get(i).map(|b| (*i, merge_col(a, b))))
            .collect();
        Self { len: self.len, map }
    }
    fn concat(mut self, o: Self) -> Self {
        let off = self.len as u32;
        self.map
            .extend(o.map.into_iter().map(|(i, c)| (i + off, c)));
        self.len += o.len;
        self
    }
}

// --- 6. ColumnStatisticsMap (the shipped type) ------------------------------

impl ColStats for ColumnStatisticsMap {
    const NAME: &'static str = "column_statistics_map";
    fn new_unknown(n: usize) -> Self {
        ColumnStatisticsMap::new_unknown(n)
    }
    fn from_dense(v: Vec<ColumnStatistics>) -> Self {
        v.into()
    }
    fn from_sparse(n: usize, v: Vec<(usize, ColumnStatistics)>) -> Self {
        Self::from_entries(n, v)
    }
    fn len(&self) -> usize {
        ColumnStatisticsMap::len(self)
    }
    fn get(&self, i: usize) -> &ColumnStatistics {
        &self[i]
    }
    fn set(&mut self, i: usize, c: ColumnStatistics) {
        ColumnStatisticsMap::set(self, i, c)
    }
    fn project(self, proj: &[usize]) -> Self {
        ColumnStatisticsMap::project(self, proj)
    }
    fn for_each_known(&self, mut f: impl FnMut(usize, &ColumnStatistics)) {
        self.iter_known().for_each(|(i, c)| f(i, c))
    }
    fn map_known(self, f: impl FnMut(ColumnStatistics) -> ColumnStatistics) -> Self {
        ColumnStatisticsMap::map_known(self, f)
    }
    fn for_each_slot(&self, f: impl FnMut(&ColumnStatistics)) {
        self.iter().for_each(f)
    }
    fn merge(&self, o: &Self) -> Self {
        // `merge_known_with` is crate-private. This walk does the same work.
        Self::from_entries(
            self.len(),
            self.iter_known().filter_map(|(i, a)| {
                o.get(i)
                    .filter(|b| **b != UNKNOWN)
                    .map(|b| (i, merge_col(a, b)))
            }),
        )
    }
    fn concat(mut self, o: Self) -> Self {
        self.append(o);
        self
    }
}

// ---------------------------------------------------------------------------
// Workload generation
// ---------------------------------------------------------------------------

fn known_col(i: usize) -> ColumnStatistics {
    ColumnStatistics {
        null_count: Precision::Exact(i % 7),
        max_value: Precision::Exact(ScalarValue::Int64(Some(i as i64 + 1000))),
        min_value: Precision::Exact(ScalarValue::Int64(Some(i as i64))),
        sum_value: Precision::Absent,
        distinct_count: Precision::Inexact(100),
        byte_size: Precision::Exact(8 * 1024),
    }
}

fn dense_known(w: usize) -> Vec<ColumnStatistics> {
    (0..w).map(known_col).collect()
}

/// Projection patterns, as `(name, indices)`.
fn patterns(w: usize, rng: &mut StdRng) -> Vec<(&'static str, Vec<usize>)> {
    let mut out = vec![
        ("one", vec![w / 2]),
        ("prefix_10pct", (0..(w / 10).max(1)).collect()),
        ("all", (0..w).collect()),
        ("all_reversed", (0..w).rev().collect()),
    ];
    let sparse = |frac: f64, rng: &mut StdRng| {
        let k = ((w as f64 * frac).ceil() as usize).max(1);
        let mut v: Vec<usize> = (0..w).collect();
        v.shuffle(rng);
        v.truncate(k);
        v
    };
    out.push(("random_1pct", sparse(0.01, rng)));
    out.push(("random_10pct", sparse(0.10, rng)));
    // Up to 10 clusters of 8 adjacent columns at random offsets.
    let mut clustered = vec![];
    for _ in 0..10 {
        let start = rng.random_range(0..w);
        clustered.extend(start..(start + 8).min(w));
    }
    clustered.dedup();
    out.push(("clustered_10x8", clustered));
    out.push(("strided_every_100", (0..w).step_by(100).collect()));
    out
}

/// Median nanoseconds per call of `f` over 5 runs of at least 20 ms each.
fn time<S>(setup: impl Fn() -> S, f: impl Fn(S)) -> f64 {
    let mut medians = vec![];
    for _ in 0..5 {
        let mut iters = 0u64;
        let mut spent = Duration::ZERO;
        while spent < Duration::from_millis(20) || iters < 3 {
            let s = setup();
            let t = Instant::now();
            f(s);
            spent += t.elapsed();
            iters += 1;
        }
        medians.push(spent.as_nanos() as f64 / iters as f64);
    }
    medians.sort_by(|a, b| a.partial_cmp(b).unwrap());
    medians[2]
}

/// Live heap bytes retained by the value that `make` returns.
fn retained<T>(make: impl FnOnce() -> T) -> isize {
    let before = live();
    let v = make();
    let after = live();
    drop(black_box(v));
    after - before
}

fn emit(layout: &str, op: &str, w: usize, pat: &str, ns: f64, bytes: isize) {
    println!("{layout},{op},{w},{pat},{ns:.0},{bytes}");
}

const N_FILES: usize = 16;

fn run<L: ColStats>(widths: &[usize]) {
    let name = L::NAME;
    for &w in widths {
        let mut rng = StdRng::seed_from_u64(42);
        let pats = patterns(w, &mut rng);
        let dense = dense_known(w);

        // --- low level, independent of projection ---
        let ns = time(|| (), |_| drop(black_box(L::new_unknown(w))));
        emit(
            name,
            "new_unknown",
            w,
            "-",
            ns,
            retained(|| L::new_unknown(w)),
        );

        let full = L::from_dense(dense.clone());
        let ns = time(|| dense.clone(), |d| drop(black_box(L::from_dense(d))));
        emit(
            name,
            "from_dense_full",
            w,
            "-",
            ns,
            retained(|| L::from_dense(dense.clone())),
        );

        let ns = time(|| (), |_| drop(black_box(full.clone())));
        emit(name, "clone_full", w, "-", ns, 0);

        let mut lookups: Vec<usize> = (0..1024).map(|_| rng.random_range(0..w)).collect();
        lookups.shuffle(&mut rng);
        let ns = time(
            || (),
            |_| {
                for &i in &lookups {
                    black_box(full.get(i));
                }
            },
        );
        emit(name, "get_x1024_full", w, "-", ns, 0);

        let unknown = L::new_unknown(w);
        let ns = time(
            || (),
            |_| {
                for &i in &lookups {
                    black_box(unknown.get(i));
                }
            },
        );
        emit(name, "get_x1024_unknown", w, "-", ns, 0);

        let ns = time(
            || (),
            |_| {
                let mut n = 0usize;
                full.for_each_known(|i, c| {
                    n += i + c.null_count.get_value().copied().unwrap_or(0)
                });
                black_box(n);
            },
        );
        emit(name, "iter_known_full", w, "-", ns, 0);

        let ns = time(
            || (),
            |_| {
                let mut n = 0usize;
                for i in 0..full.len() {
                    n += full.get(i).null_count.get_value().copied().unwrap_or(0);
                }
                black_box(n);
            },
        );
        emit(name, "iter_by_index_full", w, "-", ns, 0);

        let ns = time(
            || (),
            |_| {
                let mut n = 0usize;
                full.for_each_slot(|c| {
                    n += c.null_count.get_value().copied().unwrap_or(0)
                });
                black_box(n);
            },
        );
        emit(name, "iter_all_slots_full", w, "-", ns, 0);

        let ns = time(
            || full.clone(),
            |s| drop(black_box(s.map_known(|c| c.to_inexact()))),
        );
        emit(name, "to_inexact_full", w, "-", ns, 0);

        let ns = time(
            || full.clone(),
            |mut s| {
                for &i in lookups.iter().take(64) {
                    s.set(i, known_col(i + 1));
                }
                black_box(s);
            },
        );
        emit(name, "set_x64_full", w, "-", ns, 0);

        let ns = time(
            || (L::new_unknown(w), full.clone()),
            |(a, b)| drop(black_box(a.concat(b))),
        );
        emit(name, "concat_unknown_full", w, "-", ns, 0);

        for (pat, proj) in &pats {
            // --- low level, per projection ---
            let ns = time(|| full.clone(), |s| drop(black_box(s.project(proj))));
            let bytes = retained(|| full.clone().project(proj));
            emit(name, "project_full", w, pat, ns, bytes);

            let ns = time(|| L::new_unknown(w), |s| drop(black_box(s.project(proj))));
            emit(name, "project_unknown", w, pat, ns, 0);

            let mut sorted = proj.clone();
            sorted.sort_unstable();
            sorted.dedup();
            let sparse: Vec<_> = sorted.iter().map(|&i| (i, known_col(i))).collect();
            let s = L::from_sparse(w, sparse.clone());
            let ns = time(|| s.clone(), |s| drop(black_box(s.project(proj))));
            emit(
                name,
                "project_sparse_input",
                w,
                pat,
                ns,
                retained(|| s.clone()),
            );

            // --- higher level ---

            // Listing table scan of a source that fills every column
            // (Parquet footer stats): per file, build full stats, project to
            // the query columns, then merge all files.
            let ns = time(
                || (),
                |_| {
                    let mut acc: Option<L> = None;
                    for _ in 0..N_FILES {
                        let s = L::from_dense(dense.clone()).project(proj);
                        acc = Some(match acc {
                            None => s,
                            Some(a) => a.merge(&s),
                        });
                    }
                    black_box(acc);
                },
            );
            emit(name, "scan_full_source", w, pat, ns, 0);

            // Same scan, but the source fills only the projected columns.
            // Only a sparse layout lets a source skip the other slots.
            let ns = time(
                || (),
                |_| {
                    let mut acc: Option<L> = None;
                    for _ in 0..N_FILES {
                        let s = L::from_sparse(w, sparse.clone()).project(proj);
                        acc = Some(match acc {
                            None => s,
                            Some(a) => a.merge(&s),
                        });
                    }
                    black_box(acc);
                },
            );
            emit(name, "scan_projected_source", w, pat, ns, 0);

            // A source with no stats: unknown -> project -> limit-style
            // inexact pass -> a consumer reads every output column.
            let ns = time(
                || (),
                |_| {
                    let s = L::new_unknown(w)
                        .project(proj)
                        .map_known(|c| c.to_inexact());
                    let mut n = 0usize;
                    for i in 0..s.len() {
                        n += s.get(i).null_count.get_value().copied().unwrap_or(0);
                    }
                    black_box(n);
                },
            );
            emit(name, "plan_unknown_source", w, pat, ns, 0);
        }
        eprintln!("done {name} w={w}");
    }
}

fn main() {
    // Criterion passes `--bench`. This harness takes no arguments.
    let quick = std::env::var("LAYOUT_QUICK").is_ok();
    let widths: &[usize] = if quick {
        &[1, 100, 10_000]
    } else {
        &[1, 10, 100, 1_000, 10_000, 100_000]
    };
    eprintln!(
        "size_of ColumnStatistics = {}",
        size_of::<ColumnStatistics>()
    );
    println!("layout,op,width,pattern,ns,heap_bytes");
    run::<DenseVec>(widths);
    run::<DenseBoxed>(widths);
    run::<SortedVec>(widths);
    run::<BTree>(widths);
    run::<Hash>(widths);
    run::<ColumnStatisticsMap>(widths);
}
