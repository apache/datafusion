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

//! Heap use of [`Statistics`] for wide schemas.
//!
//! The statistics of a column without stored entries cost no heap. These
//! tests check that each operation keeps that true for a 100k column schema,
//! where one dense unknown entry per column would take about 28 MB.
//!
//! The counting allocator keeps its counters per thread, so tests that run in
//! parallel do not see each other's allocations.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use arrow::datatypes::{DataType, Field, Schema};
use datafusion_common::stats::Precision;
use datafusion_common::{ColumnStatistics, ScalarValue, Statistics};

struct Counting;

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

fn record(delta: isize) {
    // `try_with` fails only while the thread shuts down.
    let _ = LIVE.try_with(|live| {
        let now = live.get() + delta;
        live.set(now);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(now)));
    });
}

// SAFETY: every call forwards to `System` with the same arguments. Counting
// does not touch the memory.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        record(-(layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record(new_size as isize - layout.size() as isize);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// Heap use of one call to `f`.
struct Usage {
    /// Bytes still allocated when `f` returns, which its result holds.
    retained: isize,
    /// The most bytes allocated at once while `f` ran.
    peak: isize,
}

fn measure<T>(f: impl FnOnce() -> T) -> (T, Usage) {
    let start = LIVE.with(Cell::get);
    PEAK.with(|peak| peak.set(start));
    let value = f();
    let usage = Usage {
        retained: LIVE.with(Cell::get) - start,
        peak: PEAK.with(Cell::get) - start,
    };
    (value, usage)
}

const WIDTH: usize = 100_000;

fn wide_schema() -> Schema {
    Schema::new(
        (0..WIDTH)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
            .collect::<Vec<_>>(),
    )
}

fn known(i: usize) -> ColumnStatistics {
    ColumnStatistics::new_unknown()
        .with_null_count(Precision::Exact(i))
        .with_min_value(Precision::Exact(ScalarValue::Int64(Some(i as i64))))
}

#[test]
fn new_unknown_allocates_nothing() {
    let schema = wide_schema();
    let (stats, usage) = measure(|| Statistics::new_unknown(&schema));
    assert_eq!(stats.column_statistics.len(), WIDTH);
    assert_eq!((usage.retained, usage.peak), (0, 0));
}

#[test]
fn unknown_pipeline_allocates_nothing() {
    let schema = wide_schema();
    let stats = Statistics::new_unknown(&schema);
    let projection = vec![WIDTH - 1, 3, 3];
    let (merged, usage) = measure(|| {
        let files = vec![stats.clone(); 16];
        let merged = Statistics::try_merge_iter(&files, &schema).unwrap();
        merged
            .to_inexact()
            .with_fetch(Some(10), 0, 1)
            .unwrap()
            .project(Some(&projection))
    });
    assert_eq!(merged.column_statistics.len(), 3);
    assert_eq!(merged.column_statistics[0], ColumnStatistics::new_unknown());
    // Only the `Vec` of 16 `Statistics` headers allocates.
    let headers = 16 * size_of::<Statistics>() as isize;
    assert_eq!((usage.retained, usage.peak), (0, headers));
}

#[test]
fn projection_retains_only_projected_columns() {
    let mut stats = Statistics::new_unknown(&wide_schema());
    for i in [10, 20, 30] {
        stats.column_statistics.set(i, known(i));
    }
    let projection = vec![20, 5];
    let (projected, usage) = measure(|| stats.clone().project(Some(&projection)));
    assert_eq!(projected.column_statistics[0], known(20));
    assert_eq!(
        projected.column_statistics[1],
        ColumnStatistics::new_unknown()
    );
    // `Int64` statistics own no heap, so every allocation is an entry list or
    // projection scratch space, independent of `WIDTH`.
    let entry = size_of::<(usize, ColumnStatistics)>() as isize;
    let scratch = 3 * size_of::<usize>() as isize;
    // The result reserves one entry per projected column, up to the 3 stored.
    assert_eq!(usage.retained, 2 * entry);
    // The clone (3 entries), the result and the scratch space are live at once.
    assert_eq!(usage.peak, 3 * entry + 2 * entry + scratch);
}
