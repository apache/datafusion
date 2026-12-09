// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion::execution::memory_pool::{MemoryPool, PeakRecordingPool};

/// `mi_option_purge_delay`, which `libmimalloc-sys` does not export.
#[cfg(all(
    feature = "mimalloc",
    not(feature = "snmalloc"),
    not(all(feature = "jemalloc", target_os = "linux"))
))]
const MI_OPTION_PURGE_DELAY: libmimalloc_sys::mi_option_t = 15;

/// Stops mimalloc or jemalloc from returning freed memory to the OS. Call it
/// first in each benchmark binary's `main`.
///
/// By default mimalloc purges freed memory after 1000 ms, which is close to the
/// duration of many benchmark iterations. Whether an
/// iteration then starts with memory the process already holds depends on how
/// long the work before it took. With interleaved runs, that includes the
/// iteration of the other process. Without purging, every iteration after the
/// first reuses the memory of the ones before it. jemalloc's `dirty_decay_ms`
/// (10 s by default) works the same way.
pub fn configure_allocator() {
    #[cfg(all(
        feature = "mimalloc",
        not(feature = "snmalloc"),
        not(all(feature = "jemalloc", target_os = "linux"))
    ))]
    {
        // SAFETY: mimalloc options can be set at any time. `-1` means never purge.
        unsafe { libmimalloc_sys::mi_option_set(MI_OPTION_PURGE_DELAY, -1) };
    }
    #[cfg(all(feature = "jemalloc", target_os = "linux", not(feature = "snmalloc")))]
    disable_jemalloc_purging();
}

/// Sets jemalloc's `dirty_decay_ms` to `-1`, which means never purge. Pages only
/// become muzzy through dirty decay, so `muzzy_decay_ms` needs no change.
///
/// Each arena copies `arenas.dirty_decay_ms` when it is created, so the arenas
/// that already exist, such as those of the tokio workers, are set one by one.
#[cfg(all(feature = "jemalloc", target_os = "linux", not(feature = "snmalloc")))]
fn disable_jemalloc_purging() {
    use std::ffi::CString;
    use std::ptr::null_mut;
    use tikv_jemalloc_sys::mallctl;

    let never_purge = |name: &str| {
        let name = CString::new(name).expect("no NUL in the name");
        let mut never: isize = -1;
        // SAFETY: `dirty_decay_ms` is an `ssize_t`.
        unsafe {
            mallctl(
                name.as_ptr(),
                null_mut(),
                null_mut(),
                (&raw mut never).cast(),
                size_of::<isize>(),
            )
        }
    };
    let ret = never_purge("arenas.dirty_decay_ms");
    assert_eq!(ret, 0, "failed to set jemalloc arenas.dirty_decay_ms");
    let mut narenas: u32 = 0;
    let mut len = size_of::<u32>();
    // SAFETY: `arenas.narenas` is an `unsigned`.
    let ret = unsafe {
        mallctl(
            c"arenas.narenas".as_ptr(),
            (&raw mut narenas).cast(),
            &raw mut len,
            null_mut(),
            0,
        )
    };
    assert_eq!(ret, 0, "failed to read jemalloc arenas.narenas");
    for i in 0..narenas {
        // Fails for arenas that are not created yet, which start from the default.
        never_purge(&format!("arena.{i}.dirty_decay_ms"));
    }
}

/// Print Peak RSS, Peak Commit, Page Faults based on mimalloc api, followed by
/// the peak reservation of `memory_pool` when a memory limit was configured.
pub fn print_memory_stats(memory_pool: &dyn MemoryPool) {
    print_allocator_stats();
    print_pool_stats(memory_pool);
}

/// Print the peak reservation `memory_pool` has seen.
///
/// Prints nothing when the benchmark ran without a memory limit, since no
/// [`PeakRecordingPool`] was installed to record. Comparing this against the
/// peak RSS above shows how much of a run's memory the pool actually accounted
/// for — DataFusion only tracks the "large" allocations that scale with input
/// size, so the two are expected to differ.
fn print_pool_stats(memory_pool: &dyn MemoryPool) {
    if let Some(recorder) = PeakRecordingPool::from_pool(memory_pool) {
        println!(
            "Peak pool reserved: {}",
            datafusion_common::human_readable_size(recorder.max_reserved())
        );
    }
}

fn print_allocator_stats() {
    #[cfg(all(feature = "mimalloc", feature = "mimalloc_extended"))]
    {
        use datafusion_common::human_readable_size;
        let mut peak_rss = 0;
        let mut peak_commit = 0;
        let mut page_faults = 0;
        unsafe {
            libmimalloc_sys::mi_process_info(
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &raw mut peak_rss,
                std::ptr::null_mut(),
                &raw mut peak_commit,
                &raw mut page_faults,
            );
        }

        // When modifying this output format, make sure to update the corresponding
        // parsers in `mem_profile.rs`, specifically `parse_vm_line` and `parse_query_time`,
        // to keep the log output and parser logic in sync.
        println!(
            "Peak RSS: {}, Peak Commit: {}, Page Faults: {}",
            if peak_rss == 0 {
                "N/A".to_string()
            } else {
                human_readable_size(peak_rss)
            },
            if peak_commit == 0 {
                "N/A".to_string()
            } else {
                human_readable_size(peak_commit)
            },
            page_faults
        );
    }
}

#[cfg(test)]
mod tests {
    #[cfg(all(
        feature = "mimalloc",
        not(feature = "snmalloc"),
        not(all(feature = "jemalloc", target_os = "linux"))
    ))]
    #[test]
    fn configure_allocator_disables_purging() {
        // SAFETY: reading a mimalloc option has no preconditions.
        let purge_delay =
            || unsafe { libmimalloc_sys::mi_option_get(super::MI_OPTION_PURGE_DELAY) };
        // The mimalloc default. This ties the index to `purge_delay`.
        assert_eq!(purge_delay(), 1000);
        super::configure_allocator();
        assert_eq!(purge_delay(), -1);
    }

    #[cfg(all(feature = "jemalloc", target_os = "linux", not(feature = "snmalloc")))]
    #[test]
    fn configure_allocator_disables_jemalloc_purging() {
        let decay = |name: &std::ffi::CStr| {
            let mut value: isize = 0;
            let mut len = size_of::<isize>();
            // SAFETY: the decay times are `ssize_t` values.
            let ret = unsafe {
                tikv_jemalloc_sys::mallctl(
                    name.as_ptr(),
                    (&raw mut value).cast(),
                    &raw mut len,
                    std::ptr::null_mut(),
                    0,
                )
            };
            assert_eq!(ret, 0);
            value
        };
        // The jemalloc default.
        assert_eq!(decay(c"arenas.dirty_decay_ms"), 10_000);
        super::configure_allocator();
        assert_eq!(decay(c"arenas.dirty_decay_ms"), -1);
        assert_eq!(decay(c"arena.0.dirty_decay_ms"), -1);
    }
}
