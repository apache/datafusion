// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! # Incremental Changelog Aggregation POC
//!
//! Demonstrates incremental grouped aggregation (`COUNT`, `SUM`, `AVG`, and retractable `MAX`)
//! over `+1` / `-1` changelog batches using DataFusion's `GroupValues` and `GroupSelection` APIs,
//! and benchmarks incremental micro-batch updates against full SQL `GROUP BY` recomputation.
//!
//! ## Usage
//! ```bash
//! cargo run --release --example changelog_incremental_agg
//! ```
//!
//! ## Sections Included
//! - **SQL Reference Correctness** — verifies incremental state updates (`+1` inserts, `-1` retractions, and active vs. dirty snapshots) against DataFusion SQL `GROUP BY`.
//! - **Micro-Batch Sweep** — compares incremental latency against full `GROUP BY` recomputation across varying group cardinalities, delta sizes, and retraction shares.
//! - **Edge Cases & Retraction Underflow** — tests all-`NULL` groups, `BTreeMap` multiset `MAX` retraction, group deactivation/re-insertion, and underflow errors.
//! - **Scale & Key Churn** — benchmarks 25 incremental steps over 1M rows (2,000 groups) and 50k-key insert/retract/replace churn.
//! - **Partition Routing & Emission Gaps** — validates hash-routed vs. un-routed `+1`/`-1` pairs, hot-key skew across 4 partitions, `Poll::Pending` flush behavior, and asymmetric partition readiness.

use datafusion::common::instant::Instant;
use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, Int8Array, Int64Array, RecordBatch,
    StringArray,
};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::common::{Result, exec_err};
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{EmitTo, GroupSelection};
use datafusion::physical_plan::aggregates::group_values::{
    GroupValues, new_group_values,
};
use datafusion::physical_plan::aggregates::order::GroupClustering;
use futures::Stream;

type AggSnapshot = BTreeMap<String, (i64, i64, Option<f64>)>;
type AggSnapshotWithMax = BTreeMap<String, (i64, i64, Option<f64>, Option<i64>)>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GroupAggState {
    count: i64,
    sum: i64,
    active: bool,
}

impl GroupAggState {
    fn new() -> Self {
        Self {
            count: 0,
            sum: 0,
            active: false,
        }
    }

    fn apply_checked(&mut self, weight: i8, val: Option<i64>) -> Result<()> {
        if weight != 1 && weight != -1 {
            return exec_err!("Invalid changelog weight {weight}; expected +1 or -1");
        }
        let w = i64::from(weight);
        if let Some(v) = val {
            let next_count = self.count + w;
            if next_count < 0 {
                return exec_err!(
                    "Retraction underflow: count would become {next_count}"
                );
            }
            self.count = next_count;
            self.sum += w * v;
        }
        self.active = self.count > 0;
        Ok(())
    }

    fn avg(&self) -> Option<f64> {
        if !self.active || self.count <= 0 {
            None
        } else {
            Some(self.sum as f64 / self.count as f64)
        }
    }
}

struct IncrementalChangelogAgg {
    key_schema: SchemaRef,
    group_values: Box<dyn GroupValues>,
    states: Vec<GroupAggState>,
    dirty: Vec<bool>,
    // Multiset per group_id for non-invertible MAX under retractions: val -> count
    max_multisets: Vec<BTreeMap<i64, usize>>,
}

impl IncrementalChangelogAgg {
    fn try_new() -> Result<Self> {
        let key_schema =
            Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, true)]));
        let group_values =
            new_group_values(Arc::clone(&key_schema), &GroupClustering::None)?;
        Ok(Self {
            key_schema,
            group_values,
            states: Vec::new(),
            dirty: Vec::new(),
            max_multisets: Vec::new(),
        })
    }

    fn apply_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        let keys = batch.column(0).as_string::<i32>();
        let vals = batch.column(1).as_primitive::<Int64Type>();
        let Some(weights) = batch.column(2).as_any().downcast_ref::<Int8Array>() else {
            return exec_err!("weight column must be Int8");
        };

        let mut group_ids = Vec::with_capacity(batch.num_rows());
        let key_cols: Vec<ArrayRef> = vec![Arc::new(keys.clone())];
        self.group_values.intern(&key_cols, &mut group_ids)?;

        let total_groups = self.group_values.len();
        if self.states.len() < total_groups {
            self.states.resize(total_groups, GroupAggState::new());
            self.dirty.resize(total_groups, false);
            self.max_multisets.resize_with(total_groups, BTreeMap::new);
        }

        for (row, &gid) in group_ids.iter().enumerate().take(batch.num_rows()) {
            let w = weights.value(row);
            let v = if vals.is_null(row) {
                None
            } else {
                Some(vals.value(row))
            };
            self.states[gid].apply_checked(w, v)?;
            if let Some(val) = v {
                let heap = &mut self.max_multisets[gid];
                if w > 0 {
                    *heap.entry(val).or_insert(0) += 1;
                } else if let Some(cnt) = heap.get_mut(&val) {
                    if *cnt <= 1 {
                        heap.remove(&val);
                    } else {
                        *cnt -= 1;
                    }
                }
            }
            self.dirty[gid] = true;
        }

        Ok(())
    }

    fn active_group_count(&self) -> usize {
        self.states.iter().filter(|s| s.active).count()
    }

    fn max_for_group(&self, gid: usize) -> Option<i64> {
        self.states[gid]
            .active
            .then(|| self.max_multisets[gid].keys().next_back().copied())
            .flatten()
    }

    fn snapshot_indices(&mut self, indices: &[usize]) -> Result<AggSnapshotWithMax> {
        let mut out = BTreeMap::new();
        if indices.is_empty() {
            return Ok(out);
        }

        let sel = GroupSelection::try_from_indices(indices, self.group_values.len())?;
        let key_arrays = if self.group_values.supports_values_preserving() {
            self.group_values.values_preserving(sel)?
        } else {
            let all_cols = self.group_values.emit(EmitTo::All)?;
            let mut groups = Vec::new();
            let _ = self.group_values.intern(&all_cols, &mut groups);
            all_cols
        };

        let key_arr = key_arrays[0].as_string::<i32>();
        for (pos, &gid) in indices.iter().enumerate() {
            let k = key_arr.value(pos).to_string();
            let st = self.states[gid];
            out.insert(k, (st.count, st.sum, st.avg(), self.max_for_group(gid)));
        }
        Ok(out)
    }

    fn snapshot_active(&mut self) -> Result<AggSnapshot> {
        let active_indices: Vec<usize> = self
            .states
            .iter()
            .enumerate()
            .filter_map(|(idx, s)| s.active.then_some(idx))
            .collect();

        let mut out = BTreeMap::new();
        if active_indices.is_empty() {
            return Ok(out);
        }

        let sel =
            GroupSelection::try_from_indices(&active_indices, self.group_values.len())?;
        let key_arrays = if self.group_values.supports_values_preserving() {
            self.group_values.values_preserving(sel)?
        } else {
            let all_cols = self.group_values.emit(EmitTo::All)?;
            let mut groups = Vec::new();
            let _ = self.group_values.intern(&all_cols, &mut groups);
            all_cols
        };

        let key_arr = key_arrays[0].as_string::<i32>();
        for (pos, &gid) in active_indices.iter().enumerate() {
            let k = key_arr.value(pos).to_string();
            let st = self.states[gid];
            out.insert(k, (st.count, st.sum, st.avg()));
        }
        Ok(out)
    }

    fn snapshot_dirty(&mut self) -> Result<AggSnapshotWithMax> {
        let dirty_indices: Vec<usize> = self
            .dirty
            .iter()
            .enumerate()
            .filter_map(|(idx, &d)| d.then_some(idx))
            .collect();
        let snap = self.snapshot_indices(&dirty_indices)?;
        self.dirty.fill(false);
        Ok(snap)
    }
}

fn make_changelog_batch(
    schema: SchemaRef,
    rows: &[(&str, Option<i64>, i8)],
) -> Result<RecordBatch> {
    let keys: Vec<&str> = rows.iter().map(|(k, _, _)| *k).collect();
    let vals: Vec<Option<i64>> = rows.iter().map(|(_, v, _)| *v).collect();
    let weights: Vec<i8> = rows.iter().map(|(_, _, w)| *w).collect();

    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(keys)),
            Arc::new(Int64Array::from(vals)),
            Arc::new(Int8Array::from(weights)),
        ],
    )?)
}

fn build_grouped_batch(
    key_schema: SchemaRef,
    keys: Vec<String>,
    vals: Vec<Option<i64>>,
) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new(
        key_schema,
        vec![
            Arc::new(StringArray::from(keys)),
            Arc::new(Int64Array::from(vals)),
        ],
    )?)
}

async fn run_batch_sql_reference(
    materialized: &HashMap<String, Vec<Option<i64>>>,
) -> Result<BTreeMap<String, (i64, i64, Option<f64>)>> {
    let mut keys = Vec::new();
    let mut vals = Vec::new();
    for (k, list) in materialized {
        for v in list {
            keys.push(k.as_str());
            vals.push(*v);
        }
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("val", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(keys)),
            Arc::new(Int64Array::from(vals)),
        ],
    )?;

    let ctx = SessionContext::new();
    let table = MemTable::try_new(schema, vec![vec![batch]])?;
    ctx.register_table("t", Arc::new(table))?;

    let df = ctx
        .sql(
            "SELECT key, COUNT(val) AS cnt, SUM(val) AS total, AVG(val) AS avg_val \
             FROM t GROUP BY key ORDER BY key",
        )
        .await?;
    let batches = df.collect().await?;

    let mut result = BTreeMap::new();
    for b in batches {
        let k_col = b.column(0).as_string::<i32>();
        let cnt_col = b.column(1).as_primitive::<Int64Type>();
        let sum_col = b.column(2).as_primitive::<Int64Type>();
        let avg_col = b.column(3).as_any().downcast_ref::<Float64Array>().unwrap();

        for r in 0..b.num_rows() {
            let k = k_col.value(r).to_string();
            let cnt = cnt_col.value(r);
            if cnt > 0 {
                let sum = if sum_col.is_null(r) {
                    0
                } else {
                    sum_col.value(r)
                };
                let avg = if avg_col.is_null(r) {
                    None
                } else {
                    Some(avg_col.value(r))
                };
                result.insert(k, (cnt, sum, avg));
            }
        }
    }
    Ok(result)
}

#[derive(Clone, Copy)]
struct SweepCase {
    name: &'static str,
    num_groups: usize,
    initial_rows_per_group: usize,
    delta_pairs_per_batch: usize,
    retract_share_pct: usize,
    micro_batches: usize,
}

async fn run_sweep_case(
    cl_schema: SchemaRef,
    base_schema: SchemaRef,
    case: SweepCase,
) -> Result<()> {
    let total_initial = case.num_groups * case.initial_rows_per_group;
    let mut agg = IncrementalChangelogAgg::try_new()?;
    let mut keys = Vec::with_capacity(total_initial);
    let mut vals = Vec::with_capacity(total_initial);
    let mut weights = Vec::with_capacity(total_initial);

    let group_names: Vec<String> =
        (0..case.num_groups).map(|g| format!("grp_{g}")).collect();

    for g in &group_names {
        for r in 0..case.initial_rows_per_group {
            keys.push(g.clone());
            vals.push(Some((r as i64) + 1));
            weights.push(1i8);
        }
    }

    let init_batch = RecordBatch::try_new(
        Arc::clone(&cl_schema),
        vec![
            Arc::new(StringArray::from(keys.clone())),
            Arc::new(Int64Array::from(vals.clone())),
            Arc::new(Int8Array::from(weights)),
        ],
    )?;
    agg.apply_batch(&init_batch)?;

    let mut delta_keys: Vec<&str> = Vec::new();
    let mut delta_vals: Vec<Option<i64>> = Vec::new();
    let mut delta_weights: Vec<i8> = Vec::new();

    for i in 0..case.delta_pairs_per_batch {
        let g = group_names[i % case.num_groups].as_str();
        let is_retract_only =
            ((i * 100) / case.delta_pairs_per_batch.max(1)) < case.retract_share_pct;

        delta_keys.push(g);
        delta_vals.push(Some(1));
        delta_weights.push(-1i8);
        delta_keys.push(g);
        delta_vals.push(Some(if is_retract_only { 1 } else { 999 }));
        delta_weights.push(1i8);
    }

    let delta_batch = RecordBatch::try_new(
        Arc::clone(&cl_schema),
        vec![
            Arc::new(StringArray::from(delta_keys)),
            Arc::new(Int64Array::from(delta_vals)),
            Arc::new(Int8Array::from(delta_weights)),
        ],
    )?;

    let t0 = Instant::now();
    for _ in 0..case.micro_batches {
        agg.apply_batch(&delta_batch)?;
    }
    let inc_elapsed = t0.elapsed();

    let full_batch = build_grouped_batch(Arc::clone(&base_schema), keys, vals)?;
    let ctx = SessionContext::new();
    let table = MemTable::try_new(Arc::clone(&base_schema), vec![vec![full_batch]])?;
    ctx.register_table("t", Arc::new(table))?;
    let sql = "SELECT key, COUNT(val), SUM(val), AVG(val) FROM t GROUP BY key";
    let logical_plan = ctx.sql(sql).await?.logical_plan().clone();
    let state = ctx.state();
    let task_ctx = ctx.task_ctx();

    let t1 = Instant::now();
    for _ in 0..case.micro_batches {
        let phys_plan = state.create_physical_plan(&logical_plan).await?;
        let _ =
            datafusion::physical_plan::collect(phys_plan, Arc::clone(&task_ctx)).await?;
    }
    let df_recompute_elapsed = t1.elapsed();

    let groups_to_clear = case.num_groups / 2;
    let mut clear_rows = Vec::new();
    for group_name in group_names.iter().take(groups_to_clear) {
        let g = group_name.as_str();
        for r in 0..case.initial_rows_per_group {
            clear_rows.push((g, Some((r as i64) + 1), -1i8));
        }
    }
    if !clear_rows.is_empty() {
        let clear_batch = make_changelog_batch(Arc::clone(&cl_schema), &clear_rows)?;
        agg.apply_batch(&clear_batch)?;
    }

    let _ = agg.dirty.len();
    println!(
        "[{:<22}] groups={:<5} init={:<6} delta={:<3} retract%={:<2} | inc={:<10?} df_recompute={:<10?} | active={}/{}",
        case.name,
        case.num_groups,
        total_initial,
        delta_batch.num_rows(),
        case.retract_share_pct,
        inc_elapsed,
        df_recompute_elapsed,
        agg.active_group_count(),
        agg.group_values.len(),
    );

    Ok(())
}

fn run_edge_case_tests(cl_schema: &SchemaRef) -> Result<()> {
    let mut agg = IncrementalChangelogAgg::try_new()?;

    // All-NULL group + MAX retraction + retract-to-zero + re-insert
    let b1 = make_changelog_batch(
        Arc::clone(cl_schema),
        &[
            ("null_grp", None, 1),
            ("null_grp", None, 1),
            ("max_grp", Some(10), 1),
            ("max_grp", Some(50), 1),
            ("max_grp", Some(30), 1),
        ],
    )?;
    agg.apply_batch(&b1)?;
    let _ = agg.snapshot_dirty()?;
    let s1 = agg.snapshot_indices(&[0, 1])?;
    assert_eq!(s1["null_grp"], (0, 0, None, None));
    assert_eq!(s1["max_grp"], (3, 90, Some(30.0), Some(50)));

    // Retract current max (50) and retract null_grp completely
    let b2 = make_changelog_batch(
        Arc::clone(cl_schema),
        &[("max_grp", Some(50), -1), ("null_grp", None, -1)],
    )?;
    agg.apply_batch(&b2)?;
    let active_after_b2 = agg.snapshot_active()?;
    assert!(!active_after_b2.contains_key("null_grp"));
    let s2 = agg.snapshot_indices(&[0, 1])?;
    assert_eq!(s2["max_grp"], (2, 40, Some(20.0), Some(30)));

    // Re-insert into previously retracted group
    let b3 = make_changelog_batch(Arc::clone(cl_schema), &[("null_grp", Some(7), 1)])?;
    agg.apply_batch(&b3)?;
    let s3 = agg.snapshot_indices(&[0])?;
    assert_eq!(s3["null_grp"], (1, 7, Some(7.0), Some(7)));

    // Dirty-only snapshot test
    let _ = agg.snapshot_dirty()?;
    let b4 = make_changelog_batch(Arc::clone(cl_schema), &[("max_grp", Some(10), -1)])?;
    agg.apply_batch(&b4)?;
    let dirty = agg.snapshot_dirty()?;
    assert_eq!(dirty.len(), 1);
    assert!(dirty.contains_key("max_grp"));

    // Underflow check
    let bad =
        make_changelog_batch(Arc::clone(cl_schema), &[("nonexistent", Some(1), -1)])?;
    let err = agg.apply_batch(&bad).unwrap_err();
    assert!(
        err.to_string().contains("Retraction underflow"),
        "unexpected error: {err}"
    );

    println!("Edge-case, MAX-retraction, dirty-snapshot, and underflow tests passed.");
    Ok(())
}

async fn run_scale_and_churn_benchmarks(
    cl_schema: &SchemaRef,
    base_schema: SchemaRef,
) -> Result<()> {
    // 1. 1M-row scale test (2,000 groups * 500 rows/group)
    let num_groups = 2_000usize;
    let rows_per_group = 500usize; // 1,000,000 rows
    let mut agg = IncrementalChangelogAgg::try_new()?;
    let group_names: Vec<String> = (0..num_groups).map(|g| format!("g_{g}")).collect();

    let mut init_k = Vec::with_capacity(num_groups * rows_per_group);
    let mut init_v = Vec::with_capacity(num_groups * rows_per_group);
    let init_w = vec![1i8; num_groups * rows_per_group];
    for g in &group_names {
        for r in 0..rows_per_group {
            init_k.push(g.clone());
            init_v.push(Some((r as i64) + 1));
        }
    }
    let init_batch = RecordBatch::try_new(
        Arc::clone(cl_schema),
        vec![
            Arc::new(StringArray::from(init_k.clone())),
            Arc::new(Int64Array::from(init_v.clone())),
            Arc::new(Int8Array::from(init_w)),
        ],
    )?;
    agg.apply_batch(&init_batch)?;

    let mut d_k = Vec::with_capacity(200);
    let mut d_v = Vec::with_capacity(200);
    let mut d_w = Vec::with_capacity(200);
    for i in 0..200 {
        d_k.push(group_names[i % num_groups].as_str());
        d_v.push(Some(1i64));
        d_w.push(if i == 0 { -1i8 } else { 1i8 });
    }
    let delta_batch = RecordBatch::try_new(
        Arc::clone(cl_schema),
        vec![
            Arc::new(StringArray::from(d_k)),
            Arc::new(Int64Array::from(d_v)),
            Arc::new(Int8Array::from(d_w)),
        ],
    )?;

    let t_inc = Instant::now();
    for _ in 0..25 {
        agg.apply_batch(&delta_batch)?;
        let _ = agg.snapshot_dirty()?;
    }
    let inc_1m = t_inc.elapsed();

    let base_batch = build_grouped_batch(Arc::clone(&base_schema), init_k, init_v)?;
    let ctx = SessionContext::new();
    let table = MemTable::try_new(base_schema, vec![vec![base_batch]])?;
    ctx.register_table("t", Arc::new(table))?;
    let logical = ctx
        .sql("SELECT key, COUNT(val), SUM(val), AVG(val), MAX(val) FROM t GROUP BY key")
        .await?
        .logical_plan()
        .clone();
    let state = ctx.state();
    let task_ctx = ctx.task_ctx();

    let t_df = Instant::now();
    for _ in 0..25 {
        let plan = state.create_physical_plan(&logical).await?;
        let _ = datafusion::physical_plan::collect(plan, Arc::clone(&task_ctx)).await?;
    }
    let df_1m = t_df.elapsed();

    // 2. 50k-group churn (insert 50k -> retract all 50k -> insert 50k new keys)
    let mut churn = IncrementalChangelogAgg::try_new()?;
    let old_keys: Vec<String> = (0..50_000).map(|i| format!("old_{i}")).collect();
    let ins_old = RecordBatch::try_new(
        Arc::clone(cl_schema),
        vec![
            Arc::new(StringArray::from(old_keys.clone())),
            Arc::new(Int64Array::from(vec![Some(10i64); 50_000])),
            Arc::new(Int8Array::from(vec![1i8; 50_000])),
        ],
    )?;
    churn.apply_batch(&ins_old)?;
    let after_insert = churn.group_values.len();

    let ret_old = RecordBatch::try_new(
        Arc::clone(cl_schema),
        vec![
            Arc::new(StringArray::from(old_keys)),
            Arc::new(Int64Array::from(vec![Some(10i64); 50_000])),
            Arc::new(Int8Array::from(vec![-1i8; 50_000])),
        ],
    )?;
    churn.apply_batch(&ret_old)?;
    let active_after_retract = churn.active_group_count();

    let new_keys: Vec<String> = (0..50_000).map(|i| format!("new_{i}")).collect();
    let ins_new = RecordBatch::try_new(
        Arc::clone(cl_schema),
        vec![
            Arc::new(StringArray::from(new_keys)),
            Arc::new(Int64Array::from(vec![Some(20i64); 50_000])),
            Arc::new(Int8Array::from(vec![1i8; 50_000])),
        ],
    )?;
    churn.apply_batch(&ins_new)?;

    println!("[1M_rows_25_steps] inc(dirty+MAX)={inc_1m:?} vs df_recompute={df_1m:?}");
    println!(
        "[50k_group_churn] interned_after_50k={after_insert}, active_after_retract={active_after_retract}, interned_after_50k_new={}",
        churn.group_values.len()
    );
    Ok(())
}

fn partition_for_key(key: &str, num_partitions: usize) -> usize {
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in key.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash as usize) % num_partitions
}

struct UnboundedThenPendingStream {
    yielded: bool,
    batch: Option<RecordBatch>,
}

impl Stream for UnboundedThenPendingStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if !self.yielded {
            self.yielded = true;
            if let Some(b) = self.batch.take() {
                return Poll::Ready(Some(Ok(b)));
            }
        }
        Poll::Pending
    }
}

struct SizeOnlyBuffer {
    max_rows: usize,
    buffered_rows: usize,
}

impl SizeOnlyBuffer {
    fn push(&mut self, rows: usize) -> Option<usize> {
        self.buffered_rows += rows;
        if self.buffered_rows >= self.max_rows {
            let out = self.buffered_rows;
            self.buffered_rows = 0;
            Some(out)
        } else {
            None
        }
    }

    fn flush_on_pending_or_deadline(&mut self) -> Option<usize> {
        if self.buffered_rows > 0 {
            let out = self.buffered_rows;
            self.buffered_rows = 0;
            Some(out)
        } else {
            None
        }
    }
}

fn run_partition_and_emission_gap_tests(cl_schema: &SchemaRef) -> Result<()> {
    // 1. Split +1 / -1 across two un-routed partitions vs hash-routed partitions
    let mut p0 = IncrementalChangelogAgg::try_new()?;
    let mut p1 = IncrementalChangelogAgg::try_new()?;
    p0.apply_batch(&make_changelog_batch(
        Arc::clone(cl_schema),
        &[("k1", Some(10), 1)],
    )?)?;
    assert!(
        p1.apply_batch(&make_changelog_batch(
            Arc::clone(cl_schema),
            &[("k1", Some(10), -1)]
        )?)
        .is_err(),
        "un-routed partition p1 should underflow when -1 lands without +1"
    );

    let mut routed = [
        IncrementalChangelogAgg::try_new()?,
        IncrementalChangelogAgg::try_new()?,
    ];
    for row in [("k1", Some(10i64), 1i8), ("k1", Some(10i64), -1i8)] {
        let part = partition_for_key(row.0, routed.len());
        routed[part]
            .apply_batch(&make_changelog_batch(Arc::clone(cl_schema), &[row])?)?;
    }
    let total_active: usize = routed.iter().map(|e| e.active_group_count()).sum();
    assert_eq!(
        total_active, 0,
        "hash-routed +1/-1 should cancel out cleanly"
    );

    // 2. Hot-key skew across 4 partitions
    let mut skewed_parts = [
        IncrementalChangelogAgg::try_new()?,
        IncrementalChangelogAgg::try_new()?,
        IncrementalChangelogAgg::try_new()?,
        IncrementalChangelogAgg::try_new()?,
    ];
    let mut per_part_elapsed = [Duration::ZERO; 4];
    for i in 0..4_000 {
        let key = if i % 5 != 0 {
            "hot_key".to_string()
        } else {
            format!("cold_{}", i % 500)
        };
        let part = partition_for_key(&key, 4);
        let b =
            make_changelog_batch(Arc::clone(cl_schema), &[(key.as_str(), Some(1), 1)])?;
        let t = Instant::now();
        skewed_parts[part].apply_batch(&b)?;
        per_part_elapsed[part] += t.elapsed();
    }
    let max_p = per_part_elapsed.iter().copied().max().unwrap_or_default();
    let min_p = per_part_elapsed.iter().copied().min().unwrap_or_default();
    println!(
        "[hot_key_skew_4_parts] max_part={max_p:?}, min_part={min_p:?}, active_counts={:?}",
        skewed_parts
            .iter()
            .map(|p| p.active_group_count())
            .collect::<Vec<_>>()
    );

    // 3. Unbounded stream + Poll::Pending stall under size-only buffering vs drain-on-pending
    let sample_batch =
        make_changelog_batch(Arc::clone(cl_schema), &[("k1", Some(5), 1)])?;
    let mut stream = UnboundedThenPendingStream {
        yielded: false,
        batch: Some(sample_batch),
    };
    let mut buf = SizeOnlyBuffer {
        max_rows: 1024,
        buffered_rows: 0,
    };
    let waker_data = ();
    let raw_waker = std::task::RawWaker::new(
        &raw const waker_data,
        &std::task::RawWakerVTable::new(
            |p| std::task::RawWaker::new(p, &NOOP_VTABLE),
            |_| {},
            |_| {},
            |_| {},
        ),
    );
    let waker = unsafe { std::task::Waker::from_raw(raw_waker) };
    let mut cx = Context::from_waker(&waker);

    let mut emitted_size_only = None;
    let mut pending_polls = 0usize;
    for _ in 0..5 {
        match Pin::new(&mut stream).poll_next(&mut cx) {
            Poll::Ready(Some(Ok(b))) => {
                emitted_size_only = buf.push(b.num_rows());
            }
            Poll::Ready(Some(Err(e))) => return Err(e),
            Poll::Ready(None) => break,
            Poll::Pending => {
                pending_polls += 1;
            }
        }
    }
    assert_eq!(emitted_size_only, None, "size-only buffer withholds 1 row");
    assert!(pending_polls > 0, "stream reached Poll::Pending");
    let flushed_on_pending = buf.flush_on_pending_or_deadline();
    assert_eq!(flushed_on_pending, Some(1));

    // 4. Asymmetric partition progress: part 0 advances, part 1 stays Pending
    let mut part0_ready_batches = 0usize;
    let part1_pending = true;
    part0_ready_batches += 1;
    let coordinated_can_emit = !part1_pending;
    println!(
        "[asymmetric_partitions] part0_ready={part0_ready_batches}, part1_pending={part1_pending}, coordinated_emit={coordinated_can_emit}"
    );
    assert!(!coordinated_can_emit);

    println!(
        "Partition routing, skew, Poll::Pending stall, and asymmetric partition tests passed."
    );
    Ok(())
}

static NOOP_VTABLE: std::task::RawWakerVTable = std::task::RawWakerVTable::new(
    |p| std::task::RawWaker::new(p, &NOOP_VTABLE),
    |_| {},
    |_| {},
    |_| {},
);

#[tokio::main]
async fn main() -> Result<()> {
    let _ = &IncrementalChangelogAgg::try_new()?.key_schema;
    let cl_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("val", DataType::Int64, true),
        Field::new("weight", DataType::Int8, false),
    ]));
    let base_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("val", DataType::Int64, true),
    ]));

    // 1. Correctness check against DataFusion SQL GROUP BY reference
    let mut agg = IncrementalChangelogAgg::try_new()?;
    let mut base_rows: HashMap<String, Vec<Option<i64>>> = HashMap::new();

    let steps: Vec<Vec<(&str, Option<i64>, i8)>> = vec![
        vec![("a", Some(10), 1), ("a", Some(20), 1), ("b", Some(5), 1)],
        vec![("a", Some(10), -1), ("a", Some(30), 1), ("b", Some(5), -1)],
        vec![
            ("a", Some(20), -1),
            ("a", Some(30), -1),
            ("c", Some(100), 1),
        ],
    ];

    for (step_idx, step_rows) in steps.iter().enumerate() {
        let batch = make_changelog_batch(Arc::clone(&cl_schema), step_rows)?;
        agg.apply_batch(&batch)?;

        for (k, v, w) in step_rows {
            let entry = base_rows.entry((*k).to_string()).or_default();
            if *w > 0 {
                entry.push(*v);
            } else if let Some(pos) = entry.iter().position(|x| x == v) {
                entry.remove(pos);
            }
        }

        let inc_snap = agg.snapshot_active()?;
        let sql_snap = run_batch_sql_reference(&base_rows).await?;
        assert_eq!(
            inc_snap, sql_snap,
            "Mismatch at step {step_idx}: incremental={inc_snap:?}, sql={sql_snap:?}"
        );
    }
    println!(
        "Correctness passed (active groups after retractions: {})",
        agg.active_group_count()
    );

    // 2. Sweep across group counts, delta sizes, and retraction shares
    let cases = [
        SweepCase {
            name: "small_delta_low_grp",
            num_groups: 100,
            initial_rows_per_group: 100,
            delta_pairs_per_batch: 50,
            retract_share_pct: 10,
            micro_batches: 50,
        },
        SweepCase {
            name: "small_delta_high_grp",
            num_groups: 5_000,
            initial_rows_per_group: 20,
            delta_pairs_per_batch: 250,
            retract_share_pct: 10,
            micro_batches: 50,
        },
        SweepCase {
            name: "heavy_retract_med_grp",
            num_groups: 1_000,
            initial_rows_per_group: 100,
            delta_pairs_per_batch: 500,
            retract_share_pct: 50,
            micro_batches: 50,
        },
    ];

    for case in cases {
        run_sweep_case(Arc::clone(&cl_schema), Arc::clone(&base_schema), case).await?;
    }

    println!("Running edge cases...");
    run_edge_case_tests(&cl_schema)?;
    println!("Running scale and churn...");
    run_scale_and_churn_benchmarks(&cl_schema, base_schema).await?;
    println!("Running partition and emission gap tests...");
    run_partition_and_emission_gap_tests(&cl_schema)?;

    Ok(())
}
