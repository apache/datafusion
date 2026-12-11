// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Scheduling of read-ahead (`datafusion.execution.parquet.read_ahead_bytes`).
//!
//! [`Scheduler`] chooses which byte ranges to fetch ahead of the decoder. It
//! does no I/O. It reads the decoder's scan plan in decode order, one row group
//! at a time, and cuts a unit from the pending row group when it admits the
//! unit. A unit is the whole row group, and it becomes one fetch.
//!
//! The charge of a row group is the bytes of its fetches. It lasts until the
//! decoder no longer needs the row group:
//!
//! | Event                                   | Call                     |
//! |-----------------------------------------|--------------------------|
//! | the reader of the row group is dropped  | [`Scheduler::finished`]  |
//! | the decoder skips it without a reader   | [`Scheduler::building`]  |
//! | runtime pruning removes it              | [`Scheduler::retain`]    |
//!
//! With a row filter, a unit holds only the leaves that the filter reads. The
//! decoder fetches the other columns of the row group after the filter runs,
//! as gaps. So admitting a unit also reserves the bytes of those columns in
//! the plan, and the gaps of the row group use that reservation first. Then
//! the charged and reserved bytes stay within the window, except for the
//! current row group alone.
//!
//! Fetches that one request reads together can share one allocation: an
//! object store merges nearby ranges into one read and returns slices of it.
//! So their bytes stay charged until the last of their row groups is
//! released. See [`Scheduler::read_together`].

use std::collections::{HashMap, VecDeque};
use std::ops::Range;

use datafusion_execution::memory_pool::MemoryReservation;

/// The most read-ahead fetches in flight at once.
pub(crate) const MAX_FETCHES_IN_FLIGHT: usize = 8;

/// A byte range of the decoder's scan plan.
#[derive(Debug, Clone)]
pub(crate) struct PlanItem {
    pub(crate) range: Range<u64>,
    pub(crate) row_group: usize,
    /// Leaf column index in the file.
    pub(crate) column: usize,
}

/// The decoder's scan plan, in decode order.
pub(crate) type Plan = Box<dyn Iterator<Item = PlanItem> + Send>;

/// Whether read-ahead fetches a leaf column (second argument) of a row group
/// (first argument).
pub(crate) type Select = Box<dyn Fn(usize, usize) -> bool + Send>;

/// One fetch: a read-ahead unit, or the gaps of a request of the decoder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Fetch {
    pub(crate) id: u64,
    pub(crate) row_group: usize,
    pub(crate) ranges: Vec<Range<u64>>,
}

impl Fetch {
    fn new(row_group: usize, ranges: Vec<Range<u64>>) -> Self {
        Self {
            id: 0,
            row_group,
            ranges,
        }
    }

    /// The bytes that the fetch reads.
    pub(crate) fn len(&self) -> u64 {
        len_of(&self.ranges)
    }
}

fn len_of(ranges: &[Range<u64>]) -> u64 {
    ranges.iter().map(|r| r.end - r.start).sum()
}

/// What a request of the decoder needs: the read-ahead fetches in flight
/// that hold some of it, and the charged fetch of the bytes that no fetch
/// holds.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Cover {
    pub(crate) wait: Vec<u64>,
    pub(crate) required: Option<Fetch>,
    pub(crate) released: Vec<u64>,
}

/// Fetches read in one request whose row groups are not all released.
#[derive(Debug)]
struct Shared {
    /// Fetches of the request that are not released.
    live: usize,
    /// Bytes of the released fetches of the request.
    held: u64,
}

/// The fetches of a row group and the bytes they charge.
#[derive(Debug)]
struct Charge {
    row_group: usize,
    /// Bytes reserved for the columns that the unit left to the decoder,
    /// not yet used by gaps.
    reserved: u64,
    fetches: Vec<Fetch>,
}

/// The plan items of a row group that no unit has taken.
struct Pending {
    row_group: usize,
    items: VecDeque<PlanItem>,
}

/// A unit cut from the [`Pending`] row group, not started yet.
struct Unit {
    fetches: Vec<Fetch>,
    /// Bytes of the planned ranges that the unit leaves to the decoder.
    reserve: u64,
    /// The number of items of the pending row group that the unit takes.
    taken: usize,
}

impl Unit {
    fn cost(&self) -> u64 {
        self.fetches.iter().map(|f| len_of(&f.ranges)).sum::<u64>() + self.reserve
    }
}

pub(crate) struct Scheduler {
    window: u64,
    plan: std::iter::Peekable<Plan>,
    select: Select,
    next: Option<Pending>,
    /// Position of each row group in decode order.
    order: HashMap<usize, u64>,
    /// Bytes from the first to the last planned range of each row group
    /// read from the plan and not released.
    spans: HashMap<usize, Range<u64>>,
    next_order: u64,
    /// Charged row groups, in decode order.
    charges: VecDeque<Charge>,
    /// The row group the decoder reads or builds a reader for.
    current: Option<usize>,
    in_flight: Vec<u64>,
    next_id: u64,
    charged: u64,
    /// Sum of [`Charge::reserved`].
    reserved: u64,
    reservation: Option<MemoryReservation>,
    /// The [`Shared`] request of each fetch read with others.
    shared_of: HashMap<u64, u64>,
    shared: HashMap<u64, Shared>,
}

impl Scheduler {
    pub(crate) fn new(
        window: u64,
        plan: Plan,
        select: Select,
        reservation: Option<MemoryReservation>,
    ) -> Self {
        Self {
            window,
            plan: plan.peekable(),
            select,
            next: None,
            order: HashMap::new(),
            spans: HashMap::new(),
            next_order: 0,
            charges: VecDeque::new(),
            current: None,
            in_flight: vec![],
            next_id: 0,
            charged: 0,
            reserved: 0,
            reservation,
            shared_of: HashMap::new(),
            shared: HashMap::new(),
        }
    }

    /// Bytes fetched and not released.
    #[cfg(test)]
    pub(crate) fn charged(&self) -> u64 {
        self.charged
    }

    /// Bytes reserved for columns that admitted units left to the decoder.
    #[cfg(test)]
    pub(crate) fn reserved(&self) -> u64 {
        self.reserved
    }

    /// Reads the plan items of the next row group that has no charge.
    fn pull_row_group(&mut self) -> Option<Pending> {
        loop {
            let row_group = self.plan.peek()?.row_group;
            let mut items = VecDeque::new();
            let (mut start, mut end) = (u64::MAX, 0);
            while let Some(item) = self.plan.next_if(|i| i.row_group == row_group) {
                start = start.min(item.range.start);
                end = end.max(item.range.end);
                items.push_back(item);
            }
            self.spans.insert(row_group, start..end);
            if self.charges.iter().any(|c| c.row_group == row_group) {
                continue;
            }
            // A new plan after a rebuild lists row groups again. They keep
            // their position, so that `building` never releases a later
            // row group that was charged before the rebuild.
            if let std::collections::hash_map::Entry::Vacant(e) =
                self.order.entry(row_group)
            {
                e.insert(self.next_order);
                self.next_order += 1;
            }
            if !items.is_empty() {
                return Some(Pending { row_group, items });
            }
        }
    }

    /// The row-group unit of `pending`: all of it. A row group whose
    /// selected ranges are empty has no fetch.
    fn row_group_unit(&self, pending: &Pending) -> Unit {
        let mut selected: Vec<Range<u64>> = vec![];
        let mut reserve = 0;
        for item in &pending.items {
            if (self.select)(pending.row_group, item.column) {
                selected.push(item.range.clone());
            } else {
                reserve += item.range.end - item.range.start;
            }
        }
        // The plan interleaves the pages of the columns in decode order.
        // The decoder asks for whole column chunks, so a unit merges
        // touching ranges by offset. Each request then lies in one landed
        // range, and `ReadAhead` answers it with a slice, not a copy.
        selected.sort_by_key(|r| r.start);
        let mut ranges: Vec<Range<u64>> = vec![];
        for range in selected {
            match ranges.last_mut() {
                Some(last) if range.start <= last.end => {
                    last.end = last.end.max(range.end);
                }
                _ => ranges.push(range),
            }
        }
        let fetches = match ranges.is_empty() {
            true => vec![],
            false => vec![Fetch::new(pending.row_group, ranges)],
        };
        Unit {
            fetches,
            reserve,
            taken: pending.items.len(),
        }
    }

    /// Starts the units that fit, in plan order. Stops at the first unit
    /// that does not fit, so that later row groups never pass earlier ones.
    pub(crate) fn start_fetches(&mut self) -> Vec<Fetch> {
        let mut started = vec![];
        while self.in_flight.len() < MAX_FETCHES_IN_FLIGHT {
            if self.next.is_none() {
                self.next = self.pull_row_group();
            }
            let Some(pending) = &self.next else { break };
            let held = self.charged + self.reserved;
            let unit = self.row_group_unit(pending);
            if !unit.fetches.is_empty() && held != 0 && held + unit.cost() > self.window {
                break;
            }
            // A refused reservation stops read-ahead without an error. The
            // decoder still fetches what it needs.
            if !unit.fetches.is_empty()
                && let Some(reservation) = &self.reservation
                && reservation.try_grow(unit.cost() as usize).is_err()
            {
                break;
            }
            let pending = self.next.as_mut().expect("pending");
            let row_group = pending.row_group;
            pending.items.drain(..unit.taken);
            if pending.items.is_empty() {
                self.next = None;
            }
            if unit.fetches.is_empty() {
                continue;
            }
            for fetch in unit.fetches {
                let fetch = self.charge(fetch, false);
                self.in_flight.push(fetch.id);
                started.push(fetch);
            }
            self.reserved += unit.reserve;
            self.charges
                .iter_mut()
                .find(|c| c.row_group == row_group)
                .expect("charged")
                .reserved += unit.reserve;
        }
        started
    }

    /// Gives `fetch` an id and charges it to its row group.
    fn charge(&mut self, mut fetch: Fetch, front: bool) -> Fetch {
        fetch.id = self.next_id;
        self.next_id += 1;
        let row_group = fetch.row_group;
        self.charged += fetch.len();
        let charge = match self.charges.iter().position(|c| c.row_group == row_group) {
            Some(pos) => &mut self.charges[pos],
            None => {
                let charge = Charge {
                    row_group,
                    reserved: 0,
                    fetches: vec![],
                };
                if front {
                    self.charges.push_front(charge);
                    self.charges.front_mut().expect("pushed")
                } else {
                    self.charges.push_back(charge);
                    self.charges.back_mut().expect("pushed")
                }
            }
        };
        charge.fetches.push(fetch.clone());
        fetch
    }

    /// Releases `charge`. Keeps the bytes of a fetch read with others until
    /// the last fetch of that request is released. Returns the ids of the
    /// fetches of `charge`.
    fn release(&mut self, charge: &Charge) -> Vec<u64> {
        self.reserved -= charge.reserved;
        let mut freed = charge.reserved;
        for fetch in &charge.fetches {
            let len = fetch.len();
            let Some(key) = self.shared_of.remove(&fetch.id) else {
                self.charged -= len;
                freed += len;
                continue;
            };
            let shared = self.shared.get_mut(&key).expect("shared request");
            shared.live -= 1;
            shared.held += len;
            if shared.live == 0 {
                let held = self.shared.remove(&key).expect("shared request").held;
                self.charged -= held;
                freed += held;
            }
        }
        if let Some(reservation) = &self.reservation {
            reservation.shrink(freed as usize);
        }
        let ids: Vec<u64> = charge.fetches.iter().map(|f| f.id).collect();
        self.in_flight.retain(|id| !ids.contains(id));
        ids
    }

    /// Records that one request reads the fetches `ids`. Their data can
    /// share one allocation, so their bytes stay charged until the last of
    /// them is released.
    pub(crate) fn read_together(&mut self, ids: &[u64]) {
        if ids.len() < 2 {
            return;
        }
        let key = ids[0];
        for &id in ids {
            self.shared_of.insert(id, key);
        }
        self.shared.insert(
            key,
            Shared {
                live: ids.len(),
                held: 0,
            },
        );
    }

    /// Records that the fetch `id` landed.
    pub(crate) fn landed(&mut self, id: u64) {
        self.in_flight.retain(|&i| i != id);
    }

    /// The decoder builds a reader for `row_group` next (`None`: it has
    /// none left). Releases the row groups before it, which the decoder
    /// skipped. Returns the ids of the released fetches.
    pub(crate) fn building(&mut self, row_group: Option<usize>) -> Vec<u64> {
        self.current = row_group;
        let position = match row_group {
            Some(rg) => {
                while !self.order.contains_key(&rg) {
                    match self.pull_row_group() {
                        Some(pending) if pending.row_group == rg => {
                            self.next = Some(pending)
                        }
                        Some(_) => {}
                        None => break,
                    }
                }
                self.order.get(&rg).copied().unwrap_or(u64::MAX)
            }
            None => u64::MAX,
        };
        if self
            .next
            .as_ref()
            .is_some_and(|p| self.order[&p.row_group] < position)
        {
            self.next = None;
        }
        let order = &self.order;
        self.spans
            .retain(|rg, _| order.get(rg).is_some_and(|&o| o >= position));
        let mut released = vec![];
        while let Some(front) = self.charges.front()
            && self
                .order
                .get(&front.row_group)
                .is_none_or(|&o| o < position)
        {
            let charge = self.charges.pop_front().expect("front");
            released.extend(self.release(&charge));
        }
        released
    }

    /// The reader of the current row group is dropped. Releases it.
    pub(crate) fn finished(&mut self) -> Vec<u64> {
        let Some(current) = self.current.take() else {
            return vec![];
        };
        match self.charges.iter().position(|c| c.row_group == current) {
            Some(pos) => {
                let charge = self.charges.remove(pos).expect("position");
                self.release(&charge)
            }
            None => vec![],
        }
    }

    /// The decoder was rebuilt to read only the row groups that `keep`
    /// accepts, with the scan plan `plan`. Releases the others.
    pub(crate) fn retain(
        &mut self,
        keep: impl Fn(usize) -> bool,
        plan: Plan,
    ) -> Vec<u64> {
        self.plan = plan.peekable();
        self.next = None;
        let (kept, dropped): (VecDeque<Charge>, VecDeque<Charge>) =
            std::mem::take(&mut self.charges)
                .into_iter()
                .partition(|c| keep(c.row_group));
        self.charges = kept;
        dropped
            .into_iter()
            .flat_map(|charge| self.release(&charge))
            .collect()
    }

    /// The row group whose planned ranges span `offset`. Reads the plan up
    /// to it when needed. The decoder skipped the row groups read on the way,
    /// so their units are dropped.
    fn owner_of(&mut self, offset: u64) -> Option<usize> {
        loop {
            if let Some((&rg, _)) = self.spans.iter().find(|(_, s)| s.contains(&offset)) {
                return Some(rg);
            }
            self.next = Some(self.pull_row_group()?);
        }
    }

    /// Splits a request of the decoder into the fetches in flight that
    /// hold part of it and the gaps that no fetch holds. Charges the gaps
    /// with [`Self::add_required`] before the caller admits more units, so
    /// that a unit never takes the window that the decoder needs. Drops the
    /// unstarted unit of the current row group, because the request
    /// replaces it.
    ///
    /// The decoder finishes a row group that its filter empties without a
    /// reader, inside the call that then asks for the next row group. So a
    /// request for a later row group calls [`Self::building`] for it, and
    /// [`Cover::released`] holds the fetches that this releases.
    pub(crate) fn cover(&mut self, needed: &[Range<u64>]) -> Cover {
        let mut released = vec![];
        if let Some(owner) = needed.first().and_then(|r| self.owner_of(r.start))
            && Some(owner) != self.current
        {
            released = self.building(Some(owner));
        }
        if self.next.as_ref().map(|p| p.row_group) == self.current {
            self.next = None;
        }
        let fetches: Vec<&Fetch> =
            self.charges.iter().flat_map(|c| c.fetches.iter()).collect();
        let mut wait = vec![];
        let mut gaps: Vec<Range<u64>> = vec![];
        for range in needed {
            let mut pieces: Vec<(Range<u64>, u64)> = fetches
                .iter()
                .flat_map(|f| f.ranges.iter().map(move |r| (r, f.id)))
                .filter(|(r, _)| r.start < range.end && range.start < r.end)
                .map(|(r, id)| (r.start.max(range.start)..r.end.min(range.end), id))
                .collect();
            pieces.sort_by_key(|(r, _)| r.start);
            let mut at = range.start;
            for (piece, id) in pieces {
                if piece.start > at {
                    gaps.push(at..piece.start);
                }
                at = at.max(piece.end);
                if self.in_flight.contains(&id) && !wait.contains(&id) {
                    wait.push(id);
                }
            }
            if at < range.end {
                gaps.push(at..range.end);
            }
        }
        gaps.sort_by_key(|r| r.start);
        let mut merged: Vec<Range<u64>> = vec![];
        for gap in gaps {
            match merged.last_mut() {
                Some(last) if gap.start <= last.end => last.end = last.end.max(gap.end),
                _ => merged.push(gap),
            }
        }
        let required = (!merged.is_empty()).then(|| self.add_required(merged));
        Cover {
            wait,
            required,
            released,
        }
    }

    /// Charges the gaps of a request to the current row group, and returns
    /// the fetch that reads them. They use the bytes reserved for the row
    /// group first. The decoder needs the rest, so it is charged even past
    /// the window and the pool.
    fn add_required(&mut self, gaps: Vec<Range<u64>>) -> Fetch {
        let row_group = self.current.unwrap_or(usize::MAX);
        let len = len_of(&gaps);
        let used = match self.charges.iter_mut().find(|c| c.row_group == row_group) {
            Some(charge) => {
                let used = charge.reserved.min(len);
                charge.reserved -= used;
                used
            }
            None => 0,
        };
        self.reserved -= used;
        if let Some(reservation) = &self.reservation {
            reservation.grow((len - used) as usize);
        }
        self.charge(Fetch::new(row_group, gaps), true)
    }
}

#[cfg(test)]
#[expect(clippy::single_range_in_vec_init)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use datafusion_execution::memory_pool::{
        GreedyMemoryPool, MemoryConsumer, MemoryPool,
    };

    /// A plan of `row_groups` row groups of `columns` columns. Each column
    /// chunk has two contiguous pages of 50 bytes, so a row group has
    /// `100 * columns` bytes.
    fn plan(row_groups: &[usize], columns: usize) -> Plan {
        let items: Vec<PlanItem> = row_groups
            .iter()
            .flat_map(|&rg| {
                (0..columns).flat_map(move |column| {
                    let start = (rg * columns + column) as u64 * 100;
                    [start..start + 50, start + 50..start + 100].map(|range| PlanItem {
                        range,
                        row_group: rg,
                        column,
                    })
                })
            })
            .collect();
        Box::new(items.into_iter())
    }

    fn all() -> Select {
        Box::new(|_, _| true)
    }

    fn scheduler(window: u64, plan: Plan, select: Select) -> Scheduler {
        Scheduler::new(window, plan, select, None)
    }

    /// The ranges of the charged gaps of `cover`.
    fn gaps(cover: &Cover) -> Vec<Range<u64>> {
        cover
            .required
            .as_ref()
            .map_or(vec![], |fetch| fetch.ranges.clone())
    }

    /// `(row_group, ranges)` of each fetch.
    fn started(s: &mut Scheduler) -> Vec<(usize, Vec<Range<u64>>)> {
        s.start_fetches()
            .into_iter()
            .map(|f| (f.row_group, f.ranges))
            .collect()
    }

    #[test]
    fn window_smaller_than_a_row_group_starts_one_unit() {
        let mut s = scheduler(50, plan(&[0, 1], 2), all());
        s.building(Some(0));
        assert_eq!(started(&mut s), vec![(0, vec![0..200])]);
        assert_eq!(s.charged(), 200);
        assert_eq!(started(&mut s), vec![]);
        s.finished();
        assert_eq!(s.charged(), 0);
        s.building(Some(1));
        assert_eq!(started(&mut s), vec![(1, vec![200..400])]);
    }

    #[test]
    fn window_of_two_row_groups() {
        let mut s = scheduler(400, plan(&[0, 1, 2, 3], 2), all());
        s.building(Some(0));
        assert_eq!(
            started(&mut s),
            vec![(0, vec![0..200]), (1, vec![200..400])]
        );
        assert_eq!(s.charged(), 400);
        s.finished();
        s.building(Some(1));
        assert_eq!(started(&mut s), vec![(2, vec![400..600])]);
        s.finished();
        s.building(Some(2));
        assert_eq!(started(&mut s), vec![(3, vec![600..800])]);
        s.finished();
        s.building(Some(3));
        s.finished();
        s.building(None);
        assert_eq!(s.charged(), 0);
    }

    #[test]
    fn at_most_eight_fetches_in_flight() {
        let mut s = scheduler(u64::MAX, plan(&(0..10).collect::<Vec<_>>(), 1), all());
        s.building(Some(0));
        assert_eq!(s.start_fetches().len(), MAX_FETCHES_IN_FLIGHT);
        assert_eq!(started(&mut s), vec![]);
        s.landed(0);
        assert_eq!(started(&mut s), vec![(8, vec![800..900])]);
    }

    #[test]
    fn filter_units_hold_only_filter_leaves() {
        // Row group 1 is fully matched, so its unit holds every column.
        let select: Select = Box::new(|rg, column| rg == 1 || column == 1);
        let mut s = scheduler(u64::MAX, plan(&[0, 1, 2], 3), select);
        s.building(Some(0));
        assert_eq!(
            started(&mut s),
            vec![
                (0, vec![100..200]),
                (1, vec![300..600]),
                (2, vec![700..800]),
            ]
        );
        assert_eq!(s.charged(), 500);
    }

    /// With a filter on column 1 of 3, a unit fetches 100 bytes and reserves
    /// the 200 bytes of the output columns. The gaps of a row group use its
    /// reservation, and its unused part is released with the row group. The
    /// charged and reserved bytes, and the pool, never pass the window.
    #[test]
    fn filter_units_reserve_the_output_columns() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let reservation = MemoryConsumer::new("test").register(&pool);
        let select: Select = Box::new(|_, column| column == 1);
        let mut s =
            Scheduler::new(700, plan(&[0, 1, 2, 3], 3), select, Some(reservation));
        // (charged, reserved), with the pool holding their sum.
        let held = |s: &Scheduler| {
            assert_eq!(pool.reserved() as u64, s.charged() + s.reserved());
            assert!(s.charged() + s.reserved() <= 700);
            (s.charged(), s.reserved())
        };

        s.building(Some(0));
        assert_eq!(
            started(&mut s),
            vec![(0, vec![100..200]), (1, vec![400..500])]
        );
        assert_eq!(held(&s), (200, 400));
        // The filter passes rows of row group 0: the decoder asks for both
        // output columns, which use the reservation.
        let cover = s.cover(&[0..100, 200..300]);
        assert_eq!(gaps(&cover), vec![0..100, 200..300]);
        assert_eq!(held(&s), (400, 200));
        assert_eq!(started(&mut s), vec![]);
        s.finished();
        assert_eq!(held(&s), (100, 200));

        s.building(Some(1));
        assert_eq!(started(&mut s), vec![(2, vec![700..800])]);
        assert_eq!(held(&s), (200, 400));
        s.finished();
        assert_eq!(held(&s), (100, 200));

        s.building(Some(2));
        assert_eq!(started(&mut s), vec![(3, vec![1000..1100])]);
        assert_eq!(held(&s), (200, 400));
        // Only one output column of row group 2 is needed. The unused 100
        // reserved bytes go with the row group.
        s.cover(&[600..700]);
        assert_eq!(held(&s), (300, 300));
        s.finished();
        assert_eq!(held(&s), (100, 200));
        s.building(None);
        assert_eq!(held(&s), (0, 0));
    }

    #[test]
    fn skipped_and_pruned_row_groups_are_released() {
        let mut s = scheduler(u64::MAX, plan(&[0, 1, 2, 3], 1), all());
        s.building(Some(0));
        assert_eq!(s.start_fetches().len(), 4);
        s.finished();
        // The decoder skips row group 1 without a reader.
        assert_eq!(s.building(Some(2)), vec![1]);
        assert_eq!(s.charged(), 200);
        s.finished();
        // Pruning removes row group 3 and leaves nothing to plan.
        assert_eq!(s.retain(|rg| rg != 3, plan(&[], 1)), vec![3]);
        assert_eq!(s.charged(), 0);
    }

    #[test]
    fn retain_skips_row_groups_already_started() {
        let mut s = scheduler(200, plan(&[0, 1, 2, 3], 1), all());
        s.building(Some(0));
        assert_eq!(s.start_fetches().len(), 2);
        s.finished();
        assert_eq!(s.retain(|rg| rg != 2, plan(&[1, 3], 1)), Vec::<u64>::new());
        s.building(Some(1));
        assert_eq!(started(&mut s), vec![(3, vec![300..400])]);
    }

    #[test]
    fn refused_reservation_stops_read_ahead_without_error() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(250));
        let reservation = MemoryConsumer::new("test").register(&pool);
        let mut s =
            Scheduler::new(u64::MAX, plan(&[0, 1, 2], 1), all(), Some(reservation));
        s.building(Some(0));
        assert_eq!(started(&mut s).len(), 2);
        assert_eq!(pool.reserved(), 200);
        // The decoder needs bytes no fetch holds: charged past the pool.
        s.cover(&[1000..1100]);
        assert_eq!(pool.reserved(), 300);
        s.finished();
        assert_eq!(pool.reserved(), 100);
        drop(s);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn cover_waits_only_on_covering_fetches_and_fetches_gaps_once() {
        let mut s = scheduler(u64::MAX, plan(&[0, 1, 2], 1), all());
        s.building(Some(0));
        assert_eq!(s.start_fetches().len(), 3);
        s.landed(0);
        let cover = s.cover(&[50..120, 110..130, 350..360]);
        assert_eq!(
            cover,
            Cover {
                wait: vec![1],
                required: Some(Fetch {
                    id: 3,
                    row_group: 0,
                    ranges: vec![350..360],
                }),
                released: vec![],
            }
        );
        assert_eq!(s.charged(), 310);
        // The gap is held now: a second request fetches nothing.
        assert_eq!(
            s.cover(&[350..360]),
            Cover {
                wait: vec![],
                required: None,
                released: vec![],
            }
        );
        s.finished();
        assert_eq!(s.charged(), 200);
    }

    /// The plan lists the pages of two columns interleaved, as it does when
    /// the writer flushes pages in small batches. The unit merges them, so
    /// each whole-chunk request of the decoder lies in one fetched range and
    /// is answered without a copy.
    #[test]
    fn interleaved_pages_merge_into_one_range_per_request() {
        let page = |start: u64, column: usize| PlanItem {
            range: start..start + 10,
            row_group: 0,
            column,
        };
        // Column 0 is 0..30, column 1 is 30..60.
        let items = vec![
            page(0, 0),
            page(30, 1),
            page(10, 0),
            page(40, 1),
            page(20, 0),
            page(50, 1),
        ];
        let mut s = scheduler(u64::MAX, Box::new(items.into_iter()), all());
        s.building(Some(0));
        let fetches = s.start_fetches();
        assert_eq!(fetches.len(), 1);
        let fetched = &fetches[0].ranges;
        assert_eq!(fetched, &vec![0..60]);
        for request in [0..30, 30..60] {
            assert!(
                fetched
                    .iter()
                    .any(|r| r.start <= request.start && request.end <= r.end),
                "{request:?} spans several fetched ranges of {fetched:?}"
            );
        }
    }

    #[test]
    fn request_for_a_later_row_group_moves_to_it() {
        let mut s = scheduler(100, plan(&[0, 1, 2], 1), all());
        s.building(Some(0));
        assert_eq!(started(&mut s), vec![(0, vec![0..100])]);
        // The filter empties row group 0, and the decoder asks for row
        // group 1 in the same call: its unit is replaced by the request.
        let cover = s.cover(&[100..200]);
        assert_eq!(
            cover,
            Cover {
                wait: vec![],
                required: Some(Fetch {
                    id: 1,
                    row_group: 1,
                    ranges: vec![100..200],
                }),
                released: vec![0],
            }
        );
        assert_eq!(s.charged(), 100);
        s.finished();
        s.building(Some(2));
        assert_eq!(started(&mut s), vec![(2, vec![200..300])]);
    }

    /// The filter empties row groups 1 and 2, whose units the window kept
    /// out of the plan. Each request for the next row group still releases
    /// the one before it, so the charge stays at one filter column.
    #[test]
    fn requests_release_row_groups_that_the_filter_empties() {
        let select: Select = Box::new(|_, column| column == 1);
        let mut s = scheduler(300, plan(&[0, 1, 2, 3], 3), select);
        s.building(Some(0));
        assert_eq!(started(&mut s), vec![(0, vec![100..200])]);
        let cover = s.cover(&[100..200]);
        assert_eq!(gaps(&cover), vec![]);
        s.finished();
        s.building(Some(1));
        assert_eq!(started(&mut s), vec![(1, vec![400..500])]);
        let cover = s.cover(&[400..500]);
        assert_eq!(gaps(&cover), vec![]);
        for (start, released) in [(700, 1), (1000, 2)] {
            let cover = s.cover(&[start..start + 100]);
            assert_eq!(cover.released, vec![released]);
            assert_eq!(gaps(&cover), vec![start..start + 100]);
            assert_eq!((s.charged(), s.reserved()), (100, 0));
        }
    }

    #[test]
    fn request_drops_the_unstarted_unit_of_the_current_row_group() {
        let mut s = scheduler(300, plan(&[0, 1], 2), all());
        s.building(Some(0));
        assert_eq!(s.start_fetches().len(), 1);
        s.finished();
        // The unit of row group 1 fits now, but the decoder asked first.
        s.building(Some(1));
        let cover = s.cover(&[200..250]);
        assert_eq!(gaps(&cover), vec![200..250]);
        assert_eq!(started(&mut s), vec![]);
        assert_eq!(s.charged(), 50);
        s.finished();
        s.building(None);
        assert_eq!(s.charged(), 0);
    }

    /// Row groups read in one request can share one allocation. Releasing
    /// one of them frees nothing until the last of them is released.
    #[test]
    fn row_groups_read_together_stay_charged_until_all_are_released() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let reservation = MemoryConsumer::new("test").register(&pool);
        let mut s = Scheduler::new(300, plan(&[0, 1, 2, 3], 1), all(), Some(reservation));
        s.building(Some(0));
        let ids: Vec<u64> = s.start_fetches().iter().map(|f| f.id).collect();
        assert_eq!(ids, vec![0, 1, 2]);
        s.read_together(&ids);
        s.finished();
        // Row group 0 is released, but its slice may keep the allocation of
        // row groups 1 and 2 alive. Row group 3 does not fit.
        assert_eq!((s.charged(), pool.reserved()), (300, 300));
        s.building(Some(1));
        assert_eq!(started(&mut s), vec![]);
        s.finished();
        s.building(Some(2));
        assert_eq!(started(&mut s), vec![]);
        s.finished();
        assert_eq!((s.charged(), pool.reserved()), (0, 0));
        s.building(Some(3));
        assert_eq!(started(&mut s), vec![(3, vec![300..400])]);
    }

    /// A filter empties row group 0, and the decoder asks for 100 bytes of
    /// row group 1. The request is charged before row group 2 is admitted,
    /// so the 300-byte unit of row group 2 does not fit.
    #[test]
    fn request_is_charged_before_later_units_are_admitted() {
        let mut s = scheduler(300, plan(&[0, 1, 2], 3), all());
        s.building(Some(0));
        assert_eq!(started(&mut s), vec![(0, vec![0..300])]);
        let cover = s.cover(&[300..400]);
        assert_eq!(cover.released, vec![0]);
        assert_eq!(gaps(&cover), vec![300..400]);
        assert_eq!(started(&mut s), vec![]);
        assert_eq!(s.charged(), 100);
    }

    /// A rebuild of the decoder gives a new plan that lists the row groups
    /// again. Row group 1 has no unit, and row group 2 is charged. Both keep
    /// their position, so moving to row group 1 does not release row
    /// group 2.
    #[test]
    fn new_plan_keeps_the_order_of_row_groups() {
        let select: Select = Box::new(|rg, _| rg != 1);
        let mut s = scheduler(u64::MAX, plan(&[0, 1, 2], 1), select);
        s.building(Some(0));
        assert_eq!(
            started(&mut s),
            vec![(0, vec![0..100]), (2, vec![200..300])]
        );
        s.finished();
        assert_eq!(s.retain(|_| true, plan(&[1, 2], 1)), Vec::<u64>::new());
        assert_eq!(started(&mut s), vec![]);
        assert_eq!(s.building(Some(1)), Vec::<u64>::new());
        assert_eq!(s.charged(), 100);
    }
}
