// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use datafusion_common::Result;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use itertools::Itertools;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::seq::index::sample;
use rand::{Rng, SeedableRng};
use test_utils::fuzz::FuzzTest;

use super::utils::{
    NULL_PCTS, TableWithProperties, create_random_table_with_casts_and_windows,
    is_table_same_after_sort, random_sort_options,
};
use super::{N_DISTINCT, N_ELEMENTS};

const MAX_KEYS: usize = 4;

pub(crate) struct CastsAndWindowsDataset {
    table: TableWithProperties,
    null_pct: f64,
}

/// Checks [`EquivalenceProperties::ordering_satisfy`] and
/// [`EquivalenceProperties::find_longest_permutation`] (both known-provable
/// inputs and random candidates) on tables with cast equalities and
/// whole-partition window orderings.
///
/// [`EquivalenceProperties::ordering_satisfy`]: datafusion_physical_expr::EquivalenceProperties::ordering_satisfy
/// [`EquivalenceProperties::find_longest_permutation`]: datafusion_physical_expr::EquivalenceProperties::find_longest_permutation
pub(crate) struct CastsAndWindowsEquivalenceFuzzer;

impl FuzzTest for CastsAndWindowsEquivalenceFuzzer {
    type Dataset = CastsAndWindowsDataset;

    fn name(&self) -> &str {
        "equivalence_casts_and_windows"
    }

    fn prepare_dataset(
        &self,
        dataset_seed: u64,
    ) -> impl Future<Output = Result<Self::Dataset>> {
        let null_pct = NULL_PCTS[(dataset_seed % NULL_PCTS.len() as u64) as usize];
        std::future::ready(
            create_random_table_with_casts_and_windows(
                dataset_seed,
                null_pct,
                N_ELEMENTS,
                N_DISTINCT,
            )
            .map(|table| CastsAndWindowsDataset { table, null_pct }),
        )
    }

    fn run_case(
        &self,
        dataset: &Self::Dataset,
        case_seed: u64,
    ) -> impl Future<Output = Result<()>> {
        std::future::ready(check_casts_and_windows(dataset, case_seed))
    }
}

fn check_casts_and_windows(
    dataset: &CastsAndWindowsDataset,
    case_seed: u64,
) -> Result<()> {
    let table = &dataset.table;
    let eq_properties = &table.eq_properties;
    let context = format!(
        "null_pct: {}, eq_properties: {eq_properties}",
        dataset.null_pct
    );
    let mut rng = StdRng::seed_from_u64(case_seed);

    let provable =
        &table.provable_orderings[(case_seed as usize) % table.provable_orderings.len()];
    assert!(
        is_table_same_after_sort(provable.clone(), &table.batch)?,
        "{context}, provable ordering does not hold: {provable}"
    );
    assert!(
        eq_properties.ordering_satisfy(provable.clone())?,
        "{context}, provable ordering not proven: {provable}"
    );

    let candidate = sample_candidate_ordering(table, &mut rng);
    if eq_properties.ordering_satisfy(candidate.clone())? {
        assert!(
            is_table_same_after_sort(candidate.clone(), &table.batch)?,
            "{context}, claimed ordering does not hold: {candidate}"
        );
    }

    let mut provable_perm = table.provable_permutations
        [(case_seed as usize) % table.provable_permutations.len()]
    .clone();
    provable_perm.shuffle(&mut rng);
    let (_, indices) = eq_properties.find_longest_permutation(&provable_perm)?;
    assert_eq!(
        indices.len(),
        provable_perm.len(),
        "{context}, full permutation not found: [{}]",
        provable_perm.iter().join(", ")
    );

    let candidate_exprs = sample_candidate_exprs(table, &mut rng);
    let (ordering, found) = eq_properties.find_longest_permutation(&candidate_exprs)?;
    for (sort_expr, &idx) in ordering.iter().zip(&found) {
        assert!(sort_expr.expr.eq(&candidate_exprs[idx]), "{context}");
    }
    if let Some(ordering) = LexOrdering::new(ordering) {
        assert!(
            is_table_same_after_sort(ordering.clone(), &table.batch)?,
            "{context}, found permutation ordering does not hold: {ordering}"
        );
    }

    Ok(())
}

fn sample_candidate_ordering(
    table: &TableWithProperties,
    rng: &mut StdRng,
) -> LexOrdering {
    let n_keys = rng.random_range(1..=MAX_KEYS);
    let sort_exprs = sample(rng, table.keys.len(), n_keys)
        .into_iter()
        .map(|idx| {
            let (expr, sorted_options) = &table.keys[idx];
            // Bias toward each key's actual sorted direction so more requirements
            // hold and exercise positive claims.
            let options = match sorted_options {
                Some(options) if rng.random_bool(0.75) => *options,
                _ => random_sort_options(rng),
            };
            PhysicalSortExpr::new(Arc::clone(expr), options)
        });
    LexOrdering::new(sort_exprs).unwrap()
}

fn sample_candidate_exprs(
    table: &TableWithProperties,
    rng: &mut StdRng,
) -> Vec<PhysicalExprRef> {
    let n_exprs = rng.random_range(1..=MAX_KEYS);
    sample(rng, table.keys.len(), n_exprs)
        .into_iter()
        .map(|idx| Arc::clone(&table.keys[idx].0))
        .collect()
}
