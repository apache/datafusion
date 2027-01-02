// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use datafusion_common::Result;
use datafusion_physical_expr::LexOrdering;
use datafusion_physical_expr_common::sort_expr::PhysicalSortExpr;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use test_utils::fuzz::FuzzTest;

use super::utils::is_table_same_after_sort;
use super::{RandomEquivalenceTable, sample_exprs};

/// Checks [`EquivalenceProperties::find_longest_permutation`] against actual
/// batch ordering on random schemas.
///
/// [`EquivalenceProperties::find_longest_permutation`]: datafusion_physical_expr::EquivalenceProperties::find_longest_permutation
pub(crate) struct FindLongestPermutationFuzzer;

impl FuzzTest for FindLongestPermutationFuzzer {
    type Dataset = RandomEquivalenceTable;

    fn name(&self) -> &str {
        "equivalence_find_longest_permutation"
    }

    fn prepare_dataset(
        &self,
        dataset_seed: u64,
    ) -> impl Future<Output = Result<Self::Dataset>> {
        std::future::ready(RandomEquivalenceTable::new(dataset_seed))
    }

    fn run_case(
        &self,
        dataset: &Self::Dataset,
        case_seed: u64,
    ) -> impl Future<Output = Result<()>> {
        std::future::ready(check_find_longest_permutation(dataset, case_seed))
    }
}

fn check_find_longest_permutation(
    dataset: &RandomEquivalenceTable,
    case_seed: u64,
) -> Result<()> {
    let mut rng = StdRng::seed_from_u64(case_seed);
    let n_req = rng.random_range(0..=dataset.exprs.len());
    let exprs = sample_exprs(&dataset.exprs, n_req, &mut rng);

    let (ordering, indices) = dataset.eq_properties.find_longest_permutation(&exprs)?;
    let context = format!(
        "null_pct: {}, ordering: {ordering:?}, eq_properties: {}",
        dataset.null_pct, dataset.eq_properties
    );
    assert_eq!(ordering.len(), indices.len(), "{context}");

    let expected_ordering: Vec<_> = indices
        .iter()
        .zip(&ordering)
        .map(|(&idx, sort_expr)| {
            PhysicalSortExpr::new(Arc::clone(&exprs[idx]), sort_expr.options)
        })
        .collect();
    assert_eq!(
        ordering, expected_ordering,
        "{context}, indices and ordering do not match"
    );

    if let Some(ordering) = LexOrdering::new(ordering) {
        assert!(
            is_table_same_after_sort(ordering, &dataset.batch)?,
            "{context}"
        );
    }

    Ok(())
}
