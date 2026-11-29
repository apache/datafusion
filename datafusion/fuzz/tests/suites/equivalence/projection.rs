// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::compute::SortOptions;
use datafusion_common::Result;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::expressions::Column;
use rand::rngs::StdRng;
use rand::seq::index::sample;
use rand::{Rng, SeedableRng};
use test_utils::fuzz::FuzzTest;

use super::utils::{apply_projection, is_table_same_after_sort};
use super::{RandomEquivalenceTable, lex_ordering, random_lex_ordering, sample_exprs};

/// Checks that projecting [`EquivalenceProperties`] produces valid output
/// orderings and sound `ordering_satisfy` results on the projected batch.
///
/// [`EquivalenceProperties`]: datafusion_physical_expr::EquivalenceProperties
pub(crate) struct ProjectionEquivalenceFuzzer;

impl FuzzTest for ProjectionEquivalenceFuzzer {
    type Dataset = RandomEquivalenceTable;

    fn name(&self) -> &str {
        "equivalence_projection"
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
        std::future::ready(check_projection_equivalence(dataset, case_seed))
    }
}

fn check_projection_equivalence(
    dataset: &RandomEquivalenceTable,
    case_seed: u64,
) -> Result<()> {
    let mut rng = StdRng::seed_from_u64(case_seed);
    let n_proj = rng.random_range(0..=dataset.proj_exprs.len());
    let proj_exprs: Vec<_> = sample(&mut rng, dataset.proj_exprs.len(), n_proj)
        .into_iter()
        .map(|idx| {
            let (expr, name) = &dataset.proj_exprs[idx];
            (Arc::clone(expr), (*name).to_string())
        })
        .collect();

    let (projected_batch, projected_eq) =
        apply_projection(proj_exprs.clone(), &dataset.batch, &dataset.eq_properties)?;
    let context = format!(
        "null_pct: {}, eq_properties: {}, projected_eq: {projected_eq}, proj_exprs: {proj_exprs:?}",
        dataset.null_pct, dataset.eq_properties
    );

    for ordering in projected_eq.oeq_class().iter() {
        assert!(
            is_table_same_after_sort(ordering.clone(), &projected_batch)?,
            "{context}, projected ordering does not hold: {ordering}"
        );
    }

    let projected_cols: Vec<PhysicalExprRef> = projected_batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(idx, field)| Arc::new(Column::new(field.name(), idx)) as _)
        .collect();
    if projected_cols.is_empty() {
        return Ok(());
    }

    let n_req = rng.random_range(1..=projected_cols.len());
    let candidate_exprs = sample_exprs(&projected_cols, n_req, &mut rng);
    for candidate in [
        random_lex_ordering(&candidate_exprs, &mut rng),
        lex_ordering(&candidate_exprs, SortOptions::default()),
    ] {
        if projected_eq.ordering_satisfy(candidate.clone())? {
            assert!(
                is_table_same_after_sort(candidate.clone(), &projected_batch)?,
                "{context}, claimed ordering does not hold: {candidate}"
            );
        }
    }

    Ok(())
}
