// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `EquivalenceProperties` fuzz suites.

mod casts_and_windows;
mod ordering;
mod projection;
mod properties;
#[expect(clippy::needless_pass_by_value)]
mod utils;

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::compute::SortOptions;
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_expr::{Operator, ScalarUDF};
use datafusion_physical_expr::expressions::{BinaryExpr, col};
use datafusion_physical_expr::{
    EquivalenceProperties, PhysicalExprRef, ScalarFunctionExpr,
};
use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use rand::rngs::StdRng;
use rand::seq::index::sample;

use utils::{
    NULL_PCTS, TestScalarUDF, create_random_schema, generate_table_for_eq_properties,
    random_sort_options,
};

pub(crate) use casts_and_windows::CastsAndWindowsEquivalenceFuzzer;
pub(crate) use ordering::OrderingSatisfyFuzzer;
pub(crate) use projection::ProjectionEquivalenceFuzzer;
pub(crate) use properties::FindLongestPermutationFuzzer;

pub(crate) const N_ELEMENTS: usize = 125;
pub(crate) const N_DISTINCT: usize = 5;

/// Shared dataset for equivalence fuzzers built from a 6-column random schema
/// (`a..=f` with `a = f`, constant `e`, and random orderings over `a..=d`).
pub(crate) struct RandomEquivalenceTable {
    pub(crate) eq_properties: EquivalenceProperties,
    pub(crate) batch: RecordBatch,
    pub(crate) null_pct: f64,
    pub(crate) col_a: PhysicalExprRef,
    /// Declared constant in `eq_properties`.
    pub(crate) const_e: PhysicalExprRef,
    /// Declared equal to `col_a` in `eq_properties`.
    pub(crate) alias_f: PhysicalExprRef,
    pub(crate) proj_exprs: Vec<(PhysicalExprRef, &'static str)>,
    /// `[a, b, c, d, e, f, floor(a), a+b, a>b, (a>e) AND (b>e), (a>e) OR (b>e)]`.
    pub(crate) exprs: Vec<PhysicalExprRef>,
}

impl RandomEquivalenceTable {
    pub(crate) fn new(dataset_seed: u64) -> Result<Self> {
        let null_pct = NULL_PCTS[(dataset_seed % NULL_PCTS.len() as u64) as usize];
        let (schema, eq_properties) = create_random_schema(dataset_seed, null_pct)?;
        let batch = generate_table_for_eq_properties(
            &eq_properties,
            N_ELEMENTS,
            N_DISTINCT,
            null_pct,
        )?;

        let col_a = col("a", &schema)?;
        let col_b = col("b", &schema)?;
        let col_c = col("c", &schema)?;
        let col_d = col("d", &schema)?;
        let col_e = col("e", &schema)?;
        let col_f = col("f", &schema)?;

        let test_fun = Arc::new(ScalarUDF::new_from_impl(TestScalarUDF::new()));
        let floor_a: PhysicalExprRef = Arc::new(ScalarFunctionExpr::try_new(
            test_fun,
            vec![Arc::clone(&col_a)],
            &schema,
            Arc::new(ConfigOptions::default()),
        )?);
        let binary =
            |lhs: PhysicalExprRef, op, rhs: PhysicalExprRef| -> PhysicalExprRef {
                Arc::new(BinaryExpr::new(lhs, op, rhs))
            };
        let a_plus_b = binary(Arc::clone(&col_a), Operator::Plus, Arc::clone(&col_b));
        // Ordered when `a` and `b` lead orderings in opposite directions.
        let a_gt_b = binary(Arc::clone(&col_a), Operator::Gt, Arc::clone(&col_b));
        // `e` is constant, so each operand has the ordering of its column.
        // `a` and `b` lead separate orderings whose NULLs sit in different
        // rows, which is where Kleene `AND`/`OR` can break an ordering.
        let a_gt_e = binary(Arc::clone(&col_a), Operator::Gt, Arc::clone(&col_e));
        let b_gt_e = binary(Arc::clone(&col_b), Operator::Gt, Arc::clone(&col_e));
        let a_gt_e_and_b_gt_e =
            binary(Arc::clone(&a_gt_e), Operator::And, Arc::clone(&b_gt_e));
        let a_gt_e_or_b_gt_e = binary(a_gt_e, Operator::Or, b_gt_e);

        let proj_exprs = vec![
            (Arc::clone(&col_a), "a_new"),
            (Arc::clone(&col_b), "b_new"),
            (Arc::clone(&col_c), "c_new"),
            (Arc::clone(&col_d), "d_new"),
            (Arc::clone(&col_e), "e_new"),
            (Arc::clone(&col_f), "f_new"),
            (Arc::clone(&floor_a), "floor(a)"),
            (Arc::clone(&a_plus_b), "a+b"),
        ];
        let exprs = vec![
            Arc::clone(&col_a),
            col_b,
            col_c,
            col_d,
            Arc::clone(&col_e),
            Arc::clone(&col_f),
            floor_a,
            a_plus_b,
            a_gt_b,
            a_gt_e_and_b_gt_e,
            a_gt_e_or_b_gt_e,
        ];

        Ok(Self {
            eq_properties,
            batch,
            null_pct,
            col_a,
            const_e: col_e,
            alias_f: col_f,
            proj_exprs,
            exprs,
        })
    }
}

pub(crate) fn sample_exprs(
    pool: &[PhysicalExprRef],
    n: usize,
    rng: &mut StdRng,
) -> Vec<PhysicalExprRef> {
    sample(rng, pool.len(), n)
        .into_iter()
        .map(|idx| Arc::clone(&pool[idx]))
        .collect()
}

pub(crate) fn lex_ordering(
    exprs: &[PhysicalExprRef],
    options: SortOptions,
) -> LexOrdering {
    LexOrdering::new(
        exprs
            .iter()
            .map(|expr| PhysicalSortExpr::new(Arc::clone(expr), options)),
    )
    .unwrap()
}

pub(crate) fn random_lex_ordering(
    exprs: &[PhysicalExprRef],
    rng: &mut StdRng,
) -> LexOrdering {
    LexOrdering::new(
        exprs.iter().map(|expr| {
            PhysicalSortExpr::new(Arc::clone(expr), random_sort_options(rng))
        }),
    )
    .unwrap()
}
