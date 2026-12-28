// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`CovarianceSample`]: covariance sample aggregations.

use crate::variance::SlidingMoment;
use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::cast::{as_float64_array, as_uint64_array};
use datafusion_common::{Result, ScalarValue, not_impl_err};
use datafusion_expr::DistinctHandling;
use datafusion_expr::{
    Accumulator, AggregateUDFImpl, Documentation, Signature, Volatility,
    function::{AccumulatorArgs, StateFieldsArgs},
    utils::format_state_name,
};
use datafusion_functions_aggregate_common::stats::StatsType;
use datafusion_macros::user_doc;
use std::fmt::Debug;
use std::mem::size_of_val;
use std::sync::Arc;

make_udaf_expr_and_func!(
    CovarianceSample,
    covar_samp,
    y x,
    "Computes the sample covariance.",
    covar_samp_udaf
);

make_udaf_expr_and_func!(
    CovariancePopulation,
    covar_pop,
    y x,
    "Computes the population covariance.",
    covar_pop_udaf
);

#[user_doc(
    doc_section(label = "Statistical Functions"),
    description = "Returns the sample covariance of a set of number pairs.",
    syntax_example = "covar_samp(expression1, expression2)",
    sql_example = r#"```sql
> SELECT covar_samp(column1, column2) FROM table_name;
+-----------------------------------+
| covar_samp(column1, column2)      |
+-----------------------------------+
| 8.25                              |
+-----------------------------------+
```"#,
    standard_argument(name = "expression1", prefix = "First"),
    standard_argument(name = "expression2", prefix = "Second")
)]
#[derive(PartialEq, Eq, Hash, Debug)]
pub struct CovarianceSample {
    signature: Signature,
    aliases: Vec<String>,
}

impl Default for CovarianceSample {
    fn default() -> Self {
        Self::new()
    }
}

impl CovarianceSample {
    pub fn new() -> Self {
        Self {
            aliases: vec![String::from("covar")],
            signature: Signature::exact(
                vec![DataType::Float64, DataType::Float64],
                Volatility::Immutable,
            ),
        }
    }
}

impl AggregateUDFImpl for CovarianceSample {
    fn name(&self) -> &str {
        "covar_samp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let name = args.name;
        Ok(vec![
            Field::new(format_state_name(name, "count"), DataType::UInt64, true),
            Field::new(format_state_name(name, "mean1"), DataType::Float64, true),
            Field::new(format_state_name(name, "mean2"), DataType::Float64, true),
            Field::new(
                format_state_name(name, "algo_const"),
                DataType::Float64,
                true,
            ),
        ]
        .into_iter()
        .map(Arc::new)
        .collect())
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if acc_args.is_distinct {
            return not_impl_err!("COVAR_SAMP(DISTINCT) aggregations are not available");
        }
        Ok(Box::new(CovarianceAccumulator::try_new(StatsType::Sample)?))
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }

    fn distinct_handling(&self) -> DistinctHandling {
        // The accumulator rejects `DISTINCT` with `not_impl_err!`. It only
        // works when the planner removes it first (`SingleDistinctToGroupBy`
        // for a single distinct field, e.g. `covar_samp(DISTINCT x, x)`).
        DistinctHandling::Unsupported
    }
}

#[user_doc(
    doc_section(label = "Statistical Functions"),
    description = "Returns the population covariance of a set of number pairs.",
    syntax_example = "covar_pop(expression1, expression2)",
    sql_example = r#"```sql
> SELECT covar_pop(column1, column2) FROM table_name;
+-----------------------------------+
| covar_pop(column1, column2)       |
+-----------------------------------+
| 7.63333333333                     |
+-----------------------------------+
```"#,
    standard_argument(name = "expression1", prefix = "First"),
    standard_argument(name = "expression2", prefix = "Second")
)]
#[derive(PartialEq, Eq, Hash, Debug)]
pub struct CovariancePopulation {
    signature: Signature,
}

impl Default for CovariancePopulation {
    fn default() -> Self {
        Self::new()
    }
}

impl CovariancePopulation {
    pub fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Float64, DataType::Float64],
                Volatility::Immutable,
            ),
        }
    }
}

impl AggregateUDFImpl for CovariancePopulation {
    fn name(&self) -> &str {
        "covar_pop"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let name = args.name;
        Ok(vec![
            Field::new(format_state_name(name, "count"), DataType::UInt64, true),
            Field::new(format_state_name(name, "mean1"), DataType::Float64, true),
            Field::new(format_state_name(name, "mean2"), DataType::Float64, true),
            Field::new(
                format_state_name(name, "algo_const"),
                DataType::Float64,
                true,
            ),
        ]
        .into_iter()
        .map(Arc::new)
        .collect())
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if acc_args.is_distinct {
            return not_impl_err!("COVAR_POP(DISTINCT) aggregations are not available");
        }
        Ok(Box::new(CovarianceAccumulator::try_new(
            StatsType::Population,
        )?))
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }

    fn distinct_handling(&self) -> DistinctHandling {
        // The accumulator rejects `DISTINCT` with `not_impl_err!`. It only
        // works when the planner removes it first (`SingleDistinctToGroupBy`
        // for a single distinct field, e.g. `covar_pop(DISTINCT x, x)`).
        DistinctHandling::Unsupported
    }
}

/// An accumulator to compute covariance
/// The algorithm used is an online implementation and numerically stable. It is derived from the following paper
/// for calculating variance:
/// Welford, B. P. (1962). "Note on a method for calculating corrected sums of squares and products".
/// Technometrics. 4 (3): 419–420. doi:10.2307/1266577. JSTOR 1266577.
///
/// The algorithm has been analyzed here:
/// Ling, Robert F. (1974). "Comparison of Several Algorithms for Computing Sample Means and Variances".
/// Journal of the American Statistical Association. 69 (348): 859–866. doi:10.2307/2286154. JSTOR 2286154.
///
/// Though it is not covered in the original paper but is based on the same idea, as a result the algorithm is online,
/// parallelize and numerically stable.

#[derive(Debug)]
pub struct CovarianceAccumulator {
    // Covariance may legitimately cross zero without any loss of spread.
    // Monitor the two marginal sums of squares instead of the signed product.
    sliding1: SlidingMoment,
    sliding2: SlidingMoment,
    // Partial covariance states do not include the marginal moments.
    m2: Option<(f64, f64)>,
    algo_const: f64,
    mean1: f64,
    mean2: f64,
    count: u64,
    stats_type: StatsType,
}

impl CovarianceAccumulator {
    /// Creates a new `CovarianceAccumulator`
    pub fn try_new(s_type: StatsType) -> Result<Self> {
        Ok(Self {
            sliding1: SlidingMoment::default(),
            sliding2: SlidingMoment::default(),
            m2: Some((0.0, 0.0)),
            algo_const: 0_f64,
            mean1: 0_f64,
            mean2: 0_f64,
            count: 0_u64,
            stats_type: s_type,
        })
    }

    pub fn get_count(&self) -> u64 {
        self.count
    }

    pub fn get_mean1(&self) -> f64 {
        self.sliding1.origin + self.mean1
    }

    pub fn get_mean2(&self) -> f64 {
        self.sliding2.origin + self.mean2
    }

    pub fn get_algo_const(&self) -> f64 {
        self.algo_const
    }
}

impl Accumulator for CovarianceAccumulator {
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::from(self.count),
            ScalarValue::from(self.get_mean1()),
            ScalarValue::from(self.get_mean2()),
            ScalarValue::from(self.algo_const),
        ])
    }

    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values1 = as_float64_array(&values[0])?;
        let values2 = as_float64_array(&values[1])?;

        for (value1, value2) in values1.iter().zip(values2) {
            let (Some(value1), Some(value2)) = (value1, value2) else {
                continue;
            };

            let value1 = value1 - self.sliding1.origin;
            let value2 = value2 - self.sliding2.origin;
            let new_count = self.count + 1;
            let delta1 = value1 - self.mean1;
            let new_mean1 = delta1 / new_count as f64 + self.mean1;
            let delta2 = value2 - self.mean2;
            let new_mean2 = delta2 / new_count as f64 + self.mean2;
            let new_c = delta1 * (value2 - new_mean2) + self.algo_const;

            if let Some((m2x, m2y)) = &mut self.m2 {
                *m2x += delta1 * (value1 - new_mean1);
                *m2y += delta2 * (value2 - new_mean2);
            }
            self.count += 1;
            self.mean1 = new_mean1;
            self.mean2 = new_mean2;
            self.algo_const = new_c;
        }

        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values1 = as_float64_array(&values[0])?;
        let values2 = as_float64_array(&values[1])?;

        if let Some((m2x, m2y)) = self.m2 {
            self.sliding1
                .before_retract(self.count, &mut self.mean1, m2x);
            self.sliding2
                .before_retract(self.count, &mut self.mean2, m2y);
        }
        for (value1, value2) in values1.iter().zip(values2) {
            let (Some(value1), Some(value2)) = (value1, value2) else {
                continue;
            };

            if self.count <= 1 {
                *self = Self::try_new(self.stats_type)?;
                continue;
            }

            let value1 = value1 - self.sliding1.origin;
            let value2 = value2 - self.sliding2.origin;
            let new_count = self.count - 1;
            let delta1 = self.mean1 - value1;
            let new_mean1 = delta1 / new_count as f64 + self.mean1;
            let delta2 = self.mean2 - value2;
            let new_mean2 = delta2 / new_count as f64 + self.mean2;
            let new_c = self.algo_const - delta1 * (new_mean2 - value2);

            if let Some((m2x, m2y)) = &mut self.m2 {
                *m2x -= delta1 * (new_mean1 - value1);
                *m2y -= delta2 * (new_mean2 - value2);
            }
            self.count -= 1;
            self.mean1 = new_mean1;
            self.mean2 = new_mean2;
            self.algo_const = new_c;
        }

        Ok(())
    }

    fn needs_recompute(&self) -> bool {
        match self.m2 {
            Some((x, y)) => {
                self.sliding1.needs_recompute(x) || self.sliding2.needs_recompute(y)
            }
            // Rebuild on retraction if a merge discarded the marginal moments.
            None => true,
        }
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let counts = as_uint64_array(&states[0])?;
        let means1 = as_float64_array(&states[1])?;
        let means2 = as_float64_array(&states[2])?;
        let cs = as_float64_array(&states[3])?;

        for i in 0..counts.len() {
            let c = counts.value(i);
            if c == 0_u64 {
                continue;
            }
            self.m2 = None;
            let new_count = self.count + c;
            let new_mean1 = self.mean1 * self.count as f64 / new_count as f64
                + (means1.value(i) - self.sliding1.origin) * c as f64 / new_count as f64;
            let new_mean2 = self.mean2 * self.count as f64 / new_count as f64
                + (means2.value(i) - self.sliding2.origin) * c as f64 / new_count as f64;
            let delta1 = self.mean1 - (means1.value(i) - self.sliding1.origin);
            let delta2 = self.mean2 - (means2.value(i) - self.sliding2.origin);
            let new_c = self.algo_const
                + cs.value(i)
                + delta1 * delta2 * self.count as f64 * c as f64 / new_count as f64;

            self.count = new_count;
            self.mean1 = new_mean1;
            self.mean2 = new_mean2;
            self.algo_const = new_c;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let count = match self.stats_type {
            StatsType::Population => self.count,
            StatsType::Sample => {
                if self.count > 0 {
                    self.count - 1
                } else {
                    self.count
                }
            }
        };

        if count == 0 {
            Ok(ScalarValue::Float64(None))
        } else {
            Ok(ScalarValue::Float64(Some(self.algo_const / count as f64)))
        }
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Float64Array;

    #[test]
    fn sliding_covariance_preserves_absolute_means_across_merge() -> Result<()> {
        let base = 2_f64.powi(34);
        let x: ArrayRef =
            Arc::new(Float64Array::from(vec![base, base + 2.0, base + 4.0]));
        let y: ArrayRef =
            Arc::new(Float64Array::from(vec![base, base - 2.0, base - 4.0]));
        let mut acc = CovarianceAccumulator::try_new(StatsType::Population)?;
        acc.update_batch(&[Arc::clone(&x), Arc::clone(&y)])?;
        acc.retract_batch(&[x.slice(0, 1), y.slice(0, 1)])?;

        let state = acc.state()?;
        assert_eq!(state[1], ScalarValue::from(base + 3.0));
        assert_eq!(state[2], ScalarValue::from(base - 3.0));
        let arrays = state
            .iter()
            .map(|v| v.to_array())
            .collect::<Result<Vec<_>>>()?;
        acc.merge_batch(&arrays)?;
        assert_eq!(acc.evaluate()?, ScalarValue::from(-1.0));

        // The four-field partial state lacks the marginal sums of squares.
        acc.retract_batch(&[x.slice(1, 2), y.slice(1, 2)])?;
        assert!(acc.needs_recompute());
        acc.retract_batch(&[x.slice(1, 2), y.slice(1, 2)])?;
        assert!(!acc.needs_recompute());
        assert_eq!(acc.evaluate()?, ScalarValue::Float64(None));
        Ok(())
    }

    #[test]
    fn zero_covariance_with_nonconstant_inputs_does_not_force_rebuild() -> Result<()> {
        let x: ArrayRef = Arc::new(Float64Array::from(vec![2.0, -1.0, 0.0, 1.0]));
        let y: ArrayRef = Arc::new(Float64Array::from(vec![2.0, 1.0, -2.0, 1.0]));
        let mut acc = CovarianceAccumulator::try_new(StatsType::Population)?;
        acc.update_batch(&[Arc::clone(&x), Arc::clone(&y)])?;
        acc.retract_batch(&[x.slice(0, 1), y.slice(0, 1)])?;
        assert_eq!(acc.evaluate()?, ScalarValue::from(0.0));
        assert!(!acc.needs_recompute());
        Ok(())
    }
}
