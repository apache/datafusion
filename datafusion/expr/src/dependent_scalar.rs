// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Internal logical handoff for a checked scalar evaluated at its point of use.

use std::{cmp::Ordering, fmt, sync::Arc};

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{DFSchema, DFSchemaRef, Result, internal_err, not_impl_err};

use crate::expr::{InSubquery, SetComparison, SetQuantifier};
use crate::logical_plan::{Extension, Subquery, UserDefinedLogicalNodeCore};
use crate::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

/// Reads a binding value supplied by an active dependent scalar call.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ScalarCapture {
    slot: usize,
    schema: DFSchemaRef,
    comparison: Option<Comparison>,
}

// The optimizer can split the comparison into separate searches for a
// decisive row and a NULL. Neither search alone represents the original SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Comparison {
    In {
        negated: bool,
    },
    Quantified {
        op: Operator,
        quantifier: SetQuantifier,
    },
}

impl ScalarCapture {
    /// Constructs a logical leaf for this binding ordinal.
    #[doc(hidden)]
    pub fn plan(slot: usize, field: FieldRef) -> Result<LogicalPlan> {
        Self::build(slot, field, None)
    }

    /// Binds the probe of a membership or quantified comparison.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn comparison_probe(
        slot: usize,
        expr: &Expr,
        input: &DFSchema,
    ) -> Result<LogicalPlan> {
        let (probe, comparison) = match expr {
            Expr::InSubquery(i) => (&i.expr, Comparison::In { negated: i.negated }),
            Expr::SetComparison(c) => (
                &c.expr,
                Comparison::Quantified {
                    op: c.op,
                    quantifier: c.quantifier,
                },
            ),
            _ => return internal_err!("expected a membership or quantified comparison"),
        };
        let (_, field) = probe.to_field(input)?;
        let field = Arc::unwrap_or_clone(field).with_name("__datafusion_mark_probe");
        Self::build(slot, Arc::new(field), Some(comparison))
    }

    fn build(
        slot: usize,
        field: FieldRef,
        comparison: Option<Comparison>,
    ) -> Result<LogicalPlan> {
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![field].into(),
            arrow::datatypes::Metadata::default(),
        )?);
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(Self {
                slot,
                schema,
                comparison,
            }),
        }))
    }

    /// Returns the ordinal in the calling dependent scalar.
    #[doc(hidden)]
    pub fn slot(&self) -> usize {
        self.slot
    }

    /// Restores the original comparison with the current probe and input.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn restore_comparison(&self, probe: Expr, query: Subquery) -> Result<Expr> {
        let probe = Box::new(probe);
        match self.comparison {
            Some(Comparison::In { negated }) => {
                Ok(Expr::InSubquery(InSubquery::new(probe, query, negated)))
            }
            Some(Comparison::Quantified { op, quantifier }) => Ok(Expr::SetComparison(
                SetComparison::new(probe, query, op, quantifier),
            )),
            None => not_impl_err!("SQL cannot render a captured scalar as a relation"),
        }
    }
}

impl PartialOrd for ScalarCapture {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.slot.cmp(&other.slot))
            .filter(|order| *order != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for ScalarCapture {
    fn name(&self) -> &'static str {
        "ScalarCapture"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ScalarCapture: slot={}", self.slot)
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !exprs.is_empty() || !inputs.is_empty() {
            return internal_err!("ScalarCapture is a leaf");
        }
        Ok(self.clone())
    }
}

/// Evaluates the first argument (a subquery) under the remaining arguments
/// (the current binding). Only an asynchronous physical demand edge calls it.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DependentScalar {
    signature: Signature,
    name: String,
    allow_memoization: bool,
    allow_lookup: bool,
}

impl DependentScalar {
    /// Creates the logical demand expression with the original output name.
    #[doc(hidden)]
    pub fn expression(
        name: String,
        allow_memoization: bool,
        allow_lookup: bool,
        args: Vec<Expr>,
    ) -> Expr {
        ScalarUDF::from(Self {
            signature: Signature::variadic_any(Volatility::Volatile),
            name,
            allow_memoization,
            allow_lookup,
        })
        .call(args)
    }

    /// Whether execution may cache a scalar result for repeated bindings.
    /// A memory limit can still prevent reuse.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn allows_memoization(&self) -> bool {
        self.allow_memoization
    }

    /// Whether execution may build a lookup over the inner input independently
    /// of the current binding.
    #[doc(hidden)]
    pub fn allows_lookup(&self) -> bool {
        self.allow_lookup
    }
}

impl ScalarUDFImpl for DependentScalar {
    fn name(&self) -> &'static str {
        "__datafusion_dependent_scalar"
    }

    fn schema_name(&self, _: &[Expr]) -> Result<String> {
        Ok(self.name.clone())
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::clone(&args.arg_fields[0]))
    }

    fn short_circuits(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("dependent scalar requires an asynchronous demand edge")
    }
}
