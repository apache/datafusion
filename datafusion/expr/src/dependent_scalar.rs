// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Internal logical handoff for a checked scalar evaluated at its point of use.

use std::{cmp::Ordering, fmt, sync::Arc};

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, DFSchemaRef, Result, internal_err, not_impl_err};

use crate::expr::{InSubquery, SetComparison, SetQuantifier};
use crate::logical_plan::{
    Extension, MaterializedCteId, MaterializedCteScan, Subquery,
    UserDefinedLogicalNodeCore,
};
use crate::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator,
    ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    binary_expr, lit, scalar_subquery, when,
};

/// Reads a binding or computes a comparison probe for one dependent scalar call.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ScalarCapture {
    source: CaptureSource,
    comparison: Option<Comparison>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CaptureSource {
    Argument { slot: usize, schema: DFSchemaRef },
    DeferredProbe(Arc<LogicalPlan>),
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

impl Comparison {
    fn from_expr(expr: &Expr) -> Option<(&Expr, &Subquery, Self)> {
        match expr {
            Expr::InSubquery(i) => {
                Some((&i.expr, &i.subquery, Self::In { negated: i.negated }))
            }
            Expr::SetComparison(c) => Some((
                &c.expr,
                &c.subquery,
                Self::Quantified {
                    op: c.op,
                    quantifier: c.quantifier,
                },
            )),
            _ => None,
        }
    }

    fn on_empty(self) -> bool {
        match self {
            Self::In { negated } => negated,
            Self::Quantified { quantifier, .. } => quantifier == SetQuantifier::All,
        }
    }
}

impl ScalarCapture {
    /// Constructs a logical leaf for this binding ordinal.
    #[doc(hidden)]
    pub fn plan(slot: usize, field: FieldRef) -> Result<LogicalPlan> {
        Self::argument(slot, field, None)
    }

    /// Returns the right input of a comparison and its result on an empty input.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn comparison_on_empty(expr: &Expr) -> Option<(&Subquery, bool)> {
        Comparison::from_expr(expr)
            .map(|(_, query, comparison)| (query, comparison.on_empty()))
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
        expr: &Expr,
        input: &DFSchema,
        args: &mut Vec<Expr>,
        has_candidate: Option<Expr>,
    ) -> Result<LogicalPlan> {
        let Some((probe, _, comparison)) = Comparison::from_expr(expr) else {
            return internal_err!("expected a membership or quantified comparison");
        };
        let name = "__datafusion_mark_probe";
        let Some(has_candidate) = has_candidate else {
            let (_, field) = probe.to_field(input)?;
            let field = Arc::unwrap_or_clone(field).with_name(name);
            let slot = args.len();
            args.push(probe.clone());
            return Self::argument(slot, Arc::new(field), Some(comparison));
        };
        let value = probe
            .clone()
            .transform_up(|expr| {
                // A DataFrame can supply a scalar without a SQL occurrence.
                // Keep it distinct from the presence check and the bindings.
                if let Expr::ScalarSubquery(scalar) = expr {
                    return Ok(Transformed::yes(Expr::ScalarSubquery(
                        scalar.with_scalar_occurrence()?,
                    )));
                }
                let Expr::Column(column) = &expr else {
                    return Ok(Transformed::no(expr));
                };
                let (_, field) = input.qualified_field_from_column(column)?;
                let slot =
                    args.iter().position(|arg| *arg == expr).unwrap_or_else(|| {
                        args.push(expr);
                        args.len() - 1
                    });
                let capture = Self::plan(slot, Arc::clone(field))?;
                Ok(Transformed::yes(scalar_subquery(Arc::new(capture))))
            })?
            .data;
        // The mark needs one probe row even when no candidate exists.
        let value = when(has_candidate, value).end()?.alias(name);
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![value])?
            .build()?;
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(Self {
                source: CaptureSource::DeferredProbe(Arc::new(plan)),
                comparison: Some(comparison),
            }),
        }))
    }

    fn argument(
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
                source: CaptureSource::Argument { slot, schema },
                comparison,
            }),
        }))
    }

    /// Returns the ordinal for a value supplied by the caller.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn slot(&self) -> Option<usize> {
        match self.source {
            CaptureSource::Argument { slot, .. } => Some(slot),
            CaptureSource::DeferredProbe(_) => None,
        }
    }

    /// Recovers the probe inside the candidate check for SQL reconstruction.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn deferred_probe(&self, input_id: MaterializedCteId) -> Result<Expr> {
        if let CaptureSource::DeferredProbe(input) = &self.source
            && let LogicalPlan::Projection(projection) = input.as_ref()
            && let [value] = projection.expr.as_slice()
            && let Expr::Case(case) = value.clone().unalias()
            && case.expr.is_none()
            && case.else_expr.is_none()
            && let [(when, probe)] = case.when_then_expr.as_slice()
            && let Expr::ScalarSubquery(query) = when.as_ref()
            && !MaterializedCteScan::find_in(&query.subquery, input_id)?.is_empty()
        {
            return Ok(probe.as_ref().clone());
        }
        not_impl_err!("SQL cannot restore this deferred comparison probe")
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
        let Some(comparison) = self.comparison else {
            return not_impl_err!("SQL cannot render a captured scalar as a relation");
        };
        if matches!(query.subquery.as_ref(), LogicalPlan::EmptyRelation(e) if !e.produce_one_row)
        {
            return Ok(lit(comparison.on_empty()));
        }
        // Folding away the last capture can turn a guarded comparison into
        // an eager join on replan. A singleton needs just one scalar comparison.
        if query.outer_ref_columns.is_empty()
            && query.subquery.min_rows() == 1
            && query.subquery.max_rows() == Some(1)
        {
            let op = match comparison {
                Comparison::In { negated: false } => Operator::Eq,
                Comparison::In { negated: true } => Operator::NotEq,
                Comparison::Quantified { op, .. } => op,
            };
            return Ok(binary_expr(probe, op, Expr::ScalarSubquery(query)));
        }
        let probe = Box::new(probe);
        match comparison {
            Comparison::In { negated } => {
                Ok(Expr::InSubquery(InSubquery::new(probe, query, negated)))
            }
            Comparison::Quantified { op, quantifier } => Ok(Expr::SetComparison(
                SetComparison::new(probe, query, op, quantifier),
            )),
        }
    }
}

impl PartialOrd for ScalarCapture {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.slot().cmp(&other.slot()))
            .filter(|order| *order != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for ScalarCapture {
    fn name(&self) -> &'static str {
        "ScalarCapture"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        match &self.source {
            CaptureSource::Argument { .. } => vec![],
            CaptureSource::DeferredProbe(input) => vec![input],
        }
    }
    fn schema(&self) -> &DFSchemaRef {
        match &self.source {
            CaptureSource::Argument { schema, .. } => schema,
            CaptureSource::DeferredProbe(input) => input.schema(),
        }
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.slot() {
            Some(slot) => write!(f, "ScalarCapture: slot={slot}"),
            None => write!(f, "ScalarCapture: deferred probe"),
        }
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !exprs.is_empty() || inputs.len() != usize::from(self.slot().is_none()) {
            return internal_err!("Invalid inputs for ScalarCapture");
        }
        let mut result = self.clone();
        if let Some(input) = inputs.into_iter().next() {
            result.source = CaptureSource::DeferredProbe(Arc::new(input));
        }
        Ok(result)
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
