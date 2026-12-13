// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Metadata, Schema};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, TableReference, internal_err, plan_err,
};

use datafusion_common::tree_node::{Transformed, TreeNodeContainer};

use crate::logical_plan::{Extension, InvariantLevel, UserDefinedLogicalNodeCore};
use crate::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder};

/// Functions with a built-in expansion contract and a known output schema.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TableFunctionKind {
    /// The inclusive native series.
    GenerateSeries,
    /// The exclusive native series.
    Range,
    /// SQL list expansion.
    Unnest,
}

/// Validate the schema positions used by logical and physical expansion.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub fn validate_schema(
    kind: TableFunctionKind,
    ordinality: bool,
    preserve_empty: bool,
    arguments: usize,
    input: &Schema,
    output: &Schema,
) -> Result<()> {
    let output_columns = match kind {
        TableFunctionKind::Unnest if arguments > 0 => arguments,
        TableFunctionKind::Range | TableFunctionKind::GenerateSeries
            if (1..=3).contains(&arguments) =>
        {
            1
        }
        _ => {
            return plan_err!(
                "Invalid TableFunctionExpansion argument count {arguments}"
            );
        }
    };

    let left_width = input.fields().len();
    if output.fields().len() != left_width + output_columns + usize::from(ordinality) {
        return plan_err!(
            "TableFunctionExpansion output width does not match its input and arguments"
        );
    }
    let (left, generated) = output.fields().split_at(left_width);
    for (output, input) in left.iter().zip(input.fields()) {
        if output.data_type() != input.data_type()
            || (input.is_nullable() && !output.is_nullable())
        {
            return plan_err!(
                "TableFunctionExpansion input field {input:?} is incompatible with output field {output:?}"
            );
        }
    }
    if preserve_empty && generated.iter().any(|field| !field.is_nullable()) {
        return plan_err!("TableFunctionExpansion LEFT output fields must be nullable");
    }
    if ordinality && generated.last().unwrap().data_type() != &DataType::Int64 {
        return plan_err!("TableFunctionExpansion ordinality field must be Int64");
    }
    Ok(())
}

/// Expand native table-function arguments for each row of the input.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableFunctionExpansion {
    kind: TableFunctionKind,
    input: Arc<LogicalPlan>,
    args: Vec<Expr>,
    ordinality: bool,
    filter: Option<Expr>,
    preserve_empty: bool,
    schema: DFSchemaRef,
}

impl TableFunctionExpansion {
    /// Plan the function in its original lexical scope.
    pub fn plan(
        kind: TableFunctionKind,
        args: Vec<Expr>,
        fields: Vec<(Option<TableReference>, FieldRef)>,
        ordinality: bool,
    ) -> Result<LogicalPlan> {
        let mut fields = fields;
        if ordinality {
            fields.push((
                None,
                Arc::new(Field::new("ordinality", DataType::Int64, false)),
            ));
        }
        Ok(Self {
            kind,
            input: Arc::new(LogicalPlanBuilder::empty(true).build()?),
            args,
            ordinality,
            filter: None,
            preserve_empty: false,
            schema: Arc::new(DFSchema::new_with_metadata(fields, Metadata::default())?),
        }
        .into_plan())
    }

    /// A lateral factor can rename its outputs, but a projection that
    /// reorders, drops or computes a field needs its own query.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn from_lateral(mut relation: &LogicalPlan) -> Option<&Self> {
        while let LogicalPlan::Projection(projection) = relation {
            let schema = projection.input.schema();
            if projection.expr.len() != schema.fields().len()
                || !projection.expr.iter().zip(schema.iter()).all(|(mut expr, field)| {
                    while let Expr::Alias(alias) = expr {
                        expr = &alias.expr;
                    }
                    matches!(expr, Expr::Column(column) if *column == Column::from(field))
                })
            {
                return None;
            }
            relation = &projection.input;
        }
        let LogicalPlan::Extension(extension) = relation else {
            return None;
        };
        let expansion = extension.node.as_any().downcast_ref::<Self>()?;
        (matches!(expansion.input.as_ref(), LogicalPlan::EmptyRelation(empty)
            if empty.produce_one_row && empty.schema.fields().is_empty())
            && !expansion.preserve_empty
            && expansion.filter.is_none())
        .then_some(expansion)
    }

    /// Attach the lateral left input after resolving the original captures.
    pub fn with_input(
        &self,
        input: Arc<LogicalPlan>,
        args: Vec<Expr>,
        filter: Option<Expr>,
        preserve_empty: bool,
        schema: DFSchemaRef,
    ) -> LogicalPlan {
        Self {
            input,
            args,
            filter,
            preserve_empty,
            schema,
            ..self.clone()
        }
        .into_plan()
    }

    /// The predicate runs after expansion and before a LEFT join supplies
    /// missing rows. Only UNNEST can generate a null value at that point.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn predicate_schema(&self) -> Result<DFSchemaRef> {
        if !self.preserve_empty {
            return Ok(Arc::clone(&self.schema));
        }
        let input_width = self.input.schema().fields().len();
        let values_end = input_width + self.args.len();
        let fields =
            self.input
                .schema()
                .iter()
                .map(|(q, f)| (q.cloned(), Arc::clone(f)))
                .chain(self.schema.iter().enumerate().skip(input_width).map(
                    |(i, (q, f))| {
                        let nullable =
                            self.kind == TableFunctionKind::Unnest && i < values_end;
                        (
                            q.cloned(),
                            Arc::new(f.as_ref().clone().with_nullable(nullable)),
                        )
                    },
                ))
                .collect();
        Ok(Arc::new(DFSchema::new_with_metadata(
            fields,
            self.schema.metadata().clone(),
        )?))
    }

    /// Rewrite each argument in the input scope and ON in the predicate scope.
    /// Keep the distinction here, independent of the order in `expressions()`.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn map_expressions_with_scope<T>(
        &self,
        input: &T,
        predicate_scope: impl FnOnce(&DFSchemaRef) -> T,
        mut rewrite: impl FnMut(Expr, &T) -> Result<Transformed<Expr>>,
    ) -> Result<Transformed<LogicalPlan>> {
        let mut node = self.clone();
        let args =
            std::mem::take(&mut node.args).map_elements(|expr| rewrite(expr, input))?;
        let node = args
            .update_data(|args| {
                node.args = args;
                node
            })
            .transform_sibling(|mut node| {
                let Some(filter) = node.filter.take() else {
                    return Ok(Transformed::no(node));
                };
                let scope = predicate_scope(&node.predicate_schema()?);
                Ok(rewrite(filter, &scope)?.update_data(|filter| {
                    node.filter = Some(filter);
                    node
                }))
            })?;
        Ok(node.update_data(Self::into_plan))
    }

    /// Reconstruct an expansion whose input and arguments already share a scope.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn try_from_encoded(
        kind: TableFunctionKind,
        input: Arc<LogicalPlan>,
        args: Vec<Expr>,
        options: (bool, bool),
        filter: Option<Expr>,
        schema: DFSchemaRef,
    ) -> Result<LogicalPlan> {
        let (ordinality, preserve_empty) = options;
        let expansion = Self {
            kind,
            input,
            args,
            ordinality,
            filter,
            preserve_empty,
            schema,
        };
        expansion.check_invariants(InvariantLevel::Always)?;
        expansion.check_invariants(InvariantLevel::Executable)?;
        Ok(expansion.into_plan())
    }

    fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// Return the native function that generates the rows.
    pub fn kind(&self) -> TableFunctionKind {
        self.kind
    }

    /// Return the row-local argument expressions.
    pub fn args(&self) -> &[Expr] {
        &self.args
    }

    /// Return the optional join predicate.
    pub fn filter(&self) -> Option<&Expr> {
        self.filter.as_ref()
    }

    /// Return whether the expansion generates ordinality.
    pub fn ordinality(&self) -> bool {
        self.ordinality
    }

    /// Return whether to pad the right side when there are no matches.
    pub fn preserve_empty(&self) -> bool {
        self.preserve_empty
    }
}

impl PartialOrd for TableFunctionExpansion {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (
            self.kind,
            &self.input,
            &self.args,
            self.ordinality,
            &self.filter,
            self.preserve_empty,
        )
            .partial_cmp(&(
                other.kind,
                &other.input,
                &other.args,
                other.ordinality,
                &other.filter,
                other.preserve_empty,
            ))
            .filter(|order| *order != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for TableFunctionExpansion {
    fn name(&self) -> &'static str {
        "TableFunctionExpansion"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }
    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }
    fn check_invariants(&self, check: InvariantLevel) -> Result<()> {
        if check == InvariantLevel::Always {
            validate_schema(
                self.kind,
                self.ordinality,
                self.preserve_empty,
                self.args.len(),
                self.input.schema().as_arrow(),
                self.schema.as_arrow(),
            )?;
            // The physical reader addresses slots. Logical expressions also
            // resolve qualified names, including when two slots share a type.
            for ((owner, field), (q, output)) in
                self.input.schema().iter().zip(self.schema.iter())
            {
                if owner != q || field.name() != output.name() {
                    return plan_err!(
                        "TableFunctionExpansion must retain the input fields in order"
                    );
                }
            }
            return Ok(());
        }
        let check_type = |expr: &Expr, schema: &DFSchemaRef| {
            // A predicate like IS NULL has a known return type even when
            // the column it tests is out of scope.
            for column in expr.column_refs() {
                schema.index_of_column(column)?;
            }
            expr.get_type(schema)
        };
        for arg in &self.args {
            check_type(arg, self.input.schema())?;
        }
        if let Some(predicate) = &self.filter
            && check_type(predicate, &self.predicate_schema()?)? != DataType::Boolean
        {
            return plan_err!("TableFunctionExpansion filter must be Boolean");
        }
        Ok(())
    }
    fn expressions(&self) -> Vec<Expr> {
        self.args.iter().chain(&self.filter).cloned().collect()
    }
    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "TableFunctionExpansion: {:?}({})",
            self.kind,
            crate::expr_vec_fmt!(&self.args)
        )
    }
    fn with_exprs_and_inputs(
        &self,
        mut exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if inputs.len() != 1
            || exprs.len() != self.args.len() + usize::from(self.filter.is_some())
        {
            return internal_err!(
                "invalid table function expansion expressions or inputs"
            );
        }
        let filter = self.filter.as_ref().map(|_| exprs.pop().unwrap());
        let rebuilt = Self {
            input: Arc::new(inputs.remove(0)),
            args: exprs,
            filter,
            ..self.clone()
        };
        rebuilt.check_invariants(InvariantLevel::Always)?;
        Ok(rebuilt)
    }
}
