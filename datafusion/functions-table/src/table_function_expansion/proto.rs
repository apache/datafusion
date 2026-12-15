// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion_common::{Result, plan_datafusion_err, plan_err};
use datafusion_expr::table_function_expansion::TableFunctionKind;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::proto::{ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx};
use datafusion_proto_models::protobuf::physical_plan_node::PhysicalPlanType;
use datafusion_proto_models::protobuf::{
    PhysicalPlanNode, TableFunctionExpansionExecNode, TableFunctionExpansionOptions,
    table_function_expansion_exec_node::Projection,
    table_function_expansion_options::Kind,
};

use super::TableFunctionExpansionExec;

/// Write the expansion contract carried by both native plan nodes.
#[doc(hidden)]
pub fn encode_options(
    kind: TableFunctionKind,
    ordinality: bool,
    preserve_empty: bool,
) -> TableFunctionExpansionOptions {
    let kind = match kind {
        TableFunctionKind::GenerateSeries => Kind::GenerateSeries,
        TableFunctionKind::Range => Kind::Range,
        TableFunctionKind::Unnest => Kind::Unnest,
    };
    TableFunctionExpansionOptions {
        kind: kind as i32,
        ordinality: Some(ordinality),
        preserve_empty: Some(preserve_empty),
    }
}

/// Read required options without inferring behavior from absent fields.
#[doc(hidden)]
pub fn decode_options(
    options: Option<&TableFunctionExpansionOptions>,
) -> Result<(TableFunctionKind, bool, bool)> {
    let TableFunctionExpansionOptions {
        kind,
        ordinality,
        preserve_empty,
    } = options.ok_or_else(|| {
        plan_datafusion_err!("TableFunctionExpansion is missing required field 'options'")
    })?;
    let kind = match Kind::try_from(*kind) {
        Ok(Kind::GenerateSeries) => TableFunctionKind::GenerateSeries,
        Ok(Kind::Range) => TableFunctionKind::Range,
        Ok(Kind::Unnest) => TableFunctionKind::Unnest,
        _ => return plan_err!("Unknown TableFunctionExpansion kind {kind}"),
    };
    let ordinality = ordinality.ok_or_else(|| {
        plan_datafusion_err!(
            "TableFunctionExpansion is missing required field 'ordinality'"
        )
    })?;
    let preserve_empty = preserve_empty.ok_or_else(|| {
        plan_datafusion_err!(
            "TableFunctionExpansion is missing required field 'preserve_empty'"
        )
    })?;
    Ok((kind, ordinality, preserve_empty))
}

#[doc(hidden)]
pub use datafusion_expr::table_function_expansion::validate_schema;

impl TableFunctionExpansionExec {
    pub(super) fn to_proto(
        &self,
        ctx: &ExecutionPlanEncodeCtx<'_>,
    ) -> Result<PhysicalPlanNode> {
        let expansion = TableFunctionExpansionExecNode {
            input: Some(Box::new(ctx.encode_child(&self.input)?)),
            schema: Some(self.unprojected_schema.as_ref().try_into()?),
            options: Some(encode_options(
                self.kind,
                self.ordinality,
                self.preserve_empty,
            )),
            arguments: ctx.encode_expressions(&self.args)?,
            filter: self
                .filter
                .as_ref()
                .map(|expr| ctx.encode_expr(expr))
                .transpose()?,
            projection: self
                .projection
                .as_ref()
                .map(|indices| {
                    Ok::<_, datafusion_common::DataFusionError>(Projection {
                        indices: indices.iter().map(|&index| index as u64).collect(),
                        schema: Some(self.schema().as_ref().try_into()?),
                    })
                })
                .transpose()?,
            fetch: self.fetch.map(|count| count as u64),
        };
        Ok(PhysicalPlanNode {
            physical_plan_type: Some(PhysicalPlanType::TableFunctionExpansion(Box::new(
                expansion,
            ))),
        })
    }

    /// Decode the checked expansion using the ordinary child and expression codecs.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn try_from_proto(
        expansion: &TableFunctionExpansionExecNode,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let TableFunctionExpansionExecNode {
            input,
            schema,
            options,
            arguments,
            filter,
            projection,
            fetch,
        } = expansion;
        let (kind, ordinality, preserve_empty) = decode_options(options.as_ref())?;
        let input = ctx.decode_required_child(
            input.as_deref(),
            "TableFunctionExpansionExec",
            "input",
        )?;
        let schema = schema.as_ref().ok_or_else(|| {
            plan_datafusion_err!(
                "TableFunctionExpansionExec is missing required field 'schema'"
            )
        })?;
        let unprojected_schema: SchemaRef = Arc::new(schema.try_into()?);
        let input_schema = input.schema();
        validate_schema(
            kind,
            ordinality,
            preserve_empty,
            arguments.len(),
            &input_schema,
            &unprojected_schema,
        )?;
        let args = arguments
            .iter()
            .map(|expr| {
                let expr = ctx.decode_expr(expr, &input_schema)?;
                expr.data_type(&input_schema)?;
                Ok(expr)
            })
            .collect::<Result<Vec<_>>>()?;
        let filter = filter
            .as_ref()
            .map(|expr| ctx.decode_expr(expr, &unprojected_schema))
            .transpose()?;
        if let Some(expr) = &filter
            && expr.data_type(&unprojected_schema)? != DataType::Boolean
        {
            return plan_err!("TableFunctionExpansionExec filter must be Boolean");
        }
        let (schema, projection) = if let Some(projection) = projection {
            if filter.is_some() {
                return plan_err!(
                    "TableFunctionExpansionExec projection cannot be used with its ON filter"
                );
            }
            let indices = projection.indices.iter().map(|&index| {
                usize::try_from(index).map_err(|_| {
                    plan_datafusion_err!("TableFunctionExpansionExec projection index {index} is out of range")
                })
            }).collect::<Result<Vec<_>>>()?;
            let selected = unprojected_schema.project(&indices)?;
            let schema = projection.schema.as_ref().ok_or_else(|| {
                plan_datafusion_err!(
                    "TableFunctionExpansionExec projection is missing its output schema"
                )
            })?;
            let schema: Schema = schema.try_into()?;
            if schema.fields().len() != selected.fields().len()
                || schema.fields().iter().zip(selected.fields()).any(
                    |(actual, source)| {
                        actual.data_type() != source.data_type()
                            || actual.is_nullable() != source.is_nullable()
                    },
                )
            {
                return plan_err!(
                    "TableFunctionExpansionExec projection schema does not match its fields"
                );
            }
            (Arc::new(schema), Some(indices))
        } else {
            (Arc::clone(&unprojected_schema), None)
        };
        let fetch = fetch.map(usize::try_from).transpose().map_err(|_| {
            plan_datafusion_err!("TableFunctionExpansionExec fetch is out of range")
        })?;
        Ok(Arc::new(Self {
            properties: Self::properties(schema, &input),
            input,
            kind,
            args,
            filter,
            ordinality,
            preserve_empty,
            fetch,
            unprojected_schema,
            projection,
        }))
    }
}
