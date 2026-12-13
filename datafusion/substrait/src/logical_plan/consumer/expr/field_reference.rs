// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::logical_plan::consumer::{
    SubstraitConsumer, SubstraitConsumerContext, column_at,
};
use datafusion::common::{Column, DFSchema, not_impl_err, substrait_err};
use datafusion::logical_expr::Expr;
use substrait::proto::expression::FieldReference;
use substrait::proto::expression::field_reference::ReferenceType::DirectReference;
use substrait::proto::expression::field_reference::{LambdaParameterReference, RootType};
use substrait::proto::expression::reference_segment::ReferenceType::StructField;

pub async fn from_field_reference(
    consumer: &impl SubstraitConsumer,
    field_ref: &FieldReference,
    input_schema: &DFSchema,
    context: &SubstraitConsumerContext,
) -> datafusion::common::Result<Expr> {
    from_substrait_field_reference(consumer, field_ref, input_schema, context)
}

pub(crate) fn from_substrait_field_reference(
    consumer: &impl SubstraitConsumer,
    field_ref: &FieldReference,
    input_schema: &DFSchema,
    context: &SubstraitConsumerContext,
) -> datafusion::common::Result<Expr> {
    match &field_ref.reference_type {
        Some(DirectReference(direct)) => match &direct.reference_type.as_ref() {
            Some(StructField(struct_field)) => {
                if struct_field.child.is_some() {
                    return not_impl_err!(
                        "Direct reference StructField with child is not supported"
                    );
                }
                let field_idx = usize::try_from(struct_field.field).map_err(|_| {
                    datafusion::common::substrait_datafusion_err!(
                        "Field index {} must be nonnegative",
                        struct_field.field
                    )
                })?;
                match &field_ref.root_type {
                    Some(RootType::RootReference(_)) | None => {
                        Ok(Expr::Column(column_at(input_schema, field_idx)?))
                    }
                    Some(RootType::OuterReference(outer_ref)) => {
                        resolve_outer_reference(consumer, outer_ref, field_idx, context)
                    }
                    Some(RootType::Expression(_)) => not_impl_err!(
                        "Expression root type in field reference is not supported"
                    ),
                    Some(RootType::LambdaParameterReference(
                        LambdaParameterReference { steps_out },
                    )) => context.lambda_variable(*steps_out as usize, field_idx),
                }
            }
            _ => not_impl_err!(
                "Direct reference with types other than StructField is not supported"
            ),
        },
        _ => not_impl_err!("unsupported field ref type"),
    }
}

fn resolve_outer_reference(
    _consumer: &impl SubstraitConsumer,
    outer_ref: &substrait::proto::expression::field_reference::OuterReference,
    field_idx: usize,
    context: &SubstraitConsumerContext,
) -> datafusion::common::Result<Expr> {
    let steps_out = outer_ref.steps_out as usize;
    let Some(outer_schema) = context.get_outer_schema(steps_out) else {
        return substrait_err!(
            "OuterReference with steps_out={steps_out} \
             but no outer schema is available"
        );
    };
    if field_idx >= outer_schema.fields().len() {
        return substrait_err!(
            "OuterReference field index {field_idx} is outside the enclosing schema at steps_out={steps_out}"
        );
    }
    let (qualifier, field) = outer_schema.qualified_field(field_idx);
    let col = Column::from((qualifier, field));
    let reference = context.scoped_outer_reference(&col, field, field_idx, steps_out)?;
    Ok(Expr::OuterReferenceColumn(reference, col))
}

#[cfg(test)]
mod tests {
    use crate::logical_plan::consumer::SubstraitConsumerContext;
    use datafusion::{
        common::{DFSchema, assert_contains},
        prelude::SessionContext,
    };
    use substrait::proto::{
        Type,
        expression::{
            FieldReference, ReferenceSegment,
            field_reference::{self, LambdaParameterReference, RootType},
            reference_segment::{ReferenceType, StructField},
        },
        r#type::{I64, Kind},
    };

    use crate::{
        extensions::Extensions,
        logical_plan::consumer::{DefaultSubstraitConsumer, from_field_reference},
    };

    #[tokio::test]
    async fn test_lambda_variable_invalid_steps_out() {
        let lambda_field_ref = lambda_field_ref(0, 99);

        let extensions = Extensions::default();
        let session_state = SessionContext::new().state();
        let consumer = DefaultSubstraitConsumer::new(&extensions, &session_state);

        let err = from_field_reference(
            &consumer,
            &lambda_field_ref,
            DFSchema::empty_ref(),
            &SubstraitConsumerContext::default(),
        )
        .await
        .unwrap_err();

        assert_contains!(err.to_string(), "No lambda at 99 steps out, got only 0");
    }

    #[tokio::test]
    async fn test_lambda_variable_invalid_field_idx() {
        let lambda_field_ref = lambda_field_ref(1, 0);

        let extensions = Extensions::default();
        let session_state = SessionContext::new().state();
        let consumer = DefaultSubstraitConsumer::new(&extensions, &session_state);
        let (context, _names) = SubstraitConsumerContext::default()
            .with_lambda_parameters(
                &consumer,
                &[Type {
                    kind: Some(Kind::I64(I64::default())),
                }],
                DFSchema::empty_ref(),
            )
            .unwrap();

        let err = from_field_reference(
            &consumer,
            &lambda_field_ref,
            DFSchema::empty_ref(),
            &context,
        )
        .await
        .unwrap_err();

        assert_contains!(
            err.to_string(),
            "At lambda 0 steps out, no field at index 1, got only 1"
        );
    }

    #[tokio::test]
    async fn outer_reference_field_index_is_checked() {
        let extensions = Extensions::default();
        let state = SessionContext::new().state();
        let consumer = DefaultSubstraitConsumer::new(&extensions, &state);
        let context = SubstraitConsumerContext::default()
            .with_outer_schema(DFSchema::empty_ref().clone());
        let mut field_ref = lambda_field_ref(1, 0);
        field_ref.root_type =
            Some(RootType::OuterReference(field_reference::OuterReference {
                steps_out: 1,
            }));
        let err =
            from_field_reference(&consumer, &field_ref, DFSchema::empty_ref(), &context)
                .await
                .unwrap_err();
        assert_contains!(err.to_string(), "OuterReference field index 1");
    }

    fn lambda_field_ref(field: i32, steps_out: u32) -> FieldReference {
        FieldReference {
            reference_type: Some(field_reference::ReferenceType::DirectReference(
                ReferenceSegment {
                    reference_type: Some(ReferenceType::StructField(Box::new(
                        StructField { field, child: None },
                    ))),
                },
            )),
            root_type: Some(RootType::LambdaParameterReference(
                LambdaParameterReference { steps_out },
            )),
        }
    }
}
