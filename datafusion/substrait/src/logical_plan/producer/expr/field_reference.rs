// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::logical_plan::producer::SubstraitProducer;
use std::sync::Arc;

use datafusion::arrow::datatypes::FieldRef;
use datafusion::common::{Column, DFSchemaRef, substrait_err};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::expr::SqlOuterReference;
use substrait::proto::Expression;
use substrait::proto::expression::field_reference::{
    OuterReference, ReferenceType, RootReference, RootType,
};
use substrait::proto::expression::{
    FieldReference, ReferenceSegment, RexType, reference_segment,
};

pub fn from_column(
    col: &Column,
    schema: &DFSchemaRef,
) -> datafusion::common::Result<Expression> {
    let index = schema.index_of_column(col)?;
    substrait_field_ref(index)
}

pub(crate) fn substrait_field_ref(
    index: usize,
) -> datafusion::common::Result<Expression> {
    substrait_field_ref_with_root(index, RootType::RootReference(RootReference {}))
}

fn substrait_field_ref_with_root(
    index: usize,
    root_type: RootType,
) -> datafusion::common::Result<Expression> {
    Ok(Expression {
        rex_type: Some(RexType::Selection(Box::new(FieldReference {
            reference_type: Some(ReferenceType::DirectReference(ReferenceSegment {
                reference_type: Some(reference_segment::ReferenceType::StructField(
                    Box::new(reference_segment::StructField {
                        field: index as i32,
                        child: None,
                    }),
                )),
            })),
            root_type: Some(root_type),
        }))),
    })
}

/// Try to convert an [Expr] to a [FieldReference].
/// Returns `Err` if the [Expr] is not a [Expr::Column].
pub(crate) fn try_to_substrait_field_reference(
    expr: &Expr,
    schema: &DFSchemaRef,
) -> datafusion::common::Result<FieldReference> {
    match expr {
        Expr::Column(col) => {
            let index = schema.index_of_column(col)?;
            Ok(FieldReference {
                reference_type: Some(ReferenceType::DirectReference(ReferenceSegment {
                    reference_type: Some(reference_segment::ReferenceType::StructField(
                        Box::new(reference_segment::StructField {
                            field: index as i32,
                            child: None,
                        }),
                    )),
                })),
                root_type: Some(RootType::RootReference(RootReference {})),
            })
        }
        _ => substrait_err!("Expect a `Column` expr, but found {expr:?}"),
    }
}

/// Convert an outer reference column to a Substrait field reference with an
/// `OuterReference` root type.
///
/// A name alone is sufficient only when it identifies a single enclosing field.
pub fn from_outer_reference_column(
    producer: &mut impl SubstraitProducer,
    col: &Column,
) -> datafusion::common::Result<Expression> {
    from_bound_outer_reference(producer, col, None, None)
}

pub(crate) fn from_bound_outer_reference(
    producer: &impl SubstraitProducer,
    column: &Column,
    field: Option<&FieldRef>,
    annotation: Option<&SqlOuterReference>,
) -> datafusion::common::Result<Expression> {
    let mut candidates = Vec::new();
    for steps_out in 1.. {
        let Some(schema) = producer.get_outer_schema(steps_out) else {
            break;
        };
        for (index, (qualifier, candidate)) in schema.iter().enumerate() {
            if candidate.name() == &column.name
                && column.relation.as_ref().is_none_or(|relation| {
                    qualifier.is_some_and(|qualifier| relation.resolved_eq(qualifier))
                })
            {
                candidates.push((steps_out, index, Arc::clone(candidate)));
            }
        }
    }

    let ambiguous = || {
        datafusion::common::substrait_datafusion_err!(
            "Outer reference column '{column}' is ambiguous in the enclosing schemas"
        )
    };
    let selected = if let Some(binding) = annotation {
        let by_source = |(_, _, candidate): &&(_, _, FieldRef)| {
            Arc::ptr_eq(&binding.source, candidate)
        };
        let by_depth = |(depth, _, _): &&(_, _, FieldRef)| *depth == binding.levels_out;
        let mut bound = candidates.iter().filter(by_source).filter(by_depth);
        match (bound.next(), bound.next()) {
            (Some(at_bound_depth), None) => Some(at_bound_depth),
            (Some(_), Some(_)) => return Err(ambiguous()),
            (None, _) => {
                let mut matching = candidates.iter().filter(by_source);
                match (matching.next(), matching.next()) {
                    (Some(source), None) => Some(source),
                    (Some(_), Some(_)) => return Err(ambiguous()),
                    (None, _) => {
                        let mut matching = candidates.iter().filter(by_depth);
                        match (matching.next(), matching.next()) {
                            (one, None) => one,
                            _ => return Err(ambiguous()),
                        }
                    }
                }
            }
        }
    } else {
        let mut matching = candidates.iter().filter(|(_, _, candidate)| {
            field.is_some_and(|field| Arc::ptr_eq(field, candidate))
        });
        match (matching.next(), matching.next(), candidates.as_slice()) {
            (Some(source), None, _) => Some(source),
            (None, _, [only]) => Some(only),
            (None, _, []) => None,
            _ => return Err(ambiguous()),
        }
    };

    let Some((steps_out, index, candidate)) = selected else {
        return substrait_err!(
            "Outer reference column '{column}' could not be resolved against the enclosing schemas"
        );
    };
    if field.is_some_and(|field| candidate.data_type() != field.data_type()) {
        return substrait_err!(
            "Outer reference column '{column}' has a different type from its binding"
        );
    }
    substrait_field_ref_with_root(
        *index,
        RootType::OuterReference(OuterReference {
            steps_out: *steps_out as u32,
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical_plan::producer::DefaultSubstraitProducer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::{DFSchema, Result};
    use datafusion::execution::SessionStateBuilder;
    use std::sync::Arc;

    #[test]
    fn to_field_reference() -> Result<()> {
        let expression = substrait_field_ref(2)?;

        match &expression.rex_type {
            Some(RexType::Selection(field_ref)) => {
                assert_eq!(
                    field_ref
                        .root_type
                        .clone()
                        .expect("root type should be set"),
                    RootType::RootReference(RootReference {})
                );
            }

            _ => panic!("Should not be anything other than field reference"),
        }
        Ok(())
    }

    #[test]
    fn unresolvable_outer_reference_column() -> Result<()> {
        let state = SessionStateBuilder::default().build();
        let mut producer = DefaultSubstraitProducer::new(&state);
        let col = Column::from_qualified_name("data.a");

        // Empty outer schema stack: nothing to resolve against.
        let err = from_outer_reference_column(&mut producer, &col).unwrap_err();
        assert!(err.to_string().contains("could not be resolved"));

        // Non-empty stack whose schemas don't contain the column.
        let outer_schema = Arc::new(DFSchema::try_from(Schema::new(vec![Field::new(
            "unrelated",
            DataType::Int64,
            true,
        )]))?);
        producer.push_outer_schema(outer_schema);
        let err = from_outer_reference_column(&mut producer, &col).unwrap_err();
        assert!(err.to_string().contains("could not be resolved"));
        Ok(())
    }
}
