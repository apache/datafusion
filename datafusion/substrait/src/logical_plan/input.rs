// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::consumer::{
    DEFAULT_TIMEZONE, SubstraitConsumer, column_at, from_named_struct_fields,
};
use super::producer::{SubstraitProducer, to_substrait_named_struct};
use datafusion::arrow::datatypes::{DataType, Field, Metadata};
use datafusion::common::{
    DFSchema, DFSchemaRef, Result, TableReference, not_impl_err,
    substrait_datafusion_err, substrait_err,
};
use datafusion::logical_expr::{Expr, LogicalPlan, Projection};
use pbjson_types::Any;
use prost::Message;
use std::sync::Arc;
use substrait::proto::extensions::AdvancedExtension;
use substrait::proto::{ExtensionSingleRel, NamedStruct, Rel, rel};

pub(super) const TYPE_URL: &str =
    "type.googleapis.com/datafusion.substrait.v1.QualifiedInput";

// Substrait projections and aliases preserve positions but can lose both the
// public names and the owners needed to address repeated fields.
#[derive(Clone, PartialEq, Message)]
pub(super) struct InputSchema {
    #[prost(message, optional, tag = "1")]
    schema: Option<NamedStruct>,
    #[prost(message, repeated, tag = "2")]
    pub(super) qualifiers: Vec<Qualifier>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct Qualifier {
    #[prost(string, repeated, tag = "1")]
    pub(super) parts: Vec<String>,
}

// Both the child and its declared schema use the same codec. Comparing the
// decoded copies cannot detect a loss that occurred in both encodings.
pub(super) fn require_exact_type(data_type: &DataType) -> Result<()> {
    match data_type {
        DataType::Timestamp(_, Some(zone)) if zone.as_ref() != DEFAULT_TIMEZONE => {
            not_impl_err!("Substrait cannot preserve timestamp zone {zone}")
        }
        DataType::Struct(fields) => fields
            .iter()
            .try_for_each(|f| require_exact_type(f.data_type())),
        DataType::Dictionary(_, value) => require_exact_type(value),
        DataType::List(field) | DataType::LargeList(field) => {
            if field.name() != Field::LIST_FIELD_DEFAULT_NAME || !field.is_nullable() {
                return not_impl_err!("Substrait cannot preserve list field {field}");
            }
            require_exact_type(field.data_type())
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return substrait_err!("Map entries must be a struct");
            };
            if *sorted
                || entries.name() != "entries"
                || entries.is_nullable()
                || fields.len() != 2
                || fields[0].name() != "key"
                || fields[0].is_nullable()
                || fields[1].name() != "value"
                || !fields[1].is_nullable()
            {
                return not_impl_err!("Substrait cannot preserve map {data_type}");
            }
            require_exact_type(entries.data_type())
        }
        _ => Ok(()),
    }
}

impl Qualifier {
    pub(super) fn table(&self) -> Result<Option<TableReference>> {
        Ok(match self.parts.as_slice() {
            [] => None,
            [table] => Some(TableReference::bare(table.as_str())),
            [schema, table] => {
                Some(TableReference::partial(schema.as_str(), table.as_str()))
            }
            [catalog, schema, table] => Some(TableReference::full(
                catalog.as_str(),
                schema.as_str(),
                table.as_str(),
            )),
            _ => {
                return substrait_err!("Invalid table qualifier");
            }
        })
    }
}

// RelRoot.names can expose two columns named "k" but has no place for
// their owners. Peers that address the result by position need no hint.
pub(super) fn root_hint(
    plan: &LogicalPlan,
    schema: &NamedStruct,
) -> Option<AdvancedExtension> {
    // A bare ASOF join already carries both qualified schemas.
    if matches!(plan, LogicalPlan::AsOfJoin(_)) {
        return None;
    }
    let mut names = std::collections::HashSet::new();
    if plan
        .schema()
        .fields()
        .iter()
        .all(|f| names.insert(f.name()))
    {
        return None;
    }
    let fields = InputSchema::new(plan.schema(), schema.clone());
    Some(AdvancedExtension {
        optimization: vec![Any {
            type_url: TYPE_URL.into(),
            value: fields.encode_to_vec().into(),
        }],
        enhancement: None,
    })
}

impl InputSchema {
    pub(super) fn from_root_hint(
        extension: Option<&AdvancedExtension>,
        names: &[String],
    ) -> Option<Self> {
        let hint = extension?
            .optimization
            .iter()
            .find(|hint| hint.type_url == TYPE_URL)?;
        let fields = Self::decode(hint.value.clone()).ok()?;
        (fields.schema.as_ref()?.names == names).then_some(fields)
    }

    pub(super) fn from_schema(
        producer: &mut impl SubstraitProducer,
        schema: &DFSchemaRef,
    ) -> Result<Self> {
        for field in schema.fields().iter() {
            require_exact_type(field.data_type())?;
        }
        Ok(Self::new(
            schema,
            to_substrait_named_struct(producer, schema)?,
        ))
    }

    fn new(schema: &DFSchemaRef, fields: NamedStruct) -> Self {
        let qualifiers = schema
            .iter()
            .map(|(owner, _)| Qualifier {
                parts: owner.map(TableReference::to_vec).unwrap_or_default(),
            })
            .collect();
        Self {
            schema: Some(fields),
            qualifiers,
        }
    }

    pub(super) fn wrap(
        producer: &mut impl SubstraitProducer,
        input: Box<Rel>,
        schema: &DFSchemaRef,
    ) -> Result<Box<Rel>> {
        let fields = Self::from_schema(producer, schema)?;
        Ok(Box::new(Rel {
            rel_type: Some(rel::RelType::ExtensionSingle(Box::new(
                ExtensionSingleRel {
                    common: None,
                    input: Some(input),
                    detail: Some(Any {
                        type_url: TYPE_URL.into(),
                        value: fields.encode_to_vec().into(),
                    }),
                },
            ))),
        }))
    }

    pub(super) fn into_schema(
        self,
        consumer: &impl SubstraitConsumer,
    ) -> Result<DFSchemaRef> {
        let schema = self
            .schema
            .ok_or_else(|| substrait_datafusion_err!("Missing input schema"))?;
        let fields = from_named_struct_fields(consumer, &schema)?;
        if fields.len() != self.qualifiers.len() {
            return substrait_err!("Missing field qualifiers in input schema");
        }
        let fields = fields
            .iter()
            .zip(self.qualifiers)
            .map(|(field, qualifier)| Ok((qualifier.table()?, Arc::clone(field))))
            .collect::<Result<_>>()?;
        Ok(Arc::new(DFSchema::new_with_metadata(
            fields,
            Metadata::default(),
        )?))
    }

    pub(super) fn bind(
        self,
        consumer: &impl SubstraitConsumer,
        input: LogicalPlan,
    ) -> Result<Arc<LogicalPlan>> {
        let fields = self.into_schema(consumer)?;
        if fields.fields().len() != input.schema().fields().len() {
            return substrait_err!("Input width does not match its declared schema");
        }
        let mut exprs = Vec::with_capacity(fields.fields().len());
        let mut rename = false;
        for (index, (owner, field)) in fields.iter().enumerate() {
            let (actual_owner, actual) = input.schema().qualified_field(index);
            if actual.data_type() != field.data_type()
                || actual.is_nullable() != field.is_nullable()
            {
                return substrait_err!(
                    "Input field {index} differs from its declared type or nullability: {actual:?}, expected {field:?}"
                );
            }
            let column = Expr::Column(column_at(input.schema(), index)?);
            if owner == actual_owner && field.name() == actual.name() {
                exprs.push(column);
            } else {
                rename = true;
                exprs.push(column.alias_qualified(owner.cloned(), field.name()));
            }
        }
        let input = Arc::new(input);
        if rename {
            Ok(Arc::new(LogicalPlan::Projection(Projection::try_new(
                exprs, input,
            )?)))
        } else {
            Ok(input)
        }
    }
}
