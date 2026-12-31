// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use chrono::DateTime;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{
    ScalarValue, TableReference, not_impl_err, plan_datafusion_err, plan_err,
    substrait_datafusion_err, substrait_err,
};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::{DataSourceExec, MemorySourceConfig};
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, ParquetSource,
};
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use object_store::ObjectMeta;
use substrait::proto::expression::MaskExpression;
use substrait::proto::expression::RexType;
use substrait::proto::read_rel::local_files::file_or_files::PathType;
use substrait::proto::read_rel::{NamedTable, ReadType};
use substrait::proto::{Expression, ReadRel};

use super::df_schema;
use super::project_by_indices;
use crate::logical_plan::consumer::{
    DefaultSubstraitConsumer as DefaultLogicalSubstraitConsumer, from_substrait_literal,
    from_substrait_named_struct,
};
use crate::physical_plan::consumer::{SubstraitConsumer, SubstraitConsumerContext};
use crate::variation_const::{
    DEFAULT_CONTAINER_TYPE_VARIATION_REF, LARGE_CONTAINER_TYPE_VARIATION_REF,
    VIEW_CONTAINER_TYPE_VARIATION_REF,
};
use substrait::proto::Type;
use substrait::proto::r#type::{Kind, Nullability};

/// Convert a Substrait [`ReadRel`] into a physical scan.
pub async fn from_read_rel(
    consumer: &impl SubstraitConsumer,
    read: &ReadRel,
    context: &SubstraitConsumerContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    if read.advanced_extension.is_some() {
        return not_impl_err!("Read with AdvancedExtension is not supported");
    }

    let named_struct = read
        .base_schema
        .as_ref()
        .ok_or_else(|| substrait_datafusion_err!("Missing base schema in the read"))?;
    let logical_consumer = DefaultLogicalSubstraitConsumer::new(
        consumer.get_extensions(),
        consumer.session_state(),
    );
    let named_schema = from_substrait_named_struct(&logical_consumer, named_struct)?;
    let arrow_schema: SchemaRef = Arc::new(named_schema.as_arrow().clone());

    let mut plan = match &read.read_type {
        Some(ReadType::LocalFiles(files)) => {
            consume_local_files(read, files, Arc::clone(&arrow_schema))?
        }
        Some(ReadType::NamedTable(named_table)) => {
            consume_named_table(consumer, named_table, &arrow_schema).await?
        }
        Some(ReadType::VirtualTable(virtual_table)) => consume_virtual_table(
            &logical_consumer,
            virtual_table,
            named_struct,
            &arrow_schema,
        )?,
        other => not_impl_err!("Unsupported Readtype: {other:?}")?,
    };

    // LocalFiles currently folds projection into the Parquet scan when there is
    // no filter, matching the historical physical consumer. Other reads apply
    // filter first, then projection, so filter field references stay aligned
    // with the base schema.
    let projection = projection_indices(read.projection.as_ref());
    let local_files_projected_in_scan =
        matches!(read.read_type, Some(ReadType::LocalFiles(_))) && read.filter.is_none();

    if let Some(filter) = read.filter.as_deref() {
        plan = apply_filter(consumer, plan, filter, context).await?;
    }

    if !local_files_projected_in_scan && let Some(indices) = projection.as_ref() {
        plan = project_by_indices(plan, indices, None)?;
    }

    Ok(plan)
}

fn consume_local_files(
    read: &ReadRel,
    files: &substrait::proto::read_rel::LocalFiles,
    schema: SchemaRef,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Keep the historical field parser for LocalFiles so existing Parquet
    // roundtrip plans continue to decode with the same physical schema.
    let schema = if schema.fields().is_empty() {
        schema
    } else if let Some(named) = read.base_schema.as_ref()
        && let Some(struc) = named.r#struct.as_ref()
    {
        match named
            .names
            .iter()
            .zip(struc.types.iter())
            .map(|(name, ty)| to_legacy_field(name, ty))
            .collect::<Result<Vec<Field>>>()
        {
            Ok(fields) => Arc::new(Schema::new(fields)),
            Err(_) => schema,
        }
    } else {
        schema
    };

    let source = Arc::new(ParquetSource::new(Arc::clone(&schema)));
    let mut base_config_builder =
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source);

    let mut file_groups = vec![];
    for file in &files.items {
        let path = if let Some(path_type) = &file.path_type {
            match path_type {
                PathType::UriPath(path)
                | PathType::UriPathGlob(path)
                | PathType::UriFile(path)
                | PathType::UriFolder(path) => Ok(path.clone()),
            }
        } else {
            Err(DataFusionError::Substrait("Missing PathType".to_string()))
        }?;

        let last_modified = DateTime::parse_from_str(
            "1970 Jan 1 00:00:00.000 +0000",
            "%Y %b %d %H:%M:%S%.3f %z",
        )
        .unwrap();
        let partitioned_file = PartitionedFile::new_from_meta(ObjectMeta {
            last_modified: last_modified.into(),
            location: path.into(),
            size: 0,
            e_tag: None,
            version: None,
        });

        let part_index = file.partition_index as usize;
        while part_index >= file_groups.len() {
            file_groups.push(FileGroup::default());
        }
        file_groups[part_index].push(partitioned_file)
    }

    base_config_builder = base_config_builder.with_file_groups(file_groups);

    if read.filter.is_none()
        && let Some(indices) = projection_indices(read.projection.as_ref())
    {
        base_config_builder =
            base_config_builder.with_projection_indices(Some(indices))?;
    }

    Ok(DataSourceExec::from_data_source(
        base_config_builder.build(),
    ))
}

async fn consume_named_table(
    consumer: &impl SubstraitConsumer,
    named_table: &NamedTable,
    base_schema: &SchemaRef,
) -> Result<Arc<dyn ExecutionPlan>> {
    let table_ref = table_reference_from_names(&named_table.names)?;
    let provider = consumer
        .resolve_table_ref(&table_ref)
        .await?
        .ok_or_else(|| plan_datafusion_err!("No table named '{table_ref}'"))?;

    // Scan the full table. Filter and projection are applied by from_read_rel
    // so Substrait field references stay aligned with the base schema.
    let plan = provider
        .scan(consumer.session_state(), None, &[], None)
        .await?;
    align_to_base_schema(plan, base_schema)
}

fn align_to_base_schema(
    plan: Arc<dyn ExecutionPlan>,
    base_schema: &SchemaRef,
) -> Result<Arc<dyn ExecutionPlan>> {
    let scan_schema = plan.schema();
    if scan_schema.fields().len() == base_schema.fields().len()
        && scan_schema
            .fields()
            .iter()
            .zip(base_schema.fields())
            .all(|(left, right)| left.name() == right.name())
    {
        return Ok(plan);
    }

    let mut exprs = Vec::with_capacity(base_schema.fields().len());
    for field in base_schema.fields() {
        let idx = scan_schema.index_of(field.name()).map_err(|_| {
            DataFusionError::Plan(format!(
                "NamedTable scan is missing field '{}'",
                field.name()
            ))
        })?;
        exprs.push((
            Arc::new(datafusion::physical_expr::expressions::Column::new(
                field.name(),
                idx,
            )) as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            field.name().clone(),
        ));
    }
    Ok(Arc::new(
        datafusion::physical_plan::projection::ProjectionExec::try_new(exprs, plan)?,
    ))
}

fn consume_virtual_table(
    consumer: &DefaultLogicalSubstraitConsumer<'_>,
    virtual_table: &substrait::proto::read_rel::VirtualTable,
    named_struct: &substrait::proto::NamedStruct,
    schema: &SchemaRef,
) -> Result<Arc<dyn ExecutionPlan>> {
    if virtual_table.expressions.is_empty() {
        return Ok(Arc::new(EmptyExec::new(Arc::clone(schema))));
    }

    let is_produce_one_row = virtual_table.expressions.len() == 1
        && schema.fields().is_empty()
        && virtual_table.expressions[0].fields.is_empty();
    if is_produce_one_row {
        return Ok(Arc::new(PlaceholderRowExec::new(Arc::clone(schema))));
    }

    let mut columns: Vec<Vec<ScalarValue>> = vec![Vec::new(); schema.fields().len()];
    for row in &virtual_table.expressions {
        if row.fields.len() != schema.fields().len() {
            return substrait_err!(
                "Field count mismatch: expected {} fields but found {} in virtual table row",
                schema.fields().len(),
                row.fields.len()
            );
        }
        let mut name_idx = 0;
        for (col_idx, expression) in row.fields.iter().enumerate() {
            name_idx += 1;
            let scalar = match expression.rex_type.as_ref() {
                Some(RexType::Literal(lit)) => from_substrait_literal(
                    consumer,
                    lit,
                    &named_struct.names,
                    &mut name_idx,
                )?,
                _ => {
                    return not_impl_err!(
                        "VirtualTable currently supports literal values only"
                    );
                }
            };
            columns[col_idx].push(scalar);
        }
    }

    let arrays = columns
        .into_iter()
        .zip(schema.fields())
        .map(|(values, field)| scalars_to_array(&values, field.data_type()))
        .collect::<Result<Vec<ArrayRef>>>()?;
    let batch = RecordBatch::try_new(Arc::clone(schema), arrays)?;
    MemorySourceConfig::try_new_from_batches(Arc::clone(schema), vec![batch])
        .map(|plan| plan as Arc<dyn ExecutionPlan>)
}

async fn apply_filter(
    consumer: &impl SubstraitConsumer,
    plan: Arc<dyn ExecutionPlan>,
    filter: &Expression,
    context: &SubstraitConsumerContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = df_schema(&plan)?;
    let predicate = consumer
        .consume_expression(filter, &schema, context)
        .await?;
    Ok(Arc::new(FilterExec::try_new(predicate, plan)?))
}

fn projection_indices(projection: Option<&MaskExpression>) -> Option<Vec<usize>> {
    projection.and_then(|mask| {
        mask.select.as_ref().map(|select| {
            select
                .struct_items
                .iter()
                .map(|item| item.field as usize)
                .collect()
        })
    })
}

fn table_reference_from_names(names: &[String]) -> Result<TableReference> {
    match names.len() {
        0 => plan_err!("No table name found in NamedTable"),
        1 => Ok(TableReference::Bare {
            table: names[0].clone().into(),
        }),
        2 => Ok(TableReference::Partial {
            schema: names[0].clone().into(),
            table: names[1].clone().into(),
        }),
        _ => Ok(TableReference::Full {
            catalog: names[0].clone().into(),
            schema: names[1].clone().into(),
            table: names[2].clone().into(),
        }),
    }
}

fn scalars_to_array(values: &[ScalarValue], data_type: &DataType) -> Result<ArrayRef> {
    if values.is_empty() {
        return Ok(datafusion::arrow::array::new_empty_array(data_type));
    }
    ScalarValue::iter_to_array(values.iter().cloned())
}

fn to_legacy_field(name: &String, r#type: &Type) -> Result<Field> {
    let Some(kind) = r#type.kind.as_ref() else {
        return substrait_err!("Missing kind in the type with name {}", name);
    };

    let mut nullable = false;
    let data_type = match kind {
        Kind::Bool(boolean) => {
            nullable = is_nullable(boolean.nullability);
            Ok(DataType::Boolean)
        }
        Kind::I64(i64) => {
            nullable = is_nullable(i64.nullability);
            Ok(DataType::Int64)
        }
        Kind::Fp64(fp64) => {
            nullable = is_nullable(fp64.nullability);
            Ok(DataType::Float64)
        }
        Kind::String(string) => {
            nullable = is_nullable(string.nullability);
            match string.type_variation_reference {
                DEFAULT_CONTAINER_TYPE_VARIATION_REF => Ok(DataType::Utf8),
                LARGE_CONTAINER_TYPE_VARIATION_REF => Ok(DataType::LargeUtf8),
                VIEW_CONTAINER_TYPE_VARIATION_REF => Ok(DataType::Utf8View),
                _ => substrait_err!(
                    "Invalid type variation found for substrait string type class: {}",
                    string.type_variation_reference
                ),
            }
        }
        Kind::Binary(binary) => {
            nullable = is_nullable(binary.nullability);
            match binary.type_variation_reference {
                DEFAULT_CONTAINER_TYPE_VARIATION_REF => Ok(DataType::Binary),
                LARGE_CONTAINER_TYPE_VARIATION_REF => Ok(DataType::LargeBinary),
                VIEW_CONTAINER_TYPE_VARIATION_REF => Ok(DataType::BinaryView),
                _ => substrait_err!(
                    "Invalid type variation found for substrait binary type class: {}",
                    binary.type_variation_reference
                ),
            }
        }
        _ => substrait_err!(
            "Unsupported kind: {:?} in the type with name {}",
            kind,
            name
        ),
    }?;

    Ok(Field::new(name, data_type, nullable))
}

fn is_nullable(nullability: i32) -> bool {
    let Ok(nullability) = Nullability::try_from(nullability) else {
        return true;
    };

    match nullability {
        Nullability::Nullable | Nullability::Unspecified => true,
        Nullability::Required => false,
    }
}
