// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `PartitionedFile::extensions` survive serialization, or serialization fails.

use std::sync::Arc;

use datafusion::arrow::array::{AsArray, Int32Array, RecordBatch};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileScanConfigBuilder, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use datafusion::physical_plan::proto::ExecutionPlanEncodeCtx;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use datafusion_common::Result;
use datafusion_datasource::file_extension::FileExtension;
use datafusion_datasource_parquet::{
    ParquetAccessPlan, ParquetRowSelection, RowGroupAccess,
};
use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};
use datafusion_proto::protobuf::{self, FileExtensionNode};
use tempfile::TempDir;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
}

/// A file with ids 1 and 2 in the first row group, and 3 and 4 in the second one.
fn two_row_groups() -> Result<(TempDir, PartitionedFile)> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("t.parquet");
    let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, schema(), None)?;
    for ids in [[1, 2], [3, 4]] {
        let ids = Arc::new(Int32Array::from(ids.to_vec()));
        writer.write(&RecordBatch::try_new(schema(), vec![ids])?)?;
        writer.flush()?;
    }
    writer.close()?;
    let file = PartitionedFile::from_path(path.to_str().unwrap().to_string())?;
    Ok((dir, file))
}

fn parquet_scan(file: PartitionedFile) -> Arc<dyn ExecutionPlan> {
    let source = Arc::new(ParquetSource::new(schema()));
    DataSourceExec::from_data_source(
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_file(file)
            .build(),
    )
}

fn round_trip(
    plan: Arc<dyn ExecutionPlan>,
    ctx: &SessionContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    physical_plan_from_bytes(&physical_plan_to_bytes(plan)?, &ctx.task_ctx())
}

fn only_file(plan: &Arc<dyn ExecutionPlan>) -> &PartitionedFile {
    let config = plan
        .downcast_ref::<DataSourceExec>()
        .unwrap()
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .unwrap();
    &config.file_groups[0].files()[0]
}

async fn ids(plan: Arc<dyn ExecutionPlan>) -> Result<Vec<i32>> {
    let batches = collect(plan, SessionContext::new().task_ctx()).await?;
    Ok(batches
        .iter()
        .flat_map(|batch| batch.column(0).as_primitive::<Int32Type>().values())
        .copied()
        .collect())
}

/// Assert the ids before and after a round trip.
async fn assert_ids(file: PartitionedFile, expected: &[i32]) -> Result<()> {
    let plan = parquet_scan(file);
    assert_eq!(ids(Arc::clone(&plan)).await?, expected);
    let decoded = round_trip(plan, &SessionContext::new())?;
    assert_eq!(ids(decoded).await?, expected);
    Ok(())
}

fn first_row_group() -> ParquetAccessPlan {
    ParquetAccessPlan::new(vec![RowGroupAccess::Scan, RowGroupAccess::Skip])
}

#[tokio::test]
async fn parquet_access_plan_selects_the_same_rows() -> Result<()> {
    let (_dir, file) = two_row_groups()?;
    assert_ids(file.with_extension(first_row_group()), &[1, 2]).await
}

#[tokio::test]
async fn parquet_row_selection_selects_the_same_rows() -> Result<()> {
    let (_dir, file) = two_row_groups()?;
    let runs = RowSelection::from(vec![RowSelector::skip(1), RowSelector::select(3)]);
    let mask = RowSelection::from(BooleanBuffer::from(vec![false, true, true, true]));
    for selection in [runs, mask] {
        let extension = ParquetRowSelection::new(selection);
        assert_ids(file.clone().with_extension(extension), &[2, 3, 4]).await?;
    }
    Ok(())
}

#[test]
fn extension_without_try_to_proto_is_an_encode_error() {
    struct Unserializable;
    impl FileExtension for Unserializable {}

    let file = PartitionedFile::new("t.parquet", 10).with_extension(Unserializable);
    let err = physical_plan_to_bytes(parquet_scan(file)).unwrap_err();
    let message = err.strip_backtrace();
    for expected in [
        "extensions of file 't.parquet'",
        "Unserializable does not implement FileExtension::try_to_proto",
    ] {
        assert!(message.contains(expected), "{message}");
    }
}

#[test]
fn extension_that_encodes_to_none_is_left_out() -> Result<()> {
    struct Cache;
    impl FileExtension for Cache {
        fn try_to_proto(
            &self,
            _ctx: &ExecutionPlanEncodeCtx<'_>,
        ) -> Result<Option<FileExtensionNode>> {
            Ok(None)
        }
    }

    let file = PartitionedFile::new("t.parquet", 10).with_extension(Cache);
    let decoded = round_trip(parquet_scan(file), &SessionContext::new())?;
    assert!(only_file(&decoded).extensions.is_empty());
    Ok(())
}

#[test]
fn duplicate_extension_is_a_decode_error() {
    /// Writes a second access plan for the same file.
    struct SecondPlan;
    impl FileExtension for SecondPlan {
        fn try_to_proto(
            &self,
            ctx: &ExecutionPlanEncodeCtx<'_>,
        ) -> Result<Option<FileExtensionNode>> {
            first_row_group().try_to_proto(ctx)
        }
    }

    let file = PartitionedFile::new("t.parquet", 10)
        .with_extension(first_row_group())
        .with_extension(SecondPlan);
    let err = round_trip(parquet_scan(file), &SessionContext::new()).unwrap_err();
    assert!(
        err.to_string().contains("ParquetAccessPlan more than once"),
        "{err}"
    );
}

/// These conversions have no context to convert the extensions with.
#[test]
fn standalone_conversions_reject_extensions() {
    let file = PartitionedFile::new("t.parquet", 10).with_extension(first_row_group());
    let err = protobuf::PartitionedFile::try_from(&file).unwrap_err();
    assert!(err.to_string().contains("ParquetAccessPlan"), "{err}");

    let node = protobuf::PartitionedFile {
        path: "t.parquet".to_string(),
        extensions: vec![FileExtensionNode::default()],
        ..Default::default()
    };
    let err = PartitionedFile::try_from(&node).unwrap_err();
    assert!(err.to_string().contains("has extensions"), "{err}");
}
