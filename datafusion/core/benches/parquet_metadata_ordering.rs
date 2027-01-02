// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Compare ordering inference on decoded metadata with the combined footer,
//! statistics and ordering path used by listing tables.

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::Int32Array;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion::prelude::SessionContext;
use datafusion_datasource::file_format::FileFormat;
use datafusion_datasource_parquet::file_format::ParquetFormat;
use datafusion_datasource_parquet::metadata::ordering_from_parquet_metadata;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::SortingColumn;
use parquet::file::properties::WriterProperties;
use tokio::runtime::Builder;

fn schema(a: DataType, b: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("a", a, false),
        Field::new("b", b, false),
    ]))
}

fn parquet_file(groups: i32, ordered: bool) -> Bytes {
    let schema = schema(DataType::Int32, DataType::Int32);
    let keys = (0..2)
        .map(|column_idx| SortingColumn {
            column_idx,
            descending: false,
            nulls_first: false,
        })
        .collect();
    let props = WriterProperties::builder()
        .set_sorting_columns(ordered.then_some(keys))
        .build();
    let mut writer =
        ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), Some(props)).unwrap();
    for i in 0..groups {
        // Equal first keys at adjacent boundaries require checking the second key.
        let a = Arc::new(Int32Array::from(vec![i, i + 1]));
        let b = Arc::new(Int32Array::from(vec![2 * i, 2 * i + 1]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![a, b]).unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.into_inner().unwrap().into()
}

fn parquet_metadata_ordering(c: &mut Criterion) {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let state = SessionContext::new().state();
    let format = ParquetFormat::default();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("sorted.parquet");
    let mut group = c.benchmark_group("parquet_metadata_ordering");
    for groups in [1, 8, 32] {
        for (name, ordered, a, b) in [
            ("no_ordering", false, DataType::Int32, DataType::Int32),
            ("identity", true, DataType::Int32, DataType::Int32),
            ("widen", true, DataType::Int64, DataType::Int32),
            ("unsafe_first", true, DataType::Utf8, DataType::Int32),
            ("unsafe_second", true, DataType::Int64, DataType::Utf8),
        ] {
            let file = parquet_file(groups, ordered);
            let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap();
            let metadata = reader.metadata();
            assert_eq!(metadata.num_row_groups(), groups as usize);
            rt.block_on(store.put(&path, file.into())).unwrap();
            let object = rt.block_on(store.head(&path)).unwrap();
            let table = schema(a, b);
            group.bench_function(
                BenchmarkId::new(format!("ordering/{name}"), groups),
                |b| {
                    b.iter(|| {
                        ordering_from_parquet_metadata(
                            black_box(metadata),
                            black_box(&table),
                        )
                        .unwrap()
                    })
                },
            );
            group.bench_function(
                BenchmarkId::new(format!("combined/{name}"), groups),
                |b| {
                    b.to_async(&rt).iter(|| async {
                        format
                            .infer_stats_and_ordering(
                                &state,
                                &store,
                                Arc::clone(&table),
                                &object,
                            )
                            .await
                            .unwrap()
                    })
                },
            );
        }
    }
}

criterion_group!(benches, parquet_metadata_ordering);
criterion_main!(benches);
