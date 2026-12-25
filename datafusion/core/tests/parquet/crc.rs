// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion::prelude::{ParquetReadOptions, SessionContext};
use datafusion::test_util::parquet_test_data;

async fn read_parquet_batches(file_name: &str) -> datafusion::error::Result<usize> {
    let path = format!("{}/{file_name}", parquet_test_data());
    let ctx = SessionContext::new();
    let batches = ctx
        .read_parquet(&path, ParquetReadOptions::default())
        .await?
        .collect()
        .await?;
    Ok(batches.iter().map(|b| b.num_rows()).sum())
}

#[tokio::test]
async fn test_corrupt_data_page_crc() {
    let err = read_parquet_batches("datapage_v1-corrupt-checksum.parquet")
        .await
        .expect_err("expected CRC verification error on corrupt data page")
        .to_string();

    assert!(
        err.contains("Page CRC checksum mismatch"),
        "unexpected error message: {err}"
    );
}

#[tokio::test]
async fn test_corrupt_dictionary_page_crc() {
    let err = read_parquet_batches("rle-dict-uncompressed-corrupt-checksum.parquet")
        .await
        .expect_err("expected CRC verification error on corrupt dictionary page")
        .to_string();

    assert!(
        err.contains("Page CRC checksum mismatch"),
        "unexpected error message: {err}"
    );
}

#[tokio::test]
async fn test_valid_checksum_parquet_files() {
    for file_name in [
        "datapage_v1-uncompressed-checksum.parquet",
        "datapage_v1-snappy-compressed-checksum.parquet",
        "plain-dict-uncompressed-checksum.parquet",
        "rle-dict-snappy-checksum.parquet",
    ] {
        let num_rows = read_parquet_batches(file_name)
            .await
            .unwrap_or_else(|e| panic!("expected {file_name} to succeed, got: {e}"));
        assert!(num_rows > 0, "expected rows from {file_name}");
    }
}

#[tokio::test]
async fn test_parquet_without_crc() {
    let num_rows = read_parquet_batches("alltypes_plain.parquet")
        .await
        .expect("Parquet files without page CRCs should still read cleanly");
    assert_eq!(num_rows, 8);
}
