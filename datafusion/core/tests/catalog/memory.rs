// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::datatypes::Schema;
use datafusion::catalog::CatalogProvider;
use datafusion::datasource::empty::EmptyTable;
use datafusion::datasource::listing::{
    ListingTable, ListingTableConfig, ListingTableConfigExt, ListingTableUrl,
};
use datafusion::prelude::SessionContext;
use datafusion_catalog::memory::*;
use datafusion_catalog::{SchemaProvider, TableProvider};
use datafusion_common::test_util::batches_to_string;
use futures::executor::block_on;
use insta::assert_snapshot;
use std::sync::{Arc, Barrier};
use std::thread;

#[test]
fn memory_catalog_dereg_nonempty_schema() {
    let cat = Arc::new(MemoryCatalogProvider::new()) as Arc<dyn CatalogProvider>;

    let schema = Arc::new(MemorySchemaProvider::new()) as Arc<dyn SchemaProvider>;
    let test_table =
        Arc::new(EmptyTable::new(Arc::new(Schema::empty()))) as Arc<dyn TableProvider>;
    schema.register_table("t".into(), test_table).unwrap();

    cat.register_schema("foo", schema.clone()).unwrap();

    assert!(
        cat.deregister_schema("foo", false).is_err(),
        "dropping empty schema without cascade should error"
    );
    assert!(cat.deregister_schema("foo", true).unwrap().is_some());
}

#[test]
fn memory_catalog_dereg_nonempty_schema_with_table_removal() {
    let cat = Arc::new(MemoryCatalogProvider::new()) as Arc<dyn CatalogProvider>;

    let schema = Arc::new(MemorySchemaProvider::new()) as Arc<dyn SchemaProvider>;
    let test_table =
        Arc::new(EmptyTable::new(Arc::new(Schema::empty()))) as Arc<dyn TableProvider>;
    schema.register_table("t".into(), test_table).unwrap();

    cat.register_schema("foo", schema.clone()).unwrap();
    schema.deregister_table("t").unwrap();
    assert!(cat.deregister_schema("foo", false).unwrap().is_some());
}

#[test]
fn memory_catalog_dereg_empty_schema() {
    let cat = Arc::new(MemoryCatalogProvider::new()) as Arc<dyn CatalogProvider>;

    let schema = Arc::new(MemorySchemaProvider::new()) as Arc<dyn SchemaProvider>;
    cat.register_schema("foo", schema).unwrap();

    assert!(cat.deregister_schema("foo", false).unwrap().is_some());
}

#[test]
fn memory_catalog_dereg_missing() {
    let cat = Arc::new(MemoryCatalogProvider::new()) as Arc<dyn CatalogProvider>;
    assert!(cat.deregister_schema("foo", false).unwrap().is_none());
}

#[test]
fn default_register_schema_not_supported() {
    // mimic a new CatalogProvider and ensure it does not support registering schemas
    #[derive(Debug)]
    struct TestProvider {}
    impl CatalogProvider for TestProvider {
        fn schema_names(&self) -> datafusion_common::Result<Vec<String>> {
            unimplemented!()
        }

        fn schema(
            &self,
            _name: &str,
        ) -> datafusion_common::Result<Option<Arc<dyn SchemaProvider>>> {
            unimplemented!()
        }
    }

    let schema = Arc::new(MemorySchemaProvider::new()) as Arc<dyn SchemaProvider>;
    let catalog = Arc::new(TestProvider {});

    match catalog.register_schema("foo", schema) {
        Ok(_) => panic!("unexpected OK"),
        Err(e) => assert_eq!(
            e.strip_backtrace(),
            "This feature is not implemented: Registering new schemas is not supported"
        ),
    }
}

#[tokio::test]
async fn test_mem_provider() {
    let provider = MemorySchemaProvider::new();
    let table_name = "test_table_exist";
    assert!(
        !provider
            .table_exist(table_name)
            .expect("table existence lookup should succeed")
    );
    assert!(provider.deregister_table(table_name).unwrap().is_none());
    let test_table = EmptyTable::new(Arc::new(Schema::empty()));
    // register table successfully
    assert!(
        provider
            .register_table(table_name.to_string(), Arc::new(test_table))
            .unwrap()
            .is_none()
    );
    assert!(
        provider
            .table_exist(table_name)
            .expect("table existence lookup should succeed")
    );
    let other_table = EmptyTable::new(Arc::new(Schema::empty()));
    let result = provider.register_table(table_name.to_string(), Arc::new(other_table));
    assert!(result.is_err(), "The table test_table_exist already exists");
}

#[tokio::test]
async fn test_schema_register_listing_table() {
    let testdata = datafusion::test_util::parquet_test_data();
    let testdir = if testdata.starts_with('/') {
        format!("file://{testdata}")
    } else {
        format!("file:///{testdata}")
    };
    let filename = if testdir.ends_with('/') {
        format!("{}{}", testdir, "alltypes_plain.parquet")
    } else {
        format!("{}/{}", testdir, "alltypes_plain.parquet")
    };

    let table_path = ListingTableUrl::parse(filename).unwrap();

    let catalog = MemoryCatalogProvider::new();
    let schema = MemorySchemaProvider::new();

    let ctx = SessionContext::new();

    let config = ListingTableConfig::new(table_path)
        .infer(&ctx.state())
        .await
        .unwrap();
    let table = ListingTable::try_new(config).unwrap();

    schema
        .register_table("alltypes_plain".to_string(), Arc::new(table))
        .unwrap();

    catalog.register_schema("active", Arc::new(schema)).unwrap();
    ctx.register_catalog("cat", Arc::new(catalog));

    let df = ctx
        .sql("SELECT id, bool_col FROM cat.active.alltypes_plain")
        .await
        .unwrap();

    let actual = df.collect().await.unwrap();

    assert_snapshot!(batches_to_string(&actual), @r"
    +----+----------+
    | id | bool_col |
    +----+----------+
    | 4  | true     |
    | 5  | false    |
    | 6  | true     |
    | 7  | false    |
    | 2  | true     |
    | 3  | false    |
    | 0  | true     |
    | 1  | false    |
    +----+----------+
    ");
}

fn empty_table() -> Arc<dyn TableProvider> {
    Arc::new(EmptyTable::new(Arc::new(Schema::empty())))
}

/// Runs `a` and `b` at the same time on a schema that holds the table `t`, many
/// times. Passes their results and the schema's sorted table names to `check`.
fn race_on_schema<A: Send, B: Send>(
    a: impl Fn(&MemorySchemaProvider) -> A + Sync,
    b: impl Fn(&MemorySchemaProvider) -> B,
    check: impl Fn(A, B, Vec<String>),
) {
    for _ in 0..1000 {
        let schema = MemorySchemaProvider::new();
        schema.register_table("t".into(), empty_table()).unwrap();
        let start = Barrier::new(2);
        let (a_result, b_result) = thread::scope(|scope| {
            let a = scope.spawn(|| {
                start.wait();
                a(&schema)
            });
            start.wait();
            let b_result = b(&schema);
            (a.join().unwrap(), b_result)
        });
        let mut names = schema.table_names().unwrap();
        names.sort();
        check(a_result, b_result, names);
    }
}

#[test]
fn memory_schema_rename_races_with_create() {
    let state = SessionContext::new().state();
    race_on_schema(
        |schema| block_on(schema.rename_table(&state, "t", "u")).is_ok(),
        |schema| schema.register_table("u".into(), empty_table()).is_ok(),
        |renamed, created, names| {
            let expected = if renamed { vec!["u"] } else { vec!["t", "u"] };
            assert_eq!((created, names), (!renamed, to_strings(&expected)));
        },
    );
}

#[test]
fn memory_schema_rename_races_with_rename() {
    let state = SessionContext::new().state();
    race_on_schema(
        |schema| block_on(schema.rename_table(&state, "t", "u")).is_ok(),
        |schema| block_on(schema.rename_table(&state, "t", "v")).is_ok(),
        |to_u, to_v, names| {
            let expected = if to_u { "u" } else { "v" };
            assert_eq!((to_v, names), (!to_u, to_strings(&[expected])));
        },
    );
}

/// A concurrent lookup finds the table under its old or its new name
#[test]
fn memory_schema_rename_keeps_the_table_visible() {
    let state = SessionContext::new().state();
    race_on_schema(
        |schema| {
            // Once `u` exists, the rename is past the point this test checks
            while !schema.table_exist("u").unwrap() {
                if !schema.table_exist("t").unwrap() {
                    return schema.table_exist("u").unwrap();
                }
            }
            true
        },
        |schema| block_on(schema.rename_table(&state, "t", "u")).unwrap(),
        |always_found, (), names| {
            assert_eq!((always_found, names), (true, to_strings(&["u"])));
        },
    );
}

fn to_strings(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}
