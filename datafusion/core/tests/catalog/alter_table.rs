// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Tests that `ALTER TABLE` reaches the schema provider's `alter_table` and
//! `rename_table` with the changes DataFusion checked.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, Session, TableProvider};
use datafusion::datasource::MemTable;
use datafusion::logical_expr::{TableChange, TableType, lit};
use datafusion::prelude::SessionContext;
use datafusion_catalog::memory::MemorySchemaProvider;
use datafusion_common::test_util::batches_to_string;
use datafusion_common::{Result, exec_err};
use tempfile::TempDir;

/// A call DataFusion made to [`RecordingSchema`]
#[derive(Debug, PartialEq)]
enum Call {
    Alter {
        session_id: String,
        table: String,
        changes: Vec<TableChange>,
    },
    Rename {
        session_id: String,
        table: String,
        new_name: String,
    },
}

/// A schema that records `alter_table` and `rename_table` calls instead of
/// making them. Looking up the table `broken` fails.
#[derive(Debug, Default)]
struct RecordingSchema {
    inner: MemorySchemaProvider,
    calls: Mutex<Vec<Call>>,
    /// How many times a table was loaded with `table`
    loads: AtomicUsize,
}

impl RecordingSchema {
    fn take_calls(&self) -> Vec<Call> {
        std::mem::take(&mut self.calls.lock().unwrap())
    }
}

#[async_trait]
impl SchemaProvider for RecordingSchema {
    fn table_names(&self) -> Result<Vec<String>> {
        self.inner.table_names()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        self.loads.fetch_add(1, Ordering::Relaxed);
        if name == "broken" {
            return exec_err!("lookup of '{name}' failed");
        }
        self.inner.table(name).await
    }

    async fn table_type(&self, name: &str) -> Result<Option<TableType>> {
        self.inner.table_type(name).await
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        self.inner.register_table(name, table)
    }

    fn table_exist(&self, name: &str) -> Result<bool> {
        self.inner.table_exist(name)
    }

    async fn alter_table(
        &self,
        state: &dyn Session,
        name: &str,
        changes: &[TableChange],
    ) -> Result<()> {
        self.calls.lock().unwrap().push(Call::Alter {
            session_id: state.session_id().to_string(),
            table: name.to_string(),
            changes: changes.to_vec(),
        });
        Ok(())
    }

    async fn rename_table(
        &self,
        state: &dyn Session,
        name: &str,
        new_name: &str,
    ) -> Result<()> {
        self.calls.lock().unwrap().push(Call::Rename {
            session_id: state.session_id().to_string(),
            table: name.to_string(),
            new_name: new_name.to_string(),
        });
        Ok(())
    }
}

/// A context whose schema `remote` is a [`RecordingSchema`] holding the
/// table `t (a INT, b VARCHAR)`
fn ctx_with_recording_schema() -> (SessionContext, Arc<RecordingSchema>) {
    let ctx = SessionContext::new();
    let schema = Arc::new(RecordingSchema::default());
    let table = MemTable::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ])),
        vec![vec![]],
    )
    .unwrap();
    schema
        .register_table("t".to_string(), Arc::new(table))
        .unwrap();
    ctx.catalog("datafusion")
        .unwrap()
        .register_schema("remote", Arc::clone(&schema) as _)
        .unwrap();
    (ctx, schema)
}

async fn run(ctx: &SessionContext, sql: &str) -> Result<()> {
    ctx.sql(sql).await?.collect().await?;
    Ok(())
}

#[tokio::test]
async fn alter_table_receives_checked_changes() {
    let (ctx, schema) = ctx_with_recording_schema();
    run(
        &ctx,
        "ALTER TABLE remote.t \
            DROP COLUMN IF EXISTS missing, \
            ADD COLUMN c BIGINT NOT NULL DEFAULT 7 COMMENT 'a count', \
            RENAME COLUMN a TO z, \
            ALTER COLUMN z TYPE BIGINT, \
            ALTER COLUMN b SET NOT NULL, \
            ALTER COLUMN b DROP DEFAULT, \
            ADD COLUMN IF NOT EXISTS b INT, \
            ADD COLUMN IF NOT EXISTS a INT, \
            SET TBLPROPERTIES ('write.format.default' = 'parquet')",
    )
    .await
    .unwrap();
    assert_eq!(
        schema.take_calls(),
        vec![Call::Alter {
            session_id: ctx.session_id(),
            table: "t".to_string(),
            changes: vec![
                TableChange::AddColumn {
                    field: Arc::new(Field::new("c", DataType::Int64, false)),
                    default: Some(lit(7i64)),
                    comment: Some("a count".to_string()),
                    if_not_exists: false,
                },
                TableChange::RenameColumn {
                    name: "a".to_string(),
                    new_name: "z".to_string(),
                },
                TableChange::SetColumnType {
                    name: "z".to_string(),
                    data_type: DataType::Int64,
                },
                TableChange::SetColumnNullable {
                    name: "b".to_string(),
                    nullable: false,
                },
                TableChange::SetColumnDefault {
                    name: "b".to_string(),
                    default: None,
                },
                // `a` was renamed to `z`, so `ADD COLUMN IF NOT EXISTS a` adds it
                TableChange::AddColumn {
                    field: Arc::new(Field::new("a", DataType::Int32, true)),
                    default: None,
                    comment: None,
                    if_not_exists: true,
                },
                TableChange::SetProperties {
                    properties: vec![(
                        "write.format.default".to_string(),
                        "parquet".to_string()
                    )],
                },
            ],
        }]
    );
}

#[tokio::test]
async fn alter_table_without_changes_left_is_not_called() {
    let (ctx, schema) = ctx_with_recording_schema();
    run(
        &ctx,
        "ALTER TABLE remote.t DROP COLUMN IF EXISTS missing, ADD COLUMN IF NOT EXISTS a INT",
    )
    .await
    .unwrap();
    run(
        &ctx,
        "ALTER TABLE IF EXISTS remote.missing ADD COLUMN c INT",
    )
    .await
    .unwrap();
    assert_eq!(schema.take_calls(), vec![]);
}

#[tokio::test]
async fn rename_table_is_called() {
    let (ctx, schema) = ctx_with_recording_schema();
    run(&ctx, "ALTER TABLE remote.t RENAME TO u").await.unwrap();
    run(&ctx, "ALTER TABLE datafusion.remote.t RENAME TO remote.v")
        .await
        .unwrap();
    run(&ctx, "ALTER TABLE IF EXISTS remote.missing RENAME TO w")
        .await
        .unwrap();
    let rename = |new_name: &str| Call::Rename {
        session_id: ctx.session_id(),
        table: "t".to_string(),
        new_name: new_name.to_string(),
    };
    assert_eq!(schema.take_calls(), vec![rename("u"), rename("v")]);
}

/// A rename needs only the table's type, which a catalog can look up without
/// loading the table. Planning the statement loads it, so this counts the loads
/// of the execution alone.
#[tokio::test]
async fn rename_table_does_not_load_the_table() -> Result<()> {
    let (ctx, schema) = ctx_with_recording_schema();
    let plan = ctx
        .state()
        .create_logical_plan("ALTER TABLE remote.t RENAME TO u")
        .await?;
    schema.loads.store(0, Ordering::Relaxed);
    ctx.execute_logical_plan(plan).await?.collect().await?;

    let rename = Call::Rename {
        session_id: ctx.session_id(),
        table: "t".to_string(),
        new_name: "u".to_string(),
    };
    assert_eq!(schema.take_calls(), vec![rename]);
    assert_eq!(schema.loads.load(Ordering::Relaxed), 0);
    Ok(())
}

#[tokio::test]
async fn alter_table_reports_lookup_failure() {
    let (ctx, schema) = ctx_with_recording_schema();
    for sql in [
        "ALTER TABLE remote.broken ADD COLUMN c INT",
        "ALTER TABLE IF EXISTS remote.broken ADD COLUMN c INT",
        "ALTER TABLE remote.broken RENAME TO c",
        "ALTER TABLE IF EXISTS remote.broken RENAME TO c",
    ] {
        let err = run(&ctx, sql).await.unwrap_err().strip_backtrace();
        assert_eq!(
            err, "Execution error: lookup of 'broken' failed",
            "for `{sql}`"
        );
    }
    assert_eq!(schema.take_calls(), vec![]);
}

/// `enable_url_table` wraps every schema; the wrapper forwards the hooks
#[tokio::test]
async fn url_table_schema_forwards_hooks() {
    let (ctx, schema) = ctx_with_recording_schema();
    let ctx = ctx.enable_url_table();
    run(&ctx, "ALTER TABLE remote.t DROP COLUMN b")
        .await
        .unwrap();
    run(&ctx, "ALTER TABLE remote.t RENAME TO u").await.unwrap();
    assert_eq!(
        schema.take_calls(),
        vec![
            Call::Alter {
                session_id: ctx.session_id(),
                table: "t".to_string(),
                changes: vec![TableChange::DropColumn {
                    name: "b".to_string(),
                    if_exists: false,
                }],
            },
            Call::Rename {
                session_id: ctx.session_id(),
                table: "t".to_string(),
                new_name: "u".to_string(),
            },
        ]
    );
}

/// A new external table lists its files again, although an earlier table of the
/// same name and location left its file list in the cache
#[tokio::test]
async fn recreated_external_table_lists_new_files() -> Result<()> {
    let ways_to_free_the_name: [&[&str]; 3] = [
        &["ALTER TABLE t RENAME TO u"],
        // Reading `u` caches its file list under `t` again
        &[
            "ALTER TABLE t RENAME TO u",
            "SELECT * FROM u",
            "DROP TABLE u",
        ],
        // The cache keys the names `t` and `public.t` differently
        &["DROP TABLE public.t"],
    ];
    let mut rows = vec![];
    for statements in ways_to_free_the_name {
        let dir = TempDir::new()?;
        std::fs::write(dir.path().join("1.csv"), "a\n1\n")?;
        let ctx = SessionContext::new();
        let create = format!(
            "CREATE EXTERNAL TABLE t STORED AS CSV LOCATION '{}/' \
             OPTIONS ('format.has_header' 'true')",
            dir.path().display()
        );
        run(&ctx, &create).await?;
        run(&ctx, "SELECT * FROM t").await?;

        for sql in statements {
            run(&ctx, sql).await?;
        }
        std::fs::write(dir.path().join("2.csv"), "a\n2\n")?;
        run(&ctx, &create).await?;

        let batches = ctx.sql("SELECT a FROM t ORDER BY a").await?;
        rows.push(batches_to_string(&batches.collect().await?));
    }
    let rows_of_both_files = "+---+\n| a |\n+---+\n| 1 |\n| 2 |\n+---+";
    assert_eq!(rows, [rows_of_both_files; 3]);
    Ok(())
}
