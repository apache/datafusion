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
use datafusion::prelude::{SQLOptions, SessionContext};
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

/// An empty schema that implements only the required methods
#[derive(Debug)]
struct SchemaWithoutHooks;

#[async_trait]
impl SchemaProvider for SchemaWithoutHooks {
    fn table_names(&self) -> Result<Vec<String>> {
        Ok(vec![])
    }

    async fn table(&self, _name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        Ok(None)
    }

    fn table_exist(&self, _name: &str) -> Result<bool> {
        Ok(false)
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

/// The call that makes `changes` to the table `t`
fn alter_t(ctx: &SessionContext, changes: Vec<TableChange>) -> Call {
    Call::Alter {
        session_id: ctx.session_id(),
        table: "t".to_string(),
        changes,
    }
}

/// The call that renames the table `t`
fn rename_t(ctx: &SessionContext, new_name: &str) -> Call {
    Call::Rename {
        session_id: ctx.session_id(),
        table: "t".to_string(),
        new_name: new_name.to_string(),
    }
}

#[tokio::test]
async fn alter_table_receives_checked_changes() -> Result<()> {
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
    .await?;
    assert_eq!(
        schema.take_calls(),
        vec![alter_t(
            &ctx,
            vec![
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
        )]
    );
    Ok(())
}

#[tokio::test]
async fn alter_table_without_changes_left_is_not_called() -> Result<()> {
    let (ctx, schema) = ctx_with_recording_schema();
    run(
        &ctx,
        "ALTER TABLE remote.t DROP COLUMN IF EXISTS missing, ADD COLUMN IF NOT EXISTS a INT",
    )
    .await?;
    run(
        &ctx,
        "ALTER TABLE IF EXISTS remote.missing ADD COLUMN c INT",
    )
    .await?;
    assert_eq!(schema.take_calls(), vec![]);
    Ok(())
}

#[tokio::test]
async fn rename_table_is_called() -> Result<()> {
    let (ctx, schema) = ctx_with_recording_schema();
    run(&ctx, "ALTER TABLE remote.t RENAME TO u").await?;
    run(&ctx, "ALTER TABLE datafusion.remote.t RENAME TO remote.v").await?;
    run(&ctx, "ALTER TABLE IF EXISTS remote.missing RENAME TO w").await?;
    assert_eq!(
        schema.take_calls(),
        vec![rename_t(&ctx, "u"), rename_t(&ctx, "v")]
    );
    Ok(())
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

    assert_eq!(schema.take_calls(), vec![rename_t(&ctx, "u")]);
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
async fn url_table_schema_forwards_hooks() -> Result<()> {
    let (ctx, schema) = ctx_with_recording_schema();
    let ctx = ctx.enable_url_table();
    run(&ctx, "ALTER TABLE remote.t DROP COLUMN b").await?;
    run(&ctx, "ALTER TABLE remote.t RENAME TO u").await?;
    assert_eq!(
        schema.take_calls(),
        vec![
            alter_t(
                &ctx,
                vec![TableChange::DropColumn {
                    name: "b".to_string(),
                    if_exists: false,
                }],
            ),
            rename_t(&ctx, "u"),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn alter_table_needs_ddl_to_be_allowed() {
    let (ctx, schema) = ctx_with_recording_schema();
    let options = SQLOptions::new().with_allow_ddl(false);
    let mut errors = vec![];
    for sql in [
        "ALTER TABLE remote.t DROP COLUMN b",
        "ALTER TABLE remote.t RENAME TO u",
    ] {
        let result = ctx.sql_with_options(sql, options).await;
        errors.push(result.unwrap_err().strip_backtrace());
    }
    assert_eq!(
        errors,
        [
            "Error during planning: DDL not supported: AlterTable",
            "Error during planning: DDL not supported: RenameTable",
        ]
    );
    assert_eq!(schema.take_calls(), vec![]);
}

/// A schema that implements neither hook rejects both statements
#[tokio::test]
async fn schema_without_hooks_returns_not_implemented() {
    let state = SessionContext::new().state();
    let schema = SchemaWithoutHooks;
    let drop_b = TableChange::DropColumn {
        name: "b".to_string(),
        if_exists: false,
    };
    let alter = schema.alter_table(&state, "t", &[drop_b]).await;
    let rename = schema.rename_table(&state, "t", "u").await;
    assert_eq!(
        [alter, rename].map(|result| result.unwrap_err().strip_backtrace()),
        [
            "This feature is not implemented: ALTER TABLE is not supported for table 't'",
            "This feature is not implemented: Renaming table 't' to 'u' is not supported",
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
