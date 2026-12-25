// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Tests that DDL statements create and drop schemas and tables through
//! [`CatalogProvider`] and [`SchemaProvider`], for a catalog that stores them
//! itself.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{
    CatalogProvider, CreateOutcome, SchemaProvider, Session, TableDefinition,
    TableProvider,
};
use datafusion::datasource::MemTable;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
    CreateMemoryTable, DdlStatement, LogicalPlan, LogicalPlanBuilder, TableType,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{Expr, SessionConfig, SessionContext, lit};
use datafusion_common::test_util::batches_to_string;
use datafusion_common::{
    Constraint, Constraints, Result, TableReference, exec_datafusion_err,
};
use insta::assert_snapshot;
use parking_lot::Mutex;

/// The calls DataFusion makes to the remote catalog, in order.
#[derive(Debug, Default, Clone)]
struct Calls(Arc<Mutex<Vec<String>>>);

impl Calls {
    fn record(&self, call: String) {
        self.0.lock().push(call);
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.0.lock())
    }
}

/// The name of a schema and of a table that exist in the remote catalog, but
/// that lookups don't find, as if another client created them after DataFusion
/// checked.
const UNLISTED: &str = "unlisted";

/// A catalog that, like a remote catalog service, creates and drops schemas
/// itself. It does not support `register_schema`.
#[derive(Debug, Default)]
struct RemoteCatalog {
    schemas: Mutex<HashMap<String, Arc<RemoteSchema>>>,
    calls: Calls,
}

#[async_trait]
impl CatalogProvider for RemoteCatalog {
    fn schema_names(&self) -> Result<Vec<String>> {
        Ok(self.schemas.lock().keys().cloned().collect())
    }

    fn schema(&self, name: &str) -> Result<Option<Arc<dyn SchemaProvider>>> {
        Ok(self.schemas.lock().get(name).map(|s| Arc::clone(s) as _))
    }

    async fn create_schema(
        &self,
        _state: &dyn Session,
        name: &str,
    ) -> Result<CreateOutcome<()>> {
        self.calls.record(format!("create_schema {name}"));
        if name == UNLISTED {
            return Ok(CreateOutcome::AlreadyExists);
        }
        let schema = Arc::new(RemoteSchema {
            entries: Entries::default(),
            calls: self.calls.clone(),
        });
        self.schemas.lock().insert(name.to_string(), schema);
        Ok(CreateOutcome::Created(()))
    }

    async fn drop_schema(
        &self,
        _state: &dyn Session,
        name: &str,
        cascade: bool,
    ) -> Result<bool> {
        let cascade = if cascade { " CASCADE" } else { "" };
        self.calls.record(format!("drop_schema {name}{cascade}"));
        Ok(self.schemas.lock().remove(name).is_some())
    }
}

type Entries = Arc<Mutex<HashMap<String, Arc<dyn TableProvider>>>>;

/// A schema that creates and drops tables itself. It also holds views, which
/// only DataFusion can define, so it supports `register_table` and
/// `deregister_table` for them.
#[derive(Debug)]
struct RemoteSchema {
    entries: Entries,
    calls: Calls,
}

impl RemoteSchema {
    fn remote_table(&self, name: &str, schema: SchemaRef) -> Arc<dyn TableProvider> {
        Arc::new(RemoteTable {
            entries: Arc::clone(&self.entries),
            name: name.to_string(),
            schema,
            calls: self.calls.clone(),
        })
    }
}

#[async_trait]
impl SchemaProvider for RemoteSchema {
    fn table_names(&self) -> Result<Vec<String>> {
        Ok(self.entries.lock().keys().cloned().collect())
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let Some(entry) = self.entries.lock().get(name).cloned() else {
            return Ok(None);
        };
        Ok(Some(match entry.table_type() {
            TableType::View => entry,
            _ => self.remote_table(name, entry.schema()),
        }))
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        self.calls.record(format!("register_table {name}"));
        Ok(self.entries.lock().insert(name, table))
    }

    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        self.calls.record(format!("deregister_table {name}"));
        Ok(self.entries.lock().remove(name))
    }

    async fn create_table(
        &self,
        _state: &dyn Session,
        name: &str,
        definition: &TableDefinition,
    ) -> Result<CreateOutcome<Arc<dyn TableProvider>>> {
        self.calls.record(format!("create_table {name}"));
        if name == UNLISTED {
            return Ok(CreateOutcome::AlreadyExists);
        }
        let schema = Arc::clone(&definition.schema);
        let table = MemTable::try_new(Arc::clone(&schema), vec![vec![]])?
            .with_constraints(definition.constraints.clone())
            .with_column_defaults(definition.column_defaults.clone());
        self.entries
            .lock()
            .insert(name.to_string(), Arc::new(table));
        Ok(CreateOutcome::Created(self.remote_table(name, schema)))
    }

    async fn drop_table(&self, _state: &dyn Session, name: &str) -> Result<bool> {
        self.calls.record(format!("drop_table {name}"));
        Ok(self.entries.lock().remove(name).is_some())
    }

    fn table_exist(&self, name: &str) -> Result<bool> {
        Ok(self.entries.lock().contains_key(name))
    }
}

/// A [`RemoteSchema`] that holds only the tables it creates itself: it does not
/// support `register_table` or `deregister_table`.
#[derive(Debug)]
struct TablesOnlySchema(RemoteSchema);

#[async_trait]
impl SchemaProvider for TablesOnlySchema {
    fn table_names(&self) -> Result<Vec<String>> {
        self.0.table_names()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        self.0.table(name).await
    }

    async fn create_table(
        &self,
        state: &dyn Session,
        name: &str,
        definition: &TableDefinition,
    ) -> Result<CreateOutcome<Arc<dyn TableProvider>>> {
        self.0.create_table(state, name, definition).await
    }

    async fn drop_table(&self, state: &dyn Session, name: &str) -> Result<bool> {
        self.0.drop_table(state, name).await
    }

    fn table_exist(&self, name: &str) -> Result<bool> {
        self.0.table_exist(name)
    }
}

/// A table that, like a table of a remote catalog, is looked up by name on
/// each scan and insert, so it cannot be read once dropped.
#[derive(Debug)]
struct RemoteTable {
    entries: Entries,
    name: String,
    schema: SchemaRef,
    calls: Calls,
}

impl RemoteTable {
    fn load(&self) -> Result<Arc<dyn TableProvider>> {
        self.entries
            .lock()
            .get(&self.name)
            .cloned()
            .ok_or_else(|| exec_datafusion_err!("table {} was dropped", self.name))
    }
}

#[async_trait]
impl TableProvider for RemoteTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.load()?.scan(state, projection, filters, limit).await
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.calls.record(format!("insert_into {}", self.name));
        self.load()?.insert_into(state, input, insert_op).await
    }
}

/// A context with the `remote` catalog, and an in-memory table `src` with
/// the values 1 to 6 in three partitions.
fn remote_catalog_context() -> (SessionContext, Calls) {
    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    let catalog = Arc::new(RemoteCatalog::default());
    let calls = catalog.calls.clone();
    ctx.register_catalog("remote", catalog);

    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    let batch = |values: Vec<i32>| {
        let column = Arc::new(Int32Array::from(values));
        RecordBatch::try_new(Arc::clone(&schema), vec![column]).unwrap()
    };
    let partitions = vec![
        vec![batch(vec![1, 2])],
        vec![batch(vec![3, 4])],
        vec![batch(vec![5, 6])],
    ];
    let src = MemTable::try_new(Arc::clone(&schema), partitions).unwrap();
    ctx.register_table("src", Arc::new(src)).unwrap();
    (ctx, calls)
}

/// The table that the remote catalog stores as `s.<name>`.
fn stored_table(ctx: &SessionContext, name: &str) -> Arc<dyn TableProvider> {
    let schema = ctx.catalog("remote").unwrap().schema("s").unwrap().unwrap();
    let schema = schema.downcast_ref::<RemoteSchema>().unwrap();
    Arc::clone(&schema.entries.lock()[name])
}

async fn run(ctx: &SessionContext, sql: &str) -> Result<String> {
    let batches = ctx.sql(sql).await?.collect().await?;
    Ok(batches_to_string(&batches))
}

#[tokio::test]
async fn create_table_passes_its_definition_to_the_catalog() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    run(&ctx, "CREATE SCHEMA remote.s").await?;
    let sql =
        "CREATE TABLE remote.s.t (a INT NOT NULL PRIMARY KEY, b DOUBLE DEFAULT 1.5)";
    run(&ctx, sql).await?;
    run(&ctx, "CREATE TABLE IF NOT EXISTS remote.s.t (c INT)").await?;
    run(&ctx, "CREATE SCHEMA IF NOT EXISTS remote.s").await?;

    // Without `AS`, there are no rows to insert.
    assert_eq!(calls.take(), ["create_schema s", "create_table t"]);
    assert_snapshot!(run(&ctx, "DESCRIBE remote.s.t").await?, @r"
    +-------------+-----------+-------------+
    | column_name | data_type | is_nullable |
    +-------------+-----------+-------------+
    | a           | Int32     | NO          |
    | b           | Float64   | YES         |
    +-------------+-----------+-------------+
    ");
    let table = stored_table(&ctx, "t");
    let primary_key = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
    assert_eq!(table.constraints(), Some(&primary_key));
    assert_eq!(table.get_column_default("a"), None);
    assert_eq!(table.get_column_default("b"), Some(&lit(1.5)));
    Ok(())
}

/// `IF NOT EXISTS` also applies to a schema that only the catalog knows exists.
#[tokio::test]
async fn create_schema_that_the_catalog_reports_as_existing() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();

    let err = run(&ctx, "CREATE SCHEMA remote.unlisted")
        .await
        .unwrap_err();
    run(&ctx, "CREATE SCHEMA IF NOT EXISTS remote.unlisted").await?;

    assert_snapshot!(err.strip_backtrace(), @"Execution error: Schema 'unlisted' already exists");
    assert_eq!(
        calls.take(),
        ["create_schema unlisted", "create_schema unlisted"]
    );
    Ok(())
}

/// DataFusion neither inserts rows into a table that the catalog reports as
/// existing, nor drops it.
#[tokio::test]
async fn create_table_that_the_catalog_reports_as_existing() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    run(&ctx, "CREATE SCHEMA remote.s").await?;
    calls.take();

    let sql = "CREATE TABLE remote.s.unlisted AS SELECT a FROM src";
    let err = run(&ctx, sql).await.unwrap_err();
    let sql = "CREATE TABLE IF NOT EXISTS remote.s.unlisted AS SELECT a FROM src";
    run(&ctx, sql).await?;

    assert_snapshot!(err.strip_backtrace(), @"Execution error: Table 'remote.s.unlisted' already exists");
    assert_eq!(
        calls.take(),
        ["create_table unlisted", "create_table unlisted"]
    );
    Ok(())
}

#[tokio::test]
async fn create_table_as_inserts_every_partition() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    run(&ctx, "CREATE SCHEMA remote.s").await?;
    calls.take();

    run(&ctx, "CREATE TABLE remote.s.t AS SELECT a FROM src").await?;

    assert_eq!(calls.take(), ["create_table t", "insert_into t"]);
    assert_snapshot!(run(&ctx, "SELECT a FROM remote.s.t ORDER BY a").await?, @r"
    +---+
    | a |
    +---+
    | 1 |
    | 2 |
    | 3 |
    | 4 |
    | 5 |
    | 6 |
    +---+
    ");
    Ok(())
}

/// A query that the optimizer proves empty has no rows to insert.
#[tokio::test]
async fn create_table_as_empty_query_inserts_nothing() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    run(&ctx, "CREATE SCHEMA remote.s").await?;
    calls.take();

    run(
        &ctx,
        "CREATE TABLE remote.s.t AS SELECT a FROM src WHERE false",
    )
    .await?;

    assert_eq!(calls.take(), ["create_table t"]);
    assert_snapshot!(run(&ctx, "SELECT count(*) AS n FROM remote.s.t").await?, @"
    +---+
    | n |
    +---+
    | 0 |
    +---+
    ");
    Ok(())
}

/// A query of one row without columns still has a row to insert. SQL can't
/// express it, so this executes the logical plan directly.
#[tokio::test]
async fn create_table_as_one_row_without_columns_inserts_it() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    run(&ctx, "CREATE SCHEMA remote.s").await?;
    calls.take();

    let create = CreateMemoryTable {
        name: TableReference::full("remote", "s", "t"),
        constraints: Constraints::default(),
        input: Arc::new(LogicalPlanBuilder::empty(true).build()?),
        if_not_exists: false,
        or_replace: false,
        column_defaults: vec![],
        temporary: false,
    };
    let plan = LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(create));
    ctx.execute_logical_plan(plan).await?.collect().await?;

    assert_eq!(calls.take(), ["create_table t", "insert_into t"]);
    assert_snapshot!(run(&ctx, "SELECT count(*) AS n FROM remote.s.t").await?, @"
    +---+
    | n |
    +---+
    | 1 |
    +---+
    ");
    Ok(())
}

#[tokio::test]
async fn create_or_replace_table_reads_the_table_it_replaces() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    run(&ctx, "CREATE SCHEMA remote.s").await?;
    run(&ctx, "CREATE TABLE remote.s.t AS SELECT a FROM src").await?;
    calls.take();

    let sql = "CREATE OR REPLACE TABLE remote.s.t AS SELECT a * 10 AS a FROM remote.s.t";
    run(&ctx, sql).await?;

    assert_eq!(
        calls.take(),
        ["drop_table t", "create_table t", "insert_into t"]
    );
    assert_snapshot!(run(&ctx, "SELECT a FROM remote.s.t ORDER BY a").await?, @r"
    +----+
    | a  |
    +----+
    | 10 |
    | 20 |
    | 30 |
    | 40 |
    | 50 |
    | 60 |
    +----+
    ");
    Ok(())
}

/// A query that fails planning keeps the table it would replace.
#[tokio::test]
async fn failed_create_or_replace_table_keeps_the_old_table() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    run(&ctx, "CREATE SCHEMA remote.s").await?;
    run(&ctx, "CREATE TABLE remote.s.t AS SELECT a FROM src").await?;
    calls.take();

    // The qualifiers tell the two columns apart in the query, but not in the
    // table, so DataFusion rejects the query before it drops `t`.
    let sql = "CREATE OR REPLACE TABLE remote.s.t AS \
               SELECT x.a, y.a FROM src x JOIN src y ON x.a = y.a";
    let err = run(&ctx, sql).await.unwrap_err();

    assert_snapshot!(err.strip_backtrace(), @"Schema error: Schema contains duplicate unqualified field name a");
    assert_eq!(calls.take(), Vec::<String>::new());
    assert_snapshot!(run(&ctx, "SELECT a FROM remote.s.t ORDER BY a").await?, @"
    +---+
    | a |
    +---+
    | 1 |
    | 2 |
    | 3 |
    | 4 |
    | 5 |
    | 6 |
    +---+
    ");
    Ok(())
}

#[tokio::test]
async fn failed_create_table_as_drops_the_new_table() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    run(&ctx, "CREATE SCHEMA remote.s").await?;
    calls.take();

    let sql = "CREATE TABLE remote.s.t AS SELECT a / 0 AS a FROM src";
    let err = run(&ctx, sql).await.unwrap_err();

    assert_snapshot!(err.strip_backtrace(), @"Arrow error: Divide by zero error");
    assert_eq!(
        calls.take(),
        ["create_table t", "insert_into t", "drop_table t"]
    );
    Ok(())
}

#[tokio::test]
async fn create_or_replace_view_deregisters_the_table_it_replaces() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    run(&ctx, "CREATE SCHEMA remote.s").await?;
    run(&ctx, "CREATE TABLE remote.s.t (a INT)").await?;
    calls.take();

    let sql = "CREATE OR REPLACE VIEW remote.s.t AS SELECT a + 1 AS b FROM src";
    run(&ctx, sql).await?;
    let rows = run(&ctx, "SELECT b FROM remote.s.t ORDER BY b").await?;
    run(&ctx, "DROP VIEW remote.s.t").await?;

    assert_eq!(
        calls.take(),
        ["deregister_table t", "register_table t", "drop_table t"]
    );
    assert_snapshot!(rows, @r"
    +---+
    | b |
    +---+
    | 2 |
    | 3 |
    | 4 |
    | 5 |
    | 6 |
    | 7 |
    +---+
    ");
    Ok(())
}

/// `CREATE EXTERNAL TABLE` adds the table with `register_table`, and
/// `OR REPLACE` removes the old one with `deregister_table`.
#[tokio::test]
async fn create_or_replace_external_table_deregisters_the_table_it_replaces() -> Result<()>
{
    let (ctx, calls) = remote_catalog_context();
    run(&ctx, "CREATE SCHEMA remote.s").await?;
    let sql = "CREATE EXTERNAL TABLE remote.s.t STORED AS CSV \
               LOCATION 'tests/data/example.csv' OPTIONS ('format.has_header' 'true')";
    run(&ctx, sql).await?;
    calls.take();

    let sql = "CREATE OR REPLACE EXTERNAL TABLE remote.s.t STORED AS CSV \
               LOCATION 'tests/data/capitalized_example.csv' \
               OPTIONS ('format.has_header' 'true')";
    run(&ctx, sql).await?;

    assert_eq!(calls.take(), ["deregister_table t", "register_table t"]);
    assert_snapshot!(run(&ctx, "SELECT * FROM remote.s.t ORDER BY 1, 2").await?, @"
    +---+----+---+
    | A | b  | c |
    +---+----+---+
    | 1 | 2  | 3 |
    | 1 | 10 | 5 |
    | 2 | 1  | 4 |
    | 2 | 5  | 6 |
    +---+----+---+
    ");
    Ok(())
}

/// A schema that can't hold the view or external table that would replace a
/// table keeps the table.
#[tokio::test]
async fn failed_create_or_replace_view_or_external_table_keeps_the_old_table()
-> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    let schema = TablesOnlySchema(RemoteSchema {
        entries: Entries::default(),
        calls: calls.clone(),
    });
    ctx.catalog("datafusion")
        .unwrap()
        .register_schema("s", Arc::new(schema))?;
    run(&ctx, "CREATE TABLE s.t AS SELECT a FROM src").await?;
    calls.take();

    let sql = "CREATE OR REPLACE VIEW s.t AS SELECT 1 AS a";
    let view_err = run(&ctx, sql).await.unwrap_err();
    let sql = "CREATE OR REPLACE EXTERNAL TABLE s.t STORED AS CSV \
               LOCATION 'tests/data/example.csv' OPTIONS ('format.has_header' 'true')";
    let external_err = run(&ctx, sql).await.unwrap_err();

    assert_snapshot!(view_err.strip_backtrace(), @"Execution error: schema provider does not support deregistering tables");
    assert_snapshot!(external_err.strip_backtrace(), @"Execution error: Errored while deregistering external table: Execution error: schema provider does not support deregistering tables");
    assert_eq!(calls.take(), Vec::<String>::new());
    assert_snapshot!(run(&ctx, "SELECT a FROM s.t ORDER BY a").await?, @"
    +---+
    | a |
    +---+
    | 1 |
    | 2 |
    | 3 |
    | 4 |
    | 5 |
    | 6 |
    +---+
    ");
    Ok(())
}

#[tokio::test]
async fn drop_tables_and_schemas_in_catalog() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    run(&ctx, "CREATE SCHEMA remote.s").await?;
    run(&ctx, "CREATE TABLE remote.s.t (a INT)").await?;
    calls.take();

    run(&ctx, "DROP TABLE remote.s.t").await?;
    run(&ctx, "DROP TABLE IF EXISTS remote.s.t").await?;
    run(&ctx, "DROP SCHEMA remote.s CASCADE").await?;
    let err = run(&ctx, "DROP SCHEMA remote.s").await.unwrap_err();

    // `DROP TABLE IF EXISTS` finds no `t` and makes no call. The second
    // `DROP SCHEMA` reaches the catalog, which reports that `s` is gone.
    assert_eq!(
        calls.take(),
        ["drop_table t", "drop_schema s CASCADE", "drop_schema s"]
    );
    assert_snapshot!(
        err.strip_backtrace(),
        @"Execution error: Schema 'remote.s' doesn't exist."
    );
    Ok(())
}

/// `enable_url_table` wraps every catalog and schema, so the wrappers must
/// pass DDL on to the catalog.
#[tokio::test]
async fn ddl_reaches_catalog_with_url_tables_enabled() -> Result<()> {
    let (ctx, calls) = remote_catalog_context();
    let ctx = ctx.enable_url_table();

    run(&ctx, "CREATE SCHEMA remote.s").await?;
    run(&ctx, "CREATE TABLE remote.s.t AS SELECT a FROM src").await?;
    run(&ctx, "DROP TABLE remote.s.t").await?;
    run(&ctx, "DROP SCHEMA remote.s").await?;

    assert_eq!(
        calls.take(),
        [
            "create_schema s",
            "create_table t",
            "insert_into t",
            "drop_table t",
            "drop_schema s"
        ]
    );
    Ok(())
}
