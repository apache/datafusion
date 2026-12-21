// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Describes the interface and built-in implementations of schemas,
//! representing collections of named tables.

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion_common::{Constraints, DataFusionError, exec_err};
use std::any::Any;
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use crate::Session;
use crate::table::TableProvider;
use datafusion_common::Result;
use datafusion_expr::{Expr, TableType};

/// Represents a schema, comprising a number of named tables.
///
/// Please see [`CatalogProvider`] for details of implementing a custom catalog.
///
/// [`CatalogProvider`]: super::CatalogProvider
#[async_trait]
pub trait SchemaProvider: Any + Debug + Sync + Send {
    /// Returns the owner of the Schema, default is None. This value is reported
    /// as part of `information_schema.schemata`.
    fn owner_name(&self) -> Option<&str> {
        None
    }

    /// Retrieves the list of available table names in this schema.
    ///
    /// `Ok(vec![])` means the schema has no tables. Return `Err` if the
    /// provider could not list its tables (for example, a remote catalog that
    /// timed out), so callers do not mistake a failure for an empty schema.
    fn table_names(&self) -> Result<Vec<String>>;

    /// Retrieves a specific table from the schema by name, if it exists,
    /// otherwise returns `None`.
    async fn table(
        &self,
        name: &str,
    ) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError>;

    /// Retrieves the type of a specific table from the schema by name, if it exists, otherwise
    /// returns `None`.  Implementations for which this operation is cheap but [Self::table] is
    /// expensive can override this to improve operations that only need the type, e.g.
    /// `SELECT * FROM information_schema.tables`.
    async fn table_type(&self, name: &str) -> Result<Option<TableType>> {
        self.table(name).await.map(|o| o.map(|t| t.table_type()))
    }

    /// Creates the `name` table for `CREATE TABLE`, and returns it in
    /// [`CreateOutcome::Created`].
    ///
    /// Override this in a schema that owns its tables' storage, such as one
    /// backed by a remote catalog, to create the table there. DataFusion does
    /// not register the returned table, so later statements find it only if
    /// [`Self::table`] returns it.
    ///
    /// DataFusion checks that `name` does not exist first, with
    /// [`Self::table_type`], and drops it for `OR REPLACE`, with
    /// [`Self::drop_table`]. It can still exist, for example if another client
    /// created it in between. Return [`CreateOutcome::AlreadyExists`] then, not
    /// the existing table, and DataFusion handles `IF NOT EXISTS`.
    ///
    /// For `CREATE TABLE ... AS`, DataFusion then writes the query's rows to
    /// the returned table with [`TableProvider::insert_into`], in the schema of
    /// `definition`. If that fails, DataFusion drops the table again. If the
    /// statement is cancelled instead, for example by a timeout, the table stays
    /// with whatever rows its `insert_into` has committed.
    ///
    /// The default returns [`CreateOutcome::NotHandled`]: DataFusion then
    /// creates an in-memory table and adds it with [`Self::register_table`].
    ///
    /// `CREATE VIEW` and `CREATE EXTERNAL TABLE` don't call this method: they
    /// add the view or table with [`Self::register_table`], after removing the
    /// old one with [`Self::deregister_table`] for `OR REPLACE`. A schema that
    /// holds views or external tables must support both.
    async fn create_table(
        &self,
        state: &dyn Session,
        name: &str,
        definition: &TableDefinition,
    ) -> Result<CreateOutcome<Arc<dyn TableProvider>>> {
        let _ = (state, name, definition);
        Ok(CreateOutcome::NotHandled)
    }

    /// Drops the `name` table or view, for `DROP TABLE`, `DROP VIEW` and
    /// `CREATE OR REPLACE TABLE`. Returns `Ok(false)` if it does not exist.
    ///
    /// `CREATE OR REPLACE TABLE ... AS` plans its query before it calls this
    /// method and runs the query afterwards, so the query can read the table
    /// being dropped. If this method deletes the table's data files, that
    /// query can fail, and DataFusion then drops the new table too.
    ///
    /// The default calls [`Self::deregister_table`].
    async fn drop_table(&self, state: &dyn Session, name: &str) -> Result<bool> {
        let _ = state;
        Ok(self.deregister_table(name)?.is_some())
    }

    /// If supported by the implementation, adds a new table named `name` to
    /// this schema.
    ///
    /// If a table of the same name was already registered, returns "Table
    /// already exists" error.
    #[expect(unused_variables)]
    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        exec_err!("schema provider does not support registering tables")
    }

    /// If supported by the implementation, removes the `name` table from this
    /// schema and returns the previously registered [`TableProvider`], if any.
    ///
    /// If no `name` table exists, returns Ok(None).
    #[expect(unused_variables)]
    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        exec_err!("schema provider does not support deregistering tables")
    }

    /// Returns `Ok(true)` if the table exists in the schema provider.
    ///
    /// `Ok(false)` means the provider confirmed that the table does not exist.
    /// Return `Err` if the provider could not answer (for example, a remote
    /// catalog that timed out), so callers do not mistake a failure for a
    /// missing table.
    fn table_exist(&self, name: &str) -> Result<bool>;
}

/// What [`SchemaProvider::create_table`] or [`CatalogProvider::create_schema`]
/// did. `T` is what DataFusion needs from the new table or schema.
///
/// [`CatalogProvider::create_schema`]: super::CatalogProvider::create_schema
#[derive(Debug, Clone)]
pub enum CreateOutcome<T> {
    /// The provider doesn't create tables or schemas itself, so DataFusion
    /// creates an in-memory one and registers it with the provider.
    NotHandled,
    /// The provider created the table or schema.
    Created(T),
    /// The name already exists, and the provider changed nothing. DataFusion
    /// does nothing for `IF NOT EXISTS`, and returns an error otherwise.
    AlreadyExists,
}

/// The table that `CREATE TABLE` passes to [`SchemaProvider::create_table`].
///
/// # Example
///
/// ```
/// # use std::collections::HashMap;
/// # use std::sync::Arc;
/// # use arrow_schema::{DataType, Field, Schema};
/// # use datafusion_common::{Constraint, Constraints};
/// # use datafusion_expr::lit;
/// # use datafusion_session::TableDefinition;
/// let schema = Arc::new(Schema::new(vec![
///     Field::new("id", DataType::Int64, false),
///     Field::new("score", DataType::Float64, true),
/// ]));
/// let primary_key = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
/// let definition = TableDefinition::new(schema)
///     .with_constraints(primary_key)
///     .with_column_defaults(HashMap::from([("score".to_string(), lit(0.0))]));
///
/// assert_eq!(definition.schema.fields().len(), 2);
/// assert_eq!(definition.column_defaults["score"], lit(0.0));
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TableDefinition {
    /// The table's columns.
    pub schema: SchemaRef,
    /// Constraints, such as primary keys.
    pub constraints: Constraints,
    /// Default values of columns, by column name.
    pub column_defaults: HashMap<String, Expr>,
}

impl TableDefinition {
    /// Creates a definition with the given columns, no constraints and no
    /// column defaults.
    pub fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            constraints: Constraints::default(),
            column_defaults: HashMap::new(),
        }
    }

    /// Sets the table's constraints.
    pub fn with_constraints(mut self, constraints: Constraints) -> Self {
        self.constraints = constraints;
        self
    }

    /// Sets the default values of columns, by column name.
    pub fn with_column_defaults(
        mut self,
        column_defaults: HashMap<String, Expr>,
    ) -> Self {
        self.column_defaults = column_defaults;
        self
    }
}

impl dyn SchemaProvider {
    /// Returns `true` if the schema provider is of type `T`.
    ///
    /// Prefer this over `downcast_ref::<T>().is_some()`. Works correctly when
    /// called on `Arc<dyn SchemaProvider>` via auto-deref.
    pub fn is<T: SchemaProvider>(&self) -> bool {
        (self as &dyn Any).is::<T>()
    }

    /// Attempts to downcast this schema provider to a concrete type `T`,
    /// returning `None` if the provider is not of that type.
    ///
    /// Works correctly when called on `Arc<dyn SchemaProvider>` via auto-deref,
    /// unlike `(&arc as &dyn Any).downcast_ref::<T>()` which would attempt to
    /// downcast the `Arc` itself.
    pub fn downcast_ref<T: SchemaProvider>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref()
    }
}
