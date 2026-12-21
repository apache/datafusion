// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::{Expr, LogicalPlan, SortExpr, Volatility};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;
use std::{
    fmt::{self, Display},
    hash::{Hash, Hasher},
};

use crate::expr::{Exists, InSubquery, SetComparison, Sort};
#[cfg(not(feature = "sql"))]
use crate::sql::Ident;
use arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion_common::tree_node::{
    Transformed, TreeNode, TreeNodeContainer, TreeNodeRecursion,
};
use datafusion_common::{
    Constraints, DFSchema, DFSchemaRef, Result, SchemaReference, TableReference,
    exec_err, plan_err,
};
#[cfg(feature = "sql")]
use sqlparser::ast::Ident;

/// Various types of DDL  (CREATE / DROP) catalog manipulation
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum DdlStatement {
    /// Creates an external table. Boxed to keep `LogicalPlan` enum size down
    /// — `CreateExternalTable` is ~312 bytes, dwarfing every other variant
    /// in the plan tree and forcing the whole enum to that width.
    CreateExternalTable(Box<CreateExternalTable>),
    /// Creates an in memory table.
    CreateMemoryTable(CreateMemoryTable),
    /// Creates a new view.
    CreateView(CreateView),
    /// Creates a new catalog schema.
    CreateCatalogSchema(CreateCatalogSchema),
    /// Creates a new catalog (aka "Database").
    CreateCatalog(CreateCatalog),
    /// Creates a new catalog by invoking a registered `CatalogProviderFactory`.
    CreateExternalCatalog(Box<CreateExternalCatalog>),
    /// Creates a new index.
    CreateIndex(CreateIndex),
    /// Drops a table.
    DropTable(DropTable),
    /// Drops a view.
    DropView(DropView),
    /// Drops a catalog schema
    DropCatalogSchema(DropCatalogSchema),
    /// Drops a catalog (aka "Database").
    DropCatalog(DropCatalog),
    /// Create function statement. Boxed for the same reason as
    /// [`Self::CreateExternalTable`] (~288 bytes).
    CreateFunction(Box<CreateFunction>),
    /// Drop function statement
    DropFunction(DropFunction),
    /// Changes a table's columns or properties.
    AlterTable(AlterTable),
    /// Renames a table.
    RenameTable(RenameTable),
}

impl DdlStatement {
    /// Get a reference to the logical plan's schema
    pub fn schema(&self) -> &DFSchemaRef {
        match self {
            DdlStatement::CreateExternalTable(ce) => &ce.schema,
            DdlStatement::CreateMemoryTable(CreateMemoryTable { input, .. })
            | DdlStatement::CreateView(CreateView { input, .. }) => input.schema(),
            DdlStatement::CreateCatalogSchema(CreateCatalogSchema { schema, .. }) => {
                schema
            }
            DdlStatement::CreateCatalog(CreateCatalog { schema, .. }) => schema,
            DdlStatement::CreateExternalCatalog(ce) => &ce.schema,
            DdlStatement::CreateIndex(CreateIndex { schema, .. }) => schema,
            DdlStatement::DropTable(DropTable { schema, .. }) => schema,
            DdlStatement::DropView(DropView { schema, .. }) => schema,
            DdlStatement::DropCatalogSchema(DropCatalogSchema { schema, .. }) => schema,
            DdlStatement::DropCatalog(DropCatalog { schema, .. }) => schema,
            DdlStatement::CreateFunction(cf) => &cf.schema,
            DdlStatement::DropFunction(DropFunction { schema, .. }) => schema,
            DdlStatement::AlterTable(AlterTable { schema, .. }) => schema,
            DdlStatement::RenameTable(RenameTable { schema, .. }) => schema,
        }
    }

    /// Return a descriptive string describing the type of this
    /// [`DdlStatement`]
    pub fn name(&self) -> &str {
        match self {
            DdlStatement::CreateExternalTable(_) => "CreateExternalTable",
            DdlStatement::CreateMemoryTable(_) => "CreateMemoryTable",
            DdlStatement::CreateView(_) => "CreateView",
            DdlStatement::CreateCatalogSchema(_) => "CreateCatalogSchema",
            DdlStatement::CreateCatalog(_) => "CreateCatalog",
            DdlStatement::CreateExternalCatalog(_) => "CreateExternalCatalog",
            DdlStatement::CreateIndex(_) => "CreateIndex",
            DdlStatement::DropTable(_) => "DropTable",
            DdlStatement::DropView(_) => "DropView",
            DdlStatement::DropCatalogSchema(_) => "DropCatalogSchema",
            DdlStatement::DropCatalog(_) => "DropCatalog",
            DdlStatement::CreateFunction(_) => "CreateFunction",
            DdlStatement::DropFunction(_) => "DropFunction",
            DdlStatement::AlterTable(_) => "AlterTable",
            DdlStatement::RenameTable(_) => "RenameTable",
        }
    }

    /// Return all inputs for this plan
    pub fn inputs(&self) -> Vec<&LogicalPlan> {
        match self {
            DdlStatement::CreateExternalTable(_) => vec![],
            DdlStatement::CreateCatalogSchema(_) => vec![],
            DdlStatement::CreateCatalog(_) => vec![],
            DdlStatement::CreateExternalCatalog(_) => vec![],
            DdlStatement::CreateMemoryTable(CreateMemoryTable { input, .. }) => {
                vec![input]
            }
            DdlStatement::CreateView(CreateView { input, .. }) => vec![input],
            DdlStatement::CreateIndex(_) => vec![],
            DdlStatement::DropTable(_) => vec![],
            DdlStatement::DropView(_) => vec![],
            DdlStatement::DropCatalogSchema(_) => vec![],
            DdlStatement::DropCatalog(_) => vec![],
            DdlStatement::CreateFunction(_) => vec![],
            DdlStatement::DropFunction(_) => vec![],
            DdlStatement::AlterTable(_) => vec![],
            DdlStatement::RenameTable(_) => vec![],
        }
    }

    /// Return a `format`able structure with the a human readable
    /// description of this LogicalPlan node per node, not including
    /// children.
    ///
    /// See [crate::LogicalPlan::display] for an example
    pub fn display(&self) -> impl Display + '_ {
        struct Wrapper<'a>(&'a DdlStatement);
        impl Display for Wrapper<'_> {
            fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                match self.0 {
                    DdlStatement::CreateExternalTable(ce) => {
                        let name = &ce.name;
                        let constraints = &ce.constraints;
                        if constraints.is_empty() {
                            write!(f, "CreateExternalTable: {name:?}")
                        } else {
                            write!(f, "CreateExternalTable: {name:?} {constraints}")
                        }
                    }
                    DdlStatement::CreateMemoryTable(CreateMemoryTable {
                        name,
                        constraints,
                        ..
                    }) => {
                        if constraints.is_empty() {
                            write!(f, "CreateMemoryTable: {name:?}")
                        } else {
                            write!(f, "CreateMemoryTable: {name:?} {constraints}")
                        }
                    }
                    DdlStatement::CreateView(CreateView { name, .. }) => {
                        write!(f, "CreateView: {name:?}")
                    }
                    DdlStatement::CreateCatalogSchema(CreateCatalogSchema {
                        schema_name,
                        ..
                    }) => {
                        write!(f, "CreateCatalogSchema: {schema_name:?}")
                    }
                    DdlStatement::CreateCatalog(CreateCatalog {
                        catalog_name, ..
                    }) => {
                        write!(f, "CreateCatalog: {catalog_name:?}")
                    }
                    DdlStatement::CreateExternalCatalog(ce) => {
                        write!(f, "CreateExternalCatalog: {:?}", ce.catalog_name)
                    }
                    DdlStatement::CreateIndex(CreateIndex { name, .. }) => {
                        write!(f, "CreateIndex: {name:?}")
                    }
                    DdlStatement::DropTable(DropTable {
                        name, if_exists, ..
                    }) => {
                        write!(f, "DropTable: {name:?} if not exist:={if_exists}")
                    }
                    DdlStatement::DropView(DropView {
                        name, if_exists, ..
                    }) => {
                        write!(f, "DropView: {name:?} if not exist:={if_exists}")
                    }
                    DdlStatement::DropCatalogSchema(DropCatalogSchema {
                        name,
                        if_exists,
                        cascade,
                        ..
                    }) => {
                        write!(
                            f,
                            "DropCatalogSchema: {name:?} if not exist:={if_exists} cascade:={cascade}"
                        )
                    }
                    DdlStatement::DropCatalog(DropCatalog {
                        name, if_exists, ..
                    }) => {
                        write!(f, "DropCatalog: {name:?} if not exist:={if_exists}")
                    }
                    DdlStatement::CreateFunction(cf) => {
                        let name = &cf.name;
                        write!(f, "CreateFunction: name {name:?}")
                    }
                    DdlStatement::DropFunction(DropFunction { name, .. }) => {
                        write!(f, "DropFunction: name {name:?}")
                    }
                    DdlStatement::AlterTable(AlterTable {
                        name,
                        if_exists,
                        changes,
                        ..
                    }) => {
                        write!(
                            f,
                            "AlterTable: {name:?} if exists:={if_exists} changes:=["
                        )?;
                        for (i, change) in changes.iter().enumerate() {
                            if i > 0 {
                                write!(f, ", ")?;
                            }
                            write!(f, "{change}")?;
                        }
                        write!(f, "]")
                    }
                    DdlStatement::RenameTable(RenameTable {
                        name,
                        new_name,
                        if_exists,
                        ..
                    }) => {
                        write!(
                            f,
                            "RenameTable: {name:?} to {new_name:?} if exists:={if_exists}"
                        )
                    }
                }
            }
        }
        Wrapper(self)
    }
}

/// Creates an external table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateExternalTable {
    /// The table schema
    pub schema: DFSchemaRef,
    /// The table name
    pub name: TableReference,
    /// The physical locations of the table files.
    ///
    /// More than one location may be supplied (for example
    /// `CREATE EXTERNAL TABLE ... LOCATION ('a.parquet', 'b.parquet')`), in which
    /// case the files are read together as a single table.
    pub locations: Vec<String>,
    /// The file type of physical file
    pub file_type: String,
    /// Partition Columns
    pub table_partition_cols: Vec<String>,
    /// Option to not error if table already exists
    pub if_not_exists: bool,
    /// Option to replace table content if table already exists
    pub or_replace: bool,
    /// Whether the table is a temporary table
    pub temporary: bool,
    /// SQL used to create the table, if available
    pub definition: Option<String>,
    /// Order expressions supplied by user
    pub order_exprs: Vec<Vec<Sort>>,
    /// Whether the table is an infinite streams
    pub unbounded: bool,
    /// Table(provider) specific options
    pub options: HashMap<String, String>,
    /// The list of constraints in the schema, such as primary key, unique, etc.
    pub constraints: Constraints,
    /// Default values for columns
    pub column_defaults: HashMap<String, Expr>,
}

impl CreateExternalTable {
    /// Creates a builder for [`CreateExternalTable`] with required fields.
    ///
    /// # Arguments
    /// * `name` - The table name
    /// * `location` - The physical location of the table files
    /// * `file_type` - The file type (e.g., "parquet", "csv", "json")
    /// * `schema` - The table schema
    ///
    /// # Example
    /// ```
    /// # use datafusion_expr::CreateExternalTable;
    /// # use datafusion_common::{DFSchema, TableReference};
    /// # use std::sync::Arc;
    /// let table = CreateExternalTable::builder(
    ///     TableReference::bare("my_table"),
    ///     "/path/to/data",
    ///     "parquet",
    ///     Arc::new(DFSchema::empty())
    /// ).build();
    /// ```
    pub fn builder(
        name: impl Into<TableReference>,
        location: impl Into<String>,
        file_type: impl Into<String>,
        schema: DFSchemaRef,
    ) -> CreateExternalTableBuilder {
        CreateExternalTableBuilder {
            name: name.into(),
            locations: vec![location.into()],
            file_type: file_type.into(),
            schema,
            table_partition_cols: vec![],
            if_not_exists: false,
            or_replace: false,
            temporary: false,
            definition: None,
            order_exprs: vec![],
            unbounded: false,
            options: HashMap::new(),
            constraints: Default::default(),
            column_defaults: HashMap::new(),
        }
    }
}

/// Builder for [`CreateExternalTable`] that provides a fluent API for construction.
///
/// Created via [`CreateExternalTable::builder`].
#[derive(Debug, Clone)]
pub struct CreateExternalTableBuilder {
    name: TableReference,
    locations: Vec<String>,
    file_type: String,
    schema: DFSchemaRef,
    table_partition_cols: Vec<String>,
    if_not_exists: bool,
    or_replace: bool,
    temporary: bool,
    definition: Option<String>,
    order_exprs: Vec<Vec<Sort>>,
    unbounded: bool,
    options: HashMap<String, String>,
    constraints: Constraints,
    column_defaults: HashMap<String, Expr>,
}

impl CreateExternalTableBuilder {
    /// Set the partition columns
    pub fn with_partition_cols(mut self, cols: Vec<String>) -> Self {
        self.table_partition_cols = cols;
        self
    }

    /// Set the physical locations of the table files, replacing the single
    /// location supplied to [`CreateExternalTable::builder`].
    ///
    /// When more than one location is provided the files are read together as
    /// a single table.
    pub fn with_locations(mut self, locations: Vec<String>) -> Self {
        self.locations = locations;
        self
    }

    /// Set the if_not_exists flag
    pub fn with_if_not_exists(mut self, if_not_exists: bool) -> Self {
        self.if_not_exists = if_not_exists;
        self
    }

    /// Set the or_replace flag
    pub fn with_or_replace(mut self, or_replace: bool) -> Self {
        self.or_replace = or_replace;
        self
    }

    /// Set the temporary flag
    pub fn with_temporary(mut self, temporary: bool) -> Self {
        self.temporary = temporary;
        self
    }

    /// Set the SQL definition
    pub fn with_definition(mut self, definition: Option<String>) -> Self {
        self.definition = definition;
        self
    }

    /// Set the order expressions
    pub fn with_order_exprs(mut self, order_exprs: Vec<Vec<Sort>>) -> Self {
        self.order_exprs = order_exprs;
        self
    }

    /// Set the unbounded flag
    pub fn with_unbounded(mut self, unbounded: bool) -> Self {
        self.unbounded = unbounded;
        self
    }

    /// Set the table options
    pub fn with_options(mut self, options: HashMap<String, String>) -> Self {
        self.options = options;
        self
    }

    /// Set the table constraints
    pub fn with_constraints(mut self, constraints: Constraints) -> Self {
        self.constraints = constraints;
        self
    }

    /// Set the column defaults
    pub fn with_column_defaults(
        mut self,
        column_defaults: HashMap<String, Expr>,
    ) -> Self {
        self.column_defaults = column_defaults;
        self
    }

    /// Build the [`CreateExternalTable`]
    pub fn build(self) -> CreateExternalTable {
        CreateExternalTable {
            schema: self.schema,
            name: self.name,
            locations: self.locations,
            file_type: self.file_type,
            table_partition_cols: self.table_partition_cols,
            if_not_exists: self.if_not_exists,
            or_replace: self.or_replace,
            temporary: self.temporary,
            definition: self.definition,
            order_exprs: self.order_exprs,
            unbounded: self.unbounded,
            options: self.options,
            constraints: self.constraints,
            column_defaults: self.column_defaults,
        }
    }
}

// Hashing refers to a subset of fields considered in PartialEq.
impl Hash for CreateExternalTable {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.schema.hash(state);
        self.name.hash(state);
        self.locations.hash(state);
        self.file_type.hash(state);
        self.table_partition_cols.hash(state);
        self.if_not_exists.hash(state);
        self.definition.hash(state);
        self.order_exprs.hash(state);
        self.unbounded.hash(state);
        self.options.len().hash(state); // HashMap is not hashable
    }
}

// Manual implementation needed because of `schema`, `options`, and `column_defaults` fields.
// Comparison excludes these fields.
impl PartialOrd for CreateExternalTable {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        #[derive(PartialEq, PartialOrd)]
        struct ComparableCreateExternalTable<'a> {
            /// The table name
            pub name: &'a TableReference,
            /// The physical locations
            pub locations: &'a Vec<String>,
            /// The file type of physical file
            pub file_type: &'a String,
            /// Partition Columns
            pub table_partition_cols: &'a Vec<String>,
            /// Option to not error if table already exists
            pub if_not_exists: &'a bool,
            /// SQL used to create the table, if available
            pub definition: &'a Option<String>,
            /// Order expressions supplied by user
            pub order_exprs: &'a Vec<Vec<Sort>>,
            /// Whether the table is an infinite streams
            pub unbounded: &'a bool,
            /// The list of constraints in the schema, such as primary key, unique, etc.
            pub constraints: &'a Constraints,
        }
        let comparable_self = ComparableCreateExternalTable {
            name: &self.name,
            locations: &self.locations,
            file_type: &self.file_type,
            table_partition_cols: &self.table_partition_cols,
            if_not_exists: &self.if_not_exists,
            definition: &self.definition,
            order_exprs: &self.order_exprs,
            unbounded: &self.unbounded,
            constraints: &self.constraints,
        };
        let comparable_other = ComparableCreateExternalTable {
            name: &other.name,
            locations: &other.locations,
            file_type: &other.file_type,
            table_partition_cols: &other.table_partition_cols,
            if_not_exists: &other.if_not_exists,
            definition: &other.definition,
            order_exprs: &other.order_exprs,
            unbounded: &other.unbounded,
            constraints: &other.constraints,
        };
        comparable_self
            .partial_cmp(&comparable_other)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Creates an in memory table.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct CreateMemoryTable {
    /// The table name
    pub name: TableReference,
    /// The list of constraints in the schema, such as primary key, unique, etc.
    pub constraints: Constraints,
    /// The logical plan
    pub input: Arc<LogicalPlan>,
    /// Option to not error if table already exists
    pub if_not_exists: bool,
    /// Option to replace table content if table already exists
    pub or_replace: bool,
    /// Default values for columns
    pub column_defaults: Vec<(String, Expr)>,
    /// Whether the table is `TableType::Temporary`
    pub temporary: bool,
}

/// Creates a view.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Hash)]
pub struct CreateView {
    /// The table name
    pub name: TableReference,
    /// The logical plan
    pub input: Arc<LogicalPlan>,
    /// Option to not error if table already exists
    pub or_replace: bool,
    /// SQL used to create the view, if available
    pub definition: Option<String>,
    /// Whether the view is ephemeral
    pub temporary: bool,
}

/// Creates a catalog (aka "Database").
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CreateCatalog {
    /// The catalog name
    pub catalog_name: String,
    /// Do nothing (except issuing a notice) if a schema with the same name already exists
    pub if_not_exists: bool,
    /// Empty schema
    pub schema: DFSchemaRef,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for CreateCatalog {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.catalog_name.partial_cmp(&other.catalog_name) {
            Some(Ordering::Equal) => self.if_not_exists.partial_cmp(&other.if_not_exists),
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Creates a catalog by invoking a registered `CatalogProviderFactory`.
///
/// This mirrors [`CreateExternalTable`], which creates a table by invoking a
/// registered `TableProviderFactory`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateExternalCatalog {
    /// The catalog name
    pub catalog_name: String,
    /// The key used to look up the `CatalogProviderFactory` (the `STORED AS` clause)
    pub catalog_type: String,
    /// The physical location of the catalog, if applicable
    pub location: Option<String>,
    /// Do nothing (except issuing a notice) if a catalog with the same name already exists
    pub if_not_exists: bool,
    /// Option to replace the catalog if it already exists
    pub or_replace: bool,
    /// Catalog(provider) specific options
    pub options: HashMap<String, String>,
    /// Dummy schema
    pub schema: DFSchemaRef,
}

// Hashing refers to a subset of fields considered in PartialEq.
impl Hash for CreateExternalCatalog {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.catalog_name.hash(state);
        self.catalog_type.hash(state);
        self.location.hash(state);
        self.if_not_exists.hash(state);
        self.or_replace.hash(state);
        self.options.len().hash(state); // HashMap is not hashable
    }
}

// Manual implementation needed because of `schema` and `options` fields.
// Comparison excludes these fields.
impl PartialOrd for CreateExternalCatalog {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        #[derive(PartialEq, PartialOrd)]
        struct ComparableCreateExternalCatalog<'a> {
            pub catalog_name: &'a String,
            pub catalog_type: &'a String,
            pub location: &'a Option<String>,
            pub if_not_exists: &'a bool,
            pub or_replace: &'a bool,
        }
        let comparable_self = ComparableCreateExternalCatalog {
            catalog_name: &self.catalog_name,
            catalog_type: &self.catalog_type,
            location: &self.location,
            if_not_exists: &self.if_not_exists,
            or_replace: &self.or_replace,
        };
        let comparable_other = ComparableCreateExternalCatalog {
            catalog_name: &other.catalog_name,
            catalog_type: &other.catalog_type,
            location: &other.location,
            if_not_exists: &other.if_not_exists,
            or_replace: &other.or_replace,
        };
        comparable_self
            .partial_cmp(&comparable_other)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl CreateExternalCatalog {
    /// Creates a builder for [`CreateExternalCatalog`].
    ///
    /// # Example
    /// ```
    /// # use datafusion_expr::CreateExternalCatalog;
    /// let cmd = CreateExternalCatalog::builder("my_catalog", "memory")
    ///     .with_if_not_exists(true)
    ///     .build();
    /// assert_eq!(cmd.catalog_name, "my_catalog");
    /// ```
    #[must_use]
    pub fn builder(
        catalog_name: impl Into<String>,
        catalog_type: impl Into<String>,
    ) -> CreateExternalCatalogBuilder {
        CreateExternalCatalogBuilder {
            catalog_name: catalog_name.into(),
            catalog_type: catalog_type.into(),
            location: None,
            if_not_exists: false,
            or_replace: false,
            options: HashMap::new(),
            schema: Arc::new(DFSchema::empty()),
        }
    }
}

/// Builder for [`CreateExternalCatalog`].
#[derive(Debug, Clone)]
pub struct CreateExternalCatalogBuilder {
    catalog_name: String,
    catalog_type: String,
    location: Option<String>,
    if_not_exists: bool,
    or_replace: bool,
    options: HashMap<String, String>,
    schema: DFSchemaRef,
}

impl CreateExternalCatalogBuilder {
    /// Set the physical location of the catalog
    ///
    /// Passing `None` will **un**set the location.
    #[must_use]
    pub fn with_location(mut self, location: Option<String>) -> Self {
        self.location = location;
        self
    }

    /// Set the if_not_exists flag
    #[must_use]
    pub fn with_if_not_exists(mut self, if_not_exists: bool) -> Self {
        self.if_not_exists = if_not_exists;
        self
    }

    /// Set the or_replace flag
    #[must_use]
    pub fn with_or_replace(mut self, or_replace: bool) -> Self {
        self.or_replace = or_replace;
        self
    }

    /// Set the catalog options
    #[must_use]
    pub fn with_options(mut self, options: HashMap<String, String>) -> Self {
        self.options = options;
        self
    }

    /// Set the schema
    #[must_use]
    pub fn with_schema(mut self, schema: DFSchemaRef) -> Self {
        self.schema = schema;
        self
    }

    /// Build the [`CreateExternalCatalog`]
    #[must_use]
    pub fn build(self) -> CreateExternalCatalog {
        CreateExternalCatalog {
            catalog_name: self.catalog_name,
            catalog_type: self.catalog_type,
            location: self.location,
            if_not_exists: self.if_not_exists,
            or_replace: self.or_replace,
            options: self.options,
            schema: self.schema,
        }
    }
}

/// Creates a schema.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CreateCatalogSchema {
    /// The table schema
    pub schema_name: String,
    /// Do nothing (except issuing a notice) if a schema with the same name already exists
    pub if_not_exists: bool,
    /// Empty schema
    pub schema: DFSchemaRef,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for CreateCatalogSchema {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.schema_name.partial_cmp(&other.schema_name) {
            Some(Ordering::Equal) => self.if_not_exists.partial_cmp(&other.if_not_exists),
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Drops a table.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DropTable {
    /// The table name
    pub name: TableReference,
    /// If the table exists
    pub if_exists: bool,
    /// Dummy schema
    pub schema: DFSchemaRef,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for DropTable {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.name.partial_cmp(&other.name) {
            Some(Ordering::Equal) => self.if_exists.partial_cmp(&other.if_exists),
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Changes a table's columns or properties: `ALTER TABLE`.
///
/// DataFusion executes it by calling `SchemaProvider::alter_table` on the
/// schema that holds the table.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AlterTable {
    /// The table to change
    pub name: TableReference,
    /// `IF EXISTS`: do nothing if the table doesn't exist
    pub if_exists: bool,
    /// The changes, in the order the statement lists them
    pub changes: Vec<TableChange>,
    /// Dummy schema
    pub schema: DFSchemaRef,
}

impl AlterTable {
    /// Checks the changes against `schema`, the table's current schema, applying
    /// them in order. Returns the changes to make, without those that
    /// `IF EXISTS` or `IF NOT EXISTS` make no-ops.
    ///
    /// Returns an error if a change drops, renames or alters a column that
    /// doesn't exist, or adds or renames to one that does.
    pub fn check_changes(&self, schema: &Schema) -> Result<Vec<TableChange>> {
        let table = &self.name;
        let position = |columns: &[&str], name: &str| -> Result<usize> {
            match columns.iter().position(|column| *column == name) {
                Some(position) => Ok(position),
                None => exec_err!("Column '{name}' doesn't exist in table '{table}'"),
            }
        };
        let ensure_new = |columns: &[&str], name: &str| -> Result<()> {
            if columns.contains(&name) {
                return exec_err!("Column '{name}' already exists in table '{table}'");
            }
            Ok(())
        };

        let mut columns: Vec<&str> =
            schema.fields().iter().map(|f| f.name().as_str()).collect();
        let mut checked = Vec::with_capacity(self.changes.len());
        for change in &self.changes {
            match change {
                TableChange::AddColumn {
                    field,
                    if_not_exists: true,
                    ..
                } if columns.contains(&field.name().as_str()) => continue,
                TableChange::AddColumn { field, .. } => {
                    ensure_new(&columns, field.name())?;
                    columns.push(field.name());
                }
                TableChange::DropColumn {
                    name,
                    if_exists: true,
                } if !columns.contains(&name.as_str()) => continue,
                TableChange::DropColumn { name, .. } => {
                    columns.remove(position(&columns, name)?);
                }
                TableChange::RenameColumn { name, new_name } => {
                    ensure_new(&columns, new_name)?;
                    let position = position(&columns, name)?;
                    columns[position] = new_name;
                }
                TableChange::SetColumnType { name, .. }
                | TableChange::SetColumnNullable { name, .. }
                | TableChange::SetColumnDefault { name, .. } => {
                    position(&columns, name)?;
                }
                TableChange::SetProperties { .. } => {}
            }
            checked.push(change.clone());
        }
        Ok(checked)
    }
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for AlterTable {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.name.partial_cmp(&other.name) {
            Some(Ordering::Equal) => match self.if_exists.partial_cmp(&other.if_exists) {
                Some(Ordering::Equal) => self.changes.partial_cmp(&other.changes),
                cmp => cmp,
            },
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// One change made by [`AlterTable`].
///
/// Column names are as the statement gives them, after identifier
/// normalization.
///
/// # Example
///
/// A catalog that can add nullable columns without a default, and set
/// properties. New variants can be added to this enum, so the catalog
/// rejects the changes it doesn't know:
///
/// ```
/// # use std::sync::Arc;
/// # use arrow::datatypes::{DataType, Field};
/// # use datafusion_common::{Result, not_impl_err};
/// # use datafusion_expr::TableChange;
/// fn apply(change: &TableChange) -> Result<()> {
///     match change {
///         TableChange::AddColumn {
///             field,
///             default: None,
///             ..
///         } if field.is_nullable() => {
///             // Add `field` to the table's schema
///             Ok(())
///         }
///         TableChange::SetProperties { properties } => {
///             // Store `properties` in the table's metadata
///             Ok(())
///         }
///         change => not_impl_err!("Unsupported change: {change}"),
///     }
/// }
///
/// let add = TableChange::AddColumn {
///     field: Arc::new(Field::new("b", DataType::Int32, true)),
///     default: None,
///     comment: None,
///     if_not_exists: false,
/// };
/// assert!(apply(&add).is_ok());
///
/// let drop = TableChange::DropColumn {
///     name: "b".to_string(),
///     if_exists: false,
/// };
/// assert_eq!(
///     apply(&drop).unwrap_err().strip_backtrace(),
///     "This feature is not implemented: Unsupported change: DROP COLUMN b"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
#[non_exhaustive]
pub enum TableChange {
    /// `ADD [COLUMN] [IF NOT EXISTS] <name> <type> [NOT NULL] [DEFAULT <expr>]
    /// [COMMENT '<comment>']`
    AddColumn {
        /// The new column. It is nullable unless the statement says `NOT NULL`.
        field: FieldRef,
        /// The `DEFAULT` expression, if any
        default: Option<Expr>,
        /// The `COMMENT`, if any
        comment: Option<String>,
        /// `IF NOT EXISTS`: do nothing if the table has a column of this name
        if_not_exists: bool,
    },
    /// `DROP [COLUMN] [IF EXISTS] <name>`
    DropColumn {
        /// The column to drop
        name: String,
        /// `IF EXISTS`: do nothing if the table has no column of this name
        if_exists: bool,
    },
    /// `RENAME COLUMN <name> TO <new_name>`
    RenameColumn {
        /// The column to rename
        name: String,
        /// Its new name
        new_name: String,
    },
    /// `ALTER [COLUMN] <name> [SET DATA] TYPE <data_type>`
    SetColumnType {
        /// The column to change
        name: String,
        /// Its new type
        data_type: DataType,
    },
    /// `ALTER [COLUMN] <name> SET NOT NULL` (`nullable: false`) or
    /// `ALTER [COLUMN] <name> DROP NOT NULL` (`nullable: true`)
    SetColumnNullable {
        /// The column to change
        name: String,
        /// Whether the column may hold nulls
        nullable: bool,
    },
    /// `ALTER [COLUMN] <name> SET DEFAULT <expr>`, or
    /// `ALTER [COLUMN] <name> DROP DEFAULT` (`default: None`)
    SetColumnDefault {
        /// The column to change
        name: String,
        /// The new `DEFAULT` expression, or `None` to remove it
        default: Option<Expr>,
    },
    /// `SET TBLPROPERTIES ('<key>' = '<value>', ...)`
    SetProperties {
        /// The properties to set, in statement order. Keys are unique.
        properties: Vec<(String, String)>,
    },
}

impl Display for TableChange {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            TableChange::AddColumn {
                field,
                default,
                comment,
                if_not_exists,
            } => {
                write!(f, "ADD COLUMN ")?;
                if *if_not_exists {
                    write!(f, "IF NOT EXISTS ")?;
                }
                write!(f, "{} {}", field.name(), field.data_type())?;
                if !field.is_nullable() {
                    write!(f, " NOT NULL")?;
                }
                if let Some(default) = default {
                    write!(f, " DEFAULT {default}")?;
                }
                if let Some(comment) = comment {
                    write!(f, " COMMENT {}", quote_string(comment))?;
                }
                Ok(())
            }
            TableChange::DropColumn { name, if_exists } => {
                write!(f, "DROP COLUMN ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?;
                }
                write!(f, "{name}")
            }
            TableChange::RenameColumn { name, new_name } => {
                write!(f, "RENAME COLUMN {name} TO {new_name}")
            }
            TableChange::SetColumnType { name, data_type } => {
                write!(f, "ALTER COLUMN {name} SET DATA TYPE {data_type}")
            }
            TableChange::SetColumnNullable { name, nullable } => {
                if *nullable {
                    write!(f, "ALTER COLUMN {name} DROP NOT NULL")
                } else {
                    write!(f, "ALTER COLUMN {name} SET NOT NULL")
                }
            }
            TableChange::SetColumnDefault { name, default } => match default {
                Some(default) => write!(f, "ALTER COLUMN {name} SET DEFAULT {default}"),
                None => write!(f, "ALTER COLUMN {name} DROP DEFAULT"),
            },
            TableChange::SetProperties { properties } => {
                write!(f, "SET TBLPROPERTIES (")?;
                for (i, (key, value)) in properties.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{} = {}", quote_string(key), quote_string(value))?;
                }
                write!(f, ")")
            }
        }
    }
}

/// Quotes `s` as a SQL string literal
fn quote_string(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Renames a table: `ALTER TABLE <name> RENAME TO <new_name>`.
///
/// DataFusion executes it by calling `SchemaProvider::rename_table` on the
/// schema that holds the table. Both names must be in the same schema; a new
/// name without a catalog or schema uses those of the table.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RenameTable {
    /// The table to rename
    pub name: TableReference,
    /// Its new name
    pub new_name: TableReference,
    /// `IF EXISTS`: do nothing if the table doesn't exist
    pub if_exists: bool,
    /// Dummy schema
    pub schema: DFSchemaRef,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for RenameTable {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.name.partial_cmp(&other.name) {
            Some(Ordering::Equal) => match self.new_name.partial_cmp(&other.new_name) {
                Some(Ordering::Equal) => self.if_exists.partial_cmp(&other.if_exists),
                cmp => cmp,
            },
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Drops a view.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DropView {
    /// The view name
    pub name: TableReference,
    /// If the view exists
    pub if_exists: bool,
    /// Dummy schema
    pub schema: DFSchemaRef,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for DropView {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.name.partial_cmp(&other.name) {
            Some(Ordering::Equal) => self.if_exists.partial_cmp(&other.if_exists),
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Drops a schema
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DropCatalogSchema {
    /// The schema name
    pub name: SchemaReference,
    /// If the schema exists
    pub if_exists: bool,
    /// Whether drop should cascade
    pub cascade: bool,
    /// Dummy schema
    pub schema: DFSchemaRef,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for DropCatalogSchema {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.name.partial_cmp(&other.name) {
            Some(Ordering::Equal) => match self.if_exists.partial_cmp(&other.if_exists) {
                Some(Ordering::Equal) => self.cascade.partial_cmp(&other.cascade),
                cmp => cmp,
            },
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Drops a catalog previously created with `CREATE EXTERNAL CATALOG`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DropCatalog {
    /// The catalog name
    pub name: String,
    /// If the catalog exists
    pub if_exists: bool,
    /// Whether drop should cascade
    pub cascade: bool,
    /// Dummy schema
    pub schema: DFSchemaRef,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for DropCatalog {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.name.partial_cmp(&other.name) {
            Some(Ordering::Equal) => self.if_exists.partial_cmp(&other.if_exists),
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl DropCatalog {
    /// Creates a builder for [`DropCatalog`].
    ///
    /// # Example
    /// ```
    /// # use datafusion_expr::DropCatalog;
    /// let cmd = DropCatalog::builder("my_catalog").with_if_exists(true).build();
    /// assert_eq!(cmd.name, "my_catalog");
    /// ```
    #[must_use]
    pub fn builder(name: impl Into<String>) -> DropCatalogBuilder {
        DropCatalogBuilder {
            name: name.into(),
            if_exists: false,
            cascade: false,
            schema: Arc::new(DFSchema::empty()),
        }
    }
}

/// Builder for [`DropCatalog`].
#[derive(Debug, Clone)]
pub struct DropCatalogBuilder {
    name: String,
    if_exists: bool,
    cascade: bool,
    schema: DFSchemaRef,
}

impl DropCatalogBuilder {
    /// Set the if_exists flag
    #[must_use]
    pub fn with_if_exists(mut self, if_exists: bool) -> Self {
        self.if_exists = if_exists;
        self
    }

    /// Set whether the drop should cascade
    #[must_use]
    pub fn with_cascade(mut self, cascade: bool) -> Self {
        self.cascade = cascade;
        self
    }

    /// Set the schema
    #[must_use]
    pub fn with_schema(mut self, schema: DFSchemaRef) -> Self {
        self.schema = schema;
        self
    }

    /// Build the [`DropCatalog`]
    #[must_use]
    pub fn build(self) -> DropCatalog {
        DropCatalog {
            name: self.name,
            if_exists: self.if_exists,
            cascade: self.cascade,
            schema: self.schema,
        }
    }
}

/// Arguments passed to the `CREATE FUNCTION` statement
///
/// These statements are turned into executable functions using [`FunctionFactory`]
///
/// # Notes
///
/// This structure purposely mirrors the structure in sqlparser's
/// [`sqlparser::ast::Statement::CreateFunction`], but does not use it directly
/// to avoid a dependency on sqlparser in the core crate.
///
///
/// [`FunctionFactory`]: https://docs.rs/datafusion/latest/datafusion/execution/context/trait.FunctionFactory.html
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct CreateFunction {
    pub or_replace: bool,
    pub temporary: bool,
    pub name: String,
    pub args: Option<Vec<OperateFunctionArg>>,
    /// The return type, which may carry metadata such as an extension type
    pub return_field: Option<FieldRef>,
    pub params: CreateFunctionBody,
    /// Dummy schema
    pub schema: DFSchemaRef,
}

impl CreateFunction {
    /// Creates a function definition, validating placeholders in its body and
    /// argument defaults, including expressions inside subqueries.
    ///
    /// Placeholders must be positional (`$1`, `$2`, ...) and reference a
    /// declared argument. SQL argument names must be resolved before calling
    /// this constructor.
    pub fn try_new(
        or_replace: bool,
        temporary: bool,
        name: String,
        args: Option<Vec<OperateFunctionArg>>,
        return_field: Option<FieldRef>,
        params: CreateFunctionBody,
    ) -> Result<Self> {
        let arg_count = args.as_ref().map_or(0, |declared| declared.len());
        for default_expr in args
            .iter()
            .flatten()
            .filter_map(|arg| arg.default_expr.as_ref())
        {
            validate_function_body_placeholders(default_expr, arg_count)?;
        }
        if let Some(body) = &params.function_body {
            validate_function_body_placeholders(body, arg_count)?;
        }
        Ok(Self {
            or_replace,
            temporary,
            name,
            args,
            return_field,
            params,
            schema: DFSchemaRef::new(DFSchema::empty()),
        })
    }
}

/// Rejects placeholders in a `CREATE FUNCTION` body or argument default
/// expression that do not reference a declared argument (e.g. `$3` for a
/// two-argument function) at definition time, instead of deferring the error
/// to function invocation.
fn validate_function_body_placeholders(expr: &Expr, arg_count: usize) -> Result<()> {
    expr.apply(|expr| {
        if let Expr::Placeholder(placeholder) = expr {
            match placeholder
                .id
                .strip_prefix('$')
                .and_then(|id| id.parse::<usize>().ok())
            {
                // In range, e.g. `$2` with two declared arguments
                Some(idx) if (1..=arg_count).contains(&idx) => {}
                // Out of range, e.g. `$3` with two declared arguments
                Some(_) => {
                    return plan_err!(
                        "Invalid placeholder, out of range: {}",
                        placeholder.id
                    );
                }
                // Named or malformed placeholder
                None => {
                    return plan_err!("Unknown placeholder: {}", placeholder.id);
                }
            }
        }
        // `Expr::apply` does not descend into subqueries, so walk their
        // plans explicitly to validate placeholders inside them
        if let Some(subquery) = match expr {
            Expr::ScalarSubquery(subquery) => Some(&subquery.subquery),
            Expr::Exists(Exists { subquery, .. }) => Some(&subquery.subquery),
            Expr::InSubquery(InSubquery { subquery, .. }) => Some(&subquery.subquery),
            Expr::SetComparison(SetComparison { subquery, .. }) => {
                Some(&subquery.subquery)
            }
            _ => None,
        } {
            // Nested subqueries are handled by this expression visitor
            subquery.apply(|plan| {
                plan.apply_expressions(|e| {
                    validate_function_body_placeholders(e, arg_count)?;
                    Ok(TreeNodeRecursion::Continue)
                })
            })?;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for CreateFunction {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        #[derive(PartialEq, PartialOrd)]
        struct ComparableCreateFunction<'a> {
            pub or_replace: &'a bool,
            pub temporary: &'a bool,
            pub name: &'a String,
            pub args: &'a Option<Vec<OperateFunctionArg>>,
            pub return_field: &'a Option<FieldRef>,
            pub params: &'a CreateFunctionBody,
        }
        let comparable_self = ComparableCreateFunction {
            or_replace: &self.or_replace,
            temporary: &self.temporary,
            name: &self.name,
            args: &self.args,
            return_field: &self.return_field,
            params: &self.params,
        };
        let comparable_other = ComparableCreateFunction {
            or_replace: &other.or_replace,
            temporary: &other.temporary,
            name: &other.name,
            args: &other.args,
            return_field: &other.return_field,
            params: &other.params,
        };
        comparable_self
            .partial_cmp(&comparable_other)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

/// Part of the `CREATE FUNCTION` statement
///
/// See [`CreateFunction`] for details
#[derive(Clone, PartialEq, Eq, PartialOrd, Hash, Debug)]
pub struct OperateFunctionArg {
    // TODO: figure out how to support mode
    // pub mode: Option<ArgMode>,
    pub name: Option<Ident>,
    /// The argument type, which may carry metadata such as an extension type
    pub field: FieldRef,
    pub default_expr: Option<Expr>,
}

impl<'a> TreeNodeContainer<'a, Expr> for OperateFunctionArg {
    fn apply_elements<F: FnMut(&'a Expr) -> Result<TreeNodeRecursion>>(
        &'a self,
        f: F,
    ) -> Result<TreeNodeRecursion> {
        self.default_expr.apply_elements(f)
    }

    fn map_elements<F: FnMut(Expr) -> Result<Transformed<Expr>>>(
        self,
        f: F,
    ) -> Result<Transformed<Self>> {
        self.default_expr.map_elements(f)?.map_data(|default_expr| {
            Ok(Self {
                default_expr,
                ..self
            })
        })
    }
}

/// Part of the `CREATE FUNCTION` statement
///
/// See [`CreateFunction`] for details
#[derive(Clone, PartialEq, Eq, PartialOrd, Hash, Debug)]
pub struct CreateFunctionBody {
    /// LANGUAGE lang_name
    pub language: Option<Ident>,
    /// IMMUTABLE | STABLE | VOLATILE
    pub behavior: Option<Volatility>,
    /// RETURN or AS function body
    pub function_body: Option<Expr>,
}

impl<'a> TreeNodeContainer<'a, Expr> for CreateFunctionBody {
    fn apply_elements<F: FnMut(&'a Expr) -> Result<TreeNodeRecursion>>(
        &'a self,
        f: F,
    ) -> Result<TreeNodeRecursion> {
        self.function_body.apply_elements(f)
    }

    fn map_elements<F: FnMut(Expr) -> Result<Transformed<Expr>>>(
        self,
        f: F,
    ) -> Result<Transformed<Self>> {
        self.function_body
            .map_elements(f)?
            .map_data(|function_body| {
                Ok(Self {
                    function_body,
                    ..self
                })
            })
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct DropFunction {
    pub name: String,
    pub if_exists: bool,
    pub schema: DFSchemaRef,
}

impl PartialOrd for DropFunction {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.name.partial_cmp(&other.name) {
            Some(Ordering::Equal) => self.if_exists.partial_cmp(&other.if_exists),
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct CreateIndex {
    pub name: Option<String>,
    pub table: TableReference,
    pub using: Option<String>,
    pub columns: Vec<SortExpr>,
    pub unique: bool,
    pub if_not_exists: bool,
    pub schema: DFSchemaRef,
}

// Manual implementation needed because of `schema` field. Comparison excludes this field.
impl PartialOrd for CreateIndex {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        #[derive(PartialEq, PartialOrd)]
        struct ComparableCreateIndex<'a> {
            pub name: &'a Option<String>,
            pub table: &'a TableReference,
            pub using: &'a Option<String>,
            pub columns: &'a Vec<SortExpr>,
            pub unique: &'a bool,
            pub if_not_exists: &'a bool,
        }
        let comparable_self = ComparableCreateIndex {
            name: &self.name,
            table: &self.table,
            using: &self.using,
            columns: &self.columns,
            unique: &self.unique,
            if_not_exists: &self.if_not_exists,
        };
        let comparable_other = ComparableCreateIndex {
            name: &other.name,
            table: &other.table,
            using: &other.using,
            columns: &other.columns,
            unique: &other.unique,
            if_not_exists: &other.if_not_exists,
        };
        comparable_self
            .partial_cmp(&comparable_other)
            // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

#[cfg(test)]
mod test {
    use super::{
        AlterTable, CreateFunction, CreateFunctionBody, OperateFunctionArg, RenameTable,
        TableChange,
    };
    use crate::expr_fn::placeholder;
    use crate::{
        CreateCatalog, CreateExternalCatalog, DdlStatement, DropCatalog, DropView, Expr,
        LogicalPlanBuilder, Subquery,
    };
    use arrow::datatypes::DataType;
    use datafusion_common::datatype::DataTypeExt;
    use datafusion_common::{DFSchema, DFSchemaRef, TableReference};
    use std::{cmp::Ordering, collections::HashMap, sync::Arc};

    #[test]
    fn create_function_try_new_validates_placeholders() {
        let create = |body, default_expr| {
            CreateFunction::try_new(
                false,
                false,
                "f".to_string(),
                Some(vec![OperateFunctionArg {
                    name: None,
                    field: DataType::Int64.into_nullable_field_ref(),
                    default_expr,
                }]),
                Some(DataType::Int64.into_nullable_field_ref()),
                CreateFunctionBody {
                    language: None,
                    behavior: None,
                    function_body: body,
                },
            )
        };

        assert!(create(Some(placeholder("$1")), Some(placeholder("$1"))).is_ok());
        assert!(create(None, None).is_ok());
        for (body, default_expr) in [
            (Some(placeholder("$2")), None),
            (None, Some(placeholder("$2"))),
        ] {
            let err = create(body, default_expr).unwrap_err();
            assert_eq!(
                err.strip_backtrace(),
                "Error during planning: Invalid placeholder, out of range: $2"
            );
        }

        let mut nested_body = placeholder("$2");
        for _ in 0..16 {
            let plan = LogicalPlanBuilder::empty(true)
                .project(vec![nested_body.alias("v")])
                .unwrap()
                .build()
                .unwrap();
            nested_body = Expr::ScalarSubquery(Subquery {
                subquery: Arc::new(plan),
                outer_ref_columns: vec![],
                spans: Default::default(),
            });
        }
        let err = create(Some(nested_body), None).unwrap_err();
        assert_eq!(
            err.strip_backtrace(),
            "Error during planning: Invalid placeholder, out of range: $2"
        );
    }

    #[test]
    fn test_partial_ord() {
        let catalog = DdlStatement::CreateCatalog(CreateCatalog {
            catalog_name: "name".to_string(),
            if_not_exists: false,
            schema: DFSchemaRef::new(DFSchema::empty()),
        });
        let catalog_2 = DdlStatement::CreateCatalog(CreateCatalog {
            catalog_name: "name".to_string(),
            if_not_exists: true,
            schema: DFSchemaRef::new(DFSchema::empty()),
        });

        assert_eq!(catalog.partial_cmp(&catalog_2), Some(Ordering::Less));

        let drop_view = DdlStatement::DropView(DropView {
            name: TableReference::from("table"),
            if_exists: false,
            schema: DFSchemaRef::new(DFSchema::empty()),
        });

        assert_eq!(drop_view.partial_cmp(&catalog), Some(Ordering::Greater));
    }

    /// Each pair differs in one field, so ignoring a field fails a comparison
    #[test]
    fn alter_and_rename_table_order_by_every_field() {
        let alter = |name: &str, if_exists, column: &str| AlterTable {
            name: TableReference::from(name),
            if_exists,
            changes: vec![TableChange::DropColumn {
                name: column.to_string(),
                if_exists: false,
            }],
            schema: DFSchemaRef::new(DFSchema::empty()),
        };
        let base = alter("a", false, "a");
        assert_eq!(
            [
                alter("a", false, "a"),
                alter("b", false, "a"),
                alter("a", true, "a"),
                alter("a", false, "b"),
            ]
            .map(|other| base.partial_cmp(&other)),
            [
                Ordering::Equal,
                Ordering::Less,
                Ordering::Less,
                Ordering::Less
            ]
            .map(Some)
        );

        let rename = |name: &str, new_name: &str, if_exists| RenameTable {
            name: TableReference::from(name),
            new_name: TableReference::from(new_name),
            if_exists,
            schema: DFSchemaRef::new(DFSchema::empty()),
        };
        let base = rename("a", "a", false);
        assert_eq!(
            [
                rename("a", "a", false),
                rename("b", "a", false),
                rename("a", "b", false),
                rename("a", "a", true),
            ]
            .map(|other| base.partial_cmp(&other)),
            [
                Ordering::Equal,
                Ordering::Less,
                Ordering::Less,
                Ordering::Less
            ]
            .map(Some)
        );
    }

    #[test]
    fn test_create_external_catalog_builder_defaults() {
        let expected = CreateExternalCatalog {
            catalog_name: "my_catalog".to_string(),
            catalog_type: "memory".to_string(),
            location: None,
            if_not_exists: false,
            or_replace: false,
            options: HashMap::new(),
            schema: Arc::new(DFSchema::empty()),
        };
        let cmd = CreateExternalCatalog::builder("my_catalog", "memory").build();
        assert_eq!(cmd, expected);
    }

    #[test]
    fn test_create_external_catalog_builder_setters() {
        let cmd = CreateExternalCatalog::builder("my_catalog", "memory")
            .with_location(Some("/tmp/catalog".to_string()))
            .with_if_not_exists(true)
            .with_or_replace(true)
            .with_options(HashMap::from([("key".to_string(), "value".to_string())]))
            .with_schema(Arc::new(DFSchema::empty()))
            .build();
        assert_eq!(cmd.location, Some("/tmp/catalog".to_string()));
        assert!(cmd.if_not_exists);
        assert!(cmd.or_replace);
        assert_eq!(cmd.options.get("key").map(String::as_str), Some("value"));
        assert_eq!(cmd.schema, Arc::new(DFSchema::empty()));
    }

    #[test]
    fn test_create_external_catalog_builder_unsets_location() {
        let cmd = CreateExternalCatalog::builder("my_catalog", "memory")
            .with_location(Some("/tmp/catalog".to_string()))
            .with_location(None)
            .build();
        assert_eq!(cmd.location, None);
    }

    #[test]
    fn test_drop_catalog_builder_defaults() {
        let expected = DropCatalog {
            name: "my_catalog".to_string(),
            if_exists: false,
            cascade: false,
            schema: Arc::new(DFSchema::empty()),
        };
        let cmd = DropCatalog::builder("my_catalog").build();
        assert_eq!(cmd, expected);
    }

    #[test]
    fn test_drop_catalog_builder_setters() {
        let cmd = DropCatalog::builder("my_catalog")
            .with_if_exists(true)
            .with_cascade(true)
            .with_schema(Arc::new(DFSchema::empty()))
            .build();
        assert_eq!(cmd.name, "my_catalog");
        assert!(cmd.if_exists);
        assert!(cmd.cascade);
        assert_eq!(cmd.schema, Arc::new(DFSchema::empty()));
    }
}
