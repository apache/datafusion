// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Default TableSource implementation used in DataFusion physical plans

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::TableProvider;

use arrow::datatypes::SchemaRef;
use datafusion_common::{Constraints, internal_err};
use datafusion_expr::{Expr, TableProviderFilterPushDown, TableSource, TableType};

/// Implements [`TableSource`] for a [`TableProvider`]
///
/// This structure adapts a [`TableProvider`] (a physical plan trait) to the
/// [`TableSource`] (logical plan trait).
///
/// It is used so logical plans in the `datafusion_expr` crate do not have a
/// direct dependency on physical plans, such as [`TableProvider`]s.
pub struct DefaultTableSource {
    /// table provider
    pub table_provider: Arc<dyn TableProvider>,
}

impl DefaultTableSource {
    /// Create a new DefaultTableSource to wrap a TableProvider
    pub fn new(table_provider: Arc<dyn TableProvider>) -> Self {
        Self { table_provider }
    }
}

impl TableSource for DefaultTableSource {
    /// Get a reference to the schema for this table
    fn schema(&self) -> SchemaRef {
        self.table_provider.schema()
    }

    /// Get a reference to applicable constraints, if any exists.
    fn constraints(&self) -> Option<&Constraints> {
        self.table_provider.constraints()
    }

    /// Get the type of this table for metadata/catalog purposes.
    fn table_type(&self) -> TableType {
        self.table_provider.table_type()
    }

    /// Tests whether the table provider can make use of any or all filter expressions
    /// to optimize data retrieval.
    fn supports_filters_pushdown(
        &self,
        filter: &[&Expr],
    ) -> datafusion_common::Result<Vec<TableProviderFilterPushDown>> {
        self.table_provider.supports_filters_pushdown(filter)
    }

    fn supports_skip_pushdown(&self) -> bool {
        self.table_provider.supports_skip_pushdown()
    }

    fn get_logical_plan(&'_ self) -> Option<Cow<'_, datafusion_expr::LogicalPlan>> {
        self.table_provider.get_logical_plan()
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.table_provider.get_column_default(column)
    }
}

/// Implements [`TableSource`] for a [`TableProvider`] that a table function
/// created, and keeps the arguments of the call.
///
/// A table function scan is named after the function only, so the arguments
/// tell apart scans such as `generate_series(1, 1)` and
/// `generate_series(2, 2)`. See [`TableSource::table_function_args`].
pub struct TableFunctionSource {
    table_provider: Arc<dyn TableProvider>,
    args: Vec<Expr>,
    args_id: Option<u64>,
}

impl TableFunctionSource {
    /// Create a new TableFunctionSource for a TableProvider that a table
    /// function created from `args`, in call order.
    pub fn new(table_provider: Arc<dyn TableProvider>, args: Vec<Expr>) -> Self {
        Self {
            table_provider,
            args,
            args_id: None,
        }
    }

    /// Create a new TableFunctionSource whose `args` are not all the exact
    /// arguments of the call, for example because some could not be decoded.
    ///
    /// The source gets an identity that no other source shares, so its scans
    /// never compare equal to another scan. See
    /// [`TableSource::table_function_args_id`].
    pub fn new_inexact(table_provider: Arc<dyn TableProvider>, args: Vec<Expr>) -> Self {
        static NEXT_ARGS_ID: AtomicU64 = AtomicU64::new(0);
        Self {
            table_provider,
            args,
            args_id: Some(NEXT_ARGS_ID.fetch_add(1, Ordering::Relaxed)),
        }
    }
}

impl TableSource for TableFunctionSource {
    fn schema(&self) -> SchemaRef {
        self.table_provider.schema()
    }

    fn constraints(&self) -> Option<&Constraints> {
        self.table_provider.constraints()
    }

    fn table_type(&self) -> TableType {
        self.table_provider.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filter: &[&Expr],
    ) -> datafusion_common::Result<Vec<TableProviderFilterPushDown>> {
        self.table_provider.supports_filters_pushdown(filter)
    }

    fn supports_skip_pushdown(&self) -> bool {
        self.table_provider.supports_skip_pushdown()
    }

    fn get_logical_plan(&'_ self) -> Option<Cow<'_, datafusion_expr::LogicalPlan>> {
        self.table_provider.get_logical_plan()
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.table_provider.get_column_default(column)
    }

    fn table_function_args(&self) -> Option<&[Expr]> {
        Some(&self.args)
    }

    fn table_function_args_id(&self) -> Option<u64> {
        self.args_id
    }
}

/// Wrap TableProvider in TableSource
pub fn provider_as_source(
    table_provider: Arc<dyn TableProvider>,
) -> Arc<dyn TableSource> {
    Arc::new(DefaultTableSource::new(table_provider))
}

/// Attempt to downcast a TableSource to DefaultTableSource or
/// TableFunctionSource and access the TableProvider. This will only work with
/// a TableSource created by DataFusion.
pub fn source_as_provider(
    source: &Arc<dyn TableSource>,
) -> datafusion_common::Result<Arc<dyn TableProvider>> {
    if let Some(source) = source.as_ref().downcast_ref::<DefaultTableSource>() {
        return Ok(Arc::clone(&source.table_provider));
    }
    match source.as_ref().downcast_ref::<TableFunctionSource>() {
        Some(source) => Ok(Arc::clone(&source.table_provider)),
        _ => {
            internal_err!("TableSource was not DefaultTableSource or TableFunctionSource")
        }
    }
}

#[test]
fn preserves_table_type() {
    use async_trait::async_trait;
    use datafusion_common::DataFusionError;

    #[derive(Debug)]
    struct TestTempTable;

    #[async_trait]
    impl TableProvider for TestTempTable {
        fn table_type(&self) -> TableType {
            TableType::Temporary
        }

        fn schema(&self) -> SchemaRef {
            unimplemented!()
        }

        async fn scan(
            &self,
            _: &dyn crate::Session,
            _: Option<&[usize]>,
            _: &[Expr],
            _: Option<usize>,
        ) -> Result<Arc<dyn datafusion_physical_plan::ExecutionPlan>, DataFusionError>
        {
            unimplemented!()
        }
    }

    let table_source = DefaultTableSource::new(Arc::new(TestTempTable));
    assert_eq!(table_source.table_type(), TableType::Temporary);
}
