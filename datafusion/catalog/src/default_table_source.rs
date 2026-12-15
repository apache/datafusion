// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Default TableSource implementation used in DataFusion physical plans

use std::borrow::Cow;
use std::sync::Arc;

use crate::TableProvider;
use crate::cte_worktable::CteWorkTable;
use crate::stream::StreamTable;
use crate::streaming::StreamingTable;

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

    fn scan_has_unique_rows(&self, columns: &[usize]) -> bool {
        self.table_provider.scan_has_unique_rows(columns)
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

    fn is_unbounded_stream(&self) -> bool {
        self.table_provider.is::<StreamTable>()
            || self
                .table_provider
                .downcast_ref::<StreamingTable>()
                .is_some_and(StreamingTable::is_infinite)
    }

    fn is_bounded_memory_scan(&self) -> bool {
        self.table_provider.is::<crate::MemTable>()
    }

    fn bounded_memory_scan_rows(&self) -> Option<usize> {
        let table = self.table_provider.downcast_ref::<crate::MemTable>()?;
        table.batches.iter().try_fold(0_usize, |total, partition| {
            let batches = partition.try_read().ok()?;
            batches
                .iter()
                .try_fold(total, |total, batch| total.checked_add(batch.num_rows()))
        })
    }

    fn cte_work_table_name(&self) -> Option<&str> {
        self.table_provider
            .downcast_ref::<CteWorkTable>()
            .map(CteWorkTable::name)
    }

    fn with_cte_work_table_schema(
        &self,
        schema: SchemaRef,
    ) -> Option<Arc<dyn TableSource>> {
        Some(provider_as_source(Arc::new(CteWorkTable::new(
            self.cte_work_table_name()?,
            schema,
        ))))
    }

    fn get_logical_plan(&'_ self) -> Option<Cow<'_, datafusion_expr::LogicalPlan>> {
        self.table_provider.get_logical_plan()
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.table_provider.get_column_default(column)
    }
}

/// Wrap TableProvider in TableSource
pub fn provider_as_source(
    table_provider: Arc<dyn TableProvider>,
) -> Arc<dyn TableSource> {
    Arc::new(DefaultTableSource::new(table_provider))
}

struct TableFunctionSource {
    source: DefaultTableSource,
    name: String,
    args: Vec<Expr>,
}

impl TableSource for TableFunctionSource {
    fn schema(&self) -> SchemaRef {
        self.source.schema()
    }

    fn constraints(&self) -> Option<&Constraints> {
        self.source.constraints()
    }

    fn scan_has_unique_rows(&self, columns: &[usize]) -> bool {
        self.source.scan_has_unique_rows(columns)
    }

    fn table_type(&self) -> TableType {
        self.source.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion_common::Result<Vec<TableProviderFilterPushDown>> {
        self.source.supports_filters_pushdown(filters)
    }

    fn supports_skip_pushdown(&self) -> bool {
        self.source.supports_skip_pushdown()
    }

    fn is_unbounded_stream(&self) -> bool {
        self.source.is_unbounded_stream()
    }

    fn is_bounded_memory_scan(&self) -> bool {
        self.source.is_bounded_memory_scan()
    }

    fn bounded_memory_scan_rows(&self) -> Option<usize> {
        self.source.bounded_memory_scan_rows()
    }

    fn cte_work_table_name(&self) -> Option<&str> {
        self.source.cte_work_table_name()
    }

    fn with_cte_work_table_schema(
        &self,
        schema: SchemaRef,
    ) -> Option<Arc<dyn TableSource>> {
        self.source.with_cte_work_table_schema(schema)
    }

    fn get_logical_plan(&self) -> Option<Cow<'_, datafusion_expr::LogicalPlan>> {
        self.source.get_logical_plan()
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.source.get_column_default(column)
    }

    fn table_function_call(&self) -> Option<(&str, &[Expr])> {
        Some((&self.name, &self.args))
    }
}

/// Preserve a resolved table function call alongside its physical provider.
///
/// # Public Only for Internal Use:
/// This is not a public API and is for internal use only; see [API policy] for details.
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub fn table_function_provider_as_source(
    table_provider: Arc<dyn TableProvider>,
    name: String,
    args: Vec<Expr>,
) -> Arc<dyn TableSource> {
    Arc::new(TableFunctionSource {
        source: DefaultTableSource::new(table_provider),
        name,
        args,
    })
}

/// Attempt to downcast a TableSource to DefaultTableSource and access the
/// TableProvider. This will only work with a TableSource created by DataFusion.
pub fn source_as_provider(
    source: &Arc<dyn TableSource>,
) -> datafusion_common::Result<Arc<dyn TableProvider>> {
    match source.as_ref().downcast_ref::<DefaultTableSource>() {
        Some(source) => Ok(Arc::clone(&source.table_provider)),
        None => match source.as_ref().downcast_ref::<TableFunctionSource>() {
            Some(source) => Ok(Arc::clone(&source.source.table_provider)),
            None => internal_err!("TableSource was not created by DataFusion"),
        },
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
