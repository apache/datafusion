// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Tests for DELETE, UPDATE, and TRUNCATE planning to verify filter and assignment extraction.

use std::sync::{Arc, Mutex};

use arrow::array::{Int32Array, RecordBatch, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::datasource::{MemTable, TableProvider, TableType, provider_as_source};
use datafusion::error::Result;
use datafusion::execution::context::{SessionConfig, SessionContext};
use datafusion::logical_expr::dml::{DmlStatement, WriteOp};
use datafusion::logical_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, TableProviderFilterPushDown, TableScan, col,
    lit,
};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use datafusion_catalog::Session;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, ScalarValue};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::empty::EmptyExec;

/// A TableProvider that captures the filters passed to delete_from().
struct CaptureDeleteProvider {
    schema: SchemaRef,
    received_filters: Arc<Mutex<Option<Vec<Expr>>>>,
    filter_pushdown: TableProviderFilterPushDown,
    per_filter_pushdown: Option<Vec<TableProviderFilterPushDown>>,
}

impl CaptureDeleteProvider {
    fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            received_filters: Arc::new(Mutex::new(None)),
            filter_pushdown: TableProviderFilterPushDown::Unsupported,
            per_filter_pushdown: None,
        }
    }

    fn new_with_filter_pushdown(
        schema: SchemaRef,
        filter_pushdown: TableProviderFilterPushDown,
    ) -> Self {
        Self {
            schema,
            received_filters: Arc::new(Mutex::new(None)),
            filter_pushdown,
            per_filter_pushdown: None,
        }
    }

    fn new_with_per_filter_pushdown(
        schema: SchemaRef,
        per_filter_pushdown: Vec<TableProviderFilterPushDown>,
    ) -> Self {
        Self {
            schema,
            received_filters: Arc::new(Mutex::new(None)),
            filter_pushdown: TableProviderFilterPushDown::Unsupported,
            per_filter_pushdown: Some(per_filter_pushdown),
        }
    }

    fn captured_filters(&self) -> Option<Vec<Expr>> {
        self.received_filters.lock().unwrap().clone()
    }
}

impl std::fmt::Debug for CaptureDeleteProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CaptureDeleteProvider")
            .field("schema", &self.schema)
            .finish()
    }
}

#[async_trait]
impl TableProvider for CaptureDeleteProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(EmptyExec::new(Arc::clone(&self.schema))))
    }

    async fn delete_from(
        &self,
        _state: &dyn Session,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        *self.received_filters.lock().unwrap() = Some(filters);
        Ok(Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("count", DataType::UInt64, false),
        ])))))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        if let Some(per_filter) = &self.per_filter_pushdown
            && per_filter.len() == filters.len()
        {
            return Ok(per_filter.clone());
        }

        Ok(vec![self.filter_pushdown.clone(); filters.len()])
    }
}

/// A TableProvider that captures filters and assignments passed to update().
#[expect(clippy::type_complexity)]
struct CaptureUpdateProvider {
    schema: SchemaRef,
    received_filters: Arc<Mutex<Option<Vec<Expr>>>>,
    received_assignments: Arc<Mutex<Option<Vec<(String, Expr)>>>>,
    filter_pushdown: TableProviderFilterPushDown,
    per_filter_pushdown: Option<Vec<TableProviderFilterPushDown>>,
}

impl CaptureUpdateProvider {
    fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            received_filters: Arc::new(Mutex::new(None)),
            received_assignments: Arc::new(Mutex::new(None)),
            filter_pushdown: TableProviderFilterPushDown::Unsupported,
            per_filter_pushdown: None,
        }
    }

    fn new_with_filter_pushdown(
        schema: SchemaRef,
        filter_pushdown: TableProviderFilterPushDown,
    ) -> Self {
        Self {
            schema,
            received_filters: Arc::new(Mutex::new(None)),
            received_assignments: Arc::new(Mutex::new(None)),
            filter_pushdown,
            per_filter_pushdown: None,
        }
    }

    fn captured_filters(&self) -> Option<Vec<Expr>> {
        self.received_filters.lock().unwrap().clone()
    }

    fn captured_assignments(&self) -> Option<Vec<(String, Expr)>> {
        self.received_assignments.lock().unwrap().clone()
    }
}

impl std::fmt::Debug for CaptureUpdateProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CaptureUpdateProvider")
            .field("schema", &self.schema)
            .finish()
    }
}

#[async_trait]
impl TableProvider for CaptureUpdateProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(EmptyExec::new(Arc::clone(&self.schema))))
    }

    async fn update(
        &self,
        _state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        *self.received_filters.lock().unwrap() = Some(filters);
        *self.received_assignments.lock().unwrap() = Some(assignments);
        Ok(Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("count", DataType::UInt64, false),
        ])))))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        if let Some(per_filter) = &self.per_filter_pushdown
            && per_filter.len() == filters.len()
        {
            return Ok(per_filter.clone());
        }

        Ok(vec![self.filter_pushdown.clone(); filters.len()])
    }
}

/// A TableProvider that captures whether truncate() was called.
struct CaptureTruncateProvider {
    schema: SchemaRef,
    truncate_called: Arc<Mutex<bool>>,
}

impl CaptureTruncateProvider {
    fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            truncate_called: Arc::new(Mutex::new(false)),
        }
    }

    fn was_truncated(&self) -> bool {
        *self.truncate_called.lock().unwrap()
    }
}

impl std::fmt::Debug for CaptureTruncateProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CaptureTruncateProvider")
            .field("schema", &self.schema)
            .finish()
    }
}

#[async_trait]
impl TableProvider for CaptureTruncateProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(EmptyExec::new(Arc::clone(&self.schema))))
    }

    async fn truncate(&self, _state: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        *self.truncate_called.lock().unwrap() = true;

        Ok(Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("count", DataType::UInt64, false),
        ])))))
    }
}

fn test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("status", DataType::Utf8, true),
        Field::new("value", DataType::Int32, true),
    ]))
}

#[tokio::test]
async fn test_delete_single_filter() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    ctx.sql("DELETE FROM t WHERE id = 1")
        .await?
        .collect()
        .await?;

    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    assert_eq!(filters.len(), 1);
    assert!(filters[0].to_string().contains("id"));
    Ok(())
}

#[tokio::test]
async fn test_delete_multiple_filters() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    ctx.sql("DELETE FROM t WHERE id = 1 AND status = 'x'")
        .await?
        .collect()
        .await?;

    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    assert!(!filters.is_empty());
    Ok(())
}

#[tokio::test]
async fn test_delete_no_filters() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    ctx.sql("DELETE FROM t").await?.collect().await?;

    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    assert!(
        filters.is_empty(),
        "DELETE without WHERE should have empty filters"
    );
    Ok(())
}

#[tokio::test]
async fn test_delete_complex_expr() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    ctx.sql("DELETE FROM t WHERE id > 5 AND (status = 'a' OR status = 'b')")
        .await?
        .collect()
        .await?;

    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    assert!(!filters.is_empty());
    Ok(())
}

#[tokio::test]
async fn test_delete_filter_pushdown_extracts_table_scan_filters() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new_with_filter_pushdown(
        test_schema(),
        TableProviderFilterPushDown::Exact,
    ));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    let df = ctx.sql("DELETE FROM t WHERE id = 1").await?;
    let optimized_plan = df.clone().into_optimized_plan()?;

    let mut scan_filters = Vec::new();
    optimized_plan.apply(|node| {
        if let LogicalPlan::TableScan(TableScan { filters, .. }) = node {
            scan_filters.extend(filters.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    assert_eq!(scan_filters.len(), 1);
    assert!(scan_filters[0].to_string().contains("id"));

    df.collect().await?;

    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    assert_eq!(filters.len(), 1);
    assert!(filters[0].to_string().contains("id"));
    Ok(())
}

#[tokio::test]
async fn test_delete_compound_filters_with_pushdown() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new_with_filter_pushdown(
        test_schema(),
        TableProviderFilterPushDown::Exact,
    ));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    ctx.sql("DELETE FROM t WHERE id = 1 AND status = 'active'")
        .await?
        .collect()
        .await?;

    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    // Should receive both filters, not deduplicate valid separate predicates
    assert_eq!(
        filters.len(),
        2,
        "compound filters should not be over-suppressed"
    );

    let filter_strs: Vec<String> = filters.iter().map(|f| f.to_string()).collect();
    assert!(
        filter_strs.iter().any(|s| s.contains("id")),
        "should contain id filter"
    );
    assert!(
        filter_strs.iter().any(|s| s.contains("status")),
        "should contain status filter"
    );
    Ok(())
}

#[tokio::test]
async fn test_delete_mixed_filter_locations() -> Result<()> {
    // Test mixed-location filters: some in Filter node, some in TableScan.filters
    // This happens when provider uses TableProviderFilterPushDown::Inexact,
    // meaning it can push down some predicates but not others.
    let provider = Arc::new(CaptureDeleteProvider::new_with_filter_pushdown(
        test_schema(),
        TableProviderFilterPushDown::Inexact,
    ));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    // Execute DELETE with compound WHERE clause
    ctx.sql("DELETE FROM t WHERE id = 1 AND status = 'active'")
        .await?
        .collect()
        .await?;

    // Verify that both predicates are extracted and passed to delete_from(),
    // even though they may be split between Filter node and TableScan.filters
    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    assert_eq!(
        filters.len(),
        2,
        "should extract both predicates (union of Filter and TableScan.filters)"
    );

    let filter_strs: Vec<String> = filters.iter().map(|f| f.to_string()).collect();
    assert!(
        filter_strs.iter().any(|s| s.contains("id")),
        "should contain id filter"
    );
    assert!(
        filter_strs.iter().any(|s| s.contains("status")),
        "should contain status filter"
    );
    Ok(())
}

#[tokio::test]
async fn test_delete_per_filter_pushdown_mixed_locations() -> Result<()> {
    // Force per-filter pushdown decisions to exercise mixed locations in one query.
    // First predicate is pushed down (Exact), second stays as residual (Unsupported).
    let provider = Arc::new(CaptureDeleteProvider::new_with_per_filter_pushdown(
        test_schema(),
        vec![
            TableProviderFilterPushDown::Exact,
            TableProviderFilterPushDown::Unsupported,
        ],
    ));

    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    let df = ctx
        .sql("DELETE FROM t WHERE id = 1 AND status = 'active'")
        .await?;
    let optimized_plan = df.clone().into_optimized_plan()?;

    // Only the first predicate should be pushed to TableScan.filters.
    let mut scan_filters = Vec::new();
    optimized_plan.apply(|node| {
        if let LogicalPlan::TableScan(TableScan { filters, .. }) = node {
            scan_filters.extend(filters.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(scan_filters.len(), 1);
    assert!(scan_filters[0].to_string().contains("id"));

    // Both predicates should still reach the provider (union + dedup behavior).
    df.collect().await?;

    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    assert_eq!(filters.len(), 2);

    let filter_strs: Vec<String> = filters.iter().map(|f| f.to_string()).collect();
    assert!(
        filter_strs.iter().any(|s| s.contains("id")),
        "should contain pushed-down id filter"
    );
    assert!(
        filter_strs.iter().any(|s| s.contains("status")),
        "should contain residual status filter"
    );

    Ok(())
}

#[tokio::test]
async fn test_update_assignments() -> Result<()> {
    let provider = Arc::new(CaptureUpdateProvider::new(test_schema()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    ctx.sql("UPDATE t SET value = 100, status = 'updated' WHERE id = 5")
        .await?
        .collect()
        .await?;

    let assignments = provider
        .captured_assignments()
        .expect("assignments should be captured");
    assert_eq!(assignments.len(), 2, "should have 2 assignments");

    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    assert!(!filters.is_empty(), "should have filter for WHERE clause");
    Ok(())
}

#[tokio::test]
async fn test_update_filter_pushdown_extracts_table_scan_filters() -> Result<()> {
    let provider = Arc::new(CaptureUpdateProvider::new_with_filter_pushdown(
        test_schema(),
        TableProviderFilterPushDown::Exact,
    ));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    let df = ctx.sql("UPDATE t SET value = 100 WHERE id = 1").await?;
    let optimized_plan = df.clone().into_optimized_plan()?;

    // Verify that the optimizer pushed down the filter into TableScan
    let mut scan_filters = Vec::new();
    optimized_plan.apply(|node| {
        if let LogicalPlan::TableScan(TableScan { filters, .. }) = node {
            scan_filters.extend(filters.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    assert_eq!(scan_filters.len(), 1);
    assert!(scan_filters[0].to_string().contains("id"));

    // Execute the UPDATE and verify filters were extracted and passed to update()
    df.collect().await?;

    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    assert_eq!(filters.len(), 1);
    assert!(filters[0].to_string().contains("id"));
    Ok(())
}

#[tokio::test]
async fn test_update_filter_pushdown_passes_table_scan_filters() -> Result<()> {
    let provider = Arc::new(CaptureUpdateProvider::new_with_filter_pushdown(
        test_schema(),
        TableProviderFilterPushDown::Exact,
    ));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    let df = ctx
        .sql("UPDATE t SET value = 42 WHERE status = 'ready'")
        .await?;
    let optimized_plan = df.clone().into_optimized_plan()?;

    let mut scan_filters = Vec::new();
    optimized_plan.apply(|node| {
        if let LogicalPlan::TableScan(TableScan { filters, .. }) = node {
            scan_filters.extend(filters.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    assert!(
        !scan_filters.is_empty(),
        "expected filter pushdown to populate TableScan filters"
    );

    df.collect().await?;

    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    assert!(
        !filters.is_empty(),
        "expected filters extracted from TableScan during UPDATE"
    );
    Ok(())
}

#[tokio::test]
async fn test_truncate_calls_provider() -> Result<()> {
    let provider = Arc::new(CaptureTruncateProvider::new(test_schema()));
    let config = SessionConfig::new().set(
        "datafusion.optimizer.max_passes",
        &ScalarValue::UInt64(Some(0)),
    );

    let ctx = SessionContext::new_with_config(config);

    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    ctx.sql("TRUNCATE TABLE t").await?.collect().await?;

    assert!(
        provider.was_truncated(),
        "truncate() should be called on the TableProvider"
    );

    Ok(())
}

#[tokio::test]
async fn test_unsupported_table_delete() -> Result<()> {
    let schema = test_schema();
    let ctx = SessionContext::new();

    let empty_table = datafusion::datasource::empty::EmptyTable::new(schema);
    ctx.register_table("empty_t", Arc::new(empty_table))?;

    let result = ctx.sql("DELETE FROM empty_t WHERE id = 1").await;
    assert!(result.is_err() || result.unwrap().collect().await.is_err());
    Ok(())
}

#[tokio::test]
async fn test_unsupported_table_update() -> Result<()> {
    let schema = test_schema();
    let ctx = SessionContext::new();

    let empty_table = datafusion::datasource::empty::EmptyTable::new(schema);
    ctx.register_table("empty_t", Arc::new(empty_table))?;

    let result = ctx.sql("UPDATE empty_t SET value = 1 WHERE id = 1").await;

    assert!(result.is_err() || result.unwrap().collect().await.is_err());
    Ok(())
}

#[tokio::test]
async fn test_delete_target_table_scoping() -> Result<()> {
    // Test that DELETE only extracts filters from the target table,
    // not from other tables (important for DELETE...FROM safety)
    let target_provider = Arc::new(CaptureDeleteProvider::new_with_filter_pushdown(
        test_schema(),
        TableProviderFilterPushDown::Exact,
    ));
    let ctx = SessionContext::new();
    ctx.register_table(
        "target_t",
        Arc::clone(&target_provider) as Arc<dyn TableProvider>,
    )?;

    // For now, we test single-table DELETE
    // and validate that the scoping logic is correct
    let df = ctx.sql("DELETE FROM target_t WHERE id > 5").await?;
    df.collect().await?;

    let filters = target_provider
        .captured_filters()
        .expect("filters should be captured");
    assert_eq!(filters.len(), 1);
    assert!(
        filters[0].to_string().contains("id"),
        "Filter should be for id column"
    );
    assert!(
        filters[0].to_string().contains('5'),
        "Filter should contain the value 5"
    );
    Ok(())
}

#[tokio::test]
async fn test_update_from_drops_non_target_predicates() -> Result<()> {
    // UPDATE ... FROM is currently not working
    // TODO fix https://github.com/apache/datafusion/issues/19950
    let target_provider = Arc::new(CaptureUpdateProvider::new_with_filter_pushdown(
        test_schema(),
        TableProviderFilterPushDown::Exact,
    ));
    let ctx = SessionContext::new();
    ctx.register_table("t1", Arc::clone(&target_provider) as Arc<dyn TableProvider>)?;

    let source_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("status", DataType::Utf8, true),
        // t2-only column to avoid false negatives after qualifier stripping
        Field::new("src_only", DataType::Utf8, true),
    ]));
    let source_table = datafusion::datasource::empty::EmptyTable::new(source_schema);
    ctx.register_table("t2", Arc::new(source_table))?;

    let result = ctx
        .sql(
            "UPDATE t1 SET value = 1 FROM t2 \
             WHERE t1.id = t2.id AND t2.src_only = 'active' AND t1.value > 10",
        )
        .await;

    // Verify UPDATE ... FROM is rejected with appropriate error
    // TODO fix https://github.com/apache/datafusion/issues/19950
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("UPDATE ... FROM is not supported"),
        "Expected 'UPDATE ... FROM is not supported' error, got: {err}"
    );
    Ok(())
}

#[tokio::test]
async fn test_delete_qualifier_stripping_and_validation() -> Result<()> {
    // Test that filter qualifiers are properly stripped and validated
    // Unqualified predicates should work fine
    let provider = Arc::new(CaptureDeleteProvider::new_with_filter_pushdown(
        test_schema(),
        TableProviderFilterPushDown::Exact,
    ));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    // Execute DELETE with unqualified column reference
    // (After parsing, the planner adds qualifiers, but our validation should accept them)
    let df = ctx.sql("DELETE FROM t WHERE id = 1").await?;
    df.collect().await?;

    let filters = provider
        .captured_filters()
        .expect("filters should be captured");
    assert!(!filters.is_empty(), "Should have extracted filter");

    // Verify qualifiers are stripped: check that Column expressions have no qualifier
    let has_qualified_column = filters[0]
        .exists(|expr| Ok(matches!(expr, Expr::Column(col) if col.relation.is_some())))?;
    assert!(
        !has_qualified_column,
        "Filter should have unqualified columns after stripping"
    );

    // Also verify the string representation doesn't contain table qualifiers
    let filter_str = filters[0].to_string();
    assert!(
        !filter_str.contains("t.id"),
        "Filter should not contain qualified column reference, got: {filter_str}"
    );
    assert!(
        filter_str.contains("id") || filter_str.contains('1'),
        "Filter should reference id column or the value 1, got: {filter_str}"
    );
    Ok(())
}

#[tokio::test]
async fn test_unsupported_table_truncate() -> Result<()> {
    let schema = test_schema();
    let ctx = SessionContext::new();

    let empty_table = datafusion::datasource::empty::EmptyTable::new(schema);
    ctx.register_table("empty_t", Arc::new(empty_table))?;

    let result = ctx.sql("TRUNCATE TABLE empty_t").await;

    assert!(result.is_err() || result.unwrap().collect().await.is_err());

    Ok(())
}

/// Register a source table named `src` with one row, for the subquery of a
/// DELETE or an UPDATE. The table holds a row so that the optimizer keeps the
/// semi join instead of folding it into an empty relation.
fn register_source_table(ctx: &SessionContext) -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1]))],
    )?;
    let source = MemTable::try_new(schema, vec![vec![batch]])?;
    ctx.register_table("src", Arc::new(source))?;
    Ok(())
}

/// Read the single `count` value of a DML result.
fn rows_affected(batches: &[RecordBatch]) -> u64 {
    assert_eq!(batches.len(), 1, "a DML statement returns one batch");
    let counts = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("the count column is UInt64");
    assert_eq!(counts.len(), 1, "a DML statement returns one row");
    counts.value(0)
}

/// A DELETE whose WHERE clause holds an IN subquery must fail, and it must not
/// call the provider. The optimizer rewrites the subquery into a LeftSemi join,
/// so no filter reaches the provider, and a provider that reads an empty filter
/// list as "no WHERE clause" would delete every row.
#[tokio::test]
async fn test_delete_in_subquery_is_rejected() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;
    register_source_table(&ctx)?;

    let result = ctx
        .sql("DELETE FROM t WHERE id IN (SELECT id FROM src)")
        .await?
        .collect()
        .await;

    let err = result.expect_err("DELETE with an IN subquery should fail");
    assert!(
        err.to_string().contains("IN or an EXISTS subquery"),
        "unexpected error: {err}"
    );
    assert!(
        provider.captured_filters().is_none(),
        "delete_from() must not be called, or the provider deletes every row"
    );
    Ok(())
}

/// A DELETE whose WHERE clause holds a correlated EXISTS subquery must fail,
/// for the same reason as the IN subquery.
#[tokio::test]
async fn test_delete_exists_subquery_is_rejected() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;
    register_source_table(&ctx)?;

    let result = ctx
        .sql("DELETE FROM t WHERE EXISTS (SELECT 1 FROM src WHERE src.id = t.id)")
        .await?
        .collect()
        .await;

    let err = result.expect_err("DELETE with an EXISTS subquery should fail");
    assert!(
        err.to_string().contains("IN or an EXISTS subquery"),
        "unexpected error: {err}"
    );
    assert!(
        provider.captured_filters().is_none(),
        "delete_from() must not be called, or the provider deletes every row"
    );
    Ok(())
}

/// A negated subquery becomes a LeftAnti join, and must fail as well.
#[tokio::test]
async fn test_delete_not_in_subquery_is_rejected() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;
    register_source_table(&ctx)?;

    let result = ctx
        .sql("DELETE FROM t WHERE id NOT IN (SELECT id FROM src)")
        .await?
        .collect()
        .await;

    let err = result.expect_err("DELETE with a NOT IN subquery should fail");
    assert!(
        err.to_string().contains("LeftAnti join"),
        "unexpected error: {err}"
    );
    assert!(
        provider.captured_filters().is_none(),
        "delete_from() must not be called, or the provider deletes every row"
    );
    Ok(())
}

/// An UPDATE whose WHERE clause holds an IN subquery must fail, and it must not
/// call the provider.
#[tokio::test]
async fn test_update_in_subquery_is_rejected() -> Result<()> {
    let provider = Arc::new(CaptureUpdateProvider::new(test_schema()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;
    register_source_table(&ctx)?;

    let result = ctx
        .sql("UPDATE t SET value = 1 WHERE id IN (SELECT id FROM src)")
        .await?
        .collect()
        .await;

    let err = result.expect_err("UPDATE with an IN subquery should fail");
    assert!(
        err.to_string().contains("IN or an EXISTS subquery"),
        "unexpected error: {err}"
    );
    assert!(
        provider.captured_filters().is_none(),
        "update() must not be called, or the provider changes every row"
    );
    assert!(provider.captured_assignments().is_none());
    Ok(())
}

/// A DELETE whose WHERE clause is always false affects no rows. The optimizer
/// folds the predicate into an empty relation, so no filter reaches the
/// provider, and the provider must not be called at all.
#[tokio::test]
async fn test_delete_always_false_predicate_affects_no_rows() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    let batches = ctx
        .sql("DELETE FROM t WHERE 1 = 2")
        .await?
        .collect()
        .await?;

    assert_eq!(rows_affected(&batches), 0);
    assert!(
        provider.captured_filters().is_none(),
        "delete_from() must not be called, or the provider deletes every row"
    );
    Ok(())
}

/// An UPDATE whose WHERE clause is always false affects no rows.
#[tokio::test]
async fn test_update_always_false_predicate_affects_no_rows() -> Result<()> {
    let provider = Arc::new(CaptureUpdateProvider::new(test_schema()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)?;

    let batches = ctx
        .sql("UPDATE t SET value = 1 WHERE false")
        .await?
        .collect()
        .await?;

    assert_eq!(rows_affected(&batches), 0);
    assert!(
        provider.captured_filters().is_none(),
        "update() must not be called, or the provider changes every row"
    );
    Ok(())
}

#[tokio::test]
async fn test_dml_partial_predicate_is_rejected() -> Result<()> {
    for sql in [
        "DELETE FROM t WHERE value > 10 AND id IN (SELECT id FROM src)",
        "UPDATE t SET value = 1 WHERE value > 10 AND id IN (SELECT id FROM src)",
    ] {
        let delete_provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
        let update_provider = Arc::new(CaptureUpdateProvider::new(test_schema()));
        let provider: Arc<dyn TableProvider> = if sql.starts_with("DELETE") {
            delete_provider.clone()
        } else {
            update_provider.clone()
        };
        let ctx = SessionContext::new();
        ctx.register_table("t", provider)?;
        register_source_table(&ctx)?;

        let result = ctx.sql(sql).await?.collect().await;
        assert!(
            delete_provider.captured_filters().is_none()
                && update_provider.captured_filters().is_none()
                && update_provider.captured_assignments().is_none(),
            "a partial WHERE clause must not reach a provider: {sql}"
        );
        let err = result.expect_err("the subquery restriction must not be lost");
        assert!(
            err.to_string().contains("IN or an EXISTS subquery"),
            "{err}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_delete_alias_scoping() -> Result<()> {
    // Bypass optimization so the alias remains in the input to the physical planner.
    for scan_name in ["t", "src"] {
        let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
        let target = provider_as_source(provider.clone());
        let source = if scan_name == "t" {
            Arc::clone(&target)
        } else {
            provider_as_source(Arc::new(MemTable::try_new(test_schema(), vec![vec![]])?))
        };
        let input = LogicalPlanBuilder::scan(scan_name, source, None)?
            .alias("a")?
            .filter(col("a.id").eq(lit(1)))?
            .build()?;
        let plan = LogicalPlan::Dml(DmlStatement::new(
            "t".into(),
            target,
            WriteOp::Delete,
            Arc::new(input),
        ));
        let result = DefaultPhysicalPlanner::default()
            .create_physical_plan(&plan, &SessionContext::new().state())
            .await;

        if scan_name == "t" {
            result?;
            assert_eq!(
                provider.captured_filters(),
                Some(vec![col("id").eq(lit(1))]),
                "the target alias must be accepted and its qualifier stripped"
            );
        } else {
            assert!(
                provider.captured_filters().is_none(),
                "a foreign predicate must not be dropped before calling delete_from()"
            );
            let err =
                result.expect_err("an alias of another table is not a target alias");
            assert!(matches!(err, DataFusionError::NotImplemented(_)), "{err}");
            assert!(
                err.to_string().contains("references another table"),
                "{err}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_delete_aggregate_input_is_rejected() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let target = provider_as_source(provider.clone());
    let input = LogicalPlanBuilder::scan("t", Arc::clone(&target), None)?
        .aggregate(
            vec![col("id"), col("status"), col("value")],
            Vec::<Expr>::new(),
        )?
        .build()?;
    let plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target,
        WriteOp::Delete,
        Arc::new(input),
    ));
    let result = DefaultPhysicalPlanner::default()
        .create_physical_plan(&plan, &SessionContext::new().state())
        .await;

    assert!(
        provider.captured_filters().is_none(),
        "aggregation must not become an unrestricted delete_from() call"
    );
    let err = result.expect_err("aggregation cannot be represented by provider filters");
    assert!(matches!(err, DataFusionError::NotImplemented(_)), "{err}");
    assert!(err.to_string().contains("Aggregate"), "{err}");
    Ok(())
}

#[tokio::test]
async fn test_delete_resolves_filter_through_alias_and_projection() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let target = provider_as_source(provider.clone());
    let input = LogicalPlanBuilder::scan("t", Arc::clone(&target), None)?
        .project(vec![col("t.id").alias("id")])?
        .alias("s")?
        .project(vec![col("s.id").alias("id")])?
        .filter(col("id").eq(lit(1)))?
        .build()?;
    let plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target,
        WriteOp::Delete,
        Arc::new(input),
    ));
    DefaultPhysicalPlanner::default()
        .create_physical_plan(&plan, &SessionContext::new().state())
        .await?;

    assert_eq!(
        provider.captured_filters(),
        Some(vec![col("id").eq(lit(1))]),
        "alias over projection must resolve to target and preserve the filter"
    );
    Ok(())
}

#[tokio::test]
async fn test_delete_rejects_projected_foreign_restriction_before_provider() -> Result<()>
{
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let target = provider_as_source(provider.clone());
    let foreign =
        provider_as_source(Arc::new(MemTable::try_new(test_schema(), vec![vec![]])?));
    let input = LogicalPlanBuilder::scan("s", foreign, None)?
        .project(vec![col("s.id").alias("id")])?
        .filter(col("id").eq(lit(1)))?
        .build()?;
    let plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target,
        WriteOp::Delete,
        Arc::new(input),
    ));
    let result = DefaultPhysicalPlanner::default()
        .create_physical_plan(&plan, &SessionContext::new().state())
        .await;

    assert!(
        provider.captured_filters().is_none(),
        "unresolved restriction must be rejected before invoking delete_from()"
    );
    let err = result.expect_err("inlined foreign column must be rejected");
    assert!(matches!(err, DataFusionError::NotImplemented(_)), "{err}");
    assert!(
        err.to_string().contains("references another table"),
        "{err}"
    );
    Ok(())
}

#[tokio::test]
async fn test_delete_rebinds_alias_columns_positionally() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )?;
    let mem_table = Arc::new(MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])?);
    let target = provider_as_source(mem_table.clone());

    let input = LogicalPlanBuilder::scan("t", Arc::clone(&target), None)?
        .project(vec![
            (col("t.id") - lit(1)).alias_qualified(Some("t"), "id"),
            col("t.id").alias("original"),
        ])?
        .project(vec![col("original").alias("id")])?
        .alias("t")?
        .filter(col("t.id").eq(lit(1)))?
        .build()?;
    let plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target,
        WriteOp::Delete,
        Arc::new(input),
    ));

    let ctx = SessionContext::new();
    let exec_plan = DefaultPhysicalPlanner::default()
        .create_physical_plan(&plan, &ctx.state())
        .await?;
    datafusion_physical_plan::collect(exec_plan, ctx.task_ctx()).await?;

    let remaining = ctx.read_table(mem_table)?.collect().await?;
    let remaining_ids: Vec<i32> = remaining
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(remaining_ids, vec![2]);
    Ok(())
}

#[tokio::test]
async fn test_update_rebinds_alias_columns_positionally() -> Result<()> {
    let provider = Arc::new(CaptureUpdateProvider::new(test_schema()));
    let target = provider_as_source(provider.clone());
    let input = LogicalPlanBuilder::scan("t", Arc::clone(&target), None)?
        .project(vec![
            (col("t.id") - lit(1)).alias_qualified(Some("t"), "id"),
            col("t.id").alias("original"),
        ])?
        .project(vec![col("original").alias("id")])?
        .alias("t")?
        .project(vec![
            col("t.id").alias("id"),
            (col("t.id") * lit(10)).alias("value"),
        ])?
        .build()?;
    let plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target,
        WriteOp::Update,
        Arc::new(input),
    ));

    DefaultPhysicalPlanner::default()
        .create_physical_plan(&plan, &SessionContext::new().state())
        .await?;

    assert_eq!(
        provider.captured_assignments(),
        Some(vec![("value".to_string(), col("id") * lit(10))]),
        "UPDATE assignment must resolve through alias to original id"
    );
    Ok(())
}

#[tokio::test]
async fn test_delete_and_update_through_repartition() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Int32Array::from(vec![2, 1])),
        ],
    )?;

    // DELETE: Filter(t.id=1) -> Alias(t) -> Project(value AS id) -> Repartition -> Project(t.id AS value) -> Scan(t)
    let delete_table = Arc::new(MemTable::try_new(
        Arc::clone(&schema),
        vec![vec![batch.clone()]],
    )?);
    let delete_target = provider_as_source(delete_table.clone());
    let delete_input = LogicalPlanBuilder::scan("t", Arc::clone(&delete_target), None)?
        .project(vec![col("t.id").alias("value")])?
        .repartition(datafusion::logical_expr::Partitioning::RoundRobinBatch(2))?
        .project(vec![col("value").alias("id")])?
        .alias("t")?
        .filter(col("t.id").eq(lit(1)))?
        .build()?;
    let delete_plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        delete_target,
        WriteOp::Delete,
        Arc::new(delete_input),
    ));

    let ctx = SessionContext::new();
    let exec_delete = DefaultPhysicalPlanner::default()
        .create_physical_plan(&delete_plan, &ctx.state())
        .await?;
    datafusion_physical_plan::collect(exec_delete, ctx.task_ctx()).await?;

    let remaining = ctx.read_table(delete_table)?.collect().await?;
    let remaining_ids: Vec<i32> = remaining
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(remaining_ids, vec![2]);

    // UPDATE: Project(t.id AS id, t.id * 10 AS value) -> Alias(t) -> Project(value AS id) -> Repartition -> Project(t.id AS value) -> Scan(t)
    let update_table = Arc::new(MemTable::try_new(schema, vec![vec![batch]])?);
    let update_target = provider_as_source(update_table.clone());
    let update_input = LogicalPlanBuilder::scan("t", Arc::clone(&update_target), None)?
        .project(vec![col("t.id").alias("value")])?
        .repartition(datafusion::logical_expr::Partitioning::RoundRobinBatch(2))?
        .project(vec![col("value").alias("id")])?
        .alias("t")?
        .project(vec![
            col("t.id").alias("id"),
            (col("t.id") * lit(10)).alias("value"),
        ])?
        .build()?;
    let update_plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        update_target,
        WriteOp::Update,
        Arc::new(update_input),
    ));

    let exec_update = DefaultPhysicalPlanner::default()
        .create_physical_plan(&update_plan, &ctx.state())
        .await?;
    datafusion_physical_plan::collect(exec_update, ctx.task_ctx()).await?;

    let updated = ctx
        .read_table(update_table)?
        .sort(vec![col("id").sort(true, true)])?
        .collect()
        .await?;
    let updated_values: Vec<(i32, i32)> = updated
        .iter()
        .flat_map(|b| {
            let ids = b
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values();
            let vals = b
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values();
            ids.iter().copied().zip(vals.iter().copied())
        })
        .collect();
    assert_eq!(updated_values, vec![(1, 10), (2, 20)]);
    Ok(())
}

#[tokio::test]
async fn test_delete_rebinds_partial_qualified_alias_and_projection() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )?;
    let ctx = SessionContext::new();

    // Variant 1: Alias("public.t") with Filter(t.id = 1)
    let table1 = Arc::new(MemTable::try_new(
        Arc::clone(&schema),
        vec![vec![batch.clone()]],
    )?);
    let target1 = provider_as_source(table1.clone());
    let input1 = LogicalPlanBuilder::scan("t", Arc::clone(&target1), None)?
        .project(vec![
            (col("t.id") - lit(1)).alias_qualified(Some("t"), "id"),
            col("t.id").alias("original"),
        ])?
        .project(vec![col("original").alias("id")])?
        .alias("public.t")?
        .filter(col("t.id").eq(lit(1)))?
        .build()?;
    let plan1 = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target1,
        WriteOp::Delete,
        Arc::new(input1),
    ));
    let exec1 = DefaultPhysicalPlanner::default()
        .create_physical_plan(&plan1, &ctx.state())
        .await?;
    datafusion_physical_plan::collect(exec1, ctx.task_ctx()).await?;
    let rem1 = ctx.read_table(table1)?.collect().await?;
    let ids1: Vec<i32> = rem1
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(ids1, vec![2]);

    // Variant 2: Projection(original AS public.t.id) with Filter(t.id = 1)
    let table2 = Arc::new(MemTable::try_new(schema, vec![vec![batch]])?);
    let target2 = provider_as_source(table2.clone());
    let input2 = LogicalPlanBuilder::scan("t", Arc::clone(&target2), None)?
        .project(vec![
            (col("t.id") - lit(1)).alias_qualified(Some("t"), "id"),
            col("t.id").alias("original"),
        ])?
        .project(vec![
            col("original").alias_qualified(Some("public.t"), "id"),
        ])?
        .filter(col("t.id").eq(lit(1)))?
        .build()?;
    let plan2 = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target2,
        WriteOp::Delete,
        Arc::new(input2),
    ));
    let exec2 = DefaultPhysicalPlanner::default()
        .create_physical_plan(&plan2, &ctx.state())
        .await?;
    datafusion_physical_plan::collect(exec2, ctx.task_ctx()).await?;
    let rem2 = ctx.read_table(table2)?.collect().await?;
    let ids2: Vec<i32> = rem2
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(ids2, vec![2]);
    Ok(())
}

#[tokio::test]
async fn test_delete_rejects_unresolved_or_ambiguous_dml_binding() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let target = provider_as_source(provider.clone());
    let ctx = SessionContext::new();

    // Unresolved column across SubqueryAlias
    let alias_plan = LogicalPlanBuilder::scan("t", Arc::clone(&target), None)?
        .alias("public.t")?
        .build()?;
    let unresolved_input =
        LogicalPlan::Filter(datafusion::logical_expr::Filter::try_new(
            col("missing.id").eq(lit(1)),
            Arc::new(alias_plan),
        )?);
    let unresolved_plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        Arc::clone(&target),
        WriteOp::Delete,
        Arc::new(unresolved_input),
    ));
    let err = DefaultPhysicalPlanner::default()
        .create_physical_plan(&unresolved_plan, &ctx.state())
        .await
        .expect_err("unresolved binding must be rejected");
    assert!(provider.captured_filters().is_none());
    assert!(err.to_string().contains("No field named"), "{err}");

    // Ambiguous column across Projection (two differently qualified `id` fields, unqualified lookup)
    let proj_plan = LogicalPlanBuilder::scan("t", Arc::clone(&target), None)?
        .project(vec![
            col("t.id").alias_qualified(Some("a"), "id"),
            col("t.value").alias_qualified(Some("b"), "id"),
        ])?
        .build()?;
    let ambiguous_input = LogicalPlan::Filter(datafusion::logical_expr::Filter::try_new(
        col("id").eq(lit(1)),
        Arc::new(proj_plan),
    )?);
    let ambiguous_plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target,
        WriteOp::Delete,
        Arc::new(ambiguous_input),
    ));
    let err = DefaultPhysicalPlanner::default()
        .create_physical_plan(&ambiguous_plan, &ctx.state())
        .await
        .expect_err("ambiguous binding must be rejected");
    assert!(provider.captured_filters().is_none());
    assert!(err.to_string().contains("Ambiguous reference"), "{err}");
    Ok(())
}

#[tokio::test]
async fn test_delete_rejects_row_caps_before_provider() -> Result<()> {
    let ctx = SessionContext::new();

    // 1. Filter(s.id > 0) -> Alias(s) -> Limit(1) -> Scan(t)
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let target = provider_as_source(provider.clone());
    let input = LogicalPlanBuilder::scan("t", Arc::clone(&target), None)?
        .limit(0, Some(1))?
        .alias("s")?
        .filter(col("s.id").gt(lit(0)))?
        .build()?;
    let plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target,
        WriteOp::Delete,
        Arc::new(input),
    ));
    let err = DefaultPhysicalPlanner::default()
        .create_physical_plan(&plan, &ctx.state())
        .await
        .expect_err("aliased LIMIT must be rejected before calling delete_from");
    assert!(provider.captured_filters().is_none());
    assert!(matches!(err, DataFusionError::NotImplemented(_)), "{err}");
    assert!(err.to_string().contains("with a LIMIT clause"), "{err}");

    // 2. Filter(s.id > 0) -> Limit(1) -> Alias(s) -> Project(t.id AS id) -> Scan(t)
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let target = provider_as_source(provider.clone());
    let input = LogicalPlanBuilder::scan("t", Arc::clone(&target), None)?
        .project(vec![col("t.id").alias("id")])?
        .alias("s")?
        .limit(0, Some(1))?
        .filter(col("s.id").gt(lit(0)))?
        .build()?;
    let plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target,
        WriteOp::Delete,
        Arc::new(input),
    ));
    let err = DefaultPhysicalPlanner::default()
        .create_physical_plan(&plan, &ctx.state())
        .await
        .expect_err("LIMIT over alias must be rejected before calling delete_from");
    assert!(provider.captured_filters().is_none());
    assert!(matches!(err, DataFusionError::NotImplemented(_)), "{err}");
    assert!(err.to_string().contains("with a LIMIT clause"), "{err}");

    // 3. Sort with fetch
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let target = provider_as_source(provider.clone());
    let scan = LogicalPlanBuilder::scan("t", Arc::clone(&target), None)?.build()?;
    let sort_input = LogicalPlan::Sort(datafusion::logical_expr::Sort {
        expr: vec![col("t.id").sort(true, true)],
        input: Arc::new(scan),
        fetch: Some(1),
    });
    let plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target,
        WriteOp::Delete,
        Arc::new(sort_input),
    ));
    let err = DefaultPhysicalPlanner::default()
        .create_physical_plan(&plan, &ctx.state())
        .await
        .expect_err("Sort.fetch must be rejected before calling delete_from");
    assert!(provider.captured_filters().is_none());
    assert!(matches!(err, DataFusionError::NotImplemented(_)), "{err}");
    assert!(err.to_string().contains("with a Sort fetch limit"), "{err}");

    // 4. TableScan with fetch and TableScan with skip
    for (fetch, skip) in [(Some(1), None), (None, Some(1))] {
        let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
        let target = provider_as_source(provider.clone());
        let mut scan_plan =
            LogicalPlanBuilder::scan("t", Arc::clone(&target), None)?.build()?;
        if let LogicalPlan::TableScan(ref mut scan) = scan_plan {
            scan.fetch = fetch;
            scan.skip = skip;
        }
        let plan = LogicalPlan::Dml(DmlStatement::new(
            "t".into(),
            target,
            WriteOp::Delete,
            Arc::new(scan_plan),
        ));
        let err = DefaultPhysicalPlanner::default()
            .create_physical_plan(&plan, &ctx.state())
            .await
            .expect_err(
                "TableScan fetch/skip must be rejected before calling delete_from",
            );
        assert!(provider.captured_filters().is_none());
        assert!(matches!(err, DataFusionError::NotImplemented(_)), "{err}");
        assert!(err.to_string().contains("with scan fetch or skip"), "{err}");
    }
    Ok(())
}

#[tokio::test]
async fn test_delete_aliased_empty_relation_no_rows() -> Result<()> {
    let provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let target = provider_as_source(provider.clone());
    let input = LogicalPlanBuilder::empty(false).alias("s")?.build()?;
    let plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        target,
        WriteOp::Delete,
        Arc::new(input),
    ));

    let ctx = SessionContext::new();
    let exec = DefaultPhysicalPlanner::default()
        .create_physical_plan(&plan, &ctx.state())
        .await?;
    let batches = datafusion_physical_plan::collect(exec, ctx.task_ctx()).await?;
    assert!(provider.captured_filters().is_none());
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap()
        .value(0);
    assert_eq!(count, 0);
    Ok(())
}

#[tokio::test]
async fn test_dml_rejects_competing_qualifier_bindings_in_both_orders() -> Result<()> {
    let ctx = SessionContext::new();

    for first_public in [true, false] {
        let proj_exprs = if first_public {
            vec![
                (col("t.id") - lit(1)).alias_qualified(Some("public.t"), "id"),
                col("t.id").alias_qualified(Some("t"), "id"),
                col("t.id").alias("base_id"),
            ]
        } else {
            vec![
                col("t.id").alias_qualified(Some("t"), "id"),
                (col("t.id") - lit(1)).alias_qualified(Some("public.t"), "id"),
                col("t.id").alias("base_id"),
            ]
        };

        // DELETE with Filter(public.t.id = 1)
        let del_provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
        let del_target = provider_as_source(del_provider.clone());
        let del_proj = LogicalPlanBuilder::scan("t", Arc::clone(&del_target), None)?
            .project(proj_exprs.clone())?
            .build()?;
        let del_input = LogicalPlan::Filter(datafusion::logical_expr::Filter::try_new(
            col("public.t.id").eq(lit(1)),
            Arc::new(del_proj),
        )?);
        let del_plan = LogicalPlan::Dml(DmlStatement::new(
            "t".into(),
            del_target,
            WriteOp::Delete,
            Arc::new(del_input),
        ));
        let err = DefaultPhysicalPlanner::default()
            .create_physical_plan(&del_plan, &ctx.state())
            .await
            .expect_err("competing qualifier bindings in DELETE must be rejected");
        assert!(del_provider.captured_filters().is_none());
        assert!(
            err.to_string().contains("Ambiguous column reference"),
            "{err}"
        );

        // UPDATE with assignment referencing public.t.id
        let upd_provider = Arc::new(CaptureUpdateProvider::new(test_schema()));
        let upd_target = provider_as_source(upd_provider.clone());
        let upd_input = LogicalPlanBuilder::scan("t", Arc::clone(&upd_target), None)?
            .project(proj_exprs)?
            .project(vec![
                col("base_id").alias("id"),
                (col("public.t.id") * lit(10)).alias("value"),
            ])?
            .build()?;
        let upd_plan = LogicalPlan::Dml(DmlStatement::new(
            "t".into(),
            upd_target,
            WriteOp::Update,
            Arc::new(upd_input),
        ));
        let err = DefaultPhysicalPlanner::default()
            .create_physical_plan(&upd_plan, &ctx.state())
            .await
            .expect_err("competing qualifier bindings in UPDATE must be rejected");
        assert!(upd_provider.captured_assignments().is_none());
        assert!(
            err.to_string().contains("Ambiguous column reference"),
            "{err}"
        );
    }

    // Unique partial match ([public.t.id] resolved via t.id) must still succeed for DELETE and UPDATE
    let del_provider = Arc::new(CaptureDeleteProvider::new(test_schema()));
    let del_target = provider_as_source(del_provider.clone());
    let del_input = LogicalPlanBuilder::scan("t", Arc::clone(&del_target), None)?
        .project(vec![col("t.id").alias_qualified(Some("public.t"), "id")])?
        .filter(col("t.id").eq(lit(1)))?
        .build()?;
    let del_plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        del_target,
        WriteOp::Delete,
        Arc::new(del_input),
    ));
    DefaultPhysicalPlanner::default()
        .create_physical_plan(&del_plan, &ctx.state())
        .await?;
    assert_eq!(
        del_provider.captured_filters(),
        Some(vec![col("id").eq(lit(1))])
    );

    let upd_provider = Arc::new(CaptureUpdateProvider::new(test_schema()));
    let upd_target = provider_as_source(upd_provider.clone());
    let upd_input = LogicalPlanBuilder::scan("t", Arc::clone(&upd_target), None)?
        .project(vec![col("t.id").alias_qualified(Some("public.t"), "id")])?
        .project(vec![
            col("t.id").alias("id"),
            (col("t.id") * lit(10)).alias("value"),
        ])?
        .build()?;
    let upd_plan = LogicalPlan::Dml(DmlStatement::new(
        "t".into(),
        upd_target,
        WriteOp::Update,
        Arc::new(upd_input),
    ));
    DefaultPhysicalPlanner::default()
        .create_physical_plan(&upd_plan, &ctx.state())
        .await?;
    assert_eq!(
        upd_provider.captured_assignments(),
        Some(vec![("value".to_string(), col("id") * lit(10))])
    );
    Ok(())
}
