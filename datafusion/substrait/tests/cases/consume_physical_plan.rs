// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! P0 tests for consuming Substrait plans directly into ExecutionPlan.

use std::collections::HashMap;
use std::sync::Arc;

use crate::utils::test::read_json;
use async_trait::async_trait;
use datafusion::arrow::array::{Int32Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::assert_batches_eq;
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::datasource::MemTable;
use datafusion::error::Result;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::SessionContext;
use datafusion_substrait::extensions::Extensions;
use datafusion_substrait::logical_plan::producer::to_substrait_plan;
use datafusion_substrait::physical_plan::consumer::{
    DefaultSubstraitConsumer, SubstraitConsumer, SubstraitConsumerContext,
    from_substrait_plan, from_substrait_plan_with_consumer, from_substrait_rel,
};
use substrait::proto::FilterRel;
use substrait::proto::expression::MaskExpression;
use substrait::proto::expression::mask_expression::{StructItem, StructSelect};
use substrait::proto::rel::RelType;
use substrait::proto::{Plan, Rel, plan_rel};

#[tokio::test]
async fn uc02_named_table_scan() -> Result<()> {
    let ctx = ctx_with_t()?;
    let proto =
        read_json("tests/testdata/physical_plans/named_table_scan.substrait.json");
    let plan = from_substrait_plan(&ctx, &proto).await?;
    let display = plan_display(&plan);
    assert!(
        display.contains("DataSourceExec"),
        "expected memory scan, got:\n{display}"
    );
    assert!(
        !display.contains("LogicalPlan"),
        "physical consumer must not materialize a LogicalPlan:\n{display}"
    );

    let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    assert_batches_eq!(
        [
            "+----+------+----+",
            "| id | name | v  |",
            "+----+------+----+",
            "| 1  | a    | 10 |",
            "| 2  | b    | 20 |",
            "| 3  | a    | 30 |",
            "|    | c    | 40 |",
            "+----+------+----+",
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn uc03_virtual_table() -> Result<()> {
    let ctx = SessionContext::new();
    let proto = read_json("tests/testdata/physical_plans/virtual_table.substrait.json");
    let plan = from_substrait_plan(&ctx, &proto).await?;
    let display = plan_display(&plan);
    assert!(
        display.contains("DataSourceExec"),
        "VirtualTable should land on a memory DataSourceExec:\n{display}"
    );

    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_batches_eq!(
        [
            "+----+----+",
            "| id | v  |",
            "+----+----+",
            "| 1  | 10 |",
            "| 2  | 20 |",
            "+----+----+",
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn uc04_filter_project_emit() -> Result<()> {
    let ctx = ctx_with_t()?;
    let proto = substrait_from_sql(&ctx, "SELECT id, v FROM t WHERE v > 15").await?;
    let plan = from_substrait_plan(&ctx, &proto).await?;
    let display = plan_display(&plan);
    assert!(
        display.contains("FilterExec") || display.contains("Filter"),
        "expected Filter in physical plan:\n{display}"
    );
    assert!(
        display.contains("ProjectionExec") || display.contains("Projection"),
        "expected Projection in physical plan:\n{display}"
    );

    let actual = collect(plan, ctx.task_ctx()).await?;
    let expected = ctx
        .sql("SELECT id, v FROM t WHERE v > 15")
        .await?
        .collect()
        .await?;
    assert_eq!(batch_strings(&actual), batch_strings(&expected));
    Ok(())
}

#[tokio::test]
async fn uc05_sort_fetch() -> Result<()> {
    let ctx = ctx_with_t()?;
    let sql = "SELECT id, name, v FROM t ORDER BY v DESC LIMIT 2 OFFSET 1";
    let proto = substrait_from_sql(&ctx, sql).await?;
    let plan = from_substrait_plan(&ctx, &proto).await?;
    let display = plan_display(&plan);
    assert!(
        display.contains("SortExec") || display.contains("Sort"),
        "expected Sort in physical plan:\n{display}"
    );
    assert!(
        display.contains("GlobalLimitExec")
            || display.contains("LocalLimitExec")
            || display.contains("Limit"),
        "expected Fetch/Limit in physical plan:\n{display}"
    );

    let actual = collect(plan, ctx.task_ctx()).await?;
    let expected = ctx.sql(sql).await?.collect().await?;
    assert_eq!(batch_strings(&actual), batch_strings(&expected));
    Ok(())
}

#[tokio::test]
async fn uc06_read_projection_and_filter() -> Result<()> {
    let ctx = ctx_with_t()?;
    let proto =
        read_json("tests/testdata/physical_plans/named_table_projection.substrait.json");
    let plan = from_substrait_plan(&ctx, &proto).await?;
    let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    assert_eq!(
        plan.schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["id", "v"]
    );
    assert_batches_eq!(
        [
            "+----+----+",
            "| id | v  |",
            "+----+----+",
            "| 1  | 10 |",
            "| 2  | 20 |",
            "| 3  | 30 |",
            "|    | 40 |",
            "+----+----+",
        ],
        &batches
    );

    let mut filtered = substrait_from_sql(&ctx, "SELECT * FROM t WHERE v >= 20").await?;
    attach_read_filter_and_projection(&mut filtered, &[0, 2])?;
    let plan = from_substrait_plan(&ctx, &filtered).await?;
    let display = plan_display(&plan);
    assert!(
        display.contains("FilterExec") || display.contains("Filter"),
        "Read filter should become FilterExec:\n{display}"
    );
    let actual = collect(plan, ctx.task_ctx()).await?;
    let expected = ctx
        .sql("SELECT id, v FROM t WHERE v >= 20")
        .await?
        .collect()
        .await?;
    assert_eq!(
        sorted_batch_strings(&actual),
        sorted_batch_strings(&expected)
    );
    Ok(())
}

#[tokio::test]
async fn uc06_local_files_projection() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.register_parquet(
        "data",
        "tests/testdata/data.parquet",
        datafusion::prelude::ParquetReadOptions::default(),
    )
    .await?;
    let physical = ctx
        .sql("SELECT a, b FROM data")
        .await?
        .create_physical_plan()
        .await?;
    let mut extension_info = (vec![], HashMap::new());
    let rel = datafusion_substrait::physical_plan::producer::to_substrait_rel(
        physical.as_ref(),
        &mut extension_info,
    )?;
    let roundtrip = from_substrait_rel(&ctx, rel.as_ref(), &HashMap::new()).await?;
    assert_eq!(
        format!("{}", displayable(physical.as_ref()).indent(true)),
        format!("{}", displayable(roundtrip.as_ref()).indent(true))
    );
    Ok(())
}

#[tokio::test]
async fn uc07_root_names() -> Result<()> {
    let ctx = ctx_with_t()?;
    let proto = read_json("tests/testdata/physical_plans/root_rename.substrait.json");
    let plan = from_substrait_plan(&ctx, &proto).await?;
    assert_eq!(
        plan.schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["k", "n", "val"]
    );
    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_batches_eq!(
        [
            "+---+---+-----+",
            "| k | n | val |",
            "+---+---+-----+",
            "| 1 | a | 10  |",
            "| 2 | b | 20  |",
            "| 3 | a | 30  |",
            "|   | c | 40  |",
            "+---+---+-----+",
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn uc08_missing_table() {
    let ctx = ctx_with_t().unwrap();
    let proto = read_json("tests/testdata/physical_plans/missing_table.substrait.json");
    let err = from_substrait_plan(&ctx, &proto).await.unwrap_err();
    let message = err.to_string();
    assert!(
        message.contains("missing"),
        "error should mention the missing table, got: {message}"
    );
}

#[tokio::test]
async fn uc09_unsupported_rel() {
    let ctx = ctx_with_t().unwrap();
    let proto = Plan {
        relations: vec![substrait::proto::PlanRel {
            rel_type: Some(plan_rel::RelType::Rel(Rel {
                rel_type: Some(RelType::Write(Box::default())),
            })),
        }],
        ..Default::default()
    };
    let err = from_substrait_plan(&ctx, &proto).await.unwrap_err();
    let message = err.to_string();
    assert!(
        message.contains("Unsupported Reltype") || message.contains("Write"),
        "unsupported rel should fail without panic, got: {message}"
    );
}

#[tokio::test]
async fn uc28_hashmap_api_compat() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.register_parquet(
        "data",
        "tests/testdata/data.parquet",
        datafusion::prelude::ParquetReadOptions::default(),
    )
    .await?;
    let physical = ctx
        .sql("SELECT * FROM data")
        .await?
        .create_physical_plan()
        .await?;
    let mut extension_info = (vec![], HashMap::new());
    let rel = datafusion_substrait::physical_plan::producer::to_substrait_rel(
        physical.as_ref(),
        &mut extension_info,
    )?;
    let roundtrip = from_substrait_rel(&ctx, rel.as_ref(), &HashMap::new()).await?;
    assert_eq!(
        format!("{}", displayable(physical.as_ref()).indent(true)),
        format!("{}", displayable(roundtrip.as_ref()).indent(true))
    );
    Ok(())
}

#[tokio::test]
async fn uc32_empty_and_placeholder_virtual_table() -> Result<()> {
    let ctx = SessionContext::new();

    let empty =
        read_json("tests/testdata/physical_plans/empty_virtual_table.substrait.json");
    let empty_plan = from_substrait_plan(&ctx, &empty).await?;
    let empty_display = plan_display(&empty_plan);
    assert!(
        empty_display.contains("EmptyExec"),
        "empty VirtualTable should become EmptyExec:\n{empty_display}"
    );
    let empty_batches = collect(empty_plan, ctx.task_ctx()).await?;
    let empty_rows: usize = empty_batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(empty_rows, 0);

    let placeholder =
        read_json("tests/testdata/physical_plans/placeholder_row.substrait.json");
    let placeholder_plan = from_substrait_plan(&ctx, &placeholder).await?;
    let placeholder_display = plan_display(&placeholder_plan);
    assert!(
        placeholder_display.contains("PlaceholderRowExec"),
        "placeholder VirtualTable should become PlaceholderRowExec:\n{placeholder_display}"
    );
    let placeholder_batches = collect(placeholder_plan, ctx.task_ctx()).await?;
    let placeholder_rows: usize = placeholder_batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(placeholder_rows, 1);
    if let Some(batch) = placeholder_batches.first() {
        assert_eq!(batch.num_columns(), 0);
    }
    Ok(())
}

#[tokio::test]
async fn named_table_aligns_extra_columns() -> Result<()> {
    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("extra", DataType::Int32, true),
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("v", DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![Some(9), Some(8)])),
            Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
            Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
            Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
        ],
    )?;
    ctx.register_table("t", Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))?;

    let proto =
        read_json("tests/testdata/physical_plans/named_table_scan.substrait.json");
    let plan = from_substrait_plan(&ctx, &proto).await?;
    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_batches_eq!(
        [
            "+----+------+----+",
            "| id | name | v  |",
            "+----+------+----+",
            "| 1  | a    | 10 |",
            "| 2  | b    | 20 |",
            "+----+------+----+",
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn custom_consumer_can_override_filter() -> Result<()> {
    let ctx = ctx_with_t()?;
    let proto = substrait_from_sql(&ctx, "SELECT id FROM t WHERE v > 15").await?;
    let default_plan = from_substrait_plan(&ctx, &proto).await?;
    let default_batches = collect(default_plan, ctx.task_ctx()).await?;
    assert_batches_eq!(
        [
            "+----+", "| id |", "+----+", "| 2  |", "| 3  |", "|    |", "+----+",
        ],
        &default_batches
    );

    let extensions = Extensions::try_from(&proto.extensions)?;
    let state = ctx.state();
    let consumer = SkipFilterConsumer {
        extensions: &extensions,
        state: &state,
    };
    let custom_plan = from_substrait_plan_with_consumer(&consumer, &proto).await?;
    let custom_batches = collect(custom_plan, ctx.task_ctx()).await?;
    assert_batches_eq!(
        [
            "+----+", "| id |", "+----+", "| 1  |", "| 2  |", "| 3  |", "|    |",
            "+----+",
        ],
        &custom_batches
    );
    Ok(())
}

#[tokio::test]
async fn default_consumer_matches_from_substrait_plan() -> Result<()> {
    let ctx = ctx_with_t()?;
    let proto =
        read_json("tests/testdata/physical_plans/named_table_scan.substrait.json");
    let expected = from_substrait_plan(&ctx, &proto).await?;
    let extensions = Extensions::try_from(&proto.extensions)?;
    let state = ctx.state();
    let consumer = DefaultSubstraitConsumer::new(&extensions, &state);
    let actual = from_substrait_plan_with_consumer(&consumer, &proto).await?;
    assert_eq!(
        format!("{}", displayable(expected.as_ref()).indent(true)),
        format!("{}", displayable(actual.as_ref()).indent(true))
    );
    Ok(())
}

struct SkipFilterConsumer<'a> {
    extensions: &'a Extensions,
    state: &'a SessionState,
}

#[async_trait]
impl SubstraitConsumer for SkipFilterConsumer<'_> {
    async fn resolve_table_ref(
        &self,
        table_ref: &TableReference,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        let table = table_ref.table().to_string();
        let schema = self.state.schema_for_ref(table_ref.clone())?;
        schema.table(&table).await
    }

    fn get_extensions(&self) -> &Extensions {
        self.extensions
    }

    fn session_state(&self) -> &SessionState {
        self.state
    }

    async fn consume_filter(
        &self,
        rel: &FilterRel,
        context: &SubstraitConsumerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.consume_input(rel.input.as_deref(), "Filter", context)
            .await
    }
}

fn ctx_with_t() -> Result<SessionContext> {
    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("v", DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3), None])),
            Arc::new(StringArray::from(vec![
                Some("a"),
                Some("b"),
                Some("a"),
                Some("c"),
            ])),
            Arc::new(Int32Array::from(vec![
                Some(10),
                Some(20),
                Some(30),
                Some(40),
            ])),
        ],
    )?;
    ctx.register_table("t", Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))?;
    Ok(ctx)
}

async fn substrait_from_sql(ctx: &SessionContext, sql: &str) -> Result<Plan> {
    let df = ctx.sql(sql).await?;
    let plan = df.into_unoptimized_plan();
    Ok(*to_substrait_plan(&plan, &ctx.state())?)
}

fn plan_display(plan: &Arc<dyn ExecutionPlan>) -> String {
    format!("{}", displayable(plan.as_ref()).indent(true))
}

fn batch_strings(batches: &[RecordBatch]) -> String {
    datafusion::common::test_util::batches_to_string(batches)
}

fn sorted_batch_strings(batches: &[RecordBatch]) -> String {
    datafusion::common::test_util::batches_to_sort_string(batches)
}

fn attach_read_filter_and_projection(
    plan: &mut Plan,
    projection: &[usize],
) -> Result<()> {
    let rel = root_rel_mut(plan)?;
    let filter_condition = match rel.rel_type.as_ref() {
        Some(RelType::Project(project)) => match project.input.as_deref() {
            Some(Rel {
                rel_type: Some(RelType::Filter(filter)),
            }) => filter.condition.clone(),
            Some(Rel {
                rel_type: Some(RelType::Read(read)),
            }) => read.filter.clone(),
            other => {
                return datafusion::common::plan_err!(
                    "expected Filter or Read under Project, got {other:?}"
                );
            }
        },
        Some(RelType::Filter(filter)) => filter.condition.clone(),
        Some(RelType::Read(read)) => read.filter.clone(),
        other => {
            return datafusion::common::plan_err!(
                "expected Filter/Project/Read plan, got {other:?}"
            );
        }
    };

    let read = find_read_mut(rel).ok_or_else(|| {
        datafusion::common::DataFusionError::Plan(
            "plan does not contain a ReadRel".into(),
        )
    })?;
    read.filter = filter_condition;
    read.projection = Some(MaskExpression {
        select: Some(StructSelect {
            struct_items: projection
                .iter()
                .map(|idx| StructItem {
                    field: *idx as i32,
                    child: None,
                })
                .collect(),
        }),
        maintain_singular_struct: false,
    });

    // Drop wrapping Filter/Project so the consumer has to honor ReadRel itself.
    if let Some(read_rel) = find_read(rel).cloned() {
        *rel = Rel {
            rel_type: Some(RelType::Read(Box::new(read_rel))),
        };
    }
    if let Some(plan_rel::RelType::Root(root)) = plan.relations[0].rel_type.as_mut() {
        root.names = vec!["id".to_string(), "v".to_string()];
    }
    Ok(())
}

fn root_rel_mut(plan: &mut Plan) -> Result<&mut Rel> {
    match plan.relations[0].rel_type.as_mut() {
        Some(plan_rel::RelType::Root(root)) => root.input.as_mut().ok_or_else(|| {
            datafusion::common::DataFusionError::Plan("root is missing input".into())
        }),
        Some(plan_rel::RelType::Rel(rel)) => Ok(rel),
        None => Err(datafusion::common::DataFusionError::Plan(
            "plan relation is empty".into(),
        )),
    }
}

fn find_read_mut(rel: &mut Rel) -> Option<&mut substrait::proto::ReadRel> {
    match rel.rel_type.as_mut()? {
        RelType::Read(read) => Some(read),
        RelType::Filter(filter) => find_read_mut(filter.input.as_deref_mut()?),
        RelType::Project(project) => find_read_mut(project.input.as_deref_mut()?),
        RelType::Fetch(fetch) => find_read_mut(fetch.input.as_deref_mut()?),
        RelType::Sort(sort) => find_read_mut(sort.input.as_deref_mut()?),
        _ => None,
    }
}

fn find_read(rel: &Rel) -> Option<&substrait::proto::ReadRel> {
    match rel.rel_type.as_ref()? {
        RelType::Read(read) => Some(read),
        RelType::Filter(filter) => find_read(filter.input.as_deref()?),
        RelType::Project(project) => find_read(project.input.as_deref()?),
        RelType::Fetch(fetch) => find_read(fetch.input.as_deref()?),
        RelType::Sort(sort) => find_read(sort.input.as_deref()?),
        _ => None,
    }
}
