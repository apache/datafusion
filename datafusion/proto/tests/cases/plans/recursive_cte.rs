// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use datafusion::arrow::array::{AsArray, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::logical_expr::Operator;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::expressions::{binary, col, lit};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
use datafusion::physical_plan::work_table::WorkTableExec;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use datafusion_common::{Result, assert_batches_eq, assert_contains};
use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};
use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
use datafusion_proto::protobuf::{
    PhysicalPlanNode, RecursiveQueryExecNode, UnionExecNode, WorkTableProjection,
};
use prost::Message;

#[tokio::test]
async fn recursive_cte_roundtrip() -> Result<()> {
    let ctx = SessionContext::new();
    for (union, expected) in [
        ("UNION ALL", [1, 2, 2, 3, 3, 4, 4].as_slice()),
        ("UNION", [1, 2, 3, 4].as_slice()),
    ] {
        let sql = format!(
            "WITH RECURSIVE t(id) AS (
                VALUES (1), (2)
                {union}
                SELECT id + 1 FROM t WHERE id < 4
             )
             SELECT id FROM t"
        );
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let bytes = physical_plan_to_bytes(plan)?;
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        let batches = collect(decoded, ctx.task_ctx()).await?;
        let mut ids: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, expected, "{union}");
    }
    Ok(())
}

fn work_table_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]))
}

#[tokio::test]
async fn recursive_cte_with_projected_work_table() -> Result<()> {
    let ctx = SessionContext::new();
    let schema = work_table_schema();
    let seed = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![10])),
            Arc::new(Int64Array::from(vec![1])),
        ],
    )?;
    let static_term =
        MemorySourceConfig::try_new_exec(&[vec![seed]], Arc::clone(&schema), None)?;

    let work_table = WorkTableExec::new("t".into(), Arc::clone(&schema), Some(vec![1]))?;
    let projected_schema = work_table.schema();
    let b = col("b", &projected_schema)?;
    let filter = FilterExec::try_new(
        binary(Arc::clone(&b), Operator::Lt, lit(3_i64), &projected_schema)?,
        Arc::new(work_table),
    )?;
    let recursive_term = ProjectionExec::try_new(
        vec![
            ProjectionExpr {
                expr: lit(10_i64),
                alias: "a".into(),
            },
            ProjectionExpr {
                expr: binary(b, Operator::Plus, lit(1_i64), &projected_schema)?,
                alias: "b".into(),
            },
        ],
        Arc::new(filter),
    )?;
    let plan = Arc::new(RecursiveQueryExec::try_new(
        "t".into(),
        Arc::clone(&schema),
        static_term,
        Arc::new(recursive_term),
        false,
    )?);
    let bytes = physical_plan_to_bytes(plan)?;
    let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
    assert_eq!(decoded.schema(), schema);
    let batches = collect(decoded, ctx.task_ctx()).await?;
    assert_batches_eq!(
        [
            "+----+---+",
            "| a  | b |",
            "+----+---+",
            "| 10 | 1 |",
            "| 10 | 2 |",
            "| 10 | 3 |",
            "+----+---+",
        ],
        &batches
    );
    Ok(())
}

#[test]
fn work_table_projection_roundtrip() -> Result<()> {
    let ctx = SessionContext::new().task_ctx();
    let schema = work_table_schema();
    for (projection, expected) in [
        (None, Arc::clone(&schema)),
        (Some(vec![]), Arc::new(schema.project(&[])?)),
    ] {
        let plan: Arc<dyn ExecutionPlan> = Arc::new(WorkTableExec::new(
            "t".into(),
            Arc::clone(&schema),
            projection,
        )?);
        let bytes = physical_plan_to_bytes(Arc::clone(&plan))?;
        let decoded = physical_plan_from_bytes(&bytes, &ctx)?;
        assert_eq!(decoded.schema(), expected);
        let err = decoded
            .execute(0, Arc::clone(&ctx))
            .err()
            .expect("expected an empty work table error");
        assert_contains!(err.to_string(), "Unexpected empty work table");

        #[cfg(feature = "json")]
        {
            use datafusion_proto::bytes::{
                physical_plan_from_json, physical_plan_to_json,
            };

            let json = physical_plan_to_json(plan)?;
            let decoded = physical_plan_from_json(&json, &ctx)?;
            assert_eq!(decoded.schema(), expected);
        }
    }
    Ok(())
}

#[test]
fn recursive_cte_decode_errors() -> Result<()> {
    let ctx = SessionContext::new().task_ctx();
    let schema = work_table_schema();
    let plan = Arc::new(RecursiveQueryExec::try_new(
        "t".into(),
        Arc::clone(&schema),
        Arc::new(EmptyExec::new(Arc::clone(&schema))),
        Arc::new(WorkTableExec::new("t".into(), schema, None)?),
        false,
    )?);
    let bytes = physical_plan_to_bytes(plan)?;
    let node = PhysicalPlanNode::decode(bytes).expect("valid physical plan protobuf");
    let Some(PhysicalPlanType::RecursiveQuery(query)) = node.physical_plan_type else {
        panic!("expected a recursive query");
    };
    let recursive_term = query.recursive_term.as_ref().unwrap();
    let Some(PhysicalPlanType::WorkTable(work_table)) =
        &recursive_term.physical_plan_type
    else {
        panic!("expected a work table");
    };

    for (field, malformed) in [
        (
            "static_term",
            RecursiveQueryExecNode {
                static_term: None,
                ..(*query).clone()
            },
        ),
        (
            "recursive_term",
            RecursiveQueryExecNode {
                recursive_term: None,
                ..(*query).clone()
            },
        ),
        (
            "output_schema",
            RecursiveQueryExecNode {
                output_schema: None,
                ..(*query).clone()
            },
        ),
    ] {
        let node = PhysicalPlanNode {
            physical_plan_type: Some(PhysicalPlanType::RecursiveQuery(Box::new(
                malformed,
            ))),
        };
        let err = physical_plan_from_bytes(&node.encode_to_vec(), &ctx).unwrap_err();
        assert_contains!(
            err.to_string(),
            format!("RecursiveQueryExec is missing required field '{field}'")
        );
    }

    let mut missing_schema = work_table.clone();
    missing_schema.input_schema = None;
    let node = PhysicalPlanNode {
        physical_plan_type: Some(PhysicalPlanType::WorkTable(missing_schema)),
    };
    let err = physical_plan_from_bytes(&node.encode_to_vec(), &ctx).unwrap_err();
    assert_contains!(
        err.to_string(),
        "WorkTableExec is missing required field 'input_schema'"
    );

    let mut invalid_projection = work_table.clone();
    invalid_projection.projection = Some(WorkTableProjection { columns: vec![2] });
    let node = PhysicalPlanNode {
        physical_plan_type: Some(PhysicalPlanType::WorkTable(invalid_projection)),
    };
    let err = physical_plan_from_bytes(&node.encode_to_vec(), &ctx).unwrap_err();
    assert_contains!(err.to_string(), "out of bounds");

    let duplicate_references = PhysicalPlanNode {
        physical_plan_type: Some(PhysicalPlanType::Union(UnionExecNode {
            inputs: vec![recursive_term.as_ref().clone(); 2],
        })),
    };
    let mut query = query;
    query.recursive_term = Some(Box::new(duplicate_references));
    let node = PhysicalPlanNode {
        physical_plan_type: Some(PhysicalPlanType::RecursiveQuery(query)),
    };
    let err = physical_plan_from_bytes(&node.encode_to_vec(), &ctx).unwrap_err();
    assert_contains!(err.to_string(), "Multiple recursive references");
    Ok(())
}
