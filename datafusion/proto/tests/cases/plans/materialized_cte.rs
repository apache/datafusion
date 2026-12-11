// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `MaterializedCteExec` and the `MaterializedCteScanExec`s that share its
//! buffer.

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::materialized_cte::{
    MaterializedCteBuffer, MaterializedCteExec, MaterializedCteScanExec,
};
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, collect, displayable,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::Result;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};
use datafusion_proto::physical_plan::{
    DefaultPhysicalExtensionCodec, DefaultPhysicalProtoConverter,
    PhysicalPlanDecodeContext, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::PhysicalPlanNode;
use prost::Message;
use std::sync::Arc;

/// The body returns 100 random values, so a query that compares the rows of
/// two scans returns 100 only if the body runs one time.
const BODY: &str = "SELECT value + random() AS r FROM generate_series(1, 100)";

fn context() -> SessionContext {
    // sqlparser only parses `MATERIALIZED` for the PostgreSQL dialect.
    SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(4)
            .set_str("datafusion.sql_parser.dialect", "PostgreSQL"),
    )
}

/// The ids of the `MaterializedCteExec`s and of the scans in `plan`.
fn cte_ids(plan: &Arc<dyn ExecutionPlan>) -> Result<(Vec<u64>, Vec<u64>)> {
    let mut cte_ids = vec![];
    let mut scan_ids = vec![];
    plan.apply(|node| {
        if let Some(cte) = node.downcast_ref::<MaterializedCteExec>() {
            cte_ids.push(cte.buffer().id());
        } else if let Some(scan) = node.downcast_ref::<MaterializedCteScanExec>() {
            assert!(scan.is_bound());
            scan_ids.push(scan.id());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok((cte_ids, scan_ids))
}

fn buffered_rows(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<usize>> {
    let mut rows = vec![];
    plan.apply(|node| {
        if node.is::<MaterializedCteExec>() {
            let metrics = node.metrics().unwrap();
            let buffered = metrics.sum_by_name("buffered_rows").unwrap();
            rows.push(buffered.as_usize());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(rows)
}

/// Plan `sql`, which has one materialized CTE and returns one count. Then do
/// a serde round trip, run the decoded plan and return it with the count.
async fn roundtrip_and_count(sql: &str) -> Result<(Arc<dyn ExecutionPlan>, i64)> {
    let ctx = context();
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let bytes = physical_plan_to_bytes(Arc::clone(&plan))?;

    // Decode in a new session, as another process does.
    let ctx = context();
    let decoded = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
    assert_eq!(
        displayable(plan.as_ref()).indent(true).to_string(),
        displayable(decoded.as_ref()).indent(true).to_string()
    );

    // The decoded plan has new ids, and all its scans read the decoded CTE.
    let (cte_ids, scan_ids) = cte_ids(&decoded)?;
    assert_eq!(cte_ids.len(), 1);
    assert_ne!(cte_ids, self::cte_ids(&plan)?.0);
    assert!(scan_ids.iter().all(|id| *id == cte_ids[0]), "{scan_ids:?}");
    // A second decode of the same bytes gives a separate CTE.
    let again = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
    assert_ne!(cte_ids, self::cte_ids(&again)?.0);

    let batches = collect(Arc::clone(&decoded), ctx.task_ctx()).await?;
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let batch = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    let count = batch.column(0).as_any().downcast_ref::<Int64Array>();
    let count = count.unwrap().value(0);
    // The body ran one time.
    assert_eq!(buffered_rows(&decoded)?, vec![100]);
    Ok((decoded, count))
}

#[tokio::test]
async fn roundtrip_materialized_cte_with_two_scans() -> Result<()> {
    let sql = format!(
        "WITH c AS MATERIALIZED ({BODY}) \
         SELECT count(*) FROM c AS a JOIN c AS b ON a.r = b.r"
    );
    let (decoded, count) = roundtrip_and_count(&sql).await?;
    assert_eq!(cte_ids(&decoded)?.1.len(), 2);
    assert_eq!(count, 100);
    Ok(())
}

/// The projections of the scans in `plan`.
fn scan_projections(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<Option<Vec<usize>>>> {
    let mut projections = vec![];
    plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<MaterializedCteScanExec>() {
            projections.push(scan.projection().map(<[usize]>::to_vec));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(projections)
}

/// Each scan reads a different subset of the columns of the body.
///
/// `ORDER BY v DESC` removes the ascending order of `generate_series`, which
/// the scans would mirror and the decoded body would not have. See
/// `generate_series_body_loses_its_ordering_in_a_round_trip`.
#[tokio::test]
async fn roundtrip_materialized_cte_scans_with_projections() -> Result<()> {
    let sql = "WITH c AS MATERIALIZED (\
         SELECT value AS v, value + random() AS r, value * 2 AS d \
         FROM generate_series(1, 100) ORDER BY v DESC) \
         SELECT count(*) FROM c AS a JOIN c AS b ON a.v = b.v \
         WHERE a.r > 0 AND b.d > 0";
    let ctx = context();
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let (decoded, count) = roundtrip_and_count(sql).await?;
    let projections = scan_projections(&decoded)?;
    assert_eq!(projections, scan_projections(&plan)?);
    assert!(projections.iter().all(Option::is_some), "{projections:?}");
    assert_ne!(projections[0], projections[1]);
    assert_eq!(count, 100);
    Ok(())
}

/// The scan in the scalar subquery is not below the `MaterializedCteExec`.
#[tokio::test]
async fn roundtrip_materialized_cte_scan_in_scalar_subquery() -> Result<()> {
    let sql = format!(
        "WITH c AS MATERIALIZED ({BODY}) \
         SELECT count(*) FROM c WHERE r <= (SELECT max(r) FROM c)"
    );
    let (decoded, count) = roundtrip_and_count(&sql).await?;
    let plan = displayable(decoded.as_ref()).indent(true).to_string();
    assert!(plan.starts_with("ScalarSubqueryExec"), "{plan}");
    assert_eq!(cte_ids(&decoded)?.1.len(), 2);
    assert_eq!(count, 100);
    Ok(())
}

/// A plan fragment that has a scan but not its `MaterializedCteExec` can be
/// decoded. It fails when the scan is executed.
#[tokio::test]
async fn materialized_cte_scan_without_its_cte_fails_at_execution() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("r", DataType::Float64, true)]));
    let scan = Arc::new(MaterializedCteScanExec::new(7, "c", schema, 2));
    let bytes = physical_plan_to_bytes(scan)?;

    let ctx = SessionContext::new();
    let decoded = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
    assert_eq!(decoded.output_partitioning().partition_count(), 2);
    let err = decoded.execute(0, ctx.task_ctx()).err().unwrap();
    assert_eq!(
        err.strip_backtrace(),
        "Execution error: The materialized CTE c has a MaterializedCteScanExec but no MaterializedCteExec in this plan. The body and the scans of a materialized CTE must be in one plan and run in one process"
    );
    Ok(())
}

/// The decoder sets the body before it decodes the continuation, so a scan
/// whose schema does not match the body fails at decode.
#[tokio::test]
async fn materialized_cte_scan_with_wrong_schema_fails_at_decode() -> Result<()> {
    let body_schema = Arc::new(Schema::new(vec![Field::new("r", DataType::Int64, true)]));
    let scan_schema =
        Arc::new(Schema::new(vec![Field::new("r", DataType::Float64, true)]));
    let body = Arc::new(EmptyExec::new(body_schema));
    let scan = Arc::new(MaterializedCteScanExec::new(7, "c", scan_schema, 1));
    let plan = Arc::new(MaterializedCteExec::new(
        body,
        scan,
        Arc::new(MaterializedCteBuffer::new(7, "c")),
    ));
    let bytes = physical_plan_to_bytes(plan)?;

    let ctx = SessionContext::new();
    let err = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref()).unwrap_err();
    // The `backtrace` feature also strips the "file a bug report" suffix of
    // internal errors, so compare only the message.
    let err = err.strip_backtrace();
    let expected = "Internal error: MaterializedCteScanExec c reads the columns [0] as Field { \"r\": nullable Float64 }, but the CTE has the schema Field { \"r\": nullable Int64 }";
    assert!(err.starts_with(expected), "{err}");
    Ok(())
}

/// The second decode with one decode context finds the body of the first
/// decode in the buffer of the same encoded id.
#[tokio::test]
async fn one_decode_context_rejects_a_second_materialized_cte_with_the_same_id()
-> Result<()> {
    let ctx = context();
    let sql = format!("WITH c AS MATERIALIZED ({BODY}) SELECT count(*) FROM c");
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    let id = cte_ids(&plan)?.0[0];
    let bytes = physical_plan_to_bytes(plan)?;
    let node = PhysicalPlanNode::decode(bytes.as_ref()).unwrap();
    let codec = DefaultPhysicalExtensionCodec {};

    let task_ctx = ctx.task_ctx();
    let decode_ctx = PhysicalPlanDecodeContext::new(task_ctx.as_ref(), &codec);
    let converter = DefaultPhysicalProtoConverter {};
    converter.proto_to_execution_plan(&node, &decode_ctx)?;
    let err = converter
        .proto_to_execution_plan(&node, &decode_ctx)
        .unwrap_err();
    assert_eq!(
        err.strip_backtrace(),
        format!(
            "Error during planning: Two MaterializedCteExec nodes have the id {id} in one decode context. An encoded plan must have one MaterializedCteExec for each id, and each plan must be decoded with a new decode context"
        )
    );
    Ok(())
}

/// A scan that does not report the properties of the body still does not
/// after a round trip, even when the body has an ordering.
#[tokio::test]
async fn roundtrip_keeps_a_scan_that_does_not_mirror_the_body() -> Result<()> {
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::sorts::sort::SortExec;

    let schema = Arc::new(Schema::new(vec![Field::new("r", DataType::Int64, true)]));
    let ordering =
        LexOrdering::new(vec![PhysicalSortExpr::new_default(col("r", &schema)?)])
            .unwrap();
    let body: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(
        ordering,
        Arc::new(EmptyExec::new(Arc::clone(&schema))),
    ));
    assert!(body.output_ordering().is_some());
    let scan: Arc<dyn ExecutionPlan> =
        Arc::new(MaterializedCteScanExec::new(7, "c", schema, 1));
    assert!(scan.output_ordering().is_none());
    let plan = Arc::new(MaterializedCteExec::new(
        body,
        scan,
        Arc::new(MaterializedCteBuffer::new(7, "c")),
    ));
    let bytes = physical_plan_to_bytes(plan)?;

    let ctx = SessionContext::new();
    let decoded = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
    let scan = &decoded.children()[1];
    assert!(scan.is::<MaterializedCteScanExec>());
    assert!(scan.output_ordering().is_none());
    Ok(())
}

/// A scan in a scalar subquery is decoded before the body of its CTE.
#[tokio::test]
async fn roundtrip_ordered_materialized_cte_scan_in_scalar_subquery() -> Result<()> {
    let sql = "WITH c AS MATERIALIZED (\
         SELECT value AS v FROM generate_series(1, 100) ORDER BY v) \
         SELECT count(*) FROM c WHERE v <= (SELECT max(v) FROM c)";
    let ctx = context();
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let orderings = scan_orderings(&plan);
    assert_eq!(orderings.len(), 2);
    assert!(orderings.iter().all(Option::is_some), "{orderings:?}");
    let bytes = physical_plan_to_bytes(Arc::clone(&plan))?;
    let ctx = context();
    let decoded = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
    assert_eq!(scan_orderings(&decoded), orderings);
    Ok(())
}

/// The output orderings of the scans in `plan`.
fn scan_orderings(plan: &Arc<dyn ExecutionPlan>) -> Vec<Option<String>> {
    let mut orderings = vec![];
    plan.apply(|node| {
        if node.is::<MaterializedCteScanExec>() {
            orderings.push(node.output_ordering().map(ToString::to_string));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    orderings
}

/// A context with the table `t(k, v)`: two partitions, each sorted by `k`,
/// with a declared sort order. A decoded `DataSourceExec` keeps the order.
fn context_with_sorted_table() -> Result<SessionContext> {
    use datafusion::datasource::MemTable;
    use datafusion::prelude::col;
    let ctx = context();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let batch = |k: Vec<i64>, v: Vec<i64>| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(k)), Arc::new(Int64Array::from(v))],
        )
    };
    let table = MemTable::try_new(
        Arc::clone(&schema),
        vec![
            vec![batch(vec![1, 3, 5, 7], vec![10, 30, 50, 70])?],
            vec![batch(vec![2, 4, 6, 8], vec![20, 40, 60, 80])?],
        ],
    )?
    .with_sort_order(vec![vec![col("k").sort(true, false)]]);
    ctx.register_table("t", Arc::new(table))?;
    Ok(ctx)
}

/// The partitioning of the scans in `plan`.
fn scan_partitionings(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
    let mut partitionings = vec![];
    plan.apply(|node| {
        if node.is::<MaterializedCteScanExec>() {
            partitionings.push(node.output_partitioning().to_string());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    partitionings
}

/// Plan `sql` over the sorted table, check that a scan mirrors the body
/// (with a hash partitioning when `hash`), do a round trip, and check that
/// the decoded plan reports the same properties and returns the same rows.
async fn roundtrip_mirroring_scan(sql: &str, hash: bool) -> Result<()> {
    let ctx = context_with_sorted_table()?;
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let orderings = scan_orderings(&plan);
    let partitionings = scan_partitionings(&plan);
    // Before execution, which fills in the scalar subquery results.
    let display = displayable(plan.as_ref()).indent(true).to_string();
    if hash {
        assert!(
            partitionings.iter().any(|p| p.starts_with("Hash(")),
            "{partitionings:?}"
        );
    } else {
        assert!(orderings.iter().any(Option::is_some), "{orderings:?}");
    }
    let expected =
        pretty_format_batches(&collect(Arc::clone(&plan), ctx.task_ctx()).await?)?
            .to_string();

    let bytes = physical_plan_to_bytes(Arc::clone(&plan))?;
    let ctx = context();
    let decoded = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
    assert_eq!(scan_orderings(&decoded), orderings);
    assert_eq!(scan_partitionings(&decoded), partitionings);
    assert_eq!(
        display,
        displayable(decoded.as_ref()).indent(true).to_string()
    );
    let actual =
        pretty_format_batches(&collect(decoded, ctx.task_ctx()).await?)?.to_string();
    assert_eq!(actual, expected);
    Ok(())
}

/// The scans mirror the ordering of the body, and the decoded plan runs.
#[tokio::test]
async fn roundtrip_and_execute_scans_that_mirror_an_ordered_body() -> Result<()> {
    roundtrip_mirroring_scan(
        "WITH c AS MATERIALIZED (SELECT k, v FROM t) \
         SELECT a.k, a.v, b.v FROM c AS a JOIN c AS b ON a.k = b.k ORDER BY a.k",
        false,
    )
    .await
}

/// The scans mirror the hash partitioning of an aggregated body.
#[tokio::test]
async fn roundtrip_and_execute_scans_that_mirror_a_hash_partitioned_body() -> Result<()> {
    roundtrip_mirroring_scan(
        "WITH c AS MATERIALIZED (SELECT k % 3 AS g, sum(v) AS s FROM t GROUP BY k % 3) \
         SELECT a.g, a.s + b.s AS x FROM c AS a JOIN c AS b ON a.g = b.g ORDER BY a.g",
        true,
    )
    .await
}

/// A mirroring scan in a scalar subquery is decoded before the body.
#[tokio::test]
async fn roundtrip_and_execute_mirroring_scan_in_scalar_subquery() -> Result<()> {
    roundtrip_mirroring_scan(
        "WITH c AS MATERIALIZED (SELECT k, v FROM t) \
         SELECT k, v FROM c WHERE k <= (SELECT max(k) - 2 FROM c) ORDER BY k",
        false,
    )
    .await
}
/// The decoded `LazyMemoryExec` of `generate_series` loses its output
/// ordering, so the decoded body does not have the ordering that the scans
/// claim, and the scans fail at execution.
#[tokio::test]
async fn generate_series_body_loses_its_ordering_in_a_round_trip() -> Result<()> {
    let sql = "WITH c AS MATERIALIZED (\
         SELECT value AS v FROM generate_series(1, 100)) \
         SELECT count(*) FROM c AS a JOIN c AS b ON a.v = b.v";
    let ctx = context();
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    assert!(scan_orderings(&plan).iter().all(Option::is_some));
    let bytes = physical_plan_to_bytes(plan)?;

    let ctx = context();
    let decoded = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
    let err = collect(decoded, ctx.task_ctx()).await.unwrap_err();
    let err = err.strip_backtrace();
    let expected = "Internal error: MaterializedCteScanExec c reports properties that the CTE body does not have";
    assert!(err.starts_with(expected), "{err}");
    Ok(())
}
