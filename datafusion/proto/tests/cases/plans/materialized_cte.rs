// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `MaterializedCteExec` and the `MaterializedCteScanExec`s that share its
//! buffer.

use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::materialized_cte::{
    MaterializedCteBuffer, MaterializedCteExec, MaterializedCteScanExec,
};
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, collect, displayable,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, ScalarValue};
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

#[tokio::test]
async fn roundtrip_correlated_slice_spills_with_skewed_bindings() -> Result<()> {
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(256)
        .set_str("datafusion.optimizer.enable_top_down_decorrelation", "true")
        .set_str("datafusion.execution.sort_spill_reservation_bytes", "0");
    let limited_context = || {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(8 * 1024 * 1024, 1.0)
            .build_arc()?;
        Ok::<_, datafusion_common::DataFusionError>(SessionContext::new_with_config_rt(
            config.clone(),
            runtime,
        ))
    };
    let ctx = limited_context()?;
    ctx.sql(
        "CREATE TABLE outer_rows AS SELECT value AS id,
         CASE WHEN value % 8 = 0 THEN value ELSE 0 END AS k
         FROM generate_series(1, 16384)",
    )
    .await?
    .collect()
    .await?;
    ctx.sql(
        "CREATE TABLE inner_rows AS SELECT value AS v,
         CASE WHEN value % 64 = 0 THEN value ELSE 0 END AS k
         FROM generate_series(1, 32768)",
    )
    .await?
    .collect()
    .await?;
    let plan = ctx
        .sql(
            "SELECT o.id,
             (SELECT v FROM inner_rows i WHERE i.k = o.k ORDER BY i.v DESC LIMIT 1 OFFSET 1) AS n,
             repeat(CAST(o.id AS VARCHAR), 128) AS payload
             FROM outer_rows o ORDER BY o.id DESC",
        )
        .await?
        .create_physical_plan()
        .await?;
    let (ctes, _) = cte_ids(&plan)?;
    assert!(
        !ctes.is_empty(),
        "expected a decorrelation binding domain:\n{}",
        displayable(plan.as_ref()).indent(false)
    );

    let receiver = limited_context()?;
    let plan =
        physical_plan_from_bytes(&physical_plan_to_bytes(plan)?, &receiver.task_ctx())?;
    let batches = collect(Arc::clone(&plan), receiver.task_ctx()).await?;
    let mut spill_count = 0;
    plan.apply(|node| {
        spill_count += node.metrics().and_then(|m| m.spill_count()).unwrap_or(0);
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert!(spill_count > 0, "decoded plan did not spill");

    let mut expected_id = 16384;
    for batch in batches {
        for row in 0..batch.num_rows() {
            assert_eq!(
                ScalarValue::try_from_array(batch.column(0), row)?,
                ScalarValue::Int64(Some(expected_id))
            );
            let second_value = (expected_id % 8 != 0).then_some(32766);
            assert_eq!(
                ScalarValue::try_from_array(batch.column(1), row)?,
                ScalarValue::Int64(second_value)
            );
            assert_eq!(
                ScalarValue::try_from_array(batch.column(2), row)?.to_string(),
                expected_id.to_string().repeat(128)
            );
            expected_id -= 1;
        }
    }
    assert_eq!(expected_id, 0);
    Ok(())
}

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
#[tokio::test]
async fn roundtrip_materialized_cte_scans_with_projections() -> Result<()> {
    let sql = "WITH c AS MATERIALIZED (\
         SELECT value AS v, value + random() AS r, value * 2 AS d \
         FROM generate_series(1, 100)) \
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

/// The decoder binds a scan before it can see the body, so a scan whose
/// schema does not match the body fails when it is executed.
#[tokio::test]
async fn materialized_cte_scan_with_wrong_schema_fails_at_execution() -> Result<()> {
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
    let decoded = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
    let err = collect(decoded, ctx.task_ctx()).await.unwrap_err();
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

#[tokio::test]
async fn reads_pinned_apache_materialized_cte_projections() -> Result<()> {
    use datafusion::logical_expr::{LogicalPlan, MaterializedCtePlan};
    use datafusion_proto::bytes::logical_plan_from_bytes;

    async fn assert_count(
        ctx: &SessionContext,
        count: i64,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<()> {
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            1
        );
        let batch = batches.iter().find(|batch| batch.num_rows() == 1).unwrap();
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            count
        );
        let schema = batch.schema();
        let (name, nullable) = if count == 9 {
            ("total", true)
        } else {
            ("n", false)
        };
        assert_eq!(
            schema.field(0),
            &Field::new(name, DataType::Int64, nullable)
        );
        Ok(())
    }

    macro_rules! check_fixture {
        ($name:literal, $expected:expr, $projections:expr) => {{
            let ctx = context();
            for (stage, bytes) in [
                (
                    "raw",
                    include_bytes!(concat!(
                        "../../testdata/apache-materialized-cte/",
                        $name,
                        "-raw.bin"
                    ))
                    .as_slice(),
                ),
                (
                    "optimized",
                    include_bytes!(concat!(
                        "../../testdata/apache-materialized-cte/",
                        $name,
                        "-optimized.bin"
                    ))
                    .as_slice(),
                ),
            ] {
                let decoded = logical_plan_from_bytes(bytes, &ctx.task_ctx())?;
                if stage == "optimized" {
                    let mut projections = Vec::new();
                    decoded.apply_with_subqueries(|node| {
                        if let LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(
                            scan,
                        )) = node
                        {
                            projections.push(scan.projection().map(<[usize]>::to_vec));
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })?;
                    projections.sort();
                    assert_eq!(projections, $projections);
                }
                let physical = ctx
                    .execute_logical_plan(decoded)
                    .await?
                    .create_physical_plan()
                    .await?;
                assert_count(&ctx, $expected, physical).await?;
            }
            let physical = physical_plan_from_bytes(
                include_bytes!(concat!(
                    "../../testdata/apache-materialized-cte/",
                    $name,
                    "-physical.bin"
                )),
                &ctx.task_ctx(),
            )?;
            let mut projections = scan_projections(&physical)?;
            projections.sort();
            assert_eq!(projections, $projections);
            assert_count(&ctx, $expected, physical).await?;

            #[cfg(feature = "json")]
            {
                use datafusion_proto::bytes::{
                    logical_plan_from_json, physical_plan_from_json,
                };
                for json in [
                    include_str!(concat!(
                        "../../testdata/apache-materialized-cte/",
                        $name,
                        "-raw.json"
                    )),
                    include_str!(concat!(
                        "../../testdata/apache-materialized-cte/",
                        $name,
                        "-optimized.json"
                    )),
                ] {
                    let decoded = logical_plan_from_json(json, &ctx.task_ctx())?;
                    let physical = ctx
                        .execute_logical_plan(decoded)
                        .await?
                        .create_physical_plan()
                        .await?;
                    assert_count(&ctx, $expected, physical).await?;
                }

                let physical = physical_plan_from_json(
                    include_str!(concat!(
                        "../../testdata/apache-materialized-cte/",
                        $name,
                        "-physical.json"
                    )),
                    &ctx.task_ctx(),
                )?;
                let mut projections = scan_projections(&physical)?;
                projections.sort();
                assert_eq!(projections, $projections);
                assert_count(&ctx, $expected, physical).await?;
            }
        }};
    }

    check_fixture!("two-readers", 9, vec![None, Some(vec![0])]);
    check_fixture!("empty-projection", 3, vec![Some(vec![])]);
    Ok(())
}
