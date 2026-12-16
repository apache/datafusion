// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::{DECORRELATION_OPTION, DFResult, SessionConfig, SessionContext};
use arrow::array::Int64Array;
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use std::sync::{Arc, atomic::Ordering};

fn enabled(partitions: usize) -> DFResult<SessionContext> {
    let mut config = SessionConfig::new()
        .with_batch_size(2)
        .with_target_partitions(partitions);
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    config
        .options_mut()
        .set("datafusion.sql_parser.dialect", "PostgreSQL")?;
    Ok(SessionContext::new_with_config(config))
}

fn rows(batches: &[RecordBatch]) -> DFResult<Vec<Vec<ScalarValue>>> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| ScalarValue::try_from_array(column, row))
                    .collect()
            })
        })
        .collect()
}

#[tokio::test]
async fn materialized_readers_use_their_own_slots() -> DFResult<()> {
    let ctx = enabled(4)?;
    let sql = "SELECT o.id, c.lx, c.rx
        FROM (VALUES (1, 10), (2, 20), (3, 20), (4, NULL)) o(id, k)
        LEFT JOIN LATERAL (
            WITH shared(x, y) AS MATERIALIZED (
                SELECT o.k, o.k + 1 WHERE o.k IS NOT NULL
            )
            SELECT l.x AS lx, r.y AS rx
            FROM shared l CROSS JOIN shared r
        ) c ON true
        ORDER BY o.id";
    let batches = ctx.sql(sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+----+----+----+",
            "| id | lx | rx |",
            "+----+----+----+",
            "| 1  | 10 | 11 |",
            "| 2  | 20 | 21 |",
            "| 3  | 20 | 21 |",
            "| 4  |    |    |",
            "+----+----+----+",
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn recursive_aggregate_uses_only_the_current_working_table_bindings() -> DFResult<()>
{
    let sql = "SELECT o.id, s.n
        FROM (VALUES (1, 1), (2, 3), (3, -1)) o(id, depth)
        CROSS JOIN LATERAL (
            WITH RECURSIVE walk(n) AS (
                SELECT 0 WHERE o.depth >= 0
                UNION ALL
                SELECT COALESCE(MAX(n) + 1, 0)
                FROM walk
                HAVING MAX(n) IS NULL OR MAX(n) < o.depth
            )
            SELECT n FROM walk
        ) s ORDER BY o.id, s.n";
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::physical_plan::{
        collect, displayable, execution_plan::reset_plan_states,
        recursive_query::RecursiveQueryExec,
    };
    use futures::StreamExt;

    let expected = [(1, 0), (1, 1), (2, 0), (2, 1), (2, 2), (2, 3)]
        .map(|(id, n)| vec![ScalarValue::Int64(Some(id)), ScalarValue::Int64(Some(n))]);
    for partitions in [1, 4] {
        let ctx = enabled(partitions)?;
        let frame = ctx.sql(sql).await?;
        let task = Arc::new(frame.task_ctx());
        let plan = frame.create_physical_plan().await?;
        let explain = displayable(plan.as_ref()).indent(false).to_string();
        assert!(explain.contains("RecursiveQueryExec"), "{explain}");
        assert_eq!(explain.matches("WorkTableExec").count(), 1, "{explain}");
        let mut recursive = None;
        plan.apply(|node| {
            if node.is::<RecursiveQueryExec>() {
                recursive = Some(Arc::clone(node));
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })?;
        let mut partial = recursive.unwrap().execute(0, Arc::clone(&task))?;
        loop {
            let batch = partial
                .next()
                .await
                .transpose()?
                .expect("recursive iteration");
            if rows(&[batch])?
                .iter()
                .any(|row| row[0] == ScalarValue::Int64(Some(1)))
            {
                break;
            }
        }
        drop(partial);
        let plan = reset_plan_states(plan)?;
        let first = collect(Arc::clone(&plan), Arc::clone(&task)).await?;
        let second = collect(reset_plan_states(plan)?, task).await?;
        assert_eq!(rows(&first)?, expected);
        assert_eq!(rows(&second)?, expected);
        let empty_seed = sql.replace("(1, 1), (2, 3), (3, -1)", "(1, -1), (2, NULL)");
        assert!(rows(&ctx.sql(&empty_seed).await?.collect().await?)?.is_empty());
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Tickets {
    name: &'static str,
    signature: datafusion::logical_expr::Signature,
    calls: Arc<TicketCount>,
}

#[derive(Debug, Default)]
struct TicketCount(std::sync::atomic::AtomicI64);

impl PartialEq for TicketCount {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for TicketCount {}

impl std::hash::Hash for TicketCount {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::ptr::hash(self, state);
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for Tickets {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> DFResult<datafusion::logical_expr::ColumnarValue> {
        let end = self
            .calls
            .0
            .fetch_add(args.number_rows as i64, Ordering::Relaxed);
        let tokens =
            Int64Array::from_iter_values((1..=args.number_rows).map(|i| end + i as i64));
        Ok(datafusion::logical_expr::ColumnarValue::Array(Arc::new(
            tokens,
        )))
    }
}

fn tickets(ctx: &SessionContext, name: &'static str) -> Arc<TicketCount> {
    use datafusion::logical_expr::{ScalarUDF, Signature, Volatility};

    let calls = Arc::new(TicketCount::default());
    ctx.register_udf(ScalarUDF::new_from_impl(Tickets {
        name,
        signature: Signature::nullary(Volatility::Volatile),
        calls: Arc::clone(&calls),
    }));
    calls
}

#[tokio::test]
async fn predicate_input_without_rows_needs_no_comparison() -> DFResult<()> {
    let ctx = enabled(1)?;
    let calls = tickets(&ctx, "tick");
    for (condition, comparison, expected) in [
        ("FALSE", "> ALL", true),
        ("1 = 2", "> ANY", false),
        ("FALSE", "IN", false),
        ("FALSE", "NOT IN", true),
    ] {
        let right = format!(
            "(SELECT (SELECT count(*) FROM (VALUES (1), (2)) i(k) WHERE i.k = o.k)
              WHERE {condition})"
        );
        let input = "(VALUES (0), (NULL)) o(k)";
        let sql = format!("SELECT 10 / o.k {comparison} {right} AS v FROM {input}");
        let query = ctx.sql(&sql).await?;
        let plan = query
            .clone()
            .into_optimized_plan()?
            .display_indent()
            .to_string();
        assert!(!plan.contains("__datafusion_dependent_scalar"), "{plan}");
        assert_eq!(
            rows(&query.collect().await?)?,
            vec![vec![ScalarValue::Boolean(Some(expected))]; 2],
            "{sql}"
        );
        let sql = format!(
            "SELECT count(*) FILTER (WHERE tick() {comparison} {right}) FROM {input}"
        );
        assert_eq!(
            rows(&ctx.sql(&sql).await?.collect().await?)?,
            vec![vec![ScalarValue::Int64(Some(if expected { 2 } else { 0 }))]],
            "{sql}"
        );
        assert_eq!(calls.0.swap(0, Ordering::Relaxed), 0, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn predicate_input_runs_per_request_for_duplicate_keys() -> DFResult<()> {
    let ctx = enabled(1)?;
    let calls = tickets(&ctx, "tick");
    for predicate in [
        "tick() > ANY (SELECT i.k FROM (VALUES (1)) i(k) WHERE i.k = o.x)",
        "o.x IN (SELECT tick() FROM (VALUES (1)) i(k) WHERE i.k = o.x)",
        "EXISTS (SELECT 1 FROM (VALUES (1)) i(k) WHERE i.k = o.x AND tick() = 1)",
    ] {
        let input = "(VALUES (1), (1)) o(x)";
        for (sql, expected, count) in [
            (
                format!("SELECT {predicate} AS p FROM {input} ORDER BY p"),
                vec![
                    ScalarValue::Boolean(Some(false)),
                    ScalarValue::Boolean(Some(true)),
                ],
                2,
            ),
            (
                format!("SELECT x FROM {input} WHERE {predicate}"),
                vec![ScalarValue::Int64(Some(1))],
                2,
            ),
            (
                format!("SELECT count(*) FILTER (WHERE {predicate}) FROM {input}"),
                vec![ScalarValue::Int64(Some(1))],
                2,
            ),
            (
                format!(
                    "SELECT count(*) FILTER (WHERE CASE WHEN x = 0 THEN {predicate} END) FROM {input}"
                ),
                vec![ScalarValue::Int64(Some(0))],
                0,
            ),
        ] {
            let output = rows(&ctx.sql(&sql).await?.collect().await?)?;
            assert_eq!(
                output.into_iter().flatten().collect::<Vec<_>>(),
                expected,
                "{sql}"
            );
            assert_eq!(calls.0.swap(0, Ordering::Relaxed), count, "{sql}");
        }
    }
    let sql = "SELECT EXISTS (SELECT tick() FROM (VALUES (1)) i(k) WHERE i.k = o.x)
               FROM (VALUES (1), (1)) o(x)";
    assert_eq!(
        rows(&ctx.sql(sql).await?.collect().await?)?,
        vec![vec![ScalarValue::Boolean(Some(true))]; 2]
    );
    assert_eq!(calls.0.load(Ordering::Relaxed), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn descendant_readers_rematch_the_lexical_occurrence_and_reset() -> DFResult<()> {
    use datafusion::physical_plan::{
        collect, displayable, execution_plan::reset_plan_states,
    };

    let sql = "SELECT o.id, s.child, s.lx, s.rx, s.payload, s.marker
        FROM (VALUES (1, 10, CAST('-0.0' AS DOUBLE PRECISION)),
                     (2, 10, CAST('0.0' AS DOUBLE PRECISION))) o(id, k, payload)
        CROSS JOIN LATERAL (
            WITH parent_token(x, payload) AS MATERIALIZED (
                SELECT parent_ticket(), o.payload WHERE o.k IS NOT NULL
            )
            SELECT pair.child, pair.lx, pair.rx, pair.payload, pair.marker
            FROM (VALUES (1), (1)) AS c(child)
            CROSS JOIN LATERAL (
                SELECT c.child AS child, l.x AS lx, r.x AS rx, l.payload, a.marker
                FROM parent_token l CROSS JOIN parent_token r
                CROSS JOIN (SELECT child_ticket() AS marker) a
            ) AS pair
        ) s
        ORDER BY o.id, s.marker";
    for partitions in [1, 4] {
        let ctx = enabled(partitions)?;
        let parents = tickets(&ctx, "parent_ticket");
        let children = tickets(&ctx, "child_ticket");
        let frame = ctx.sql(sql).await?;
        let task = Arc::new(frame.task_ctx());
        let mut plan = frame.create_physical_plan().await?;
        let explain = displayable(plan.as_ref()).indent(false).to_string();
        assert!(explain.contains("__datafusion_binding_"), "{explain}");
        assert_eq!(
            explain
                .matches("MaterializedCteExec: name=parent_token")
                .count(),
            1,
            "{explain}"
        );
        for run in 1..=2 {
            let actual = rows(&collect(Arc::clone(&plan), Arc::clone(&task)).await?)?;
            assert_eq!(actual.len(), 4, "{actual:?}");
            let mut observed = Vec::new();
            for (id, group) in actual.as_chunks::<2>().0.iter().enumerate() {
                let owner = ScalarValue::Int64(Some(id as i64 + 1));
                let expected_payload: f64 = if id == 0 { -0.0 } else { 0.0 };
                for row in group {
                    assert_eq!(row[0], owner);
                    assert_eq!(row[1], ScalarValue::Int64(Some(1)));
                    assert_eq!(row[2], row[3]);
                    assert_eq!(row[2], group[0][2]);
                    let ScalarValue::Float64(Some(payload)) = row[4] else {
                        panic!("wrong payload: {:?}", row[4]);
                    };
                    assert_eq!(payload.to_bits(), expected_payload.to_bits());
                }
                assert_ne!(group[0][5], group[1][5]);
                observed.push(group[0][2].clone());
            }
            observed.sort_by(|a, b| a.partial_cmp(b).unwrap());
            assert_eq!(
                observed,
                vec![
                    ScalarValue::Int64(Some(2 * run - 1)),
                    ScalarValue::Int64(Some(2 * run))
                ]
            );
            assert_eq!(parents.0.load(Ordering::Relaxed), 2 * run);
            assert_eq!(children.0.load(Ordering::Relaxed), 4 * run);
            plan = reset_plan_states(plan)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn recursive_union_and_union_all_keep_binding_local_bags() -> DFResult<()> {
    let ctx = enabled(4)?;
    for distinct in ["", "ALL"] {
        let sql = format!(
            "SELECT o.id, s.n
            FROM (VALUES (1, 1), (2, 3), (3, 3), (4, -1), (5, NULL)) o(id, depth)
            CROSS JOIN LATERAL (
                WITH RECURSIVE walk(n) AS (
                    SELECT 0 WHERE o.depth >= 0
                    UNION {distinct}
                    SELECT w.n + d.delta FROM walk w
                    CROSS JOIN (VALUES (1), (1)) d(delta)
                    WHERE w.n < o.depth
                )
                SELECT n FROM walk
            ) s ORDER BY o.id, s.n"
        );
        let actual = rows(&ctx.sql(&sql).await?.collect().await?)?;
        let mut expected = vec![];
        for (id, depth) in [(1, 1), (2, 3), (3, 3)] {
            for n in 0..=depth {
                let copies = if distinct.is_empty() { 1 } else { 1 << n };
                expected.extend(std::iter::repeat_n(
                    vec![ScalarValue::Int64(Some(id)), ScalarValue::Int64(Some(n))],
                    copies,
                ));
            }
        }
        assert_eq!(actual, expected, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn recursive_ordered_slice_ranks_each_iteration_for_each_binding() -> DFResult<()> {
    let ctx = enabled(4)?;
    let sql = "SELECT o.id, s.n
        FROM (VALUES (1, 1), (2, 3), (3, -1)) o(id, depth)
        CROSS JOIN LATERAL (
            WITH RECURSIVE walk(n) AS (
                SELECT 0 WHERE o.depth >= 0
                UNION ALL
                (SELECT w.n + d.delta AS n FROM walk w
                 CROSS JOIN (VALUES (1), (2), (3)) d(delta)
                 WHERE w.n < o.depth
                 ORDER BY n DESC LIMIT 1 OFFSET 1)
            )
            SELECT n FROM walk
        ) s ORDER BY o.id, s.n";
    let actual = rows(&ctx.sql(sql).await?.collect().await?)?;
    let expected = [(1, 0), (1, 2), (2, 0), (2, 2), (2, 4)]
        .map(|(id, n)| vec![ScalarValue::Int64(Some(id)), ScalarValue::Int64(Some(n))]);
    assert_eq!(actual, expected);
    Ok(())
}

#[tokio::test]
async fn recursive_preserved_side_cannot_revive_a_finished_binding() -> DFResult<()> {
    let ctx = enabled(4)?;
    let sql = "SELECT o.id, s.n
        FROM (VALUES (1, 1), (2, 3), (3, -1)) o(id, depth)
        CROSS JOIN LATERAL (
            WITH RECURSIVE walk(n) AS (
                SELECT 0 WHERE o.depth >= 0
                UNION
                SELECT w.n + 1 FROM walk w
                RIGHT JOIN (SELECT 1 AS k) stable ON true
                WHERE w.n IS NULL OR w.n < o.depth
            )
            SELECT n FROM walk
        ) s ORDER BY o.id, s.n";
    let actual = rows(&ctx.sql(sql).await?.collect().await?)?;
    let expected = [(1, 0), (1, 1), (2, 0), (2, 1), (2, 2), (2, 3)]
        .map(|(id, n)| vec![ScalarValue::Int64(Some(id)), ScalarValue::Int64(Some(n))]);
    assert_eq!(actual, expected);
    Ok(())
}

#[tokio::test]
async fn partial_owner_demand_does_not_evaluate_a_volatile_producer() -> DFResult<()> {
    let ctx = enabled(4)?;
    let calls = tickets(&ctx, "ticket");
    let sql = "SELECT o.id, s.lx, s.rx
        FROM (VALUES (1, 10), (2, 10)) o(id, k)
        CROSS JOIN LATERAL (
            WITH shared(x) AS MATERIALIZED (
                SELECT ticket() WHERE o.k IS NOT NULL
            )
            SELECT l.x AS lx, r.x AS rx
            FROM shared l CROSS JOIN shared r
            WHERE o.id = 1
        ) s ORDER BY o.id";
    let result = ctx.sql(sql).await?.collect().await.unwrap_err();
    assert!(
        matches!(
            result.find_root(),
            datafusion::error::DataFusionError::NotImplemented(message)
                if message.contains("occurrence-preserving plan for this correlated MATERIALIZED CTE")
        ),
        "{result}"
    );
    assert_eq!(calls.0.load(Ordering::Relaxed), 0);
    Ok(())
}

#[tokio::test]
async fn materialized_csv_agrees_with_the_legacy_route() -> DFResult<()> {
    use arrow::datatypes::{Field, Schema};
    use datafusion::prelude::CsvReadOptions;

    let ctx = enabled(4)?;
    let directory = tempfile::tempdir()?;
    let file = directory.path().join("keys.csv");
    std::fs::write(&file, "k\n1\n2\n")?;
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]);
    ctx.register_csv(
        "keys",
        file.to_str().unwrap(),
        CsvReadOptions::new().schema(&schema).has_header(true),
    )
    .await?;
    let sql = "SELECT o.k FROM (VALUES (1::INT),(2),(3)) o(k)
        WHERE EXISTS (
            WITH c AS MATERIALIZED (SELECT i.k FROM keys i WHERE i.k = o.k)
            SELECT 1 FROM c
        ) ORDER BY o.k";
    let raw = ctx.state().create_logical_plan(sql).await?;
    assert!(
        raw.display_indent()
            .to_string()
            .contains("MaterializedCte: name=c")
    );
    let batches = ctx
        .execute_logical_plan(raw.clone())
        .await?
        .collect()
        .await?;
    let expected = [
        vec![ScalarValue::Int64(Some(1))],
        vec![ScalarValue::Int64(Some(2))],
    ];
    assert_eq!(rows(&batches)?, expected);
    ctx.sql("SET datafusion.optimizer.enable_top_down_decorrelation = false")
        .await?
        .collect()
        .await?;
    let batches = ctx.execute_logical_plan(raw).await?.collect().await?;
    assert_eq!(rows(&batches)?, expected);
    Ok(())
}

#[tokio::test]
async fn chained_materialized_definitions_are_planned_once_each() -> DFResult<()> {
    use datafusion::physical_plan::{collect, displayable};

    let ctx = enabled(4)?;
    for depth in [2, 7] {
        let mut definitions = vec!["sh0 AS MATERIALIZED (SELECT o.k AS x)".to_owned()];
        for level in 1..depth {
            let previous = level - 1;
            definitions.push(format!(
                "sh{level} AS MATERIALIZED (
                    SELECT a.x FROM sh{previous} a CROSS JOIN sh{previous} b
                )"
            ));
        }
        let sql = format!(
            "SELECT s.x FROM (VALUES (42)) o(k)
            CROSS JOIN LATERAL (WITH {} SELECT x FROM sh{}) s",
            definitions.join(", "),
            depth - 1,
        );
        let frame = ctx.sql(&sql).await?;
        let task = Arc::new(frame.task_ctx());
        let plan = frame.create_physical_plan().await?;
        let explain = displayable(plan.as_ref()).indent(false).to_string();
        assert_eq!(
            explain.matches("MaterializedCteExec: name=sh").count(),
            depth
        );
        assert_eq!(
            explain.matches("MaterializedCteScanExec: name=sh").count(),
            2 * depth - 1
        );
        assert_eq!(
            rows(&collect(plan, task).await?)?,
            [vec![ScalarValue::Int64(Some(42))]]
        );
    }
    Ok(())
}

#[tokio::test]
async fn independent_scalar_view_owns_its_materialized_producer() -> DFResult<()> {
    let ctx = enabled(4)?;
    ctx.sql(
        "CREATE VIEW vv AS WITH r AS MATERIALIZED (SELECT random() AS x) SELECT x FROM r",
    )
    .await?
    .collect()
    .await?;
    let batches = ctx
        .sql("SELECT count(DISTINCT x) FROM (
            SELECT x FROM vv UNION ALL SELECT x FROM vv UNION ALL SELECT (SELECT max(x) FROM vv)
        )")
        .await?
        .collect()
        .await?;
    assert_eq!(rows(&batches)?, [vec![ScalarValue::Int64(Some(3))]]);
    Ok(())
}

#[tokio::test]
async fn correlated_self_reads_keep_the_enclosing_materialized_producer() -> DFResult<()>
{
    let ctx = enabled(4)?;
    let frame = ctx
        .sql(
            "WITH c AS MATERIALIZED (SELECT NULL a, 12 b UNION ALL SELECT 11 a, 13 b)
            SELECT x.a, x.b FROM c x WHERE EXISTS (SELECT 1 FROM c y WHERE y.a = x.a)",
        )
        .await?;
    let task = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await?;
    let explain = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(false)
        .to_string();
    assert_eq!(explain.matches("MaterializedCteExec: name=c").count(), 1);
    assert_eq!(
        explain.matches("MaterializedCteScanExec: name=c").count(),
        2
    );
    assert_eq!(
        rows(&datafusion::physical_plan::collect(plan, task).await?)?,
        [vec![
            ScalarValue::Int64(Some(11)),
            ScalarValue::Int64(Some(13))
        ]]
    );
    Ok(())
}

#[tokio::test]
async fn child_producer_counts_duplicate_ancestor_occurrences() -> DFResult<()> {
    let ctx = enabled(4)?;
    let calls = tickets(&ctx, "ticket");
    let batches = ctx
        .sql(
            "SELECT o.id, t.lx, t.rx, t.parent_key
        FROM (VALUES (1, 10), (2, 10)) o(id, k)
        CROSS JOIN LATERAL (
            SELECT s.lx, s.rx, o.k AS parent_key
            FROM (VALUES (1), (1)) AS c(child)
            CROSS JOIN LATERAL (
                WITH shared(x) AS MATERIALIZED (SELECT ticket() WHERE c.child IS NOT NULL)
                SELECT l.x AS lx, r.x AS rx FROM shared l CROSS JOIN shared r
            ) s
        ) t ORDER BY o.id, t.lx",
        )
        .await?
        .collect()
        .await?;
    let actual = rows(&batches)?;
    assert_eq!(actual.len(), 4);
    assert!(actual.iter().all(|row| row[1] == row[2]));
    assert_eq!(calls.0.load(Ordering::Relaxed), 4, "{actual:?}");
    Ok(())
}

#[tokio::test]
async fn materialized_sql_counts_each_lateral_occurrence_once() -> DFResult<()> {
    use datafusion::sql::unparser::plan_to_sql;

    let ctx = enabled(4)?;
    let calls = tickets(&ctx, "ticket");
    let sql = "SELECT __cte_1.id, t.lx, t.rx, t.k
        FROM (VALUES (1, 10), (2, 10), (3, NULL)) __cte_1(id, k)
        LEFT JOIN LATERAL (
            WITH shared(x, k) AS MATERIALIZED (
                SELECT ticket(), __cte_1.k WHERE __cte_1.k IS NOT NULL
            )
            SELECT l.x AS lx, r.x AS rx, r.k
            FROM shared l CROSS JOIN shared r
        ) t ON true ORDER BY __cte_1.id";
    let plan = ctx.state().create_logical_plan(sql).await?;
    let rendered = plan_to_sql(&plan)?.to_string();
    assert!(rendered.contains("LATERAL (WITH "), "{rendered}");
    assert!(!rendered.contains("WITH __cte_1 "), "{rendered}");
    assert_eq!(rendered.matches("AS MATERIALIZED").count(), 1, "{rendered}");
    let rebuilt = ctx.sql(&rendered).await?;
    let actual = rows(&rebuilt.collect().await?)?;
    assert_eq!(actual.len(), 3);
    assert_eq!(actual[0][1], actual[0][2]);
    assert_eq!(actual[1][1], actual[1][2]);
    assert_ne!(actual[0][1], actual[1][1]);
    assert_eq!(actual[0][3], ScalarValue::Int64(Some(10)));
    assert!(actual[2][1..].iter().all(ScalarValue::is_null));
    assert_eq!(calls.0.load(Ordering::Relaxed), 2, "{actual:?}");
    Ok(())
}

#[tokio::test]
async fn materialized_sql_preserves_nested_readers() -> DFResult<()> {
    use datafusion::sql::unparser::{Unparser, dialect::PostgreSqlDialect};

    let ctx = enabled(1)?;
    let query = "SELECT o.k, z.y FROM (VALUES (2), (3)) o(k)
        CROSS JOIN LATERAL (
           WITH shared(x) AS MATERIALIZED (SELECT o.k)
           SELECT zz.y FROM shared p CROSS JOIN LATERAL (
               WITH child(y) AS MATERIALIZED (SELECT CAST(p.x + 1 AS BIGINT))
               SELECT shared.y FROM child shared
           ) zz
        ) z ORDER BY o.k";
    let plan = ctx.state().create_logical_plan(query).await?;
    let sql = Unparser::new(&PostgreSqlDialect {})
        .plan_to_sql(&plan)?
        .to_string();
    assert_eq!(sql.matches("LATERAL (WITH ").count(), 2, "{sql}");
    let batches = ctx.sql(&sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+---+---+",
            "| k | y |",
            "+---+---+",
            "| 2 | 3 |",
            "| 3 | 4 |",
            "+---+---+"
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn materialized_sql_shares_one_volatile_producer() -> DFResult<()> {
    use datafusion::sql::unparser::plan_to_sql;

    let ctx = enabled(1)?;
    let calls = tickets(&ctx, "ticket");
    let plan = ctx
        .state()
        .create_logical_plan(
            "WITH shared(x) AS MATERIALIZED (SELECT ticket() FROM (VALUES (1), (2)) v(n))
         SELECT l.x AS a, r.x AS b FROM shared l CROSS JOIN shared r ORDER BY a, b",
        )
        .await?;
    let sql = plan_to_sql(&plan)?.to_string();
    let batches = ctx.sql(&sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+---+---+",
            "| a | b |",
            "+---+---+",
            "| 1 | 1 |",
            "| 1 | 2 |",
            "| 2 | 1 |",
            "| 2 | 2 |",
            "+---+---+"
        ],
        &batches
    );
    assert_eq!(calls.0.load(Ordering::Relaxed), 2);
    Ok(())
}

#[tokio::test]
async fn cardinality_of_cte_sibling_controls_volatile_demand() -> DFResult<()> {
    let ctx = enabled(4)?;
    let calls = tickets(&ctx, "ticket");
    for (sibling, consumed) in [
        ("SELECT 1 WHERE false", false),
        ("SELECT 1 LIMIT 0", false),
        (
            "SELECT COUNT(*) FROM (SELECT 1 WHERE false) empty_input",
            true,
        ),
    ] {
        let sql = format!(
            "SELECT o.id, s.x
            FROM (VALUES (1), (2)) o(id)
            CROSS JOIN LATERAL (
                WITH shared(x) AS MATERIALIZED (SELECT ticket() WHERE o.id IS NOT NULL)
                SELECT x FROM shared CROSS JOIN ({sibling}) sibling
            ) s"
        );
        let result = ctx.sql(&sql).await?.collect().await;
        if consumed {
            assert_eq!(rows(&result?)?.len(), 2);
            assert_eq!(calls.0.load(Ordering::Relaxed), 2);
        } else {
            let error = result.unwrap_err();
            datafusion::common::assert_contains!(
                error.to_string(),
                "occurrence-preserving plan"
            );
            assert_eq!(calls.0.load(Ordering::Relaxed), 0);
        }
    }
    Ok(())
}
