// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

#[path = "top_down_decorrelation/aggregates.rs"]
mod aggregates;
#[path = "top_down_decorrelation/cases.rs"]
mod cases;
#[path = "top_down_decorrelation/consumers.rs"]
mod consumers;
#[path = "top_down_decorrelation/frontier.rs"]
mod frontier;
#[path = "top_down_decorrelation/joins.rs"]
mod joins;
#[path = "top_down_decorrelation/live_inner.rs"]
mod live_inner;
#[path = "top_down_decorrelation/oracle.rs"]
mod oracle;
#[path = "top_down_decorrelation/ordered.rs"]
mod ordered;
#[path = "top_down_decorrelation/providers.rs"]
mod providers;
#[path = "top_down_decorrelation/sets.rs"]
mod sets;
#[path = "top_down_decorrelation/sharing.rs"]
mod sharing;

use arrow::array::{Array, BooleanArray, Int64Array};
use arrow::datatypes::DataType;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{
    Column, JoinType, NullEquality, Result as DFResult, ScalarValue,
};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::expr::SqlExpressionClause;
use datafusion::logical_expr::{
    ColumnarValue, Expr as LogicalExpr, LogicalPlan, Volatility, col, create_udf, exists,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use std::sync::Arc;

use cases::{Inputs, SEEDS, Shape, select, values};
use oracle::{Expr, Output, Query, SqlError, Truth, Value};

#[derive(Debug, PartialEq, Eq)]
enum NativeOutcome {
    Rows(Output),
    SqlError(SqlError),
    Unsupported(String),
    OtherError {
        phase: &'static str,
        message: String,
    },
}

impl NativeOutcome {
    fn error(error: &DataFusionError, phase: &'static str) -> Self {
        match error.find_root() {
            DataFusionError::NotImplemented(message) => {
                Self::Unsupported(message.clone())
            }
            DataFusionError::Execution(message)
                if message.split(DataFusionError::BACK_TRACE_SEP).next()
                    == Some("Scalar subquery returned more than one row") =>
            {
                Self::SqlError(SqlError::ScalarCardinality)
            }
            _ => Self::OtherError {
                phase,
                message: error.to_string(),
            },
        }
    }

    fn matches(&self, result: &Result<Output, SqlError>) -> bool {
        match (self, result) {
            (Self::Rows(actual), Ok(expected)) => actual == expected,
            (Self::SqlError(actual), Err(expected)) => actual == expected,
            _ => false,
        }
    }
}

async fn native_sql(ctx: &SessionContext, query: &Query) -> NativeOutcome {
    let dataframe = match ctx.sql(&query.sql()).await {
        Ok(dataframe) => dataframe,
        Err(error) => return NativeOutcome::error(&error, "SQL planning"),
    };
    let batches = match dataframe.collect().await {
        Ok(batches) => batches,
        Err(error) => return NativeOutcome::error(&error, "collection"),
    };
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|array| match array.data_type() {
                        DataType::Int64 => {
                            let array =
                                array.as_any().downcast_ref::<Int64Array>().unwrap();
                            Value::Int(array.is_valid(row).then(|| array.value(row)))
                        }
                        DataType::Boolean => {
                            let array =
                                array.as_any().downcast_ref::<BooleanArray>().unwrap();
                            Value::Bool(if array.is_valid(row) {
                                array.value(row).into()
                            } else {
                                Truth::Unknown
                            })
                        }
                        ty => panic!(
                            "native SQL returned {ty:?} outside the oracle's types"
                        ),
                    })
                    .collect(),
            );
        }
    }
    NativeOutcome::Rows(Output::from_rows(rows, !query.order_by.is_empty()))
}

#[tokio::test]
async fn native_generated_bags_match_dependent_oracle() {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_batch_size(2)
            .with_target_partitions(4),
    );
    for shape in [Shape::Exists, Shape::Count] {
        for seed in SEEDS {
            let input = Inputs::generate(seed);
            check_generated_bag(&ctx, shape, seed, input).await;
        }
    }
}

#[tokio::test]
async fn generated_correlated_compositions_match_dependent_oracle() -> DFResult<()> {
    let mut config = SessionConfig::new()
        .with_batch_size(2)
        .with_target_partitions(4);
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    let ctx = SessionContext::new_with_config(config);
    let state = ctx.state();
    for shape in [
        Shape::Exists,
        Shape::Count,
        Shape::GuardedSetCount,
        Shape::GuardedScalar,
        Shape::NotInLeftJoin,
        Shape::ScalarSlice,
    ] {
        let mut rewritten = 0;
        let mut cardinality_errors = 0;
        for seed in SEEDS {
            let input = match shape {
                Shape::Exists | Shape::Count => Inputs::generate(seed),
                _ => Inputs::generate_composition(seed),
            };
            let query = input.query(shape);
            let sql = query.sql();
            cardinality_errors +=
                usize::from(query.evaluate().result == Err(SqlError::ScalarCardinality));
            check_generated_bag(&ctx, shape, seed, input).await;
            let plan = state.create_logical_plan(&sql).await?;
            let mut previous = plan.clone();
            state.analyzer().execute_and_check(
                plan,
                state.config_options(),
                |plan, rule| {
                    if rule.name() == "top_down_decorrelation" && *plan != previous {
                        rewritten += 1;
                    }
                    previous = plan.clone();
                },
            )?;
        }
        assert!(rewritten > 0, "{shape:?} never exercised the rewrite");
        if matches!(shape, Shape::GuardedScalar) {
            assert!(
                cardinality_errors > 0,
                "the seeds never demanded a multi-row scalar"
            );
        }
        eprintln!(
            "{shape:?}: changed {rewritten} plans, {cardinality_errors} cardinality errors"
        );
    }
    Ok(())
}

async fn check_generated_bag(
    ctx: &SessionContext,
    shape: Shape,
    seed: u64,
    mut input: Inputs,
) {
    let query = input.query(shape);
    let actual = native_sql(ctx, &query).await;
    if actual.matches(&query.evaluate().result) {
        return;
    }
    let failure_kind = std::mem::discriminant(&actual);
    loop {
        let mut smaller = None;
        for candidate in input.smaller() {
            let query = candidate.query(shape);
            let actual = native_sql(ctx, &query).await;
            if std::mem::discriminant(&actual) == failure_kind
                && !actual.matches(&query.evaluate().result)
            {
                smaller = Some(candidate);
                break;
            }
        }
        let Some(candidate) = smaller else { break };
        input = candidate;
    }
    let query = input.query(shape);
    panic!(
        "Apache native SQL, {shape:?}, seed {seed}\n{};\nexpected: {:?}\nactual: {:?}",
        query.sql(),
        query.evaluate().result,
        native_sql(ctx, &query).await
    );
}

#[tokio::test]
async fn native_scalar_cardinality_matches_dependent_oracle() {
    let rows = vec![vec![Value::Int(None)]; 2];
    let query = Query {
        relation: select(
            values(1, vec![vec![Value::Int(Some(1))]]),
            None,
            vec![Expr::Scalar(Box::new(values(1, rows)))],
        ),
        order_by: vec![],
    };
    let actual = native_sql(&SessionContext::new(), &query).await;
    assert_eq!(query.evaluate().result, Err(SqlError::ScalarCardinality));
    assert_eq!(actual, NativeOutcome::SqlError(SqlError::ScalarCardinality));
}

const DECORRELATION_OPTION: &str = "datafusion.optimizer.enable_top_down_decorrelation";

#[tokio::test]
async fn bound_scalar_occurrences_survive_sql_slot_collection() -> DFResult<()> {
    let ctx = SessionContext::new();
    ctx.register_udf(create_udf(
        "ticket",
        vec![],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(|_| Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(1))))),
    ));
    for (sql, expected_slots) in [
        (
            "SELECT MAX((SELECT ticket())) + 1 AS a, MAX((SELECT ticket())) + 2 AS b FROM (VALUES (1)) t(c)",
            &[0, 1][..],
        ),
        (
            "SELECT MAX((SELECT ticket())) OVER () AS a, MAX((SELECT ticket())) OVER () AS b FROM (VALUES (1)) t(c)",
            &[0, 1],
        ),
        (
            "SELECT MAX((SELECT ticket())) AS a FROM (VALUES (1)) t(c) ORDER BY a",
            &[0],
        ),
        (
            "SELECT MAX((SELECT ticket())) OVER () AS a FROM (VALUES (1)) t(c) ORDER BY a",
            &[0],
        ),
    ] {
        let plan = ctx.state().create_logical_plan(sql).await?;
        let mut annotations = None;
        plan.apply(|node| {
            if let LogicalPlan::Projection(projection) = node
                && let Some(bindings) = projection.sql_bindings()
            {
                annotations = Some(Arc::clone(bindings));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let bindings = annotations.unwrap_or_else(|| panic!("no bound slots for {sql}"));
        assert_eq!(bindings.slots.len(), expected_slots.len(), "{sql}");
        let selected = bindings
            .uses
            .iter()
            .filter(|entry| entry.clause == SqlExpressionClause::Select)
            .collect::<Vec<_>>();
        for (position, (&slot, entry)) in expected_slots.iter().zip(&selected).enumerate()
        {
            assert_eq!(
                (entry.position, entry.slots.as_slice()),
                (position, &[slot][..]),
                "{sql}"
            );
        }
        assert_eq!(selected.len(), expected_slots.len(), "{sql}");
        if sql.contains("ORDER BY a") {
            let sort = bindings
                .uses
                .iter()
                .find(|entry| entry.clause == SqlExpressionClause::OrderBy)
                .expect("ORDER BY uses the selected slot");
            assert_eq!(sort.slots, [0], "{sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn sql_aggregate_owner_is_available_after_type_coercion() -> DFResult<()> {
    for (sql, expected_outer_owners) in [
        (
            "SELECT (SELECT COUNT(o.k)) FROM (VALUES (1)) o(k)",
            &[1][..],
        ),
        (
            "SELECT (SELECT COUNT(o.k) FROM (VALUES (1)) i(k) CROSS JOIN LATERAL (SELECT i.k) l(k) LIMIT 1) FROM (VALUES (5)) o(k)",
            &[1],
        ),
        ("SELECT (SELECT COUNT(*)) FROM (VALUES (1)) o(k)", &[]),
        (
            "SELECT (SELECT COUNT(i.k) FILTER (WHERE o.k > 0) FROM (VALUES (2)) i(k)) FROM (VALUES (1)) o(k)",
            &[],
        ),
        (
            "SELECT (SELECT COUNT(*) FILTER (WHERE o.k > 0)) FROM (VALUES (1)) o(k)",
            &[1],
        ),
        (
            "SELECT (SELECT ARRAY_AGG(1 ORDER BY o.k)) FROM (VALUES (1)) o(k)",
            &[1],
        ),
    ] {
        let mut config = SessionConfig::new();
        config.options_mut().set(DECORRELATION_OPTION, "true")?;
        let state = SessionContext::new_with_config(config).state();
        let plan = state.create_logical_plan(sql).await?;
        let mut observed = None;
        state.analyzer().execute_and_check(
            plan,
            state.config_options(),
            |plan, rule| {
                if rule.name() != "type_coercion" {
                    return;
                }
                let mut depths = Vec::new();
                plan.apply_with_subqueries(|node| {
                    if let LogicalPlan::Projection(projection) = node
                        && let Some(bindings) = projection.sql_bindings()
                    {
                        depths.extend(
                            bindings
                                .aggregates
                                .iter()
                                .map(|aggregate| aggregate.levels_out),
                        );
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
                observed = Some(depths);
            },
        )?;
        assert_eq!(observed.as_deref(), Some(expected_outer_owners), "{sql}");
    }
    Ok(())
}

#[cfg(feature = "recursive_protection")]
#[tokio::test]
async fn unparser_roundtrips_values_in_grouping_sets() -> DFResult<()> {
    let mut config = SessionConfig::new();
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    let ctx = SessionContext::new_with_config(config);
    let state = ctx.state();
    let plan = state
        .create_logical_plan(
            "SELECT o.k, (
                SELECT COUNT(*) FROM (
                    SELECT COUNT(*) AS n FROM (VALUES (1, NULL)) i(k,v)
                    WHERE i.k = o.k GROUP BY GROUPING SETS ((i.v), (), ())
                ) s
            ) AS n FROM (VALUES (1), (2), (NULL)) o(k) ORDER BY o.k",
        )
        .await?;
    let sql = datafusion::sql::unparser::plan_to_sql(&plan)?.to_string();
    let rows = ctx.sql(&sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+---+---+",
            "| k | n |",
            "+---+---+",
            "| 1 | 3 |",
            "| 2 | 2 |",
            "|   | 2 |",
            "+---+---+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn existing_sql_plan_reuses_lexical_bindings_across_settings() -> DFResult<()> {
    const SQL: &str = "SELECT o.payload, o.k FROM (VALUES (1, 10), (2, 20)) o(k, payload)
        WHERE EXISTS (SELECT 1 FROM (VALUES (1), (3)) i(k) WHERE i.k = o.k)";
    let mut on_config = SessionConfig::new();
    on_config.options_mut().set(DECORRELATION_OPTION, "true")?;
    let mut off_config = SessionConfig::new();
    off_config
        .options_mut()
        .set(DECORRELATION_OPTION, "false")?;
    let on = SessionContext::new_with_config(on_config);
    let off = SessionContext::new_with_config(off_config);
    let on_plan = on.state().create_logical_plan(SQL).await?;
    let off_plan = off.state().create_logical_plan(SQL).await?;
    assert_eq!(on_plan.schema(), off_plan.schema());
    assert_eq!(on_plan.schema().field_names(), ["o.payload", "o.k"]);

    for ctx in [&on, &off] {
        for plan in [&on_plan, &off_plan] {
            let df = ctx.execute_logical_plan(plan.clone()).await?;
            let batches = df.collect().await?;
            datafusion::assert_batches_eq!(
                [
                    "+---------+---+",
                    "| payload | k |",
                    "+---------+---+",
                    "| 10      | 1 |",
                    "+---------+---+"
                ],
                &batches
            );
        }
    }

    for (ctx, expected) in [(&on, true), (&off, false)] {
        let state = ctx.state();
        let mut observed = false;
        let _ = state.analyzer().execute_and_check(
            on_plan.clone(),
            state.config_options(),
            |_, rule| observed |= rule.name() == "top_down_decorrelation",
        )?;
        assert_eq!(observed, expected);
    }
    Ok(())
}

#[tokio::test]
async fn raw_dataframe_exists_keeps_its_public_projection() -> DFResult<()> {
    let mut config = SessionConfig::new();
    config.options_mut().set(DECORRELATION_OPTION, "true")?;
    let ctx = SessionContext::new_with_config(config);
    let outer = ctx
        .sql("SELECT * FROM (VALUES (1, 10), (2, 20)) t(k, payload)")
        .await?;
    let inner = ctx
        .sql("SELECT * FROM (VALUES (2, 2), (2, 2), (2, NULL), (3, 3)) t(a, k)")
        .await?;
    let captured = LogicalExpr::OuterReferenceColumn(
        Arc::clone(outer.schema().field(0)),
        Column::from_qualified_name("t.k"),
    );
    let right = inner
        .filter(col("t.a").eq(col("t.k")))?
        .filter(col("t.k").eq(captured))?
        .into_unoptimized_plan();
    let query = outer
        .filter(exists(Arc::new(right)))?
        .select(vec![col("t.payload"), col("t.k")])?;
    let state = ctx.state();
    let mut observed = false;
    let _ = state.analyzer().execute_and_check(
        query.logical_plan().clone(),
        state.config_options(),
        |plan, rule| {
            if rule.name() == "top_down_decorrelation" {
                plan.apply(|node| {
                    assert!(!matches!(node, LogicalPlan::MaterializedCte(_)));
                    observed |= matches!(node, LogicalPlan::Join(join)
                        if join.join_type == JoinType::LeftSemi
                            && join.null_equality == NullEquality::NullEqualsNothing
                            && join.on == [(col("t.k"), col("t.a"))]);
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            }
        },
    )?;
    assert!(observed);
    let rows = query.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+---------+---+",
            "| payload | k |",
            "+---------+---+",
            "| 20      | 2 |",
            "+---------+---+"
        ],
        &rows
    );
    Ok(())
}
