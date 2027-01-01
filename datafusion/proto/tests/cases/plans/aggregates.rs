// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `AggregateExec`.

use super::{roundtrip_test, roundtrip_test_and_return, roundtrip_test_with_context};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::compute::kernels::sort::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::logical_expr::Volatility;
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::update_aggr_exprs::OptimizeAggregateOrder;
use datafusion::physical_plan::aggregates::{
    AggregateExec, AggregateMode, PhysicalGroupBy,
};
use datafusion::physical_plan::collect;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::expressions::{PhysicalSortExpr, col, lit};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use datafusion_common::config::ConfigOptions;
use datafusion_common::{DataFusionError, Result};
use datafusion_expr::{
    Accumulator, AccumulatorFactoryFunction, AggregateUDF, Signature, SimpleAggregateUDF,
};
use datafusion_functions_aggregate::approx_percentile_cont::approx_percentile_cont_udaf;
use datafusion_functions_aggregate::array_agg::array_agg_udaf;
use datafusion_functions_aggregate::average::avg_udaf;
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_aggregate::first_last::first_value_udaf;
use datafusion_functions_aggregate::min_max::min_udaf;
use datafusion_functions_aggregate::nth_value::nth_value_udaf;
use datafusion_functions_aggregate::string_agg::string_agg_udaf;
use datafusion_functions_aggregate::sum::sum_udaf;
use datafusion_proto::physical_plan::DefaultPhysicalProtoConverter;
use datafusion_proto::physical_plan::{AsExecutionPlan, DefaultPhysicalExtensionCodec};
use datafusion_proto::protobuf;
use datafusion_proto::protobuf::PhysicalPlanNode;
use prost::Message;
use std::sync::Arc;
use std::vec;

#[test]
fn roundtrip_aggregate() -> Result<()> {
    let field_a = Field::new("a", DataType::Int64, false);
    let field_b = Field::new("b", DataType::Int64, false);
    let schema = Arc::new(Schema::new(vec![field_a, field_b]));

    let groups: Vec<(Arc<dyn PhysicalExpr>, String)> =
        vec![(col("a", &schema)?, "unused".to_string())];

    let avg_expr = AggregateExprBuilder::new(avg_udaf(), vec![col("b", &schema)?])
        .schema(Arc::clone(&schema))
        .alias("AVG(b)")
        .build()?;
    let nth_expr =
        AggregateExprBuilder::new(nth_value_udaf(), vec![col("b", &schema)?, lit(1u64)])
            .schema(Arc::clone(&schema))
            .alias("NTH_VALUE(b, 1)")
            .build()?;
    let str_agg_expr =
        AggregateExprBuilder::new(string_agg_udaf(), vec![col("b", &schema)?, lit(1u64)])
            .schema(Arc::clone(&schema))
            .alias("NTH_VALUE(b, 1)")
            .build()?;

    let test_cases = vec![
        // AVG
        vec![Arc::new(avg_expr)],
        // NTH_VALUE
        vec![Arc::new(nth_expr)],
        // STRING_AGG
        vec![Arc::new(str_agg_expr)],
    ];

    for aggregates in test_cases {
        let schema = schema.clone();
        roundtrip_test(Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            PhysicalGroupBy::new_single(groups.clone()),
            aggregates,
            vec![None],
            Arc::new(EmptyExec::new(schema.clone())),
            schema,
        )?))?;
    }

    Ok(())
}

#[test]
fn roundtrip_aggregate_preserves_optimizer_schema_and_reversed_state() -> Result<()> {
    let input_schema =
        Arc::new(Schema::new(vec![Field::new("b", DataType::Int64, true)]));
    let input_ordering = LexOrdering::new(vec![PhysicalSortExpr {
        expr: col("b", &input_schema)?,
        options: SortOptions::new(true, true),
    }])
    .expect("single sort expression should form an ordering");
    let input: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(
        input_ordering,
        Arc::new(EmptyExec::new(Arc::clone(&input_schema))),
    ));
    let original_name = "first_value(b) ORDER BY [b ASC NULLS LAST]";
    let aggregate_expr = Arc::new(
        AggregateExprBuilder::new(first_value_udaf(), vec![col("b", &input_schema)?])
            .order_by(vec![PhysicalSortExpr {
                expr: col("b", &input_schema)?,
                options: SortOptions::new(false, false),
            }])
            .schema(Arc::clone(&input_schema))
            .alias(original_name)
            .build()?,
    );
    let aggregate = AggregateExec::try_new(
        AggregateMode::Single,
        PhysicalGroupBy::new(vec![], vec![], vec![], false),
        vec![aggregate_expr],
        vec![None],
        input,
        input_schema,
    )?;

    let optimized = OptimizeAggregateOrder::new()
        .optimize(Arc::new(aggregate), &ConfigOptions::new())?;
    let optimized_aggregate = optimized
        .downcast_ref::<AggregateExec>()
        .expect("expected optimized AggregateExec");
    assert_eq!(optimized.schema().field(0).name(), original_name);
    assert_eq!(
        optimized_aggregate.aggr_expr()[0].name(),
        "last_value(b) ORDER BY [b DESC NULLS FIRST]"
    );
    assert!(optimized_aggregate.aggr_expr()[0].is_reversed());

    let codec = DefaultPhysicalExtensionCodec {};
    let node = PhysicalPlanNode::try_from_physical_plan(Arc::clone(&optimized), &codec)?;
    let node = PhysicalPlanNode::decode(node.encode_to_vec().as_slice())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let ctx = SessionContext::new();
    let decoded = node.try_into_physical_plan(&ctx.task_ctx(), &codec)?;
    let decoded_aggregate = decoded
        .downcast_ref::<AggregateExec>()
        .expect("expected decoded AggregateExec");

    assert_eq!(optimized.schema(), decoded.schema());
    assert!(decoded_aggregate.aggr_expr()[0].is_reversed());
    Ok(())
}

#[test]
fn decode_aggregate_without_output_schema() -> Result<()> {
    let input_schema =
        Arc::new(Schema::new(vec![Field::new("b", DataType::Int64, true)]));
    let aggregate_expr = Arc::new(
        AggregateExprBuilder::new(sum_udaf(), vec![col("b", &input_schema)?])
            .schema(Arc::clone(&input_schema))
            .alias("SUM(b)")
            .build()?,
    );
    let plan: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        PhysicalGroupBy::new(vec![], vec![], vec![], false),
        vec![aggregate_expr],
        vec![None],
        Arc::new(EmptyExec::new(Arc::clone(&input_schema))),
        input_schema,
    )?);

    let codec = DefaultPhysicalExtensionCodec {};
    let mut node = PhysicalPlanNode::try_from_physical_plan(Arc::clone(&plan), &codec)?;
    let Some(protobuf::physical_plan_node::PhysicalPlanType::Aggregate(aggregate)) =
        node.physical_plan_type.as_mut()
    else {
        panic!("expected AggregateExecNode");
    };
    assert!(aggregate.schema.take().is_some());

    let ctx = SessionContext::new();
    let decoded = node.try_into_physical_plan(&ctx.task_ctx(), &codec)?;
    assert_eq!(plan.schema(), decoded.schema());
    Ok(())
}

#[test]
fn roundtrip_aggregate_with_limit() -> Result<()> {
    let field_a = Field::new("a", DataType::Int64, false);
    let field_b = Field::new("b", DataType::Int64, false);
    let schema = Arc::new(Schema::new(vec![field_a, field_b]));

    let groups: Vec<(Arc<dyn PhysicalExpr>, String)> =
        vec![(col("a", &schema)?, "unused".to_string())];

    let aggregates = vec![
        AggregateExprBuilder::new(min_udaf(), vec![col("b", &schema)?])
            .schema(Arc::clone(&schema))
            .alias("MIN(b)")
            .build()
            .map(Arc::new)?,
    ];

    let agg = AggregateExec::try_new(
        AggregateMode::Final,
        PhysicalGroupBy::new_single(groups.clone()),
        aggregates,
        vec![None],
        Arc::new(EmptyExec::new(schema.clone())),
        schema,
    )?;
    let agg = agg
        .try_optimize_topk(12, "MIN(b)", SortOptions::new(false, false))
        .unwrap()
        .data;
    roundtrip_test(Arc::new(agg))
}

#[test]
fn roundtrip_aggregate_with_approx_pencentile_cont() -> Result<()> {
    let field_a = Field::new("a", DataType::Int64, false);
    let field_b = Field::new("b", DataType::Int64, false);
    let schema = Arc::new(Schema::new(vec![field_a, field_b]));

    let groups: Vec<(Arc<dyn PhysicalExpr>, String)> =
        vec![(col("a", &schema)?, "unused".to_string())];

    let aggregates = vec![
        AggregateExprBuilder::new(
            approx_percentile_cont_udaf(),
            vec![col("b", &schema)?, lit(0.5)],
        )
        .schema(Arc::clone(&schema))
        .alias("APPROX_PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY b)")
        .build()
        .map(Arc::new)?,
    ];

    let agg = AggregateExec::try_new(
        AggregateMode::Final,
        PhysicalGroupBy::new_single(groups.clone()),
        aggregates,
        vec![None],
        Arc::new(EmptyExec::new(schema.clone())),
        schema,
    )?;
    roundtrip_test(Arc::new(agg))
}

#[test]
fn roundtrip_aggregate_with_sort() -> Result<()> {
    let field_a = Field::new("a", DataType::Int64, false);
    let field_b = Field::new("b", DataType::Int64, false);
    let schema = Arc::new(Schema::new(vec![field_a, field_b]));

    let groups: Vec<(Arc<dyn PhysicalExpr>, String)> =
        vec![(col("a", &schema)?, "unused".to_string())];
    let sort_exprs = vec![PhysicalSortExpr {
        expr: col("b", &schema)?,
        options: SortOptions {
            descending: false,
            nulls_first: true,
        },
    }];

    let aggregates = vec![
        AggregateExprBuilder::new(array_agg_udaf(), vec![col("b", &schema)?])
            .schema(Arc::clone(&schema))
            .alias("ARRAY_AGG(b)")
            .order_by(sort_exprs)
            .build()
            .map(Arc::new)?,
    ];

    let agg = AggregateExec::try_new(
        AggregateMode::Final,
        PhysicalGroupBy::new_single(groups.clone()),
        aggregates,
        vec![None],
        Arc::new(EmptyExec::new(schema.clone())),
        schema,
    )?;
    roundtrip_test(Arc::new(agg))
}

#[test]
fn roundtrip_aggregate_udaf() -> Result<()> {
    let field_a = Field::new("a", DataType::Int64, false);
    let field_b = Field::new("b", DataType::Int64, false);
    let schema = Arc::new(Schema::new(vec![field_a, field_b]));

    #[derive(Debug)]
    struct Example;
    impl Accumulator for Example {
        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            Ok(vec![ScalarValue::Int64(Some(0))])
        }

        fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(Some(0)))
        }

        fn size(&self) -> usize {
            0
        }
    }

    let return_type = DataType::Int64;
    let accumulator: AccumulatorFactoryFunction = Arc::new(|_| Ok(Box::new(Example)));

    let udaf = AggregateUDF::from(SimpleAggregateUDF::new_with_signature(
        "example",
        Signature::exact(vec![DataType::Int64], Volatility::Immutable),
        return_type,
        accumulator,
        vec![Field::new("value", DataType::Int64, true).into()],
    ));

    let ctx = SessionContext::new();
    ctx.register_udaf(udaf.clone());

    let groups: Vec<(Arc<dyn PhysicalExpr>, String)> =
        vec![(col("a", &schema)?, "unused".to_string())];

    let aggregates = vec![
        AggregateExprBuilder::new(Arc::new(udaf), vec![col("b", &schema)?])
            .schema(Arc::clone(&schema))
            .alias("example_agg")
            .build()
            .map(Arc::new)?,
    ];

    roundtrip_test_with_context(
        Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            PhysicalGroupBy::new_single(groups.clone()),
            aggregates,
            vec![None],
            Arc::new(EmptyExec::new(schema.clone())),
            schema,
        )?),
        &ctx,
    )
}

/// `GROUPING SETS (())` has one grouping set and no group expressions, so the
/// flattened `groups` on the wire is empty and the set count must survive on its
/// own. Losing it made the decoded aggregate return no rows.
#[tokio::test]
async fn roundtrip_aggregate_empty_grouping_sets() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql("CREATE TABLE t AS VALUES (1), (2)")
        .await?
        .collect()
        .await?;

    for (sql, expected_rows) in [
        ("SELECT count(*) FROM t", 1),
        ("SELECT count(*) FROM t GROUP BY GROUPING SETS (())", 1),
        ("SELECT count(*) FROM t GROUP BY GROUPING SETS ((), ())", 2),
        (
            "SELECT count(*) FROM t WHERE column1 > 5 GROUP BY GROUPING SETS (())",
            1,
        ),
        // No input rows reach the aggregate, and each empty set still gives
        // its own row of 0.
        (
            "SELECT count(*) FROM t WHERE column1 > 5 GROUP BY GROUPING SETS ((), ())",
            2,
        ),
    ] {
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        let codec = DefaultPhysicalExtensionCodec {};
        let proto_converter = DefaultPhysicalProtoConverter {};
        let decoded =
            roundtrip_test_and_return(Arc::clone(&plan), &ctx, &codec, &proto_converter)?;

        let expected = collect(plan, ctx.task_ctx()).await?;
        let actual = collect(decoded, ctx.task_ctx()).await?;
        let num_rows: usize = actual.iter().map(|b| b.num_rows()).sum();
        assert_eq!(num_rows, expected_rows, "{sql}");
        assert_eq!(
            pretty_format_batches(&expected)?.to_string(),
            pretty_format_batches(&actual)?.to_string(),
            "{sql}"
        );
    }
    Ok(())
}

/// Encodes a `count(a)` aggregate over `group_by`, lets `edit` change the wire
/// node, then decodes it.
fn decode_edited_aggregate(
    group_by: PhysicalGroupBy,
    edit: impl FnOnce(&mut protobuf::AggregateExecNode),
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]));
    let count = AggregateExprBuilder::new(count_udaf(), vec![col("a", &schema)?])
        .schema(Arc::clone(&schema))
        .alias("count(a)")
        .build()?;
    let plan: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        group_by,
        vec![Arc::new(count)],
        vec![None],
        Arc::new(EmptyExec::new(Arc::clone(&schema))),
        schema,
    )?);
    let codec = DefaultPhysicalExtensionCodec {};
    let mut node = PhysicalPlanNode::try_from_physical_plan(plan, &codec)?;
    let Some(protobuf::physical_plan_node::PhysicalPlanType::Aggregate(aggregate)) =
        node.physical_plan_type.as_mut()
    else {
        panic!("expected an AggregateExecNode");
    };
    edit(aggregate);
    let node = PhysicalPlanNode::decode(node.encode_to_vec().as_slice())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    node.try_into_physical_plan(&SessionContext::new().task_ctx(), &codec)
}

fn grouping_sets_on_a_and_b() -> Result<PhysicalGroupBy> {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]);
    let expr = |name: &str| -> Result<(Arc<dyn PhysicalExpr>, String)> {
        Ok((col(name, &schema)?, name.to_string()))
    };
    let null = |name: &str| -> (Arc<dyn PhysicalExpr>, String) {
        (lit(ScalarValue::Int64(None)), name.to_string())
    };
    // GROUPING SETS ((a), (b))
    Ok(PhysicalGroupBy::new(
        vec![expr("a")?, expr("b")?],
        vec![null("a"), null("b")],
        vec![vec![false, true], vec![true, false]],
        true,
    ))
}

type EditNode = Box<dyn FnOnce(&mut protobuf::AggregateExecNode)>;

#[test]
fn decode_aggregate_rejects_malformed_grouping_sets() -> Result<()> {
    let cases: Vec<(&str, PhysicalGroupBy, EditNode)> = vec![
        (
            "group flags but no group expressions",
            PhysicalGroupBy::new(vec![], vec![], vec![vec![]], true),
            Box::new(|node| node.groups = vec![true, false]),
        ),
        (
            "more than 4096",
            PhysicalGroupBy::new(vec![], vec![], vec![vec![]], true),
            Box::new(|node| node.num_groups = 4097),
        ),
        (
            "group flags for 2 group expressions and 3 grouping sets",
            grouping_sets_on_a_and_b()?,
            Box::new(|node| node.num_groups = 3),
        ),
        (
            "5 group flags for 2 group expressions",
            grouping_sets_on_a_and_b()?,
            Box::new(|node| node.groups.push(false)),
        ),
    ];
    for (message, group_by, edit) in cases {
        let err = decode_edited_aggregate(group_by, edit)
            .expect_err(message)
            .to_string();
        assert!(err.contains(message), "{message}: {err}");
    }
    Ok(())
}

/// Writers from before `num_groups` send 0. With group expressions the
/// count is inferred from the flags, so those plans still decode.
#[test]
fn decode_aggregate_grouping_sets_without_num_groups() -> Result<()> {
    let decoded =
        decode_edited_aggregate(grouping_sets_on_a_and_b()?, |node| node.num_groups = 0)?;
    let aggregate = decoded
        .downcast_ref::<AggregateExec>()
        .expect("expected decoded AggregateExec");
    assert_eq!(
        aggregate.group_expr().groups(),
        &[vec![false, true], vec![true, false]]
    );
    Ok(())
}

#[test]
fn encode_aggregate_rejects_too_many_empty_grouping_sets() -> Result<()> {
    let err = decode_edited_aggregate(
        PhysicalGroupBy::new(vec![], vec![], vec![vec![]; 4097], true),
        |_| {},
    )
    .expect_err("4097 empty grouping sets")
    .to_string();
    assert!(
        err.contains("more than the 4096 that can be serialized"),
        "{err}"
    );
    Ok(())
}
