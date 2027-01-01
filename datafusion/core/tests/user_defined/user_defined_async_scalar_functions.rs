// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::array::{Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use async_trait::async_trait;
use datafusion::datasource::MemTable;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::*;
use datafusion_common::test_util::format_batches;
use datafusion_common::{Result, assert_batches_eq};
use datafusion_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions_aggregate::approx_distinct::approx_distinct_udaf;

fn register_table_and_udf() -> Result<SessionContext> {
    let num_rows = 3;
    let batch_size = 2;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("prompt", DataType::Utf8, false),
    ]));

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from((0..num_rows).collect::<Vec<i32>>())),
            Arc::new(StringArray::from(
                (0..num_rows)
                    .map(|i| format!("prompt{i}"))
                    .collect::<Vec<_>>(),
            )),
        ],
    )?;

    let ctx = SessionContext::new();
    ctx.register_batch("test_table", batch)?;

    ctx.register_udf(
        AsyncScalarUDF::new(Arc::new(TestAsyncUDFImpl::new(batch_size)))
            .into_scalar_udf(),
    );

    Ok(ctx)
}

// This test checks the case where batch_size doesn't evenly divide
// the number of rows.
#[tokio::test]
async fn test_async_udf_with_non_modular_batch_size() -> Result<()> {
    let ctx = register_table_and_udf()?;

    let df = ctx
        .sql("SELECT id, test_async_udf(prompt) as result FROM test_table")
        .await?;

    let result = df.collect().await?;

    assert_batches_eq!(
        &[
            "+----+---------+",
            "| id | result  |",
            "+----+---------+",
            "| 0  | prompt0 |",
            "| 1  | prompt1 |",
            "| 2  | prompt2 |",
            "+----+---------+"
        ],
        &result
    );

    Ok(())
}

// An async UDF may return a scalar when all of its arguments are scalars. The
// scalar applies to every row, so it must be expanded to the number of rows in
// each chunk rather than to a single row.
#[tokio::test]
async fn test_async_udf_with_scalar_result() -> Result<()> {
    let ctx = register_table_and_udf()?;

    let df = ctx
        .sql("SELECT id, test_async_udf('constant') as result FROM test_table")
        .await?;

    let result = df.collect().await?;

    assert_batches_eq!(
        &[
            "+----+----------+",
            "| id | result   |",
            "+----+----------+",
            "| 0  | constant |",
            "| 1  | constant |",
            "| 2  | constant |",
            "+----+----------+"
        ],
        &result
    );

    Ok(())
}

// This test checks if metrics are printed for `AsyncFuncExec`
#[tokio::test]
async fn test_async_udf_metrics() -> Result<()> {
    let ctx = register_table_and_udf()?;

    let df = ctx
        .sql(
            "EXPLAIN ANALYZE SELECT id, test_async_udf(prompt) as result FROM test_table",
        )
        .await?;

    let result = df.collect().await?;

    let explain_analyze_str = format_batches(&result)?.to_string();
    let async_func_exec_without_metrics =
        explain_analyze_str.split('\n').any(|metric_line| {
            metric_line.contains("AsyncFuncExec")
                && !metric_line.contains("output_rows=3")
        });

    assert!(!async_func_exec_without_metrics);

    Ok(())
}

#[tokio::test]
async fn test_async_udf_preserves_result_field_metadata() -> Result<()> {
    #[derive(Debug, PartialEq, Eq, Hash, Clone)]
    struct AsyncExtensionUDF {
        signature: Signature,
    }

    impl Default for AsyncExtensionUDF {
        fn default() -> Self {
            Self {
                signature: Signature::exact(vec![DataType::Utf8], Volatility::Volatile),
            }
        }
    }

    impl ScalarUDFImpl for AsyncExtensionUDF {
        fn name(&self) -> &str {
            "async_extension"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Utf8)
        }

        fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
            Ok(args.arg_fields[0]
                .as_ref()
                .clone()
                .with_name(self.name())
                .with_metadata(std::collections::HashMap::from([(
                    "ARROW:extension:name".to_string(),
                    "test.async.extension".to_string(),
                )]))
                .into())
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            panic!("Call invoke_async_with_args instead")
        }
    }

    #[async_trait]
    impl AsyncScalarUDFImpl for AsyncExtensionUDF {
        async fn invoke_async_with_args(
            &self,
            args: ScalarFunctionArgs,
        ) -> Result<ColumnarValue> {
            Ok(args.args[0].clone())
        }
    }

    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["one", "two", "three"])),
        ],
    )?;

    let ctx = SessionContext::new();
    ctx.register_batch("test_table", batch)?;
    ctx.register_udf(
        AsyncScalarUDF::new(Arc::new(AsyncExtensionUDF::default())).into_scalar_udf(),
    );

    let result = ctx
        .sql("SELECT async_extension(value) AS result FROM test_table")
        .await?
        .collect()
        .await?;

    assert_eq!(result[0].schema().field(0).name(), "result");
    assert_eq!(
        result[0]
            .schema()
            .field(0)
            .metadata()
            .get("ARROW:extension:name"),
        Some(&"test.async.extension".to_string())
    );

    assert_batches_eq!(
        &[
            "+--------+",
            "| result |",
            "+--------+",
            "| one    |",
            "| two    |",
            "| three  |",
            "+--------+",
        ],
        &result
    );

    Ok(())
}

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
struct TestAsyncUDFImpl {
    batch_size: usize,
    signature: Signature,
}

impl TestAsyncUDFImpl {
    fn new(batch_size: usize) -> Self {
        Self {
            batch_size,
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Volatile),
        }
    }
}

impl ScalarUDFImpl for TestAsyncUDFImpl {
    fn name(&self) -> &str {
        "test_async_udf"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        panic!("Call invoke_async_with_args instead")
    }
}

#[async_trait]
impl AsyncScalarUDFImpl for TestAsyncUDFImpl {
    fn ideal_batch_size(&self) -> Option<usize> {
        Some(self.batch_size)
    }
    async fn invoke_async_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<ColumnarValue> {
        let arg1 = &args.args[0];
        let results = call_external_service(arg1.clone()).await?;
        Ok(results)
    }
}

/// Simulates calling an async external service
#[expect(clippy::unused_async)]
async fn call_external_service(arg1: ColumnarValue) -> Result<ColumnarValue> {
    Ok(arg1)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct AggregateInputUdf {
    signature: Signature,
    output_type: DataType,
}

impl AggregateInputUdf {
    fn new(output_type: DataType) -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            output_type,
        }
    }
}

impl ScalarUDFImpl for AggregateInputUdf {
    fn name(&self) -> &str {
        "aggregate_input"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.output_type.clone())
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(
            Field::new(self.name(), self.output_type.clone(), true).with_metadata(
                std::collections::HashMap::from([(
                    "test.aggregate_input".to_string(),
                    "preserved".to_string(),
                )]),
            ),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Array(arrow::compute::cast(
            &args.args[0].to_array(args.number_rows)?,
            &self.output_type,
        )?))
    }
}

#[async_trait]
impl AsyncScalarUDFImpl for AggregateInputUdf {
    fn ideal_batch_size(&self) -> Option<usize> {
        Some(2)
    }

    async fn invoke_async_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<ColumnarValue> {
        self.invoke_with_args(args)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SchemaCheckingAggregate {
    inner: Arc<AggregateUDF>,
}

impl AggregateUDFImpl for SchemaCheckingAggregate {
    fn name(&self) -> &str {
        "schema_checking_aggregate"
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        self.inner.return_type(args)
    }
    fn return_field(&self, args: &[FieldRef]) -> Result<FieldRef> {
        self.inner.return_field(args)
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        assert_eq!(args.exprs.len(), args.expr_fields.len());
        for (expr, cached) in args.exprs.iter().zip(args.expr_fields) {
            let actual = expr.return_field(args.schema)?;
            assert_eq!(actual.data_type(), cached.data_type());
            assert_eq!(actual.is_nullable(), cached.is_nullable());
            assert_eq!(actual.metadata(), cached.metadata());
        }
        self.inner.accumulator(args)
    }
}

fn aggregate_context(
    partitions: usize,
    asynchronous: bool,
    output_type: DataType,
) -> Result<SessionContext> {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_target_partitions(partitions),
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Int64, true),
        Field::new("g", DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![
                Some(-10),
                Some(2),
                None,
                Some(2),
                Some(2),
                None,
            ])),
            Arc::new(Int32Array::from(vec![
                Some(0),
                Some(0),
                None,
                Some(1),
                Some(1),
                None,
            ])),
        ],
    )?;
    let batches = if partitions == 1 {
        vec![vec![batch.slice(0, 3), batch.slice(3, 3)]]
    } else {
        vec![
            vec![batch.slice(0, 2)],
            vec![batch.slice(2, 2)],
            vec![batch.slice(4, 2)],
            vec![],
        ]
    };
    ctx.register_table(
        "aggregate_data",
        Arc::new(MemTable::try_new(Arc::clone(&schema), batches)?),
    )?;
    ctx.register_table(
        "empty_aggregate_data",
        Arc::new(MemTable::try_new(
            Arc::clone(&schema),
            vec![vec![RecordBatch::new_empty(schema)]; partitions],
        )?),
    )?;
    let udf = AggregateInputUdf::new(output_type);
    ctx.register_udf(if asynchronous {
        AsyncScalarUDF::new(Arc::new(udf)).into_scalar_udf()
    } else {
        ScalarUDF::new_from_impl(udf)
    });
    ctx.register_udaf(AggregateUDF::from(SchemaCheckingAggregate {
        inner: approx_distinct_udaf(),
    }));
    Ok(ctx)
}

fn aggregate_nodes(plan: &Arc<dyn ExecutionPlan>) -> Vec<&AggregateExec> {
    let mut result = vec![];
    if let Some(agg) = plan.downcast_ref::<AggregateExec>() {
        if *agg.mode() == AggregateMode::Partial {
            let state_fields = agg
                .aggr_expr()
                .iter()
                .flat_map(|expr| expr.state_fields().unwrap())
                .collect::<Vec<_>>();
            let schema = agg.schema();
            assert_eq!(
                &schema.fields()[agg.group_expr().expr().len()..],
                state_fields.as_slice()
            );
        }
        result.push(agg);
    }
    for child in plan.children() {
        result.extend(aggregate_nodes(child));
    }
    result
}

#[tokio::test]
async fn test_async_aggregate_schema() -> Result<()> {
    for partitions in [1, 4] {
        for data_type in [DataType::Utf8, DataType::Int64, DataType::Int32] {
            for asynchronous in [false, true] {
                let ctx = aggregate_context(partitions, asynchronous, data_type.clone())?;
                for (suffix, expected) in [
                    ("", vec![2]),
                    (" where x is null", vec![0]),
                    (" where false", vec![0]),
                ] {
                    let sql = format!(
                        "select schema_checking_aggregate(aggregate_input(x)) as n from aggregate_data{suffix}"
                    );
                    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
                    let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
                    let counts = batches
                        .iter()
                        .flat_map(|batch| {
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<arrow::array::UInt64Array>()
                                .unwrap()
                                .values()
                                .to_vec()
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(
                        counts, expected,
                        "{sql}, {partitions}, {data_type}, {asynchronous}"
                    );
                    assert_eq!(batches[0].schema().field(0).name(), "n");
                    let nodes = aggregate_nodes(&plan);
                    if suffix.is_empty() {
                        assert_eq!(
                            *nodes[0].mode(),
                            if partitions == 1 {
                                AggregateMode::Single
                            } else {
                                AggregateMode::Final
                            }
                        );
                        if partitions > 1 {
                            assert_eq!(*nodes[1].mode(), AggregateMode::Partial);
                            assert_eq!(nodes[0].input_schema(), nodes[1].input_schema());
                            assert_ne!(
                                nodes[0].input_schema(),
                                nodes[0].input().schema()
                            );
                        }
                        for node in nodes {
                            for agg in node.aggr_expr() {
                                for arg in agg.expressions() {
                                    arg.return_field(&node.input_schema())?;
                                }
                                agg.create_accumulator()?;
                            }
                        }
                    }
                }
                let sql = "select g, schema_checking_aggregate(aggregate_input(x)) as n from aggregate_data group by g order by g nulls last";
                let plan = ctx.sql(sql).await?.create_physical_plan().await?;
                let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
                assert_batches_eq!(
                    &[
                        "+---+---+",
                        "| g | n |",
                        "+---+---+",
                        "| 0 | 2 |",
                        "| 1 | 1 |",
                        "|   | 0 |",
                        "+---+---+"
                    ],
                    &batches
                );
                let nodes = aggregate_nodes(&plan);
                assert_eq!(
                    *nodes[0].mode(),
                    if partitions == 1 {
                        AggregateMode::Single
                    } else {
                        AggregateMode::FinalPartitioned
                    }
                );
                if partitions > 1 {
                    assert_eq!(nodes[0].input_schema(), nodes[1].input_schema());
                }
                // Exercise empty source batches rather than only an optimized-away filter.
                let plan = ctx.sql("select schema_checking_aggregate(aggregate_input(x)) as n from empty_aggregate_data").await?
                    .create_physical_plan().await?;
                assert!(!aggregate_nodes(&plan).is_empty());
                assert_batches_eq!(
                    &["+---+", "| n |", "+---+", "| 0 |", "+---+"],
                    &collect(plan, ctx.task_ctx()).await?
                );
                let batches = ctx.sql("select g, schema_checking_aggregate(aggregate_input(x)) as n from empty_aggregate_data group by g").await?
                    .collect().await?;
                assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_async_aggregate_multiple_arguments() -> Result<()> {
    for partitions in [1, 4] {
        for asynchronous in [false, true] {
            let ctx = aggregate_context(partitions, asynchronous, DataType::Int64)?;
            let df = ctx.sql("select sum(aggregate_input(x)) as a, max(aggregate_input(x+100)) as b, sum(x) as c from aggregate_data").await?;
            let plan = df.create_physical_plan().await?;
            assert_batches_eq!(
                &[
                    "+----+-----+----+",
                    "| a  | b   | c  |",
                    "+----+-----+----+",
                    "| -4 | 102 | -4 |",
                    "+----+-----+----+"
                ],
                &collect(Arc::clone(&plan), ctx.task_ctx()).await?
            );
            if asynchronous {
                let nodes = aggregate_nodes(&plan);
                let raw_schema = nodes[0].input_schema();
                let generated = nodes[0].aggr_expr().iter()
                    .flat_map(|agg| agg.expressions())
                    .filter_map(|expr| expr.downcast_ref::<datafusion_physical_expr::expressions::Column>()
                        .filter(|col| col.name().starts_with("__async_fn_"))
                        .map(|col| (col.name().to_string(), col.index())))
                    .collect::<Vec<_>>();
                assert_eq!(generated.len(), 2);
                assert_ne!(generated[0].0, generated[1].0);
                assert_ne!(generated[0].1, generated[1].1);
                for (name, index) in generated {
                    assert_eq!(raw_schema.field(index).name(), &name);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn test_aggregate_reconstruction_rejects_uncoerced_arguments() -> Result<()> {
    use arrow::array::{ArrayRef, Float64Array};
    use datafusion_functions_aggregate::correlation::corr_udaf;
    use datafusion_physical_expr::PhysicalExpr;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::Column;

    let schema = Arc::new(Schema::new(vec![
        Field::new("f", DataType::Float64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("i", DataType::Int64, true),
    ]));
    let args = |name: &str, index| {
        vec![Arc::new(Column::new(name, index)) as Arc<dyn PhysicalExpr>; 2]
    };
    let expr = AggregateExprBuilder::new(corr_udaf(), args("f", 0))
        .schema(Arc::clone(&schema))
        .alias("correlation")
        .build()?;
    for (name, index) in [("s", 1), ("i", 2)] {
        // Matching Float64 output/state fields do not make these arguments valid.
        assert!(
            expr.try_with_new_expressions(args(name, index), vec![], Arc::clone(&schema))
                .is_err()
        );
        assert!(
            expr.with_new_expressions(args(name, index), vec![])
                .is_none()
        );
    }
    let valid = expr.try_with_new_expressions(args("f", 0), vec![], schema)?;
    let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 2.0]));
    let mut accumulator = valid.create_groups_accumulator()?;
    accumulator.update_batch(&[Arc::clone(&values), values], &[0, 0], None, 1)?;
    Ok(())
}

#[test]
fn test_aggregate_reconstruction_preserves_metadata_override() -> Result<()> {
    use std::collections::HashMap;

    use datafusion_common::{DFSchema, metadata::FieldMetadata};
    use datafusion_expr::execution_props::ExecutionProps;
    use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion_functions_aggregate::min_max::max;
    use datafusion_physical_expr::aggregate::LoweredAggregateBuilder;
    use datafusion_physical_expr::expressions::Column;

    let field = |name: &str, origin: &str| {
        Field::new(name, DataType::Int64, true)
            .with_metadata(HashMap::from([("origin".into(), origin.into())]))
    };
    let schema = Arc::new(Schema::new(vec![field("v", "old"), field("k", "new")]));
    let logical_schema = DFSchema::try_from(schema.as_ref().clone())?;
    let props = ExecutionProps::new();
    let planning = PhysicalPlanningContext::default();
    let lower = |column: &str| {
        let expr = max(col(column)).alias_with_metadata(
            "result",
            Some(FieldMetadata::from(HashMap::from([(
                "origin".into(),
                "override".into(),
            )]))),
        );
        LoweredAggregateBuilder::new(&expr, &logical_schema, &schema, &props, &planning)
            .build()
            .map(|lowered| lowered.aggregate)
    };
    let expr = lower("v")?;
    let expected = lower("k")?;
    let rewritten = expr.try_with_new_expressions(
        vec![Arc::new(Column::new("k", 1))],
        vec![],
        schema,
    )?;
    assert_eq!(rewritten.field(), expected.field());
    assert_eq!(rewritten.field(), expr.field());
    assert_eq!(rewritten.field().metadata()["origin"], "override");
    assert_eq!(rewritten.state_fields()?, expected.state_fields()?);
    assert_eq!(rewritten.state_fields()?, expr.state_fields()?);
    rewritten.create_accumulator()?;
    Ok(())
}

#[test]
fn test_aggregate_reconstruction_requires_explicit_reordered_schema() -> Result<()> {
    use datafusion_functions_aggregate::sum::sum_udaf;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::Column;

    let schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let expr = AggregateExprBuilder::new(sum_udaf(), vec![Arc::new(Column::new("x", 0))])
        .schema(schema)
        .alias("sum")
        .build()?;
    assert!(
        expr.with_new_expressions(vec![Arc::new(Column::new("x", 1))], vec![])
            .is_none()
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("x", DataType::Int64, true),
    ]));
    let rewritten = expr.try_with_new_expressions(
        vec![Arc::new(Column::new("x", 1))],
        vec![],
        schema,
    )?;
    assert_eq!(rewritten.field(), expr.field());
    assert_eq!(rewritten.state_fields()?, expr.state_fields()?);
    let mut accumulator = rewritten.create_accumulator()?;
    accumulator.update_batch(&[Arc::new(Int64Array::from(vec![1, 2]))])?;
    assert_eq!(
        accumulator.evaluate()?,
        datafusion_common::ScalarValue::Int64(Some(3))
    );
    Ok(())
}
