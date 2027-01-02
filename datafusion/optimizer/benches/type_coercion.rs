// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Microbenchmarks for the [`TypeCoercion`] analyzer rule.

use arrow::datatypes::{DataType, Field, Schema};
use criterion::{BatchSize, BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::logical_plan::table_scan;
use datafusion_expr::{
    Case, ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility, col, lit,
};
use datafusion_functions_aggregate::expr_fn::sum;
use datafusion_optimizer::analyzer::AnalyzerRule;
use datafusion_optimizer::analyzer::type_coercion::TypeCoercion;
use std::sync::LazyLock;

/// Scan of `t(a0, ..., a{num_cols-1})`, every column of type `data_type`.
fn scan(num_cols: usize, data_type: &DataType) -> LogicalPlanBuilder {
    let fields: Vec<Field> = (0..num_cols)
        .map(|i| Field::new(format!("a{i}"), data_type.clone(), true))
        .collect();
    table_scan(Some("t"), &Schema::new(fields), None).unwrap()
}

/// `SELECT a0 + 1_i64 + 1_i64 + ... FROM t` (`a0: Float64`).
fn build_binary_chain_plan(depth: usize) -> LogicalPlan {
    let mut expr = col("a0");
    for _ in 0..depth {
        expr = expr + lit(1_i64);
    }
    scan(1, &DataType::Float64)
        .project(vec![expr])
        .unwrap()
        .build()
        .unwrap()
}

/// `depth`-deep nested `CASE WHEN a0 > 0_i64 THEN <inner> ELSE 0_i64 END` (`a0: Int32`).
fn build_nested_case_plan(depth: usize) -> LogicalPlan {
    let mut expr = lit(0_i32);
    for _ in 0..depth {
        expr = Expr::Case(Case::new(
            None,
            vec![(Box::new(col("a0").gt(lit(0_i64))), Box::new(expr))],
            Some(Box::new(lit(0_i64))),
        ));
    }
    scan(1, &DataType::Int32)
        .project(vec![expr])
        .unwrap()
        .build()
        .unwrap()
}

/// `width` shallow `CASE WHEN a{i} > 0_i64 THEN a{i} * 2_i64 ELSE a{i} + 1_i64 END` projections.
fn build_wide_shallow_case_plan(width: usize) -> LogicalPlan {
    let exprs = (0..width).map(|i| {
        let c = col(format!("a{i}"));
        Expr::Case(Case::new(
            None,
            vec![(
                Box::new(c.clone().gt(lit(0_i64))),
                Box::new(c.clone() * lit(2_i64)),
            )],
            Some(Box::new(c + lit(1_i64))),
        ))
        .alias(format!("r{i}"))
    });
    scan(width, &DataType::Int32)
        .project(exprs)
        .unwrap()
        .build()
        .unwrap()
}

/// `SELECT a0, ..., a{width-1} FROM t`.
fn build_wide_bare_columns_plan(width: usize) -> LogicalPlan {
    scan(width, &DataType::Int32)
        .project((0..width).map(|i| col(format!("a{i}"))))
        .unwrap()
        .build()
        .unwrap()
}

/// `depth`-deep nested scalar UDF call `id(id(...id(a0)))` (`a0: Float64`).
fn build_nested_udf_plan(depth: usize) -> LogicalPlan {
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct IdUdf {
        signature: Signature,
    }

    impl ScalarUDFImpl for IdUdf {
        fn name(&self) -> &str {
            "id"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Float64)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::Float64(None)))
        }
    }

    static ID_UDF: LazyLock<ScalarUDF> = LazyLock::new(|| {
        ScalarUDF::from(IdUdf {
            signature: Signature::uniform(
                1,
                vec![DataType::Float64],
                Volatility::Immutable,
            ),
        })
    });

    let mut expr = col("a0");
    for _ in 0..depth {
        expr = ID_UDF.call(vec![expr]);
    }
    scan(1, &DataType::Float64)
        .project(vec![expr])
        .unwrap()
        .build()
        .unwrap()
}

/// `SELECT SUM(a0), ..., SUM(a{width-1}) FROM t`.
fn build_wide_flat_aggregates_plan(width: usize) -> LogicalPlan {
    scan(width, &DataType::Int32)
        .aggregate(
            Vec::<Expr>::new(),
            (0..width).map(|i| sum(col(format!("a{i}")))),
        )
        .unwrap()
        .build()
        .unwrap()
}

type BenchCase = (&'static str, fn(usize) -> LogicalPlan, &'static [usize]);

fn bench_type_coercion(c: &mut Criterion) {
    let rule = TypeCoercion::new();
    let config = ConfigOptions::default();

    let cases: &[BenchCase] = &[
        ("binary_chain", build_binary_chain_plan, &[32, 256]),
        ("nested_case", build_nested_case_plan, &[64]),
        ("nested_udf", build_nested_udf_plan, &[32, 256]),
        ("wide_shallow_case", build_wide_shallow_case_plan, &[500]),
        ("wide_bare_columns", build_wide_bare_columns_plan, &[500]),
        (
            "wide_flat_aggregates",
            build_wide_flat_aggregates_plan,
            &[500],
        ),
    ];

    for &(name, build, sizes) in cases {
        let mut group = c.benchmark_group(format!("type_coercion/{name}"));
        for &n in sizes {
            let plan = build(n);
            group.bench_with_input(BenchmarkId::from_parameter(n), &plan, |b, plan| {
                b.iter_batched(
                    || plan.clone(),
                    |plan| rule.analyze(plan, &config).unwrap(),
                    BatchSize::SmallInput,
                );
            });
        }
        group.finish();
    }
}

criterion_group!(benches, bench_type_coercion);
criterion_main!(benches);
