// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::hint::black_box;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use criterion::{Criterion, criterion_group, criterion_main};
use datafusion_common::ScalarValue;
use datafusion_common::config::ConfigOptions;
use datafusion_expr::ScalarUDF;
use datafusion_functions::core::getfield::GetFieldFunc;
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_expr::expressions::{Column, Literal};
use datafusion_physical_expr_adapter::{DefaultPhysicalExprAdapter, PhysicalExprAdapter};
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;

fn bench_schema_rewrite(c: &mut Criterion) {
    for field_count in [16, 128] {
        let physical_fields: Vec<_> = (0..field_count)
            .map(|index| Field::new(format!("field_{index}"), DataType::Utf8, true))
            .collect();
        let mut logical_fields = physical_fields.clone();
        logical_fields.push(Field::new("optional_new_field", DataType::Utf8, true));

        let adapter = DefaultPhysicalExprAdapter::new(
            Arc::new(Schema::new(logical_fields)),
            Arc::new(Schema::new(physical_fields)),
        );
        let missing = Arc::new(Column::new("optional_new_field", field_count));
        let present = Arc::new(Column::new("field_0", 0));

        c.bench_function(&format!("schema_rewrite/missing/{field_count}"), |b| {
            b.iter(|| black_box(adapter.rewrite(black_box(missing.clone())).unwrap()))
        });
        c.bench_function(&format!("schema_rewrite/present/{field_count}"), |b| {
            b.iter(|| black_box(adapter.rewrite(black_box(present.clone())).unwrap()))
        });
    }

    let adapter = DefaultPhysicalExprAdapter::new(
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            true,
        )])),
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            true,
        )])),
    );
    let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("value", 0));
    c.bench_function("schema_rewrite/scalar_cast", |b| {
        b.iter(|| black_box(adapter.rewrite(black_box(Arc::clone(&column))).unwrap()))
    });
}

/// A struct column whose file type lacks one of the table's fields, so every
/// reference to it needs a cast.
fn bench_struct_rewrite(c: &mut Criterion) {
    for field_count in [16, 128, 1024, 4096] {
        let physical_fields: Vec<Field> = (0..field_count)
            .map(|index| Field::new(format!("field_{index}"), DataType::Utf8, true))
            .collect();
        let mut logical_fields = physical_fields.clone();
        logical_fields.push(Field::new("optional_new_field", DataType::Utf8, true));
        let struct_schema = |fields: Vec<Field>| {
            Arc::new(Schema::new(vec![Field::new(
                "s",
                DataType::Struct(fields.into()),
                true,
            )]))
        };
        let logical_schema = struct_schema(logical_fields);
        let adapter = DefaultPhysicalExprAdapter::new(
            Arc::clone(&logical_schema),
            struct_schema(physical_fields),
        );

        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("s", 0));
        let key = format!("field_{}", field_count / 2);
        let get_field: Arc<dyn PhysicalExpr> = Arc::new(
            ScalarFunctionExpr::try_new(
                Arc::new(ScalarUDF::from(GetFieldFunc::new())),
                vec![
                    Arc::clone(&column),
                    Arc::new(Literal::new(ScalarValue::from(key.as_str()))),
                ],
                &logical_schema,
                Arc::new(ConfigOptions::default()),
            )
            .unwrap(),
        );

        c.bench_function(
            &format!("schema_rewrite/struct_get_field/{field_count}"),
            |b| {
                b.iter(|| {
                    black_box(adapter.rewrite(black_box(Arc::clone(&get_field))).unwrap())
                })
            },
        );
        c.bench_function(
            &format!("schema_rewrite/struct_column/{field_count}"),
            |b| {
                b.iter(|| {
                    black_box(adapter.rewrite(black_box(Arc::clone(&column))).unwrap())
                })
            },
        );
    }
}

criterion_group!(benches, bench_schema_rewrite, bench_struct_rewrite);
criterion_main!(benches);
