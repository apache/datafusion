// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Benchmarks for `regexp_replace` across static-pattern and dynamic-pattern
//! paths, literal and capture-group replacements, `Utf8` and `Utf8View`.

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{ArrayRef, StringArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field};
use criterion::{Criterion, criterion_group};
use datafusion_common::ScalarValue;
use datafusion_common::config::ConfigOptions;
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_functions::regex::regexpreplace::RegexpReplaceFunc;
use rand::distr::Alphanumeric;
use rand::prelude::*;

const SIZE: usize = 4096;

fn make_kv_strings(rng: &mut StdRng) -> StringArray {
    let words = ["alpha", "beta", "gamma", "delta", "omega", "sigma"];
    let values: Vec<Option<String>> = (0..SIZE)
        .map(|i| {
            if i % 20 == 0 {
                None
            } else {
                let w1 = words[rng.random_range(0..words.len())];
                let n1: u32 = rng.random_range(100..9999);
                let w2 = words[rng.random_range(0..words.len())];
                let n2: u32 = rng.random_range(100..9999);
                let pad: String = rng
                    .sample_iter(&Alphanumeric)
                    .take(24)
                    .map(char::from)
                    .collect();
                Some(format!("pre/{w1}_{n1}/mid/{w2}_{n2}/{pad}"))
            }
        })
        .collect();
    StringArray::from(values)
}

fn make_sparse_strings(rng: &mut StdRng) -> StringArray {
    let values: Vec<String> = (0..SIZE)
        .map(|_| {
            let mut s: String = rng
                .sample_iter(&Alphanumeric)
                .take(56)
                .map(char::from)
                .collect();
            if rng.random_ratio(1, 20) {
                s.push_str("_NEEDLE_");
            } else {
                s.push_str("_NORMAL_");
            }
            s
        })
        .collect();
    StringArray::from(values)
}

fn make_urls(rng: &mut StdRng) -> StringArray {
    let domains = [
        "example.com",
        "test.org",
        "subdomain.example.org",
        "analytics.service.example.net",
        "news.site.io",
        "docs.apache-datafusion.org",
    ];
    let values: Vec<Option<String>> = (0..SIZE)
        .map(|i| {
            if i % 32 == 0 {
                None
            } else if rng.random_ratio(1, 10) {
                Some("not-a-valid-url-entry-without-scheme".to_string())
            } else {
                let scheme = if rng.random_bool(0.7) {
                    "https"
                } else {
                    "http"
                };
                let www = if rng.random_bool(0.5) { "www." } else { "" };
                let domain = domains[rng.random_range(0..domains.len())];
                let path: String = rng
                    .sample_iter(&Alphanumeric)
                    .take(32)
                    .map(char::from)
                    .collect();
                Some(format!("{scheme}://{www}{domain}/{path}?q=1"))
            }
        })
        .collect();
    StringArray::from(values)
}

fn scalar_for(dt: &DataType, val: &str) -> ColumnarValue {
    let s = Some(val.to_string());
    ColumnarValue::Scalar(match dt {
        DataType::Utf8 => ScalarValue::Utf8(s),
        DataType::LargeUtf8 => ScalarValue::LargeUtf8(s),
        DataType::Utf8View => ScalarValue::Utf8View(s),
        other => panic!("unexpected data type: {other:?}"),
    })
}

fn run_udf(c: &mut Criterion, name: &str, args: &[ColumnarValue]) {
    let func = RegexpReplaceFunc::new();
    let arg_fields: Vec<_> = args
        .iter()
        .enumerate()
        .map(|(idx, arg)| Field::new(format!("arg_{idx}"), arg.data_type(), true).into())
        .collect();
    let return_field = Arc::new(Field::new("f", args[0].data_type(), true));
    let config_options = Arc::new(ConfigOptions::default());

    c.bench_function(name, |b| {
        b.iter(|| {
            black_box(
                func.invoke_with_args(ScalarFunctionArgs {
                    args: args.to_vec(),
                    arg_fields: arg_fields.clone(),
                    number_rows: SIZE,
                    return_field: Arc::clone(&return_field),
                    config_options: Arc::clone(&config_options),
                })
                .expect("regexp_replace should succeed"),
            )
        })
    });
}

fn criterion_benchmark(c: &mut Criterion) {
    let mut rng = StdRng::seed_from_u64(0);
    let kv_utf8 = Arc::new(make_kv_strings(&mut rng)) as ArrayRef;
    let kv_view = cast(&kv_utf8, &DataType::Utf8View).unwrap();

    let sparse_utf8 = Arc::new(make_sparse_strings(&mut rng)) as ArrayRef;
    let sparse_view = cast(&sparse_utf8, &DataType::Utf8View).unwrap();

    let urls_utf8 = Arc::new(make_urls(&mut rng)) as ArrayRef;
    let urls_view = cast(&urls_utf8, &DataType::Utf8View).unwrap();

    for (label, kv, sparse, urls) in [
        ("utf8", &kv_utf8, &sparse_utf8, &urls_utf8),
        ("utf8view", &kv_view, &sparse_view, &urls_view),
    ] {
        let dt = kv.data_type();

        // Static path: literal replacement, single match
        run_udf(
            c,
            &format!("regexp_replace_static_literal_single_{label}"),
            &[
                ColumnarValue::Array(Arc::clone(kv)),
                scalar_for(dt, "[0-9]+"),
                scalar_for(dt, "NUM"),
            ],
        );

        // Static path: literal replacement, global ('g')
        run_udf(
            c,
            &format!("regexp_replace_static_literal_global_{label}"),
            &[
                ColumnarValue::Array(Arc::clone(kv)),
                scalar_for(dt, "[0-9]+"),
                scalar_for(dt, "NUM"),
                scalar_for(dt, "g"),
            ],
        );

        // Static path: capture group replacement, single match
        run_udf(
            c,
            &format!("regexp_replace_static_capture_single_{label}"),
            &[
                ColumnarValue::Array(Arc::clone(kv)),
                scalar_for(dt, r"([a-z]+)_([0-9]+)"),
                scalar_for(dt, r"\2-\1"),
            ],
        );

        // Static path: capture group replacement, global ('g')
        run_udf(
            c,
            &format!("regexp_replace_static_capture_global_{label}"),
            &[
                ColumnarValue::Array(Arc::clone(kv)),
                scalar_for(dt, r"([a-z]+)_([0-9]+)"),
                scalar_for(dt, r"\2-\1"),
                scalar_for(dt, "g"),
            ],
        );

        // Static path: short_re anchored URL extraction (ClickBench Q28 shape)
        run_udf(
            c,
            &format!("regexp_replace_static_short_re_urls_{label}"),
            &[
                ColumnarValue::Array(Arc::clone(urls)),
                scalar_for(dt, r"^https?://(?:www\.)?([^/]+)/.*$"),
                scalar_for(dt, r"\1"),
            ],
        );

        // Static path: 0% match rate
        run_udf(
            c,
            &format!("regexp_replace_static_no_match_{label}"),
            &[
                ColumnarValue::Array(Arc::clone(sparse)),
                scalar_for(dt, "NEVER_MATCHES_ANYTHING"),
                scalar_for(dt, "X"),
            ],
        );

        // Static path: ~5% random match rate (poorly predicted)
        run_udf(
            c,
            &format!("regexp_replace_static_sparse_match_{label}"),
            &[
                ColumnarValue::Array(Arc::clone(sparse)),
                scalar_for(dt, "_NEEDLE_"),
                scalar_for(dt, "_FOUND_"),
            ],
        );
    }

    // Dynamic path: capture group replacements + flags array
    let pattern_choices = [r"([a-z]+)_([0-9]+)", r"pre/([a-z]+)", r"([0-9]+)"];
    let rep_choices = [r"\2-\1", r"[\1]", r"NUM"];
    let flag_choices = [Some("g"), Some("i"), Some(""), None];
    let dyn_patterns_utf8 = Arc::new(StringArray::from(
        (0..SIZE)
            .map(|i| pattern_choices[i % pattern_choices.len()])
            .collect::<Vec<_>>(),
    )) as ArrayRef;
    let dyn_reps_utf8 = Arc::new(StringArray::from(
        (0..SIZE)
            .map(|i| rep_choices[i % rep_choices.len()])
            .collect::<Vec<_>>(),
    )) as ArrayRef;
    let dyn_flags_utf8 = Arc::new(StringArray::from(
        (0..SIZE)
            .map(|i| flag_choices[i % flag_choices.len()])
            .collect::<Vec<_>>(),
    )) as ArrayRef;

    run_udf(
        c,
        "regexp_replace_dynamic_capture_utf8",
        &[
            ColumnarValue::Array(Arc::clone(&kv_utf8)),
            ColumnarValue::Array(Arc::clone(&dyn_patterns_utf8)),
            ColumnarValue::Array(Arc::clone(&dyn_reps_utf8)),
            ColumnarValue::Array(Arc::clone(&dyn_flags_utf8)),
        ],
    );

    run_udf(
        c,
        "regexp_replace_dynamic_capture_utf8view",
        &[
            ColumnarValue::Array(Arc::clone(&kv_view)),
            ColumnarValue::Array(cast(&dyn_patterns_utf8, &DataType::Utf8View).unwrap()),
            ColumnarValue::Array(cast(&dyn_reps_utf8, &DataType::Utf8View).unwrap()),
            ColumnarValue::Array(cast(&dyn_flags_utf8, &DataType::Utf8View).unwrap()),
        ],
    );
}

criterion_group!(benches, criterion_benchmark);
