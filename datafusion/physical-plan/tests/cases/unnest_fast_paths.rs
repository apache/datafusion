// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryViewArray, DictionaryArray, FixedSizeListArray,
    Float64Array, Int32Array, Int64Array, LargeListArray, LargeListViewArray, ListArray,
    ListViewArray, StringArray, StringViewArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field, Int32Type, Int64Type, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion_common::{NullHandling, Result, UnnestOptions};
use datafusion_execution::{TaskContext, config::SessionConfig};
use datafusion_physical_plan::test::TestMemoryExec;
use datafusion_physical_plan::unnest::{ListUnnest, UnnestExec};
use datafusion_physical_plan::{ExecutionPlan, collect};

async fn run_unnest(
    batch: RecordBatch,
    list_cols: Vec<ListUnnest>,
    output_schema: SchemaRef,
    options: UnnestOptions,
    batch_size: usize,
) -> Result<Vec<RecordBatch>> {
    let source =
        TestMemoryExec::try_new_exec(&[vec![batch.clone()]], batch.schema(), None)?;
    let plan: Arc<dyn ExecutionPlan> = Arc::new(UnnestExec::new(
        source,
        list_cols,
        vec![],
        output_schema,
        options,
    )?);
    let ctx = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(batch_size)),
    );
    collect(plan, ctx).await
}

#[tokio::test]
async fn test_unnest_sliced_contiguous_and_nullable_list_types() -> Result<()> {
    let elem = Arc::new(Field::new_list_field(DataType::Int32, true));

    // Sliced non-zero offset ListArray, LargeListArray, FixedSizeListArray, ListView, LargeListView
    let list = ListArray::new(
        Arc::clone(&elem),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 5, 5, 8])),
        Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50, 60, 70, 80])),
        None,
    )
    .slice(1, 3);
    let large_list = LargeListArray::new(
        Arc::clone(&elem),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i64, 2, 5, 5, 8])),
        Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50, 60, 70, 80])),
        None,
    )
    .slice(1, 3);
    let fixed_list = FixedSizeListArray::new(
        Arc::clone(&elem),
        2,
        Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6, 7, 8])),
        None,
    )
    .slice(1, 3);
    let list_view = ListViewArray::new(
        Arc::clone(&elem),
        ScalarBuffer::from(vec![4i32, 0, 2, 1]),
        ScalarBuffer::from(vec![2i32, 3, 0, 2]),
        Arc::new(Int32Array::from(vec![100, 101, 102, 103, 104, 105])),
        None,
    )
    .slice(1, 3);
    let large_list_view = LargeListViewArray::new(
        Arc::clone(&elem),
        ScalarBuffer::from(vec![3i64, 1, 0, 2]),
        ScalarBuffer::from(vec![1i64, 2, 3, 0]),
        Arc::new(Int32Array::from(vec![200, 201, 202, 203, 204])),
        Some(NullBuffer::from(vec![true, false, true, true])),
    )
    .slice(1, 3);

    let cases: Vec<(ArrayRef, Vec<Option<i32>>)> = vec![
        (
            Arc::new(list),
            vec![Some(30), Some(40), Some(50), Some(60), Some(70), Some(80)],
        ),
        (
            Arc::new(large_list),
            vec![Some(30), Some(40), Some(50), Some(60), Some(70), Some(80)],
        ),
        (
            Arc::new(fixed_list),
            vec![Some(3), Some(4), Some(5), Some(6), Some(7), Some(8)],
        ),
        (
            Arc::new(list_view),
            vec![Some(100), Some(101), Some(102), Some(101), Some(102)],
        ),
        (
            Arc::new(large_list_view),
            vec![None, Some(200), Some(201), Some(202)],
        ),
    ];

    let out_schema = Arc::new(Schema::new(vec![Field::new("l", DataType::Int32, true)]));
    for (arr, expected) in cases {
        let in_schema = Arc::new(Schema::new(vec![Field::new(
            "l",
            arr.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(in_schema, vec![arr])?;
        let batches = run_unnest(
            batch,
            vec![ListUnnest {
                index_in_input_schema: 0,
                depth: 1,
            }],
            Arc::clone(&out_schema),
            UnnestOptions::default(),
            2,
        )
        .await?;
        let actual: Vec<Option<i32>> = batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int32Type>().iter())
            .collect();
        assert_eq!(actual, expected);
    }

    // NULL list carrying non-empty hidden underlying slice must not leak hidden values
    let hidden_null_list = ListArray::new(
        Arc::clone(&elem),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 4, 6])),
        Arc::new(Int32Array::from(vec![1, 2, 999, 888, 3, 4])),
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let in_schema = Arc::new(Schema::new(vec![Field::new(
        "l",
        hidden_null_list.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(in_schema, vec![Arc::new(hidden_null_list)])?;
    for (mode, expected) in [
        (
            NullHandling::Preserve,
            vec![Some(1), Some(2), None, Some(3), Some(4)],
        ),
        (NullHandling::Drop, vec![Some(1), Some(2), Some(3), Some(4)]),
    ] {
        let batches = run_unnest(
            batch.clone(),
            vec![ListUnnest {
                index_in_input_schema: 0,
                depth: 1,
            }],
            Arc::clone(&out_schema),
            UnnestOptions::new().with_null_handling(mode),
            8,
        )
        .await?;
        let actual: Vec<Option<i32>> = batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int32Type>().iter())
            .collect();
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[tokio::test]
async fn test_unnest_empty_dict_views_float_bits_and_identity_repeat() -> Result<()> {
    // 1. Empty batch
    let f_i64 = Arc::new(Field::new_list_field(DataType::Int64, true));
    let empty_list = ListArray::new(
        Arc::clone(&f_i64),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32])),
        Arc::new(Int64Array::from(Vec::<i64>::new())),
        None,
    );
    let empty_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "l",
            empty_list.data_type().clone(),
            true,
        )])),
        vec![Arc::new(empty_list)],
    )?;
    let empty_out = run_unnest(
        empty_batch,
        vec![ListUnnest {
            index_in_input_schema: 0,
            depth: 1,
        }],
        Arc::new(Schema::new(vec![Field::new("l", DataType::Int64, true)])),
        UnnestOptions::default(),
        8,
    )
    .await?;
    assert!(empty_out.is_empty());

    // 2. Sliced List<Dictionary<Int32, Utf8>>
    let dict = DictionaryArray::try_new(
        Int32Array::from(vec![Some(0), Some(1), None, Some(2), Some(1)]),
        Arc::new(StringArray::from(vec!["a", "b", "c"])),
    )?;
    let dict_field = Arc::new(Field::new_list_field(dict.data_type().clone(), true));
    let dict_list = ListArray::new(
        Arc::clone(&dict_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 4, 5])),
        Arc::new(dict),
        None,
    )
    .slice(1, 2);
    let dict_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "d",
            dict_list.data_type().clone(),
            true,
        )])),
        vec![Arc::new(dict_list)],
    )?;
    let dict_out = run_unnest(
        dict_batch,
        vec![ListUnnest {
            index_in_input_schema: 0,
            depth: 1,
        }],
        Arc::new(Schema::new(vec![Field::new(
            "d",
            dict_field.data_type().clone(),
            true,
        )])),
        UnnestOptions::default(),
        8,
    )
    .await?;
    let dict_arr = dict_out[0]
        .column(0)
        .as_dictionary::<Int32Type>()
        .downcast_dict::<StringArray>()
        .unwrap();
    let actual_dict: Vec<Option<&str>> = dict_arr.into_iter().collect();
    assert_eq!(actual_dict, vec![None, Some("c"), Some("b")]);

    // 3. Sliced List<Utf8View> and List<BinaryView> (inline + out-of-line >12B)
    let sv = StringViewArray::from(vec![
        Some("tiny"),
        Some("out_of_line_string_longer_than_twelve_bytes_a"),
        None,
        Some("out_of_line_string_longer_than_twelve_bytes_b"),
    ]);
    let sv_field = Arc::new(Field::new_list_field(DataType::Utf8View, true));
    let sv_list = ListArray::new(
        Arc::clone(&sv_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 3, 4])),
        Arc::new(sv),
        None,
    )
    .slice(1, 2);
    let sv_out = run_unnest(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "s",
                sv_list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(sv_list)],
        )?,
        vec![ListUnnest {
            index_in_input_schema: 0,
            depth: 1,
        }],
        Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, true)])),
        UnnestOptions::default(),
        8,
    )
    .await?;
    let actual_sv: Vec<Option<&str>> =
        sv_out[0].column(0).as_string_view().iter().collect();
    assert_eq!(
        actual_sv,
        vec![
            Some("out_of_line_string_longer_than_twelve_bytes_a"),
            None,
            Some("out_of_line_string_longer_than_twelve_bytes_b"),
        ]
    );

    let bv = BinaryViewArray::from(vec![
        Some(b"ok".as_slice()),
        Some(b"binary_view_payload_longer_than_twelve_bytes".as_slice()),
    ]);
    let bv_field = Arc::new(Field::new_list_field(DataType::BinaryView, true));
    let bv_list = ListArray::new(
        Arc::clone(&bv_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2])),
        Arc::new(bv),
        None,
    );
    let bv_out = run_unnest(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "b",
                bv_list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(bv_list)],
        )?,
        vec![ListUnnest {
            index_in_input_schema: 0,
            depth: 1,
        }],
        Arc::new(Schema::new(vec![Field::new(
            "b",
            DataType::BinaryView,
            true,
        )])),
        UnnestOptions::default(),
        8,
    )
    .await?;
    let actual_bv: Vec<Option<&[u8]>> =
        bv_out[0].column(0).as_binary_view().iter().collect();
    assert_eq!(
        actual_bv,
        vec![
            Some(b"ok".as_slice()),
            Some(b"binary_view_payload_longer_than_twelve_bytes".as_slice()),
        ]
    );

    // 4. Float64 NaN, -0.0, +0.0 bit-exact preservation + identity repeat (every list len == 1)
    let f64_vals = vec![f64::NAN, -0.0, 0.0, f64::NEG_INFINITY];
    let f64_field = Arc::new(Field::new_list_field(DataType::Float64, true));
    let f64_list = ListArray::new(
        Arc::clone(&f64_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2, 3, 4])),
        Arc::new(Float64Array::from(f64_vals.clone())),
        None,
    );
    let id_col = Int64Array::from(vec![10, 20, 30, 40]);
    let f64_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("f", f64_list.data_type().clone(), true),
        ])),
        vec![Arc::new(id_col), Arc::new(f64_list)],
    )?;
    let f64_out = run_unnest(
        f64_batch,
        vec![ListUnnest {
            index_in_input_schema: 1,
            depth: 1,
        }],
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("f", DataType::Float64, true),
        ])),
        UnnestOptions::default(),
        8,
    )
    .await?;
    let ids: Vec<i64> = f64_out[0]
        .column(0)
        .as_primitive::<Int64Type>()
        .values()
        .to_vec();
    assert_eq!(ids, vec![10, 20, 30, 40]);
    let actual_bits: Vec<u64> = f64_out[0]
        .column(1)
        .as_primitive::<arrow::datatypes::Float64Type>()
        .values()
        .iter()
        .map(|v| v.to_bits())
        .collect();
    let expected_bits: Vec<u64> = f64_vals.iter().map(|v| v.to_bits()).collect();
    assert_eq!(actual_bits, expected_bits);

    Ok(())
}
