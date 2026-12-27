// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;

#[test]
fn test_type_coercion_logical_op() -> Result<()> {
    test_coercion_binary_rule!(
        DataType::Boolean,
        DataType::Boolean,
        Operator::And,
        DataType::Boolean
    );

    test_coercion_binary_rule!(
        DataType::Boolean,
        DataType::Boolean,
        Operator::Or,
        DataType::Boolean
    );
    test_coercion_binary_rule!(
        DataType::Boolean,
        DataType::Null,
        Operator::And,
        DataType::Boolean
    );
    test_coercion_binary_rule!(
        DataType::Boolean,
        DataType::Null,
        Operator::Or,
        DataType::Boolean
    );
    test_coercion_binary_rule!(
        DataType::Null,
        DataType::Null,
        Operator::Or,
        DataType::Boolean
    );
    test_coercion_binary_rule!(
        DataType::Null,
        DataType::Null,
        Operator::And,
        DataType::Boolean
    );
    test_coercion_binary_rule!(
        DataType::Null,
        DataType::Boolean,
        Operator::And,
        DataType::Boolean
    );
    test_coercion_binary_rule!(
        DataType::Null,
        DataType::Boolean,
        Operator::Or,
        DataType::Boolean
    );
    Ok(())
}

fn struct_with_child(child: DataType, metadata: &[(&str, &str)]) -> DataType {
    let metadata: Metadata = metadata.iter().copied().collect();
    DataType::Struct(Fields::from(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", child, true).with_metadata(metadata),
    ]))
}

fn child_metadata(data_type: &DataType) -> &Metadata {
    let DataType::Struct(fields) = data_type else {
        panic!("expected struct, got {data_type}");
    };
    fields[1].metadata()
}

#[test]
fn test_struct_coercion_keeps_metadata_of_children_null_in_every_input() -> Result<()> {
    let single = struct_with_child(DataType::Null, &[("k", "v")]);
    let coerced = try_type_union_resolution_with_struct(std::slice::from_ref(&single))?;
    assert_eq!(coerced, vec![single]);

    let first = struct_with_child(
        DataType::Null,
        &[
            ("k", "first"),
            ("only_first", "1"),
            (EXTENSION_TYPE_NAME_KEY, "example.first"),
        ],
    );
    let second = struct_with_child(
        DataType::Null,
        &[
            ("k", "second"),
            ("only_second", "2"),
            (EXTENSION_TYPE_NAME_KEY, "example.second"),
            (EXTENSION_TYPE_METADATA_KEY, "{}"),
        ],
    );
    let coerced = try_type_union_resolution_with_struct(&[first, second])?;
    assert_eq!(
        child_metadata(&coerced[0]),
        &Metadata::new()
            .with("k", "first")
            .with("only_first", "1")
            .with("only_second", "2")
            .with(EXTENSION_TYPE_NAME_KEY, "example.first")
    );
    Ok(())
}

#[test]
fn test_struct_coercion_prefers_typed_child_metadata_over_null_children() -> Result<()> {
    let null_child = struct_with_child(DataType::Null, &[("k", "null")]);
    for typed_child in [
        struct_with_child(DataType::Int64, &[("k", "typed")]),
        struct_with_child(DataType::Int64, &[]),
    ] {
        for inputs in [
            [null_child.clone(), typed_child.clone()],
            [typed_child.clone(), null_child.clone()],
        ] {
            let coerced = try_type_union_resolution_with_struct(&inputs)?;
            assert_eq!(coerced[0], typed_child);
        }
    }
    Ok(())
}

#[test]
fn test_struct_coercion_drops_parent_extension_when_children_change() -> Result<()> {
    let extension = Metadata::new().with(EXTENSION_TYPE_NAME_KEY, "example.leaf");
    let leaf = Field::new("leaf", DataType::Int64, true).with_metadata(extension.clone());
    let sibling = leaf.clone().with_name("sibling");
    let first = struct_with_child(
        DataType::Struct(vec![leaf.clone(), sibling.clone()].into()),
        &[],
    );
    let parent = [
        (EXTENSION_TYPE_NAME_KEY, "example.parent"),
        (EXTENSION_TYPE_METADATA_KEY, "{}"),
    ];
    let with_leaf = |field| vec![field, sibling.clone()];
    for fields in [
        with_leaf(leaf.clone().with_data_type(DataType::Int32)),
        with_leaf(leaf.clone().with_nullable(false)),
        vec![sibling.clone(), leaf.clone()],
        with_leaf(leaf.clone().with_metadata(Metadata::new())),
        with_leaf(leaf.with_metadata(extension.with(EXTENSION_TYPE_METADATA_KEY, "{}"))),
    ] {
        let second = struct_with_child(DataType::Struct(fields.into()), &parent);
        let coerced = try_type_union_resolution_with_struct(&[first.clone(), second])?;
        assert_eq!(coerced[0], first);
    }
    Ok(())
}
