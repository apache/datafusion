// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::logical_plan::producer::SubstraitProducer;
use datafusion::logical_expr::Union;
use datafusion::logical_expr::set_operation::{SetOperation, SetOperationKind};
use substrait::proto::rel::RelType;
use substrait::proto::{Rel, SetRel, set_rel};

pub fn from_union(
    producer: &mut impl SubstraitProducer,
    union: &Union,
) -> datafusion::common::Result<Box<Rel>> {
    let input_rels = union
        .inputs
        .iter()
        .map(|input| producer.handle_plan(input.as_ref()))
        .collect::<datafusion::common::Result<Vec<_>>>()?
        .into_iter()
        .map(|ptr| *ptr)
        .collect();
    Ok(Box::new(Rel {
        rel_type: Some(RelType::Set(SetRel {
            common: None,
            inputs: input_rels,
            op: set_rel::SetOp::UnionAll as i32, // UNION DISTINCT gets translated to AGGREGATION + UNION ALL
            advanced_extension: None,
        })),
    }))
}

pub(crate) fn from_set_operation(
    producer: &mut impl SubstraitProducer,
    set: &SetOperation,
    time_zone: Option<&str>,
) -> datafusion::common::Result<Box<Rel>> {
    let (left, right) = set.sides();
    let native = left
        .schema()
        .fields()
        .iter()
        .zip(right.schema().fields())
        .all(|(l, r)| {
            l.data_type() == r.data_type()
                && (set.kind() != SetOperationKind::IntersectAll
                    || !l.is_nullable()
                    || r.is_nullable())
        });
    // A native SetRel requires the same input types and tightens the
    // intersection's output nullability. DataFusion's SQL schema can differ.
    if !native {
        return producer.handle_plan(&set.lower(time_zone)?);
    }
    let op = match set.kind() {
        SetOperationKind::IntersectAll
        | SetOperationKind::IntersectAllWithRequiredFields => {
            set_rel::SetOp::IntersectionMultisetAll
        }
        SetOperationKind::ExceptAll => set_rel::SetOp::MinusPrimaryAll,
    };
    Ok(Box::new(Rel {
        rel_type: Some(RelType::Set(SetRel {
            common: None,
            inputs: vec![*producer.handle_plan(left)?, *producer.handle_plan(right)?],
            op: op as i32,
            advanced_extension: None,
        })),
    }))
}
