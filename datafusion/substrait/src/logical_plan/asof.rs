// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::consumer::{SubstraitConsumer, SubstraitConsumerContext};
use super::input::{InputSchema, require_exact_type};
use super::producer::SubstraitProducer;
use datafusion::common::{
    DFSchemaRef, JoinConstraint, Result, substrait_datafusion_err, substrait_err,
};
use datafusion::logical_expr::{
    AsOfJoin, AsOfMatch, Expr, ExprSchemable, LogicalPlan, Operator,
};
use pbjson_types::Any;
use prost::Message;
use substrait::proto::{Expression, ExtensionMultiRel, Rel, rel};

pub(super) const TYPE_URL: &str = "type.googleapis.com/datafusion.substrait.v1.AsOfJoin";

#[derive(Clone, PartialEq, Message)]
struct AsOfJoinRel {
    #[prost(message, optional, tag = "1")]
    left: Option<InputSchema>,
    #[prost(message, optional, tag = "2")]
    right: Option<InputSchema>,
    #[prost(enumeration = "Constraint", tag = "3")]
    constraint: i32,
    #[prost(message, repeated, tag = "4")]
    keys: Vec<Comparison>,
    #[prost(message, optional, tag = "5")]
    match_condition: Option<Comparison>,
    #[prost(message, repeated, tag = "6")]
    bounds: Vec<Comparison>,
}

#[derive(Clone, PartialEq, Message)]
struct Comparison {
    #[prost(message, optional, tag = "1")]
    left: Option<Expression>,
    #[prost(enumeration = "ComparisonOp", tag = "2")]
    op: i32,
    #[prost(message, optional, tag = "3")]
    right: Option<Expression>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
enum Constraint {
    Unspecified = 0,
    On = 1,
    Using = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
enum ComparisonOp {
    Unspecified = 0,
    Eq = 1,
    Lt = 2,
    LtEq = 3,
    Gt = 4,
    GtEq = 5,
}

// The constructor accepts pre-coercion SQL. A transported plan must
// already agree on the type used by the comparison.
fn check_operands(
    left: &Expr,
    left_schema: &DFSchemaRef,
    right: &Expr,
    right_schema: &DFSchemaRef,
) -> Result<()> {
    let left_type = left.get_type(left_schema)?;
    let right_type = right.get_type(right_schema)?;
    if left_type != right_type {
        return substrait_err!(
            "ASOF operands have different types: {left_type} and {right_type}"
        );
    }
    require_exact_type(&left_type)
}

pub(super) fn produce(
    producer: &mut impl SubstraitProducer,
    join: &AsOfJoin,
) -> Result<Box<Rel>> {
    let inputs = vec![
        *producer.handle_plan(&join.left)?,
        *super::lateral::produce_right(producer, join.left.schema(), &join.right)?,
    ];
    let left = join.left.schema();
    let right = join.right.schema();
    let mut comparison = |l: &Expr, op: Operator, r: &Expr| -> Result<Comparison> {
        check_operands(l, left, r, right)?;
        Ok(Comparison {
            left: Some(producer.handle_expr(l, left)?),
            op: match op {
                Operator::Eq => ComparisonOp::Eq,
                Operator::Lt => ComparisonOp::Lt,
                Operator::LtEq => ComparisonOp::LtEq,
                Operator::Gt => ComparisonOp::Gt,
                Operator::GtEq => ComparisonOp::GtEq,
                _ => return substrait_err!("Invalid ASOF comparison {op}"),
            } as i32,
            right: Some(producer.handle_expr(r, right)?),
        })
    };
    let keys = join
        .on
        .iter()
        .map(|(l, r)| comparison(l, Operator::Eq, r))
        .collect::<Result<_>>()?;
    let mut ordered = |m: &AsOfMatch| comparison(&m.left, m.op, &m.right);
    let detail = AsOfJoinRel {
        keys,
        match_condition: Some(ordered(&join.match_condition)?),
        bounds: join.bounds.iter().map(ordered).collect::<Result<_>>()?,
        constraint: match join.join_constraint {
            JoinConstraint::Using => Constraint::Using,
            JoinConstraint::On => Constraint::On,
        } as i32,
        left: Some(InputSchema::from_schema(producer, left)?),
        right: Some(InputSchema::from_schema(producer, right)?),
    };
    Ok(Box::new(Rel {
        rel_type: Some(rel::RelType::ExtensionMulti(ExtensionMultiRel {
            common: None,
            inputs,
            detail: Some(Any {
                type_url: TYPE_URL.into(),
                value: detail.encode_to_vec().into(),
            }),
        })),
    }))
}

pub(super) async fn consume(
    consumer: &impl SubstraitConsumer,
    inputs: &[Rel],
    bytes: &[u8],
    context: &SubstraitConsumerContext,
) -> Result<LogicalPlan> {
    let [left, right] = inputs else {
        return substrait_err!("ASOF join requires exactly two inputs");
    };
    let detail = AsOfJoinRel::decode(bytes)
        .map_err(|e| substrait_datafusion_err!("Invalid ASOF join: {e}"))?;
    let constraint = match detail.constraint() {
        Constraint::Using => JoinConstraint::Using,
        Constraint::On => JoinConstraint::On,
        _ => return substrait_err!("Invalid ASOF join constraint {}", detail.constraint),
    };
    let (Some(left_schema), Some(right_schema), Some(condition)) =
        (detail.left, detail.right, detail.match_condition)
    else {
        return substrait_err!("ASOF join requires input schemas and match condition");
    };
    let left = left_schema.bind(consumer, consumer.consume_rel(left, context).await?)?;
    let right = right_schema.bind(
        consumer,
        super::lateral::consume_right(consumer, left.schema(), right, context).await?,
    )?;
    let operands = async |pair: Comparison| -> Result<(Expr, Expr)> {
        let (Some(l), Some(r)) = (pair.left, pair.right) else {
            return substrait_err!("Missing ASOF comparison operand");
        };
        let l = consumer
            .consume_expression(&l, left.schema(), context)
            .await?;
        let r = consumer
            .consume_expression(&r, right.schema(), context)
            .await?;
        check_operands(&l, left.schema(), &r, right.schema())?;
        Ok((l, r))
    };
    let mut on = Vec::with_capacity(detail.keys.len());
    for pair in detail.keys {
        if pair.op != ComparisonOp::Eq as i32 {
            return substrait_err!("Invalid ASOF equality operator {}", pair.op);
        }
        on.push(operands(pair).await?);
    }
    let ordered = async |pair: Comparison| -> Result<AsOfMatch> {
        let op = match pair.op() {
            ComparisonOp::Lt => Operator::Lt,
            ComparisonOp::LtEq => Operator::LtEq,
            ComparisonOp::Gt => Operator::Gt,
            ComparisonOp::GtEq => Operator::GtEq,
            _ => return substrait_err!("Invalid ordered ASOF operator {}", pair.op),
        };
        let (l, r) = operands(pair).await?;
        Ok(AsOfMatch::new(l, op, r))
    };
    let condition = ordered(condition).await?;
    let mut bounds = Vec::with_capacity(detail.bounds.len());
    for bound in detail.bounds {
        bounds.push(ordered(bound).await?);
    }
    Ok(LogicalPlan::AsOfJoin(
        AsOfJoin::try_new(left, right, on, condition, constraint)?
            .with_bounds(bounds.into())?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::extensions::Extensions;
    use crate::logical_plan::consumer::DefaultSubstraitConsumer;
    use crate::logical_plan::producer::{substrait_field_ref, to_substrait_plan};
    use datafusion::assert_batches_eq;
    use datafusion::prelude::{SessionContext, col};
    use std::sync::Arc;
    use substrait::proto::{Plan, RelCommon, plan_rel, rel_common};

    async fn wire(empty: bool) -> Result<ExtensionMultiRel> {
        let ctx = SessionContext::new();
        let left = ctx
            .sql("SELECT * FROM (VALUES (10,1,3,5,true)) l(ts,k,lo,hi,active)")
            .await?
            .into_optimized_plan()?;
        let right = ctx
            .sql(&format!(
                "SELECT j.v, j.ts, i.ts, i.v, i.k
            FROM (VALUES (7,3,1), (9,2,1), (10,5,1)) i(ts,v,k)
            CROSS JOIN (VALUES (11,4)) j(ts,v) WHERE {empty} = false",
            ))
            .await?
            .into_optimized_plan()?;
        let lo = AsOfMatch::new(col("l.lo"), Operator::LtEq, col("i.v"));
        let hi = AsOfMatch::new(col("l.hi"), Operator::Gt, col("i.v"));
        let join = AsOfJoin::try_new(
            Arc::new(left),
            Arc::new(right),
            vec![(col("l.k"), col("i.k"))],
            AsOfMatch::new(col("l.ts"), Operator::GtEq, col("i.ts")),
            JoinConstraint::On,
        )?
        .with_bounds(Arc::from([lo.clone(), hi, lo]))?;
        let bytes = to_substrait_plan(&LogicalPlan::AsOfJoin(join), &ctx.state())?
            .encode_to_vec();
        let mut plan = Plan::decode(bytes.as_slice()).unwrap();
        let Some(plan_rel::RelType::Root(root)) = plan.relations.remove(0).rel_type
        else {
            panic!()
        };
        let Some(rel::RelType::ExtensionMulti(rel)) = root.input.unwrap().rel_type else {
            panic!()
        };
        Ok(rel)
    }

    #[tokio::test]
    async fn asof_field_positions() -> Result<()> {
        for empty in [false, true] {
            let mut rel = wire(empty).await?;
            let detail = rel.detail.as_ref().unwrap();
            assert_eq!(
                detail.type_url,
                "type.googleapis.com/datafusion.substrait.v1.AsOfJoin"
            );
            assert_eq!(rel.inputs.len(), 2);
            let join = AsOfJoinRel::decode(detail.value.clone()).unwrap();
            let pair = |l, op: i32, r| Comparison {
                left: Some(substrait_field_ref(l).unwrap()),
                op,
                right: Some(substrait_field_ref(r).unwrap()),
            };
            assert_eq!(join.keys, [pair(1, 1, 4)]);
            assert_eq!(join.match_condition, Some(pair(0, 5, 2)));
            assert_eq!(join.bounds, [pair(2, 3, 3), pair(3, 4, 3), pair(2, 3, 3)]);
            let reader = SessionContext::new();
            let state = reader.state();
            let extensions = Extensions::default();
            let consumer = DefaultSubstraitConsumer::new(&extensions, &state);
            let input = consumer
                .consume_extension_multi(&rel, &consumer.root_context())
                .await?;
            let LogicalPlan::AsOfJoin(join) = input else {
                panic!()
            };
            assert_eq!(
                join.right.schema().field_names(),
                ["j.v", "j.ts", "i.ts", "i.v", "i.k"]
            );
            assert_eq!(join.bounds[0].right, col("i.v"));
            rel.common = Some(RelCommon {
                emit_kind: Some(rel_common::EmitKind::Emit(rel_common::Emit {
                    output_mapping: vec![7, 0, 6],
                })),
                ..Default::default()
            });
            let plan = consumer
                .consume_rel(
                    &Rel {
                        rel_type: Some(rel::RelType::ExtensionMulti(rel)),
                    },
                    &consumer.root_context(),
                )
                .await?;
            let batches = reader.execute_logical_plan(plan).await?.collect().await?;
            let row = if empty {
                "|    | 10 |    |"
            } else {
                "| 7  | 10 | 11 |"
            };
            assert_batches_eq!(
                [
                    "+----+----+----+",
                    "| ts | ts | ts |",
                    "+----+----+----+",
                    row,
                    "+----+----+----+"
                ],
                &batches
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn invalid_asof() -> Result<()> {
        let rel = wire(false).await?;
        let reader = SessionContext::new();
        let state = reader.state();
        let extensions = Extensions::default();
        let consumer = DefaultSubstraitConsumer::new(&extensions, &state);
        let reject = async |rel: ExtensionMultiRel, fragment: &str| {
            let error = consumer
                .consume_rel(
                    &Rel {
                        rel_type: Some(rel::RelType::ExtensionMulti(rel)),
                    },
                    &consumer.root_context(),
                )
                .await
                .unwrap_err();
            assert!(error.to_string().contains(fragment), "{error}");
        };
        let mut missing = rel.clone();
        missing.inputs.pop();
        reject(missing, "exactly two inputs").await;
        let mut swapped = rel.clone();
        swapped.inputs.swap(0, 1);
        reject(swapped, "declared type").await;
        let mut malformed = rel.clone();
        malformed.detail.as_mut().unwrap().value = vec![0xff].into();
        reject(malformed, "Invalid ASOF join").await;
        let mutate = |edit: fn(&mut AsOfJoinRel)| {
            let mut other = rel.clone();
            let detail = other.detail.as_mut().unwrap();
            let mut join = AsOfJoinRel::decode(detail.value.clone()).unwrap();
            edit(&mut join);
            detail.value = join.encode_to_vec().into();
            other
        };
        reject(
            mutate(|j| j.constraint = 99),
            "Invalid ASOF join constraint",
        )
        .await;
        reject(mutate(|j| j.match_condition = None), "match condition").await;
        reject(mutate(|j| j.bounds[1].op = 99), "Invalid ordered").await;
        reject(mutate(|j| j.keys[0].right = None), "Missing ASOF").await;
        reject(
            mutate(|j| j.bounds[0].right = Some(substrait_field_ref(5).unwrap())),
            "outside the input",
        )
        .await;
        reject(
            mutate(|j| j.keys[0].left = Some(substrait_field_ref(4).unwrap())),
            "different types",
        )
        .await;
        reject(
            mutate(|j| j.bounds[0].right = Some(substrait_field_ref(0).unwrap())),
            "one right column",
        )
        .await;
        reject(
            mutate(|j| {
                j.right.as_mut().unwrap().qualifiers[0].parts =
                    vec!["public".into(), "i".into()]
            }),
            "position 3",
        )
        .await;
        let mut invalid = rel;
        invalid.common = Some(RelCommon {
            emit_kind: Some(rel_common::EmitKind::Emit(rel_common::Emit {
                output_mapping: vec![-1],
            })),
            ..Default::default()
        });
        reject(invalid, "must be nonnegative").await;
        Ok(())
    }
}
