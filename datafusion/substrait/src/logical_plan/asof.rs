// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::consumer::{
    DEFAULT_TIMEZONE, SubstraitConsumer, SubstraitConsumerContext, column_at,
    from_named_struct_fields,
};
use super::producer::{SubstraitProducer, to_substrait_named_struct};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{
    DFSchemaRef, JoinConstraint, Result, TableReference, not_impl_err,
    substrait_datafusion_err, substrait_err,
};
use datafusion::logical_expr::{
    AsOfJoin, AsOfMatch, Expr, ExprSchemable, LogicalPlan, Operator, Projection,
};
use pbjson_types::Any;
use prost::Message;
use std::sync::Arc;
use substrait::proto::{Expression, ExtensionMultiRel, NamedStruct, Rel, rel};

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

// Substrait projections and aliases preserve positions but can lose both the
// public names and the owners needed to address repeated fields.
#[derive(Clone, PartialEq, Message)]
struct InputSchema {
    #[prost(message, optional, tag = "1")]
    schema: Option<NamedStruct>,
    #[prost(message, repeated, tag = "2")]
    qualifiers: Vec<Qualifier>,
}

#[derive(Clone, PartialEq, Message)]
struct Qualifier {
    #[prost(string, repeated, tag = "1")]
    parts: Vec<String>,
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

// Both the child and its declared schema use the same codec. Comparing the
// decoded copies cannot detect a loss that occurred in both encodings.
fn require_exact_type(data_type: &DataType) -> Result<()> {
    match data_type {
        DataType::Timestamp(_, Some(zone)) if zone.as_ref() != DEFAULT_TIMEZONE => {
            not_impl_err!("Substrait cannot preserve ASOF timestamp zone {zone}")
        }
        DataType::Struct(fields) => fields
            .iter()
            .try_for_each(|f| require_exact_type(f.data_type())),
        DataType::Dictionary(_, value) => require_exact_type(value),
        DataType::List(field) | DataType::LargeList(field) => {
            if field.name() != Field::LIST_FIELD_DEFAULT_NAME || !field.is_nullable() {
                return not_impl_err!(
                    "Substrait cannot preserve ASOF list field {field}"
                );
            }
            require_exact_type(field.data_type())
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return substrait_err!("ASOF map entries must be a struct");
            };
            if *sorted
                || entries.name() != "entries"
                || entries.is_nullable()
                || fields.len() != 2
                || fields[0].name() != "key"
                || fields[0].is_nullable()
                || fields[1].name() != "value"
                || !fields[1].is_nullable()
            {
                return not_impl_err!("Substrait cannot preserve ASOF map {data_type}");
            }
            require_exact_type(entries.data_type())
        }
        _ => Ok(()),
    }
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

impl InputSchema {
    fn from_schema(
        producer: &mut impl SubstraitProducer,
        schema: &DFSchemaRef,
    ) -> Result<Self> {
        let mut qualifiers = Vec::with_capacity(schema.fields().len());
        for (owner, field) in schema.iter() {
            require_exact_type(field.data_type())?;
            qualifiers.push(Qualifier {
                parts: owner.map(TableReference::to_vec).unwrap_or_default(),
            });
        }
        Ok(Self {
            schema: Some(to_substrait_named_struct(producer, schema)?),
            qualifiers,
        })
    }

    fn bind(
        self,
        consumer: &impl SubstraitConsumer,
        input: LogicalPlan,
    ) -> Result<Arc<LogicalPlan>> {
        let schema = self
            .schema
            .ok_or_else(|| substrait_datafusion_err!("Missing ASOF input schema"))?;
        if schema.names.is_empty() {
            return substrait_err!("Missing ASOF input field names");
        }
        let fields = from_named_struct_fields(consumer, &schema)?;
        if fields.len() != input.schema().fields().len()
            || fields.len() != self.qualifiers.len()
        {
            return substrait_err!("ASOF input width does not match its declared schema");
        }
        let mut exprs = Vec::with_capacity(fields.len());
        let mut rename = false;
        for (index, (field, qualifier)) in fields.iter().zip(self.qualifiers).enumerate()
        {
            let owner = match qualifier.parts.as_slice() {
                [] => None,
                [table] => Some(TableReference::bare(table.as_str())),
                [schema, table] => {
                    Some(TableReference::partial(schema.as_str(), table.as_str()))
                }
                [catalog, schema, table] => Some(TableReference::full(
                    catalog.as_str(),
                    schema.as_str(),
                    table.as_str(),
                )),
                _ => {
                    return substrait_err!(
                        "Invalid ASOF input qualifier at position {index}"
                    );
                }
            };
            let (actual_owner, actual) = input.schema().qualified_field(index);
            if actual.data_type() != field.data_type()
                || actual.is_nullable() != field.is_nullable()
            {
                return substrait_err!(
                    "ASOF input field {index} differs from its declared type or nullability: {actual:?}, expected {field:?}"
                );
            }
            let column = Expr::Column(column_at(input.schema(), index)?);
            if owner.as_ref() == actual_owner && field.name() == actual.name() {
                exprs.push(column);
            } else {
                rename = true;
                exprs.push(column.alias_qualified(owner, field.name()));
            }
        }
        let input = Arc::new(input);
        if rename {
            Ok(Arc::new(LogicalPlan::Projection(Projection::try_new(
                exprs, input,
            )?)))
        } else {
            Ok(input)
        }
    }
}

pub(super) fn produce(
    producer: &mut impl SubstraitProducer,
    join: &AsOfJoin,
) -> Result<Box<Rel>> {
    let inputs = vec![
        *producer.handle_plan(&join.left)?,
        *producer.handle_plan(&join.right)?,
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
    let right =
        right_schema.bind(consumer, consumer.consume_rel(right, context).await?)?;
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
