// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use datafusion::common::{not_impl_err, substrait_datafusion_err};
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use substrait::proto::expression::RexType;
use substrait::proto::fetch_rel::{CountMode, OffsetMode};
use substrait::proto::{Expression, FetchRel};

use crate::physical_plan::consumer::{SubstraitConsumer, SubstraitConsumerContext};

/// Convert a Substrait [`FetchRel`] into a [`GlobalLimitExec`].
pub async fn from_fetch_rel(
    consumer: &impl SubstraitConsumer,
    fetch: &FetchRel,
    context: &SubstraitConsumerContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input = consumer
        .consume_input(fetch.input.as_deref(), "Fetch", context)
        .await?;
    let skip = match &fetch.offset_mode {
        #[expect(deprecated)]
        Some(OffsetMode::Offset(offset)) => usize_from_i64(*offset, "Fetch offset")?,
        Some(OffsetMode::OffsetExpr(expr)) => {
            usize_from_i64(literal_i64(expr)?, "Fetch offset")?
        }
        None => 0,
    };
    let fetch_count = match &fetch.count_mode {
        #[expect(deprecated)]
        Some(CountMode::Count(count)) if *count < 0 => None,
        #[expect(deprecated)]
        Some(CountMode::Count(count)) => Some(usize_from_i64(*count, "Fetch count")?),
        Some(CountMode::CountExpr(expr)) => {
            let count = literal_i64(expr)?;
            if count < 0 {
                None
            } else {
                Some(usize_from_i64(count, "Fetch count")?)
            }
        }
        None => None,
    };

    let input = if input.output_partitioning().partition_count() > 1 {
        Arc::new(CoalescePartitionsExec::new(input)) as Arc<dyn ExecutionPlan>
    } else {
        input
    };
    Ok(Arc::new(GlobalLimitExec::new(input, skip, fetch_count)))
}

fn usize_from_i64(value: i64, label: &str) -> Result<usize> {
    usize::try_from(value)
        .map_err(|_| substrait_datafusion_err!("{label} must be non-negative"))
}

fn literal_i64(expr: &Expression) -> Result<i64> {
    match expr.rex_type.as_ref() {
        Some(RexType::Literal(lit)) => match lit.literal_type.as_ref() {
            Some(substrait::proto::expression::literal::LiteralType::I8(v)) => {
                Ok(*v as i64)
            }
            Some(substrait::proto::expression::literal::LiteralType::I16(v)) => {
                Ok(*v as i64)
            }
            Some(substrait::proto::expression::literal::LiteralType::I32(v)) => {
                Ok(*v as i64)
            }
            Some(substrait::proto::expression::literal::LiteralType::I64(v)) => Ok(*v),
            _ => not_impl_err!(
                "Fetch offset/count expressions must be integer literals in P0"
            ),
        },
        _ => {
            not_impl_err!("Fetch offset/count expressions must be integer literals in P0")
        }
    }
}
