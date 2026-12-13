// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::logical_plan::consumer::{SubstraitConsumer, SubstraitConsumerContext};
use crate::logical_plan::lateral::consume_join_inputs;
use datafusion::logical_expr::LogicalPlan;
use substrait::proto::CrossRel;

pub async fn from_cross_rel(
    consumer: &impl SubstraitConsumer,
    cross: &CrossRel,
    context: &SubstraitConsumerContext,
) -> datafusion::common::Result<LogicalPlan> {
    let (left, right) = consume_join_inputs(
        consumer,
        cross.left.as_deref(),
        cross.right.as_deref(),
        context,
    )
    .await?;

    left.cross_join(right.build()?)?.build()
}
