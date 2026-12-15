// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

mod asof;
pub mod consumer;
mod expansion;
mod input;
mod lateral;
mod materialized_cte;
pub mod producer;

const SCALAR_OCCURRENCE_TYPE: &str =
    "type.googleapis.com/datafusion.substrait.v1.ScalarOccurrence";

#[derive(Clone, PartialEq, prost::Message)]
struct ScalarOccurrence {
    #[prost(uint64, optional, tag = "1")]
    id: Option<u64>,
    #[prost(string, tag = "2")]
    alias: String,
}

const IMPLICIT_GROUP_EXPRS_TYPE: &str =
    "type.googleapis.com/datafusion.substrait.v1.ImplicitGroupExprs";

#[derive(Clone, PartialEq, prost::Message)]
struct ImplicitGroupExprs {
    #[prost(uint64, tag = "1")]
    count: u64,
}
