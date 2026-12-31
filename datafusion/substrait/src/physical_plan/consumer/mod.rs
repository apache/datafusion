// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Consume Substrait plans into DataFusion [`ExecutionPlan`]s.
//!
//! [`ExecutionPlan`]: datafusion::physical_plan::ExecutionPlan
//!
//! P0 maps Read / Filter / Project / Fetch / Sort directly onto physical
//! operators. Later phases add joins and analytic operators using the same
//! recursive `Rel -> ExecutionPlan` path.
//!
//! Implement [`SubstraitConsumer`] to customize relation or expression
//! conversion, then call [`from_substrait_plan_with_consumer`].

mod plan;
mod rel;
mod substrait_consumer;

pub use plan::*;
pub use rel::*;
pub use substrait_consumer::*;
