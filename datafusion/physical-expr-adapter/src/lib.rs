// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

#![cfg_attr(test, allow(clippy::needless_pass_by_value))]
#![doc(
    html_logo_url = "https://raw.githubusercontent.com/apache/datafusion/19fe44cf2f30cbdd63d4a4f52c74055163c6cc38/docs/logos/standalone_logo/logo_original.svg",
    html_favicon_url = "https://raw.githubusercontent.com/apache/datafusion/19fe44cf2f30cbdd63d4a4f52c74055163c6cc38/docs/logos/standalone_logo/logo_original.svg"
)]
#![cfg_attr(docsrs, feature(doc_cfg))]

//! Physical expression schema adaptation utilities for DataFusion

#[cfg(feature = "proto")]
pub mod proto;
pub mod rewrite;
pub mod schema_rewriter;

#[cfg(feature = "proto")]
pub use proto::{
    ExprAdapterDecodeCtx, ExprAdapterEncodeCtx, ExtensionExprAdapterFactoryFromProto,
    ProtoDecoderRegistry, expr_adapter_factory_names,
};
pub use schema_rewriter::{
    BatchAdapter, BatchAdapterFactory, DefaultPhysicalExprAdapter,
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory,
    replace_columns_with_literals, replace_columns_with_literals_keeping_metadata,
};
