// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::TableProvider;
use datafusion::common::{DFSchema, TableReference, not_impl_err, substrait_err};
use datafusion::execution::{FunctionRegistry, SessionState};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use substrait::proto::{
    AggregateRel, ConsistentPartitionWindowRel, CrossRel, ExchangeRel, ExtensionLeafRel,
    ExtensionMultiRel, ExtensionSingleRel, FetchRel, FilterRel, HashJoinRel, JoinRel,
    MergeJoinRel, NestedLoopJoinRel, ProjectRel, ReadRel, Rel, SetRel, SortRel,
};

use super::rel::{
    from_fetch_rel, from_filter_rel, from_project_rel, from_read_rel, from_sort_rel,
    from_substrait_rel_with_consumer,
};
use crate::extensions::Extensions;
use crate::logical_plan::consumer::{
    DefaultSubstraitConsumer as DefaultLogicalSubstraitConsumer,
    SubstraitConsumer as LogicalSubstraitConsumer,
};

pub use crate::logical_plan::consumer::SubstraitConsumerContext;

/// Consume Substrait plans into DataFusion [`ExecutionPlan`]s.
///
/// Implement this trait to customize relation or expression conversion.
/// Default methods map the currently supported relations onto physical
/// operators. Override a `consume_*` method to replace one relation, or
/// override [`Self::consume_rel`] to take over dispatch.
///
/// Expressions are decoded with the logical expression consumer and then
/// lowered with [`SessionState::create_physical_expr`]. Override
/// [`Self::consume_expression`] to change that path.
///
/// [`ExecutionPlan`]: datafusion::physical_plan::ExecutionPlan
///
/// # Example
///
/// ```
/// # use async_trait::async_trait;
/// # use datafusion::catalog::TableProvider;
/// # use datafusion::common::{DFSchema, TableReference};
/// # use datafusion::error::Result;
/// # use datafusion::execution::SessionState;
/// # use datafusion::physical_plan::ExecutionPlan;
/// # use datafusion_substrait::extensions::Extensions;
/// # use datafusion_substrait::physical_plan::consumer::{
/// #     from_filter_rel, SubstraitConsumer, SubstraitConsumerContext,
/// # };
/// # use std::sync::Arc;
/// # use substrait::proto::FilterRel;
/// struct CustomPhysicalConsumer<'a> {
///     extensions: &'a Extensions,
///     state: &'a SessionState,
/// }
///
/// #[async_trait]
/// impl SubstraitConsumer for CustomPhysicalConsumer<'_> {
///     async fn resolve_table_ref(
///         &self,
///         table_ref: &TableReference,
///     ) -> Result<Option<Arc<dyn TableProvider>>> {
///         let table = table_ref.table().to_string();
///         let schema = self.state.schema_for_ref(table_ref.clone())?;
///         schema.table(&table).await
///     }
///
///     fn get_extensions(&self) -> &Extensions {
///         self.extensions
///     }
///
///     fn session_state(&self) -> &SessionState {
///         self.state
///     }
///
///     async fn consume_filter(
///         &self,
///         rel: &FilterRel,
///         context: &SubstraitConsumerContext,
///     ) -> Result<Arc<dyn ExecutionPlan>> {
///         from_filter_rel(self, rel, context).await
///     }
/// }
/// ```
#[async_trait]
pub trait SubstraitConsumer: Send + Sync + Sized {
    /// Resolve a `NamedTable` reference to a [`TableProvider`].
    async fn resolve_table_ref(
        &self,
        table_ref: &TableReference,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>>;

    /// Function and type extensions declared on the Substrait plan.
    fn get_extensions(&self) -> &Extensions;

    /// Session used to scan tables and lower logical expressions.
    fn session_state(&self) -> &SessionState;

    /// Function registry used while decoding expressions.
    fn get_function_registry(&self) -> &impl FunctionRegistry {
        self.session_state()
    }

    /// Convert any [`Rel`] by dispatching to the matching `consume_*` method.
    async fn consume_rel(
        &self,
        rel: &Rel,
        context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        from_substrait_rel_with_consumer(self, rel, context).await
    }

    async fn consume_read(
        &self,
        rel: &ReadRel,
        context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        from_read_rel(self, rel, context).await
    }

    async fn consume_filter(
        &self,
        rel: &FilterRel,
        context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        from_filter_rel(self, rel, context).await
    }

    async fn consume_fetch(
        &self,
        rel: &FetchRel,
        context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        from_fetch_rel(self, rel, context).await
    }

    async fn consume_sort(
        &self,
        rel: &SortRel,
        context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        from_sort_rel(self, rel, context).await
    }

    async fn consume_project(
        &self,
        rel: &ProjectRel,
        context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        from_project_rel(self, rel, context).await
    }

    async fn consume_aggregate(
        &self,
        _rel: &AggregateRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("AggregateRel is not supported yet")
    }

    async fn consume_join(
        &self,
        _rel: &JoinRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("JoinRel is not supported yet")
    }

    async fn consume_hash_join(
        &self,
        _rel: &HashJoinRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("HashJoinRel is not supported yet")
    }

    async fn consume_merge_join(
        &self,
        _rel: &MergeJoinRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("MergeJoinRel is not supported yet")
    }

    async fn consume_nested_loop_join(
        &self,
        _rel: &NestedLoopJoinRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("NestedLoopJoinRel is not supported yet")
    }

    async fn consume_set(
        &self,
        _rel: &SetRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("SetRel is not supported yet")
    }

    async fn consume_cross(
        &self,
        _rel: &CrossRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("CrossRel is not supported yet")
    }

    async fn consume_consistent_partition_window(
        &self,
        _rel: &ConsistentPartitionWindowRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("ConsistentPartitionWindowRel is not supported yet")
    }

    async fn consume_exchange(
        &self,
        _rel: &ExchangeRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("ExchangeRel is not supported yet")
    }

    async fn consume_extension_leaf(
        &self,
        rel: &ExtensionLeafRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        if let Some(detail) = rel.detail.as_ref() {
            return substrait_err!(
                "Missing handler for ExtensionLeafRel: {}",
                detail.type_url
            );
        }
        substrait_err!("Missing handler for ExtensionLeafRel")
    }

    async fn consume_extension_single(
        &self,
        rel: &ExtensionSingleRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        if let Some(detail) = rel.detail.as_ref() {
            return substrait_err!(
                "Missing handler for ExtensionSingleRel: {}",
                detail.type_url
            );
        }
        substrait_err!("Missing handler for ExtensionSingleRel")
    }

    async fn consume_extension_multi(
        &self,
        rel: &ExtensionMultiRel,
        _context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        if let Some(detail) = rel.detail.as_ref() {
            return substrait_err!(
                "Missing handler for ExtensionMultiRel: {}",
                detail.type_url
            );
        }
        substrait_err!("Missing handler for ExtensionMultiRel")
    }

    /// Convert a Substrait expression into a [`PhysicalExpr`].
    ///
    /// [`PhysicalExpr`]: datafusion::physical_expr::PhysicalExpr
    async fn consume_expression(
        &self,
        expr: &substrait::proto::Expression,
        input_schema: &DFSchema,
        context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn PhysicalExpr>> {
        let logical = DefaultLogicalSubstraitConsumer::new(
            self.get_extensions(),
            self.session_state(),
        )
        .consume_expression(expr, input_schema, context)
        .await?;
        self.session_state()
            .create_physical_expr(logical, input_schema)
    }

    /// Consume an optional child relation.
    async fn consume_input(
        &self,
        input: Option<&Rel>,
        rel_name: &str,
        context: &SubstraitConsumerContext,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let input = input.ok_or_else(|| {
            datafusion::common::DataFusionError::Substrait(format!(
                "{rel_name} without an input"
            ))
        })?;
        self.consume_rel(input, context).await
    }
}

/// Default [`SubstraitConsumer`] for standard Substrait plans.
///
/// Used by [`super::from_substrait_plan`].
pub struct DefaultSubstraitConsumer<'a> {
    extensions: &'a Extensions,
    state: &'a SessionState,
}

impl<'a> DefaultSubstraitConsumer<'a> {
    /// Create a consumer bound to `extensions` and `state`.
    pub fn new(extensions: &'a Extensions, state: &'a SessionState) -> Self {
        Self { extensions, state }
    }
}

#[async_trait]
impl SubstraitConsumer for DefaultSubstraitConsumer<'_> {
    async fn resolve_table_ref(
        &self,
        table_ref: &TableReference,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        let table = table_ref.table().to_string();
        let schema = self.state.schema_for_ref(table_ref.clone())?;
        schema.table(&table).await
    }

    fn get_extensions(&self) -> &Extensions {
        self.extensions
    }

    fn session_state(&self) -> &SessionState {
        self.state
    }
}
