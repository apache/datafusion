// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use datafusion::{
    dataframe::DataFrame,
    error::DataFusionError,
    execution::{TaskContext, context::SessionState},
    logical_expr::LogicalPlan,
    prelude::SessionContext,
    sql::parser::Statement,
};
use futures::future::LocalBoxFuture;
use object_store::ObjectStore;

use crate::{
    object_storage::{AwsOptions, GcpOptions},
    print_options::PrintOptions,
};

#[async_trait::async_trait]
/// The CLI session context trait provides a way to have a session context that can be used with datafusion's CLI code.
pub trait CliSessionContext {
    /// Get an atomic reference counted task context.
    fn task_ctx(&self) -> Arc<TaskContext>;

    /// Get the underlying `SessionContext`
    fn session_ctx(&self) -> &SessionContext;

    /// Get a mutable reference to the underlying `SessionContext`
    fn session_ctx_mut(&mut self) -> &mut SessionContext;

    /// Get the session state.
    fn session_state(&self) -> SessionState;

    /// Register an object store with the session context.
    fn register_object_store(
        &self,
        url: &url::Url,
        object_store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore + 'static>>;

    /// Register table options extension from scheme.
    fn register_table_options_extension_from_scheme(&self, scheme: &str);

    /// Execute a logical plan and return a DataFrame.
    async fn execute_logical_plan(
        &self,
        plan: LogicalPlan,
    ) -> Result<DataFrame, DataFusionError>;

    /// Execute a single parsed SQL [`Statement`], including planning,
    /// execution, S3 region-detection retries, and printing results.
    ///
    /// The default implementation delegates to [`crate::exec::execute_statement`].
    /// Downstream implementations can override this to wrap statement execution
    /// (for example in a `tracing` span) and delegate back to
    /// [`crate::exec::execute_statement`].
    ///
    /// Returns a [`LocalBoxFuture`] because statement execution and result
    /// printing hold non-`Send` state across `.await` points.
    ///
    /// Statement parsing failures and non-SQL CLI commands (such as `\?`)
    /// happen outside this hook, while SQL-dispatching commands (such as `\d`)
    /// invoke it. Ctrl-C cancellation drops the returned future via
    /// `tokio::select!`, so synchronous cleanup on cancellation belongs in a
    /// drop guard rather than after awaiting [`crate::exec::execute_statement`].
    ///
    /// # Example
    ///
    /// ```ignore
    /// fn execute_statement<'a>(
    ///     &'a self,
    ///     statement: Statement,
    ///     print_options: &'a PrintOptions,
    /// ) -> LocalBoxFuture<'a, Result<(), DataFusionError>> {
    ///     datafusion_cli::exec::execute_statement(self, statement, print_options)
    ///         .instrument(tracing::info_span!("query"))
    ///         .boxed_local()
    /// }
    /// ```
    fn execute_statement<'a>(
        &'a self,
        statement: Statement,
        print_options: &'a PrintOptions,
    ) -> LocalBoxFuture<'a, Result<(), DataFusionError>> {
        Box::pin(crate::exec::execute_statement(
            self,
            statement,
            print_options,
        ))
    }
}

#[async_trait::async_trait]
impl CliSessionContext for SessionContext {
    fn task_ctx(&self) -> Arc<TaskContext> {
        self.task_ctx()
    }

    fn session_ctx(&self) -> &Self {
        self
    }

    fn session_ctx_mut(&mut self) -> &mut Self {
        self
    }

    fn session_state(&self) -> SessionState {
        self.state()
    }

    fn register_object_store(
        &self,
        url: &url::Url,
        object_store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore + 'static>> {
        self.register_object_store(url, object_store)
    }

    fn register_table_options_extension_from_scheme(&self, scheme: &str) {
        match scheme {
            // For Amazon S3 or Alibaba Cloud OSS
            "s3" | "oss" | "cos" => {
                // Register AWS specific table options in the session context:
                self.register_table_options_extension(AwsOptions::default())
            }
            // For Google Cloud Storage
            "gs" | "gcs" => {
                // Register GCP specific table options in the session context:
                self.register_table_options_extension(GcpOptions::default())
            }
            // For unsupported schemes, do nothing:
            _ => {}
        }
    }

    async fn execute_logical_plan(
        &self,
        plan: LogicalPlan,
    ) -> Result<DataFrame, DataFusionError> {
        self.execute_logical_plan(plan).await
    }
}
