// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::{Arc, Weak};

use crate::object_storage::{AwsOptions, GcpOptions, register_object_store};

use datafusion::catalog::{
    CatalogProvider, CatalogProviderList, SchemaProvider, Session, TableDefinition,
};

use datafusion::common::plan_datafusion_err;
use datafusion::datasource::TableProvider;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::Result;
use datafusion::execution::context::SessionState;
use datafusion::execution::session_state::SessionStateBuilder;

use async_trait::async_trait;
use dirs::home_dir;
use parking_lot::RwLock;

/// Wraps another catalog, automatically register require object stores for the file locations
#[derive(Debug)]
pub struct DynamicObjectStoreCatalog {
    inner: Arc<dyn CatalogProviderList>,
    state: Weak<RwLock<SessionState>>,
}

impl DynamicObjectStoreCatalog {
    pub fn new(
        inner: Arc<dyn CatalogProviderList>,
        state: Weak<RwLock<SessionState>>,
    ) -> Self {
        Self { inner, state }
    }

    pub(crate) fn inner(&self) -> &Arc<dyn CatalogProviderList> {
        &self.inner
    }
}

impl CatalogProviderList for DynamicObjectStoreCatalog {
    fn register_catalog(
        &self,
        name: String,
        catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        self.inner.register_catalog(name, catalog)
    }

    fn deregister_catalog(
        &self,
        name: &str,
        cascade: bool,
    ) -> Result<Option<Arc<dyn CatalogProvider>>> {
        self.inner.deregister_catalog(name, cascade)
    }

    fn catalog_names(&self) -> Vec<String> {
        self.inner.catalog_names()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
        let state = self.state.clone();
        self.inner.catalog(name).map(|catalog| {
            Arc::new(DynamicObjectStoreCatalogProvider::new(catalog, state)) as _
        })
    }
}

/// Wraps another catalog provider
#[derive(Debug)]
struct DynamicObjectStoreCatalogProvider {
    inner: Arc<dyn CatalogProvider>,
    state: Weak<RwLock<SessionState>>,
}

impl DynamicObjectStoreCatalogProvider {
    pub fn new(
        inner: Arc<dyn CatalogProvider>,
        state: Weak<RwLock<SessionState>>,
    ) -> Self {
        Self { inner, state }
    }
}

#[async_trait]
impl CatalogProvider for DynamicObjectStoreCatalogProvider {
    fn schema_names(&self) -> Result<Vec<String>> {
        self.inner.schema_names()
    }

    fn schema(&self, name: &str) -> Result<Option<Arc<dyn SchemaProvider>>> {
        let state = self.state.clone();
        Ok(self.inner.schema(name)?.map(|schema| {
            Arc::new(DynamicObjectStoreSchemaProvider::new(schema, state)) as _
        }))
    }

    async fn create_schema(
        &self,
        state: &dyn Session,
        name: &str,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        Ok(self.inner.create_schema(state, name).await?.map(|schema| {
            let state = self.state.clone();
            Arc::new(DynamicObjectStoreSchemaProvider::new(schema, state)) as _
        }))
    }

    async fn drop_schema(
        &self,
        state: &dyn Session,
        name: &str,
        cascade: bool,
    ) -> Result<bool> {
        self.inner.drop_schema(state, name, cascade).await
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        self.inner.register_schema(name, schema)
    }
}

/// Wraps another schema provider. [DynamicObjectStoreSchemaProvider] is responsible for registering the required
/// object stores for the file locations.
#[derive(Debug)]
struct DynamicObjectStoreSchemaProvider {
    inner: Arc<dyn SchemaProvider>,
    state: Weak<RwLock<SessionState>>,
}

impl DynamicObjectStoreSchemaProvider {
    pub fn new(
        inner: Arc<dyn SchemaProvider>,
        state: Weak<RwLock<SessionState>>,
    ) -> Self {
        Self { inner, state }
    }
}

#[async_trait]
impl SchemaProvider for DynamicObjectStoreSchemaProvider {
    fn table_names(&self) -> Result<Vec<String>> {
        self.inner.table_names()
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        self.inner.register_table(name, table)
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let inner_table = self.inner.table(name).await;
        if inner_table.is_ok()
            && let Some(inner_table) = inner_table?
        {
            return Ok(Some(inner_table));
        }

        // if the inner schema provider didn't have a table by
        // that name, try to treat it as a listing table
        let mut state = self
            .state
            .upgrade()
            .ok_or_else(|| plan_datafusion_err!("locking error"))?
            .read()
            .clone();
        let mut builder = SessionStateBuilder::from(state.clone());
        let optimized_name = substitute_tilde(name.to_owned());
        let table_url = ListingTableUrl::parse(optimized_name.as_str())?;
        let scheme = table_url.scheme();
        let url = table_url.as_ref();

        // If the store is already registered for this URL then `get_store`
        // will return `Ok` which means we don't need to register it again. However,
        // if `get_store` returns an `Err` then it means the corresponding store is
        // not registered yet and we need to register it
        match state.runtime_env().object_store_registry.get_store(url) {
            Ok(_) => { /*Nothing to do here, store for this URL is already registered*/ }
            Err(_) => {
                // Register the store for this URL. Here we don't have access
                // to any command options so the only choice is to use an empty collection
                match scheme {
                    "s3" | "oss" | "cos" => {
                        if let Some(table_options) = builder.table_options() {
                            table_options.extensions.insert(AwsOptions::default())
                        }
                    }
                    "gs" | "gcs" => {
                        if let Some(table_options) = builder.table_options() {
                            table_options.extensions.insert(GcpOptions::default())
                        }
                    }
                    _ => {}
                }
                state = builder.build();
                register_object_store(
                    &state,
                    table_url.scheme(),
                    url,
                    &state.default_table_options(),
                    false,
                    |store| {
                        state.runtime_env().register_object_store(url, store);
                    },
                )
                .await?;
            }
        }
        self.inner.table(name).await
    }

    async fn create_table(
        &self,
        state: &dyn Session,
        name: &str,
        definition: &TableDefinition,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        self.inner.create_table(state, name, definition).await
    }

    async fn drop_table(&self, state: &dyn Session, name: &str) -> Result<bool> {
        self.inner.drop_table(state, name).await
    }

    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        self.inner.deregister_table(name)
    }

    fn table_exist(&self, name: &str) -> Result<bool> {
        self.inner.table_exist(name)
    }
}

pub fn substitute_tilde(cur: String) -> String {
    if let Some(usr_dir_path) = home_dir()
        && let Some(usr_dir) = usr_dir_path.to_str()
        && cur.starts_with('~')
        && !usr_dir.is_empty()
    {
        return cur.replacen('~', usr_dir, 1);
    }
    cur
}
#[cfg(test)]
mod tests {
    use std::{env, vec};

    use super::*;

    use datafusion::arrow::datatypes::Schema;
    use datafusion::catalog::SchemaProvider;
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::prelude::SessionContext;
    use parking_lot::Mutex;

    /// A catalog that records the DDL calls it receives. Its only schema, `s`,
    /// holds one table, `t`.
    #[derive(Debug, Default)]
    struct RecordingCatalog {
        calls: Arc<Mutex<Vec<String>>>,
    }

    impl RecordingCatalog {
        fn recording_schema(&self) -> Arc<dyn SchemaProvider> {
            Arc::new(RecordingSchema {
                calls: Arc::clone(&self.calls),
            })
        }
    }

    #[async_trait]
    impl CatalogProvider for RecordingCatalog {
        fn schema_names(&self) -> Result<Vec<String>> {
            Ok(vec!["s".to_string()])
        }

        fn schema(&self, name: &str) -> Result<Option<Arc<dyn SchemaProvider>>> {
            Ok((name == "s").then(|| self.recording_schema()))
        }

        async fn create_schema(
            &self,
            _state: &dyn Session,
            name: &str,
        ) -> Result<Option<Arc<dyn SchemaProvider>>> {
            self.calls.lock().push(format!("create_schema {name}"));
            Ok(Some(self.recording_schema()))
        }

        async fn drop_schema(
            &self,
            _state: &dyn Session,
            name: &str,
            _cascade: bool,
        ) -> Result<bool> {
            self.calls.lock().push(format!("drop_schema {name}"));
            Ok(true)
        }
    }

    #[derive(Debug)]
    struct RecordingSchema {
        calls: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl SchemaProvider for RecordingSchema {
        fn table_names(&self) -> Result<Vec<String>> {
            Ok(vec!["t".to_string()])
        }

        async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
            let empty = || Arc::new(EmptyTable::new(Arc::new(Schema::empty()))) as _;
            Ok((name == "t").then(empty))
        }

        async fn create_table(
            &self,
            _state: &dyn Session,
            name: &str,
            definition: &TableDefinition,
        ) -> Result<Option<Arc<dyn TableProvider>>> {
            self.calls.lock().push(format!("create_table {name}"));
            Ok(Some(Arc::new(EmptyTable::new(Arc::clone(
                &definition.schema,
            )))))
        }

        async fn drop_table(&self, _state: &dyn Session, name: &str) -> Result<bool> {
            self.calls.lock().push(format!("drop_table {name}"));
            Ok(true)
        }

        fn table_exist(&self, name: &str) -> Result<bool> {
            Ok(name == "t")
        }
    }

    /// The CLI wraps every catalog twice, for URL tables and for object
    /// stores, and both wrappers must pass DDL on to the catalog.
    #[tokio::test]
    async fn ddl_reaches_the_wrapped_catalog() -> Result<()> {
        let ctx = SessionContext::new().enable_url_table();
        ctx.register_catalog_list(Arc::new(DynamicObjectStoreCatalog::new(
            ctx.state().catalog_list().clone(),
            ctx.state_weak_ref(),
        )));
        let catalog = Arc::new(RecordingCatalog::default());
        let calls = Arc::clone(&catalog.calls);
        ctx.register_catalog("rec", catalog);

        for sql in [
            "CREATE SCHEMA rec.new_schema",
            "CREATE TABLE rec.s.new_table (a INT)",
            "DROP TABLE rec.s.t",
            "DROP SCHEMA rec.s",
        ] {
            ctx.sql(sql).await?.collect().await?;
        }

        assert_eq!(
            *calls.lock(),
            [
                "create_schema new_schema",
                "create_table new_table",
                "drop_table t",
                "drop_schema s"
            ]
        );
        Ok(())
    }

    fn setup_context() -> (SessionContext, Arc<dyn SchemaProvider>) {
        let ctx = SessionContext::new();
        ctx.register_catalog_list(Arc::new(DynamicObjectStoreCatalog::new(
            ctx.state().catalog_list().clone(),
            ctx.state_weak_ref(),
        )));

        let provider = &DynamicObjectStoreCatalog::new(
            ctx.state().catalog_list().clone(),
            ctx.state_weak_ref(),
        ) as &dyn CatalogProviderList;
        let catalog_name = provider
            .catalog_names()
            .first()
            .expect("default catalog should exist")
            .clone();
        let catalog = provider
            .catalog(&catalog_name)
            .expect("default catalog should be retrievable");
        let schema_names = catalog
            .schema_names()
            .expect("schema names lookup should succeed");
        let schema_name = schema_names.first().expect("default schema should exist");
        let schema = catalog
            .schema(schema_name)
            .expect("schema lookup should succeed")
            .expect("default schema should be retrievable");
        (ctx, schema)
    }

    #[tokio::test]
    async fn query_http_location_test() -> Result<()> {
        // This is a unit test so not expecting a connection or a file to be
        // available
        let domain = "example.com";
        let location = format!("http://{domain}/file.parquet");

        let (ctx, schema) = setup_context();

        // That's a non registered table so expecting None here
        let table = schema.table(&location).await?;
        assert!(table.is_none());

        // It should still create an object store for the location in the SessionState
        let store = ctx
            .runtime_env()
            .object_store(ListingTableUrl::parse(location)?)?;

        assert_eq!(format!("{store}"), "HttpStore");

        // The store must be configured for this domain
        let expected_domain = format!("Domain(\"{domain}\")");
        assert!(format!("{store:?}").contains(&expected_domain));

        Ok(())
    }

    #[tokio::test]
    async fn query_s3_location_test() -> Result<()> {
        let aws_envs = vec![
            "AWS_ENDPOINT",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_ALLOW_HTTP",
        ];
        for aws_env in aws_envs {
            if env::var(aws_env).is_err() {
                eprint!("aws envs not set, skipping s3 test");
                return Ok(());
            }
        }

        let bucket = "examples3bucket";
        let location = format!("s3://{bucket}/file.parquet");

        let (ctx, schema) = setup_context();

        let table = schema.table(&location).await?;
        assert!(table.is_none());

        let store = ctx
            .runtime_env()
            .object_store(ListingTableUrl::parse(location)?)?;
        assert_eq!(format!("{store}"), format!("AmazonS3({bucket})"));

        // The store must be configured for this domain
        let expected_bucket = format!("bucket: \"{bucket}\"");
        assert!(format!("{store:?}").contains(&expected_bucket));

        Ok(())
    }

    #[tokio::test]
    async fn query_gs_location_test() -> Result<()> {
        let bucket = "examplegsbucket";
        let location = format!("gs://{bucket}/file.parquet");

        let (ctx, schema) = setup_context();

        let table = schema.table(&location).await?;
        assert!(table.is_none());

        let store = ctx
            .runtime_env()
            .object_store(ListingTableUrl::parse(location)?)?;
        assert_eq!(format!("{store}"), format!("GoogleCloudStorage({bucket})"));

        // The store must be configured for this domain
        let expected_bucket = format!("bucket_name_encoded: \"{bucket}\"");
        assert!(format!("{store:?}").contains(&expected_bucket));

        Ok(())
    }

    #[tokio::test]
    async fn query_invalid_location_test() {
        let location = "ts://file.parquet";
        let (_ctx, schema) = setup_context();

        assert!(schema.table(location).await.is_err());
    }

    #[cfg(not(target_os = "windows"))]
    #[test]
    fn test_substitute_tilde() {
        use std::{env, path::PathBuf};
        let original_home = home_dir();
        let test_home_path = if cfg!(windows) {
            "C:\\Users\\user"
        } else {
            "/home/user"
        };
        unsafe {
            env::set_var(
                if cfg!(windows) { "USERPROFILE" } else { "HOME" },
                test_home_path,
            );
        }
        let input = "~/Code/datafusion/benchmarks/data/tpch_sf1/part/part-0.parquet";
        let expected = PathBuf::from(test_home_path)
            .join("Code")
            .join("datafusion")
            .join("benchmarks")
            .join("data")
            .join("tpch_sf1")
            .join("part")
            .join("part-0.parquet")
            .to_string_lossy()
            .to_string();
        let actual = substitute_tilde(input.to_string());
        assert_eq!(actual, expected);
        unsafe {
            match original_home {
                Some(home_path) => env::set_var(
                    if cfg!(windows) { "USERPROFILE" } else { "HOME" },
                    home_path.to_str().unwrap(),
                ),
                None => {
                    env::remove_var(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
                }
            }
        }
    }
}
