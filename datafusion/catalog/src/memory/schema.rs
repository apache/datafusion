// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`MemorySchemaProvider`]: In-memory implementations of [`SchemaProvider`].

use crate::{SchemaProvider, TableProvider};
use async_trait::async_trait;
use dashmap::{DashMap, Entry};
use datafusion_common::{DataFusionError, exec_err};
use datafusion_session::Session;
use std::sync::Arc;

/// Simple in-memory implementation of a schema.
#[derive(Debug)]
pub struct MemorySchemaProvider {
    tables: DashMap<String, Arc<dyn TableProvider>>,
}

impl MemorySchemaProvider {
    /// Instantiates a new MemorySchemaProvider with an empty collection of tables.
    pub fn new() -> Self {
        Self {
            tables: DashMap::new(),
        }
    }
}

impl Default for MemorySchemaProvider {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl SchemaProvider for MemorySchemaProvider {
    fn table_names(&self) -> datafusion_common::Result<Vec<String>> {
        Ok(self
            .tables
            .iter()
            .map(|table| table.key().clone())
            .collect())
    }

    async fn table(
        &self,
        name: &str,
    ) -> datafusion_common::Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        Ok(self.tables.get(name).map(|table| Arc::clone(table.value())))
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> datafusion_common::Result<Option<Arc<dyn TableProvider>>> {
        match self.tables.entry(name) {
            Entry::Occupied(entry) => {
                exec_err!("The table {} already exists", entry.key())
            }
            Entry::Vacant(entry) => {
                entry.insert(table);
                Ok(None)
            }
        }
    }

    fn deregister_table(
        &self,
        name: &str,
    ) -> datafusion_common::Result<Option<Arc<dyn TableProvider>>> {
        Ok(self.tables.remove(name).map(|(_, table)| table))
    }

    fn table_exist(&self, name: &str) -> datafusion_common::Result<bool> {
        Ok(self.tables.contains_key(name))
    }

    async fn rename_table(
        &self,
        _state: &dyn Session,
        name: &str,
        new_name: &str,
    ) -> datafusion_common::Result<()> {
        let Some(table) = self.tables.get(name).map(|t| Arc::clone(t.value())) else {
            return exec_err!("The table {name} doesn't exist");
        };
        // Add the new name before removing the old one, so that concurrent
        // queries always find the table under one of them.
        self.register_table(new_name.to_string(), Arc::clone(&table))?;
        let removed = self.tables.remove_if(name, |_, t| Arc::ptr_eq(t, &table));
        if removed.is_none() {
            // Another session dropped or renamed the table since the lookup
            self.tables.remove(new_name);
            return exec_err!("The table {name} doesn't exist");
        }
        Ok(())
    }
}
