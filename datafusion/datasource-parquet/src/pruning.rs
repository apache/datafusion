// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Shared predicate construction for row-group and page-index pruning.

use std::sync::{Arc, OnceLock};

use crate::statistics_expr::{ParquetStatisticsKey, ParquetStatisticsResolver};
use arrow::datatypes::SchemaRef;
use datafusion_common::Result;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_pruning::{PruningPredicate, PruningPredicateBuilder};
use parquet::schema::types::SchemaDescriptor;

/// A pruning predicate that reads the statistics of the leaf columns of one
/// Parquet file (see [`crate::statistics_expr`]).
///
/// The predicate also prunes with the statistics of struct fields. Each
/// statistic records the path of its leaf column. With the statistics of a
/// file that has another column layout, the predicate does not prune.
#[derive(Debug, Clone)]
pub struct ParquetPruningPredicate {
    predicate: PruningPredicate<ParquetStatisticsKey>,
    /// The inverse of `predicate`, built on first use. `None` if no inverse
    /// can prove a full match.
    inverse: OnceLock<Option<PruningPredicate<ParquetStatisticsKey>>>,
}

impl ParquetPruningPredicate {
    /// Builds the predicate of `expr` for the Parquet file with these
    /// schemas.
    ///
    /// `max_in_list_size` is the largest `IN (...)` list that the predicate
    /// prunes with, see
    /// [`PruningPredicateBuilder::with_max_in_list_size`]. The default is
    /// [`MAX_IN_LIST_SIZE`](datafusion_pruning::MAX_IN_LIST_SIZE).
    ///
    /// Build the predicate one time for each file, and reuse it for each
    /// row group of the file.
    ///
    /// # Example
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use arrow::datatypes::{DataType, Field, Schema};
    /// # use datafusion_datasource_parquet::ParquetPruningPredicate;
    /// # use datafusion_physical_expr::expressions::{col, lit, BinaryExpr};
    /// # use datafusion_expr::Operator;
    /// # use datafusion_pruning::MAX_IN_LIST_SIZE;
    /// # use parquet::arrow::ArrowSchemaConverter;
    /// let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
    /// let parquet_schema = ArrowSchemaConverter::new().convert(&schema).unwrap();
    /// // a > 5
    /// let expr = Arc::new(BinaryExpr::new(
    ///     col("a", &schema).unwrap(),
    ///     Operator::Gt,
    ///     lit(5),
    /// ));
    /// let predicate = ParquetPruningPredicate::try_new(
    ///     expr,
    ///     &schema,
    ///     &parquet_schema,
    ///     MAX_IN_LIST_SIZE,
    /// )
    /// .unwrap();
    /// ```
    pub fn try_new(
        expr: Arc<dyn PhysicalExpr>,
        arrow_schema: &SchemaRef,
        parquet_schema: &SchemaDescriptor,
        max_in_list_size: usize,
    ) -> Result<Self> {
        let predicate = PruningPredicateBuilder::new()
            .with_file_schema(Arc::clone(arrow_schema))
            .with_resolver(ParquetStatisticsResolver::new(arrow_schema, parquet_schema))
            .with_max_in_list_size(max_in_list_size)
            .try_build(expr)?;
        Ok(Self {
            predicate,
            inverse: OnceLock::new(),
        })
    }

    /// Returns the predicate that reads the leaf column statistics.
    pub(crate) fn predicate(&self) -> &PruningPredicate<ParquetStatisticsKey> {
        &self.predicate
    }

    /// Returns `true` if the predicate can never prune.
    pub(crate) fn always_true(&self) -> bool {
        self.predicate.always_true()
    }

    /// Returns the predicate that proves that every row of a container passes
    /// this predicate, see [`PruningPredicateBuilder::try_build_inverse`].
    ///
    /// `parquet_schema` is the schema of the file that this predicate was
    /// built for. The first call builds the inverse, and later calls reuse it.
    pub(crate) fn inverse(
        &self,
        parquet_schema: &SchemaDescriptor,
    ) -> Option<&PruningPredicate<ParquetStatisticsKey>> {
        self.inverse
            .get_or_init(|| {
                let arrow_schema = self.predicate.schema();
                PruningPredicateBuilder::new()
                    .with_file_schema(Arc::clone(arrow_schema))
                    .with_resolver(ParquetStatisticsResolver::new(
                        arrow_schema,
                        parquet_schema,
                    ))
                    .with_max_in_list_size(self.predicate.max_in_list_size())
                    .try_build_inverse(Arc::clone(self.predicate.orig_expr()))
                    .ok()
                    .flatten()
            })
            .as_ref()
    }
}

#[cfg(test)]
impl ParquetPruningPredicate {
    /// Builds the predicate of `predicate` again, for the file with these
    /// schemas.
    pub(crate) fn bind(
        predicate: &PruningPredicate,
        arrow_schema: &arrow::datatypes::Schema,
        parquet_schema: &SchemaDescriptor,
    ) -> Self {
        Self::try_new(
            Arc::clone(predicate.orig_expr()),
            &Arc::new(arrow_schema.clone()),
            parquet_schema,
            predicate.max_in_list_size(),
        )
        .unwrap()
    }
}
