// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Shared predicate construction for row-group and page-index pruning.

use std::sync::Arc;

use crate::statistics_expr::{ParquetStatisticsKey, ParquetStatisticsResolver};
use arrow::datatypes::SchemaRef;
use datafusion_common::Result;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_pruning::{PruningPredicate, PruningPredicateBuilder};
use parquet::schema::types::SchemaDescriptor;

/// A pruning predicate that reads the statistics of the leaf columns of one
/// Parquet file.
///
/// The predicate also prunes with the statistics of struct fields. Each
/// statistic records the path of its leaf column. With the statistics of a
/// file that has another column layout, the predicate does not prune.
#[derive(Debug, Clone)]
pub struct ParquetPruningPredicate {
    predicate: PruningPredicate<ParquetStatisticsKey>,
    /// The inverse of `predicate`. `None` if no inverse can prove a full
    /// match. It is built with `predicate`, because only `try_new` has the
    /// Parquet schema of the file. An inverse built with the schema of
    /// another file can read the wrong leaf columns.
    inverse: Option<PruningPredicate<ParquetStatisticsKey>>,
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
    /// Returns `None` if the predicate can never prune, because it is always
    /// true.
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
    /// assert!(predicate.is_some());
    /// ```
    pub fn try_new(
        expr: Arc<dyn PhysicalExpr>,
        arrow_schema: &SchemaRef,
        parquet_schema: &SchemaDescriptor,
        max_in_list_size: usize,
    ) -> Result<Option<Self>> {
        let builder = || {
            PruningPredicateBuilder::new()
                .with_file_schema(Arc::clone(arrow_schema))
                .with_resolver(ParquetStatisticsResolver::new(
                    arrow_schema,
                    parquet_schema,
                ))
                .with_max_in_list_size(max_in_list_size)
        };
        let predicate = builder().try_build(Arc::clone(&expr))?;
        if predicate.always_true() {
            return Ok(None);
        }
        let inverse = predicate
            .can_be_inverted_for_full_match()
            .then(|| builder().try_build_inverse(expr).ok().flatten())
            .flatten();
        Ok(Some(Self { predicate, inverse }))
    }

    /// Returns the predicate that reads the leaf column statistics.
    pub(crate) fn predicate(&self) -> &PruningPredicate<ParquetStatisticsKey> {
        &self.predicate
    }

    /// Returns the key of the statistics that the predicate reads, if they
    /// are the statistics of one leaf column.
    ///
    /// The pages of each leaf column have their own row boundaries. So page
    /// pruning can evaluate a predicate only on the pages of one leaf column.
    pub(crate) fn single_key(&self) -> Option<&ParquetStatisticsKey> {
        single_key(&self.predicate)
    }

    /// Returns the inverse of the predicate, if it reads the statistics of
    /// the same one leaf column as the predicate. See [`Self::single_key`].
    pub(crate) fn single_key_inverse(
        &self,
    ) -> Option<&PruningPredicate<ParquetStatisticsKey>> {
        let inverse = self.inverse()?;
        single_key(inverse).is_some().then_some(inverse)
    }

    /// Returns the predicate that proves that every row of a container passes
    /// this predicate, see [`PruningPredicateBuilder::try_build_inverse`].
    pub(crate) fn inverse(&self) -> Option<&PruningPredicate<ParquetStatisticsKey>> {
        self.inverse.as_ref()
    }
}

/// Returns the key of every statistic that `predicate` reads. Returns `None`
/// if the predicate reads the statistics of several keys, or of none.
pub(crate) fn single_key<K: PartialEq>(predicate: &PruningPredicate<K>) -> Option<&K> {
    let mut keys = predicate.required_columns().keys();
    let first = keys.next()?;
    keys.all(|key| key == first).then_some(first)
}
