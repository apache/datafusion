// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Finds the Parquet leaf column that holds the statistics of an expression.
//!
//! This module has the statistics keys and the resolvers of the Parquet
//! reader. See the documentation of the [`datafusion_pruning`] crate for
//! these concepts.
//!
//! A Parquet file stores data in leaf columns. A column of a non-nested type
//! is one leaf column. A struct column has one leaf column for each of its
//! non-nested fields, and no leaf column of its own. The file keeps min/max
//! values, null counts, a page index and a Bloom filter for each leaf column.
//!
//! So a predicate can prune on an expression when one leaf column stores
//! exactly the values of that expression:
//!
//! | Expression                                   | Leaf column that stores its values |
//! |----------------------------------------------|------------------------------------|
//! | A column of a non-nested type                | The column                         |
//! | `get_field(s, 'a')`, for a struct column `s` | `s.a`                              |
//! | The struct column `s`                        | None                               |
//!
//! The leaf column `s.a` also stores a null for each row where `s` is null,
//! so its null count is the null count of `get_field(s, 'a')`.
//!
//! Two resolvers inspect an expression. No other code does.
//!
//! | Resolver                      | Used when                  | Key                                        |
//! |-------------------------------|----------------------------|--------------------------------------------|
//! | [`ParquetStatisticsResolver`] | A file is open             | [`ParquetStatisticsKey`]                   |
//! | [`ArrowStatisticsResolver`]   | The plan is shown, no file | The name that `EXPLAIN` shows, as a string |
//!
//! The predicate keeps the key of each expression, and the statistics
//! sources read by key:
//!
//! ```text
//! expression ---resolve---> ParquetStatisticsKey --+--> row group statistics
//!  (build the predicate)     (leaf index, field)   +--> bloom filter
//!                                                  +--> page index
//! ```

use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion_functions::core::getfield::GetFieldFunc;
use datafusion_physical_expr::expressions::{Column, Literal};
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion_pruning::{
    ResolveContext, Resolved, StandardStatistic, StatisticsResolver, standard,
};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::parquet_column;
use parquet::schema::types::{ColumnPath, SchemaDescriptor};

/// Names the Parquet statistics of one expression of a pruning predicate:
/// the statistics of one leaf column of one file.
///
/// For example, a file with the columns `id: Int32` and
/// `s: Struct<a: Int32, b: Utf8>` has three leaf columns:
///
/// | Leaf index | Leaf column | Expression that the key is for |
/// |------------|-------------|--------------------------------|
/// | 0          | `id`        | `id`                           |
/// | 1          | `s.a`       | `get_field(s, 'a')`            |
/// | 2          | `s.b`       | `get_field(s, 'b')`            |
///
/// The key is not a [`Column`]. `s.a` and `s.b` are not columns of the
/// table: they are parts of the one column `s`, and no column index or
/// column name of the Arrow schema identifies them. The key identifies a
/// leaf column by its index instead.
///
/// The key owns its data, so a predicate does not borrow the schemas of
/// the file.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParquetStatisticsKey {
    /// The Arrow field of the values. For a column, this is the field of the
    /// file schema.
    field: FieldRef,
    /// The index of the leaf column that holds the values.
    leaf: usize,
    /// The path of that leaf column. A leaf index is valid in one file
    /// only, and the path detects the use of the key with another file.
    leaf_path: ColumnPath,
}

impl ParquetStatisticsKey {
    /// Returns the index of the leaf column that holds the values.
    pub(crate) fn leaf(&self) -> usize {
        self.leaf
    }

    /// Returns a converter for the statistics of this key.
    ///
    /// Returns `None` if `parquet_schema` does not have the leaf column of
    /// this key at the same index. This is the case for a file with another
    /// column order than the file that the key was resolved for. Then the
    /// caller cannot prune, but it does not read another column.
    pub(crate) fn statistics_converter<'a>(
        &'a self,
        parquet_schema: &'a SchemaDescriptor,
    ) -> Option<StatisticsConverter<'a>> {
        if self.leaf >= parquet_schema.num_columns()
            || parquet_schema.column(self.leaf).path() != &self.leaf_path
        {
            return None;
        }
        StatisticsConverter::from_column_index(self.leaf, &self.field, parquet_schema)
            .ok()
    }
}

/// Resolves the expressions of a predicate to the leaf columns of one Parquet
/// file.
pub(crate) struct ParquetStatisticsResolver<'a> {
    arrow_schema: &'a Schema,
    parquet_schema: &'a SchemaDescriptor,
}

impl<'a> ParquetStatisticsResolver<'a> {
    /// Returns a resolver for the file with these schemas.
    pub(crate) fn new(
        arrow_schema: &'a Schema,
        parquet_schema: &'a SchemaDescriptor,
    ) -> Self {
        Self {
            arrow_schema,
            parquet_schema,
        }
    }
}

impl StatisticsResolver for ParquetStatisticsResolver<'_> {
    type Key = ParquetStatisticsKey;
    type Stat = StandardStatistic<ParquetStatisticsKey>;

    fn resolve(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        ctx: &mut ResolveContext<'_, Self::Stat>,
    ) -> Option<Resolved> {
        standard::resolve(expr, &|e| self.key(e), ctx)
    }

    fn key(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<ParquetStatisticsKey> {
        let (column, path, field) = statistics_field(self.arrow_schema, expr)?;
        let leaf = if path.is_empty() {
            // `None` for a column of a nested type: it has no single leaf.
            parquet_column(self.parquet_schema, self.arrow_schema, column.name())?.0
        } else {
            struct_field_leaf(column, &path, self.parquet_schema)?
        };
        Some(ParquetStatisticsKey {
            field: Arc::clone(field),
            leaf,
            leaf_path: self.parquet_schema.column(leaf).path().clone(),
        })
    }

    fn standard(
        &self,
        stat: StandardStatistic<ParquetStatisticsKey>,
    ) -> Option<Self::Stat> {
        Some(stat)
    }
}

/// Resolves the expressions that can have statistics in a file with an Arrow
/// schema. The key is the name that `EXPLAIN` shows for the expression:
///
/// | Expression                             | Key    |
/// |----------------------------------------|-----------|
/// | The column `a`                         | `a`       |
/// | `get_field(s, 'a')`                    | `s[a]`    |
/// | `get_field(get_field(s, 'a'), 'b')`    | `s[a][b]` |
///
/// A predicate built with it shows which statistics a scan can read. No
/// statistics source prunes with it, because no file is open.
pub(crate) struct ArrowStatisticsResolver<'a> {
    arrow_schema: &'a Schema,
}

impl<'a> ArrowStatisticsResolver<'a> {
    /// Returns a resolver for the files with this schema.
    pub(crate) fn new(arrow_schema: &'a Schema) -> Self {
        Self { arrow_schema }
    }
}

impl StatisticsResolver for ArrowStatisticsResolver<'_> {
    type Key = String;
    type Stat = StandardStatistic<String>;

    fn resolve(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        ctx: &mut ResolveContext<'_, Self::Stat>,
    ) -> Option<Resolved> {
        standard::resolve(expr, &|e| self.key(e), ctx)
    }

    fn key(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<String> {
        let (column, path, _) = statistics_field(self.arrow_schema, expr)?;
        let mut name = column.name().to_string();
        for field in path {
            name.push('[');
            name.push_str(field);
            name.push(']');
        }
        Some(name)
    }

    fn standard(&self, stat: StandardStatistic<String>) -> Option<Self::Stat> {
        Some(stat)
    }
}

/// Returns the column that `expr` reads, the names of the struct fields that
/// it reads below the column, and the Arrow field of its values.
///
/// Returns `None` if a file with `arrow_schema` cannot have statistics for
/// `expr`.
fn statistics_field<'e, 's>(
    arrow_schema: &'s Schema,
    expr: &'e Arc<dyn PhysicalExpr>,
) -> Option<(&'e Column, Vec<&'e str>, &'s FieldRef)> {
    // A column is a path with no field names.
    let (column, path) = match expr.downcast_ref::<Column>() {
        Some(column) => (column, vec![]),
        None => struct_field_path(expr)?,
    };
    let (_, mut field) = arrow_schema.fields().find(column.name())?;
    // Every step is a field of a struct. A path through a map is a key
    // lookup, and a field below a list has statistics for each element,
    // not for each row.
    for name in &path {
        let DataType::Struct(fields) = field.data_type() else {
            return None;
        };
        (_, field) = fields.find(name)?;
    }
    if !path.is_empty() && field.data_type().is_nested() {
        return None;
    }
    Some((column, path, field))
}

/// Returns the struct column and the field path that `expr` reads, including
/// chained calls such as `get_field(get_field(s, 'a'), 'b')`.
///
/// This is the only code in this crate that knows which function reads a
/// field with statistics.
fn struct_field_path(expr: &Arc<dyn PhysicalExpr>) -> Option<(&Column, Vec<&str>)> {
    let func = ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(expr.as_ref())?;
    let (base, names) = func.args().split_first()?;
    let (column, mut path) = match base.downcast_ref::<Column>() {
        Some(column) => (column, vec![]),
        None => struct_field_path(base)?,
    };
    for name in names {
        path.push(name.downcast_ref::<Literal>()?.value().try_as_str()??);
    }
    (!path.is_empty()).then_some((column, path))
}

/// Returns the index of the leaf column at `path` in the struct column
/// `column`.
fn struct_field_leaf(
    column: &Column,
    path: &[&str],
    parquet_schema: &SchemaDescriptor,
) -> Option<usize> {
    parquet_schema.columns().iter().position(|leaf| {
        let parts = leaf.path().parts();
        // A leaf below a list repeats within a row, and its statistics are
        // for each element.
        leaf.max_rep_level() == 0
            && parts.len() == path.len() + 1
            && parts[0] == column.name()
            && parts[1..].iter().zip(path).all(|(part, name)| part == name)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Fields};
    use datafusion_expr::{Expr, col};
    use datafusion_functions::core::expr_fn::get_field;
    use datafusion_physical_expr::planner::logical2physical;
    use parquet::arrow::ArrowSchemaConverter;

    /// The leaf columns, in order: `s.a`, `s.inner.b`, `s.l.list.element`,
    /// `m.key_value.key`, `m.key_value.value`, `c`.
    fn schema() -> Schema {
        let int = |name: &str| Field::new(name, DataType::Int32, true);
        let inner = DataType::Struct(Fields::from(vec![int("b")]));
        let list = DataType::List(Arc::new(int("element")));
        let s = DataType::Struct(Fields::from(vec![
            int("a"),
            Field::new("inner", inner, true),
            Field::new("l", list, true),
        ]));
        let entries = DataType::Struct(Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            int("value"),
        ]));
        let map = DataType::Map(Arc::new(Field::new("key_value", entries, false)), false);
        Schema::new(vec![
            Field::new("s", s, true),
            Field::new("m", map, true),
            int("c"),
        ])
    }

    /// The result of resolving one expression.
    #[derive(Debug, PartialEq)]
    struct Resolved {
        /// The key of [`ParquetStatisticsResolver`]: the name of its
        /// field, its leaf, and the leaf of its converter.
        parquet: Option<(String, usize, Option<usize>)>,
        /// The key of [`ArrowStatisticsResolver`]
        arrow: Option<String>,
    }

    fn resolve(expr: &Expr) -> Resolved {
        let arrow_schema = schema();
        let parquet_schema = ArrowSchemaConverter::new().convert(&arrow_schema).unwrap();
        let expr = logical2physical(expr, &arrow_schema);
        let parquet =
            ParquetStatisticsResolver::new(&arrow_schema, &parquet_schema).key(&expr);
        let arrow = ArrowStatisticsResolver::new(&arrow_schema).key(&expr);
        Resolved {
            parquet: parquet.map(|key| {
                let converter = key.statistics_converter(&parquet_schema);
                (
                    key.field.name().clone(),
                    key.leaf(),
                    converter.and_then(|converter| converter.parquet_column_index()),
                )
            }),
            arrow,
        }
    }

    fn leaf(field: &str, leaf: usize, arrow: &str) -> Resolved {
        Resolved {
            parquet: Some((field.to_string(), leaf, Some(leaf))),
            arrow: Some(arrow.to_string()),
        }
    }

    #[test]
    fn struct_field_resolves_to_its_leaf() {
        assert_eq!(resolve(&get_field(col("s"), "a")), leaf("a", 0, "s[a]"));
        let b = get_field(get_field(col("s"), "inner"), "b");
        assert_eq!(resolve(&b), leaf("b", 1, "s[inner][b]"));
    }

    #[test]
    fn column_resolves_to_its_leaf() {
        assert_eq!(resolve(&col("c")), leaf("c", 5, "c"));
    }

    #[test]
    fn equal_expressions_resolve_to_equal_keys() {
        let arrow_schema = schema();
        let parquet_schema = ArrowSchemaConverter::new().convert(&arrow_schema).unwrap();
        let resolver = ParquetStatisticsResolver::new(&arrow_schema, &parquet_schema);
        let resolve = |expr: Expr| {
            resolver
                .key(&logical2physical(&expr, &arrow_schema))
                .unwrap()
        };
        // Each expression is built two times.
        let a = resolve(get_field(col("s"), "a"));
        assert_eq!(a, resolve(get_field(col("s"), "a")));
        let c = resolve(col("c"));
        assert_eq!(c, resolve(col("c")));
        assert_ne!(a, c);
    }

    #[test]
    fn nested_column_has_no_leaf() {
        // A file can hold `s`, but no single leaf column describes it.
        let nested = Resolved {
            parquet: None,
            arrow: Some("s".to_string()),
        };
        assert_eq!(resolve(&col("s")), nested);
    }

    #[test]
    fn expressions_without_statistics_have_no_key() {
        for expr in [
            // A struct
            get_field(col("s"), "inner"),
            // A list
            get_field(col("s"), "l"),
            // A key lookup in a map
            get_field(col("m"), "k"),
            // Not a field access
            col("c") + col("c"),
        ] {
            let none = Resolved {
                parquet: None,
                arrow: None,
            };
            assert_eq!(resolve(&expr), none, "{expr}");
        }
    }
}
