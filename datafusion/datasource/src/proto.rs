// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Protobuf conversions for the file-scan leaf types owned by this crate:
//! [`FileRange`], [`PartitionedFile`] and [`FileGroup`].
//!
//! These are the single copy of that wire logic, used both by the central
//! serializer in `datafusion-proto` and by the per-source `try_to_proto` hooks,
//! so the format cannot drift between them.
//!
//! Apart from [`PartitionedFile::extensions`] and [`PartitionedFile::ordering`],
//! none of these conversions need a codec or an encode/decode context: every
//! field is plain data or goes through `datafusion-proto-common`. That is why
//! they are plain [`TryFrom`] impls rather than the `try_to_proto(ctx)` /
//! `try_from_proto(node, ctx)` hooks used for plans, expressions and scan
//! configs: the standard trait can express a conversion that takes nothing but
//! the value, and the orphan rule allows it here because one side of each
//! conversion is a type this crate owns.
//!
//! The [`TryFrom`] impls return an error for a file with extensions or an
//! ordering. Only [`FileScanConfig`](crate::file_scan_config::FileScanConfig)
//! converts those.

pub(crate) mod registry;

use std::sync::Arc;

use arrow::datatypes::Schema;
use chrono::{TimeZone, Utc};
use datafusion_common::{
    DataFusionError, Result, internal_datafusion_err, not_impl_err, plan_err,
};
use datafusion_physical_expr_common::sort_expr::{
    optional_ordering_try_from_proto, optional_ordering_try_to_proto,
};
use datafusion_physical_plan::proto::{ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx};
use datafusion_proto_models::protobuf;
use object_store::ObjectMeta;
use object_store::path::Path;

use crate::file_groups::FileGroup;
use crate::{FileExtension, FileExtensions, FileRange, PartitionedFile};

impl TryFrom<&FileRange> for protobuf::FileRange {
    type Error = DataFusionError;

    fn try_from(range: &FileRange) -> Result<Self> {
        let FileRange { start, end } = range;
        Ok(protobuf::FileRange {
            start: *start,
            end: *end,
        })
    }
}

impl TryFrom<&protobuf::FileRange> for FileRange {
    type Error = DataFusionError;

    fn try_from(range: &protobuf::FileRange) -> Result<Self> {
        let protobuf::FileRange { start, end } = range;
        Ok(FileRange {
            start: *start,
            end: *end,
        })
    }
}

impl TryFrom<&PartitionedFile> for protobuf::PartitionedFile {
    type Error = DataFusionError;

    fn try_from(file: &PartitionedFile) -> Result<Self> {
        encode_partitioned_file(file, None)
    }
}

fn encode_partitioned_file(
    file: &PartitionedFile,
    ctx: Option<&ExecutionPlanEncodeCtx<'_>>,
) -> Result<protobuf::PartitionedFile> {
    let PartitionedFile {
        object_meta:
            ObjectMeta {
                location,
                last_modified,
                size,
                e_tag: _,
                version: _,
            },
        partition_values,
        range,
        statistics,
        extensions,
        ordering,
        metadata_size_hint,
        table_reference: _,
        arrow_schema,
    } = file;

    let extensions = match ctx {
        Some(ctx) => encode_extensions(location, extensions, ctx)?,
        None => {
            if let Some(extension) = extensions.iter().next() {
                return not_impl_err!(
                    "PartitionedFile '{location}' has the extension {}, which can only \
                     be serialized as part of a FileScanConfig",
                    extension.type_name()
                );
            }
            vec![]
        }
    };
    let ordering = match (ordering, ctx) {
        (Some(ordering), Some(ctx)) => {
            optional_ordering_try_to_proto(Some(ordering), &ctx.expr_ctx())?
        }
        (Some(_), None) => {
            return not_impl_err!(
                "PartitionedFile '{location}' has an ordering, which can only be \
                 serialized as part of a FileScanConfig"
            );
        }
        (None, _) => vec![],
    };

    let last_modified_ns = last_modified.timestamp_nanos_opt().ok_or_else(|| {
        DataFusionError::Plan(format!(
            "Invalid timestamp on PartitionedFile::ObjectMeta: {last_modified}"
        ))
    })? as u64;
    Ok(protobuf::PartitionedFile {
        arrow_schema: arrow_schema
            .as_ref()
            .map(|s| s.as_ref().try_into())
            .transpose()?,
        path: location.as_ref().to_owned(),
        size: *size,
        last_modified_ns,
        partition_values: partition_values
            .iter()
            .map(|v| v.try_into())
            .collect::<Result<Vec<_>, _>>()?,
        range: range.as_ref().map(TryInto::try_into).transpose()?,
        statistics: statistics.as_ref().map(|s| s.as_ref().into()),
        metadata_size_hint: metadata_size_hint
            .map(|hint| {
                u64::try_from(hint).map_err(|_| {
                    internal_datafusion_err!(
                        "PartitionedFile::metadata_size_hint {hint} overflows u64"
                    )
                })
            })
            .transpose()?,
        extensions,
        ordering,
    })
}

impl TryFrom<&protobuf::PartitionedFile> for PartitionedFile {
    type Error = DataFusionError;

    fn try_from(file: &protobuf::PartitionedFile) -> Result<Self> {
        decode_partitioned_file(file, None)
    }
}

fn decode_partitioned_file(
    file: &protobuf::PartitionedFile,
    ctx: Option<(&Schema, &ExecutionPlanDecodeCtx<'_>)>,
) -> Result<PartitionedFile> {
    let protobuf::PartitionedFile {
        path,
        size,
        last_modified_ns,
        partition_values,
        range,
        statistics,
        arrow_schema,
        metadata_size_hint,
        extensions: proto_extensions,
        ordering: proto_ordering,
    } = file;

    let extensions = match ctx {
        Some((_, ctx)) => decode_extensions(path, proto_extensions, ctx)?,
        None => {
            if !proto_extensions.is_empty() {
                return not_impl_err!(
                    "PartitionedFile '{path}' has extensions, which can only be \
                     deserialized as part of a FileScanConfig"
                );
            }
            FileExtensions::new()
        }
    };
    let ordering = match (proto_ordering.is_empty(), ctx) {
        (true, _) => None,
        (false, Some((schema, ctx))) => {
            optional_ordering_try_from_proto(proto_ordering, &ctx.expr_ctx(schema))?
        }
        (false, None) => {
            return not_impl_err!(
                "PartitionedFile '{path}' has an ordering, which can only be \
                 deserialized as part of a FileScanConfig"
            );
        }
    };

    Ok(PartitionedFile {
        object_meta: ObjectMeta {
            location: Path::parse(path.as_str()).map_err(|e| {
                internal_datafusion_err!("Invalid object_store path: {e}")
            })?,
            last_modified: Utc.timestamp_nanos(*last_modified_ns as i64),
            size: *size,
            e_tag: None,
            version: None,
        },
        partition_values: partition_values
            .iter()
            .map(|v| v.try_into())
            .collect::<Result<Vec<_>, _>>()?,
        range: range.as_ref().map(FileRange::try_from).transpose()?,
        // The wire format carries statistics for the full table schema (file + partition
        // columns), so assign directly rather than calling `with_statistics`, which would
        // append the partition column stats a second time.
        statistics: statistics
            .as_ref()
            .map(|proto_stats| proto_stats.try_into().map(Arc::new))
            .transpose()?,
        ordering,
        extensions,
        metadata_size_hint: metadata_size_hint
            .map(|hint| {
                usize::try_from(hint).map_err(|_| {
                    internal_datafusion_err!(
                        "PartitionedFile::metadata_size_hint {hint} overflows usize"
                    )
                })
            })
            .transpose()?,
        table_reference: None,
        arrow_schema: arrow_schema
            .as_ref()
            .map(|proto_schema| {
                proto_schema
                    .try_into()
                    .map(Arc::new)
                    .map_err(DataFusionError::from)
            })
            .transpose()?,
    })
}

fn encode_extensions(
    path: &Path,
    extensions: &FileExtensions,
    ctx: &ExecutionPlanEncodeCtx<'_>,
) -> Result<Vec<protobuf::FileExtensionNode>> {
    let mut extensions: Vec<_> = extensions.iter().collect();
    // The map has no order, and the same plan must encode to the same bytes.
    extensions.sort_unstable_by_key(|extension| extension.type_name());

    extensions
        .into_iter()
        .filter_map(|extension| extension.try_to_proto(ctx).transpose())
        .collect::<Result<_>>()
        .map_err(|e| {
            e.context(format!("Cannot serialize the extensions of file '{path}'"))
        })
}

fn decode_extensions(
    path: &str,
    nodes: &[protobuf::FileExtensionNode],
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Result<FileExtensions> {
    let mut extensions = FileExtensions::new();
    for node in nodes {
        let extension = ctx
            .decode_file_extension(node)?
            .downcast::<Arc<dyn FileExtension>>()
            .map(|extension| *extension)
            .map_err(|_| {
                internal_datafusion_err!("expected an Arc<dyn FileExtension>")
            })?;
        if let Some(previous) = extensions.insert_dyn(extension) {
            return plan_err!(
                "PartitionedFile '{path}' has the extension {} more than once",
                previous.type_name()
            );
        }
    }
    Ok(extensions)
}

/// Encode a file group of a scan, with the extensions and orderings of its files.
pub(crate) fn encode_file_group(
    group: &FileGroup,
    ctx: &ExecutionPlanEncodeCtx<'_>,
) -> Result<protobuf::FileGroup> {
    let files = group
        .iter()
        .map(|file| encode_partitioned_file(file, Some(ctx)))
        .collect::<Result<_>>()?;
    Ok(protobuf::FileGroup { files })
}

/// Decode a file group of a scan, with the extensions and orderings of its files.
pub(crate) fn decode_file_group(
    group: &protobuf::FileGroup,
    schema: &Schema,
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Result<FileGroup> {
    let files = group
        .files
        .iter()
        .map(|file| decode_partitioned_file(file, Some((schema, ctx))))
        .collect::<Result<_>>()?;
    Ok(FileGroup::new(files))
}

impl TryFrom<&FileGroup> for protobuf::FileGroup {
    type Error = DataFusionError;

    fn try_from(group: &FileGroup) -> Result<Self> {
        Ok(protobuf::FileGroup {
            files: group
                .files()
                .iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>>>()?,
        })
    }
}

impl TryFrom<&protobuf::FileGroup> for FileGroup {
    type Error = DataFusionError;

    fn try_from(group: &protobuf::FileGroup) -> Result<Self> {
        Ok(FileGroup::new(
            group
                .files
                .iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>>>()?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::{ScalarValue, Statistics};

    use super::*;

    #[test]
    fn partitioned_file_roundtrip_preserves_all_fields() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let pf = PartitionedFile::new_from_meta(ObjectMeta {
            location: Path::parse("foo/bar.parquet")?,
            last_modified: Utc.timestamp_nanos(1_000_000_000),
            size: 1234,
            e_tag: None,
            version: None,
        })
        .with_partition_values(vec![ScalarValue::from("2024-01-01")])
        .with_range(10, 20)
        .with_arrow_schema(Arc::clone(&schema))
        .with_statistics(Arc::new(Statistics::new_unknown(&schema)))
        .with_metadata_size_hint(12_345);

        let encoded = protobuf::PartitionedFile::try_from(&pf)?;
        let decoded = PartitionedFile::try_from(&encoded)?;

        assert_eq!(decoded.object_meta.location, pf.object_meta.location);
        assert_eq!(decoded.object_meta.size, pf.object_meta.size);
        assert_eq!(
            decoded.object_meta.last_modified,
            pf.object_meta.last_modified
        );
        assert_eq!(decoded.partition_values, pf.partition_values);
        assert_eq!(decoded.range, pf.range);
        assert_eq!(decoded.arrow_schema.as_deref(), Some(schema.as_ref()));
        // Statistics span the full table schema (file columns followed by one
        // entry per partition column), and survive the round trip intact.
        assert_eq!(
            pf.statistics.as_ref().unwrap().column_statistics.len(),
            schema.fields().len() + pf.partition_values.len()
        );
        assert_eq!(decoded.statistics, pf.statistics);
        assert_eq!(decoded.metadata_size_hint, Some(12_345));
        Ok(())
    }

    #[test]
    fn partitioned_file_metadata_size_hint_roundtrip() -> Result<()> {
        let with_hint = PartitionedFile::new("foo/bar.parquet", 100_000)
            .with_metadata_size_hint(12_345);
        let encoded = protobuf::PartitionedFile::try_from(&with_hint)?;
        assert_eq!(encoded.metadata_size_hint, Some(12_345));
        let decoded = PartitionedFile::try_from(&encoded)?;
        assert_eq!(decoded.metadata_size_hint, Some(12_345));

        let without_hint = PartitionedFile::new("foo/bar.parquet", 100_000);
        let encoded = protobuf::PartitionedFile::try_from(&without_hint)?;
        assert_eq!(encoded.metadata_size_hint, None);
        let decoded = PartitionedFile::try_from(&encoded)?;
        assert_eq!(decoded.metadata_size_hint, None);
        Ok(())
    }

    #[test]
    fn partitioned_file_path_roundtrip_percent_encoded() -> Result<()> {
        // The wire format carries the *encoded* path, so a location that already
        // contains percent escapes must survive without a second round of
        // encoding or decoding.
        let path_str = "foo/foo%2Fbar/baz%252Fqux";
        let pf = PartitionedFile::new_from_meta(ObjectMeta {
            location: Path::parse(path_str)?,
            last_modified: Utc.timestamp_nanos(1_000),
            size: 42,
            e_tag: None,
            version: None,
        });

        let encoded = protobuf::PartitionedFile::try_from(&pf)?;
        assert_eq!(encoded.path, path_str);

        let decoded = PartitionedFile::try_from(&encoded)?;
        assert_eq!(decoded.object_meta.location.as_ref(), path_str);
        assert_eq!(decoded.object_meta.location, pf.object_meta.location);
        Ok(())
    }

    #[test]
    fn partitioned_file_arrow_schema_roundtrip_preserves_metadata() -> Result<()> {
        use std::collections::HashMap;

        let arrow_schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", DataType::Utf8, true).with_metadata(HashMap::from([
                    ("field_meta".to_string(), "field_value".to_string()),
                ])),
            ],
            HashMap::from([("schema_meta".to_string(), "schema_value".to_string())]),
        ));
        let pf = PartitionedFile::new("foo/bar.parquet", 10)
            .with_arrow_schema(Arc::clone(&arrow_schema));

        let encoded = protobuf::PartitionedFile::try_from(&pf)?;
        assert!(encoded.arrow_schema.is_some());

        let decoded = PartitionedFile::try_from(&encoded)?;
        assert_eq!(decoded.arrow_schema.as_deref(), Some(arrow_schema.as_ref()));
        Ok(())
    }

    #[test]
    fn partitioned_file_from_proto_rejects_invalid_path() {
        let proto = protobuf::PartitionedFile {
            path: "foo//bar.parquet".to_string(),
            ..Default::default()
        };

        let err = PartitionedFile::try_from(&proto).unwrap_err();
        assert!(
            err.to_string().contains("Invalid object_store path"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn file_group_from_slice_matches_file_group() -> Result<()> {
        // `protobuf::FileGroup: TryFrom<&[T]>` lives in `datafusion-proto-models`,
        // generic over the element so that crate never names `PartitionedFile`.
        // This is the caller-visible half: the bound resolves via
        // `TryFrom<&PartitionedFile> for protobuf::PartitionedFile` above.
        let files = vec![
            PartitionedFile::new("a.parquet", 1),
            PartitionedFile::new("b.parquet", 2),
        ];

        let from_slice = protobuf::FileGroup::try_from(&files[..])?;
        let from_group = protobuf::FileGroup::try_from(&FileGroup::new(files))?;

        assert_eq!(from_slice, from_group);
        assert_eq!(from_slice.files.len(), 2);
        Ok(())
    }

    #[test]
    fn file_group_roundtrip() -> Result<()> {
        let group = FileGroup::new(vec![
            PartitionedFile::new("a.parquet", 1),
            PartitionedFile::new("b.parquet", 2),
        ]);

        let encoded = protobuf::FileGroup::try_from(&group)?;
        let decoded = FileGroup::try_from(&encoded)?;

        assert_eq!(decoded.len(), 2);
        assert_eq!(
            decoded.files()[1].object_meta.location,
            group.files()[1].object_meta.location
        );
        Ok(())
    }

    #[test]
    fn standalone_conversions_reject_ordering() {
        use arrow::compute::SortOptions;
        use datafusion_physical_expr::expressions::Column;
        use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};

        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("a", 0)),
            SortOptions::default(),
        )])
        .unwrap();
        let file = PartitionedFile::new("t.parquet", 10).with_ordering(Some(ordering));
        let err = protobuf::PartitionedFile::try_from(&file).unwrap_err();
        assert!(
            err.to_string().contains("has an ordering"),
            "unexpected error: {err}"
        );

        let node = protobuf::PartitionedFile {
            path: "t.parquet".to_string(),
            ordering: vec![protobuf::PhysicalSortExprNode::default()],
            ..Default::default()
        };
        let err = PartitionedFile::try_from(&node).unwrap_err();
        assert!(
            err.to_string().contains("has an ordering"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn file_group_ordering_roundtrip() -> Result<()> {
        use arrow::compute::SortOptions;
        use datafusion_common::internal_err;
        use datafusion_execution::TaskContext;
        use datafusion_expr::physical_planning_context::ScalarSubqueryResults;
        use datafusion_expr::{AggregateUDF, ScalarUDF, WindowUDF};
        use datafusion_physical_expr::expressions::Column;
        use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
        use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion_physical_plan::ExecutionPlan;
        use datafusion_physical_plan::materialized_cte::MaterializedCteBuffer;
        use datafusion_physical_plan::proto::{ExecutionPlanDecode, ExecutionPlanEncode};

        struct ColumnCodec {
            task_ctx: TaskContext,
        }

        impl ExecutionPlanEncode for ColumnCodec {
            fn encode_plan(
                &self,
                _plan: &Arc<dyn ExecutionPlan>,
            ) -> Result<protobuf::PhysicalPlanNode> {
                internal_err!("not needed")
            }

            fn encode_expr(
                &self,
                expr: &Arc<dyn PhysicalExpr>,
            ) -> Result<protobuf::PhysicalExprNode> {
                let col = expr
                    .downcast_ref::<Column>()
                    .ok_or_else(|| internal_datafusion_err!("expected Column"))?;
                Ok(protobuf::PhysicalExprNode {
                    expr_type: Some(protobuf::physical_expr_node::ExprType::Column(
                        protobuf::PhysicalColumn {
                            name: col.name().to_string(),
                            index: col.index() as u32,
                        },
                    )),
                    expr_id: None,
                })
            }

            fn encode_udf(&self, _udf: &ScalarUDF) -> Result<Option<Vec<u8>>> {
                internal_err!("not needed")
            }

            fn encode_udaf(&self, _udaf: &AggregateUDF) -> Result<Option<Vec<u8>>> {
                internal_err!("not needed")
            }

            fn encode_udwf(&self, _udwf: &WindowUDF) -> Result<Option<Vec<u8>>> {
                internal_err!("not needed")
            }
        }

        impl ExecutionPlanDecode for ColumnCodec {
            fn decode_plan(
                &self,
                _node: &protobuf::PhysicalPlanNode,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                internal_err!("not needed")
            }

            fn decode_plan_with_scalar_subquery_results(
                &self,
                _node: &protobuf::PhysicalPlanNode,
                _results: ScalarSubqueryResults,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                internal_err!("not needed")
            }

            fn decode_expr(
                &self,
                node: &protobuf::PhysicalExprNode,
                input_schema: &Schema,
            ) -> Result<Arc<dyn PhysicalExpr>> {
                let Some(protobuf::physical_expr_node::ExprType::Column(col)) =
                    &node.expr_type
                else {
                    return internal_err!("expected Column");
                };
                let index = col.index as usize;
                assert_eq!(input_schema.field(index).name(), &col.name);
                Ok(Arc::new(Column::new(&col.name, index)))
            }

            fn task_ctx(&self) -> &TaskContext {
                &self.task_ctx
            }

            fn decode_udf(
                &self,
                _name: &str,
                _payload: Option<&[u8]>,
            ) -> Result<Arc<ScalarUDF>> {
                internal_err!("not needed")
            }

            fn decode_udaf(
                &self,
                _name: &str,
                _payload: Option<&[u8]>,
            ) -> Result<Arc<AggregateUDF>> {
                internal_err!("not needed")
            }

            fn decode_udwf(
                &self,
                _name: &str,
                _payload: Option<&[u8]>,
            ) -> Result<Arc<WindowUDF>> {
                internal_err!("not needed")
            }

            fn materialized_cte_buffer(
                &self,
                _encoded_id: u64,
                _name: &str,
            ) -> Result<Arc<MaterializedCteBuffer>> {
                internal_err!("not needed")
            }
        }

        let schema = Schema::new(vec![
            Field::new("ts", DataType::Int64, false),
            Field::new("id", DataType::Int32, true),
        ]);
        let ordering = LexOrdering::new(vec![
            PhysicalSortExpr::new(
                Arc::new(Column::new("ts", 0)),
                SortOptions {
                    descending: true,
                    nulls_first: true,
                },
            ),
            PhysicalSortExpr::new(
                Arc::new(Column::new("id", 1)),
                SortOptions {
                    descending: false,
                    nulls_first: false,
                },
            ),
        ])
        .unwrap();

        let group = FileGroup::new(vec![
            PartitionedFile::new("ordered.parquet", 100)
                .with_ordering(Some(ordering.clone())),
            PartitionedFile::new("unordered.parquet", 200),
        ]);

        let codec = ColumnCodec {
            task_ctx: TaskContext::default(),
        };
        let encoded = encode_file_group(&group, &ExecutionPlanEncodeCtx::new(&codec))?;
        assert_eq!(encoded.files[0].ordering.len(), 2);
        assert!(encoded.files[1].ordering.is_empty());

        let decoded =
            decode_file_group(&encoded, &schema, &ExecutionPlanDecodeCtx::new(&codec))?;
        assert_eq!(decoded.files()[0].ordering.as_ref(), Some(&ordering));
        assert_eq!(decoded.files()[1].ordering, None);
        Ok(())
    }
}
