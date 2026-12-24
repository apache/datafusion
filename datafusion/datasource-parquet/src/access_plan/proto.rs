// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Protobuf conversions for the types that select the rows of a Parquet scan.

use arrow::buffer::{BooleanBuffer, Buffer};
use datafusion_common::utils::{usize_from_wire, usize_to_wire};
use datafusion_common::{DataFusionError, Result, plan_datafusion_err, plan_err};
use datafusion_proto_models::datafusion_common::EmptyMessage;
use datafusion_proto_models::protobuf::{
    FileExtensionNode, ParquetAccessPlanNode, ParquetRowGroupAccessNode, ParquetRowMask,
    ParquetRowRuns, ParquetRowSelectionNode, file_extension_node::ExtensionType,
    parquet_row_group_access_node::Access, parquet_row_selection_node::Selection,
};
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};

use super::{ParquetAccessPlan, ParquetRowSelection, RowGroupAccess};

pub(super) fn encode_access_plan(plan: &ParquetAccessPlan) -> Result<FileExtensionNode> {
    Ok(FileExtensionNode {
        extension_type: Some(ExtensionType::ParquetAccessPlan(plan.try_into()?)),
    })
}

pub(super) fn encode_row_selection(
    selection: &ParquetRowSelection,
) -> Result<FileExtensionNode> {
    Ok(FileExtensionNode {
        extension_type: Some(ExtensionType::ParquetRowSelection(selection.try_into()?)),
    })
}

impl TryFrom<&ParquetRowSelection> for ParquetRowSelectionNode {
    type Error = DataFusionError;

    fn try_from(selection: &ParquetRowSelection) -> Result<Self> {
        encode_selection(selection.selection())
    }
}

impl TryFrom<&ParquetRowSelectionNode> for ParquetRowSelection {
    type Error = DataFusionError;

    fn try_from(node: &ParquetRowSelectionNode) -> Result<Self> {
        Ok(Self::new(decode_selection(node)?))
    }
}

impl TryFrom<&ParquetAccessPlan> for ParquetAccessPlanNode {
    type Error = DataFusionError;

    fn try_from(plan: &ParquetAccessPlan) -> Result<Self> {
        let ParquetAccessPlan {
            row_groups,
            fully_matched,
        } = plan;
        let row_groups = row_groups
            .iter()
            .zip(fully_matched)
            .map(|(access, fully_matched)| {
                let access = match access {
                    RowGroupAccess::Skip => Access::Skip(EmptyMessage {}),
                    RowGroupAccess::Scan => Access::Scan(EmptyMessage {}),
                    RowGroupAccess::Selection(selection) => {
                        Access::Selection(encode_selection(selection)?)
                    }
                };
                Ok(ParquetRowGroupAccessNode {
                    access: Some(access),
                    fully_matched: *fully_matched,
                })
            })
            .collect::<Result<_>>()?;
        Ok(ParquetAccessPlanNode { row_groups })
    }
}

impl TryFrom<&ParquetAccessPlanNode> for ParquetAccessPlan {
    type Error = DataFusionError;

    fn try_from(node: &ParquetAccessPlanNode) -> Result<Self> {
        let mut plan = ParquetAccessPlan::new_none(node.row_groups.len());
        for (idx, row_group) in node.row_groups.iter().enumerate() {
            let access = match &row_group.access {
                Some(Access::Skip(_)) => RowGroupAccess::Skip,
                Some(Access::Scan(_)) => RowGroupAccess::Scan,
                Some(Access::Selection(selection)) => {
                    RowGroupAccess::Selection(decode_selection(selection)?)
                }
                None => {
                    return plan_err!("ParquetRowGroupAccessNode is missing its access");
                }
            };
            plan.set(idx, access);
            if row_group.fully_matched {
                plan.mark_fully_matched(idx);
            }
        }
        Ok(plan)
    }
}

/// Keeps the representation of `selection`, because a dense selection is smaller
/// as a mask and a clustered one is smaller as runs.
fn encode_selection(selection: &RowSelection) -> Result<ParquetRowSelectionNode> {
    let selection = if let Some(mask) = selection.as_mask() {
        let mut bits = mask.sliced().to_vec();
        bits.truncate(mask.len().div_ceil(8));
        Selection::Mask(ParquetRowMask {
            row_count: usize_to_wire(mask.len(), "ParquetRowMask", "row_count")?,
            bits,
        })
    } else {
        let mut lengths = Vec::new();
        for selector in selection.iter() {
            if lengths.is_empty() && !selector.skip {
                lengths.push(0);
            }
            lengths.push(usize_to_wire(
                selector.row_count,
                "ParquetRowRuns",
                "lengths",
            )?);
        }
        Selection::Runs(ParquetRowRuns { lengths })
    };
    Ok(ParquetRowSelectionNode {
        selection: Some(selection),
    })
}

fn decode_selection(node: &ParquetRowSelectionNode) -> Result<RowSelection> {
    match &node.selection {
        Some(Selection::Runs(ParquetRowRuns { lengths })) => {
            let mut total = 0usize;
            let mut selectors = Vec::with_capacity(lengths.len());
            for (idx, length) in lengths.iter().enumerate() {
                let row_count = usize_from_wire(*length, "ParquetRowRuns", "lengths")?;
                total = total.checked_add(row_count).ok_or_else(|| {
                    plan_datafusion_err!("ParquetRowRuns has too many rows")
                })?;
                let skip = idx % 2 == 0;
                selectors.push(RowSelector { row_count, skip });
            }
            Ok(selectors.into())
        }
        Some(Selection::Mask(ParquetRowMask { row_count, bits })) => {
            let row_count = usize_from_wire(*row_count, "ParquetRowMask", "row_count")?;
            if bits.len() != row_count.div_ceil(8) {
                return plan_err!(
                    "ParquetRowMask has {} bytes for {row_count} rows",
                    bits.len()
                );
            }
            let bits = Buffer::from(bits.as_slice());
            Ok(BooleanBuffer::new(bits, 0, row_count).into())
        }
        None => plan_err!("ParquetRowSelectionNode is missing its selection"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selectors() -> RowSelection {
        vec![
            RowSelector::select(3),
            RowSelector::skip(2),
            RowSelector::select(1),
        ]
        .into()
    }

    #[test]
    fn selection_keeps_its_representation() -> Result<()> {
        // The slice starts inside a byte.
        let mask = BooleanBuffer::from(vec![
            false, true, false, true, true, false, false, true, true, false, true, true,
        ])
        .slice(3, 9);
        for selection in [
            selectors(),
            vec![RowSelector::skip(4), RowSelector::select(1)].into(),
            RowSelection::default(),
            mask.into(),
        ] {
            let decoded = decode_selection(&encode_selection(&selection)?)?;
            assert_eq!(decoded, selection);
            assert_eq!(decoded.as_mask().is_some(), selection.as_mask().is_some());
        }
        Ok(())
    }

    #[test]
    fn selectors_alternate_from_a_skipped_run() -> Result<()> {
        let node = encode_selection(&selectors())?;
        assert_eq!(
            node.selection,
            Some(Selection::Runs(ParquetRowRuns {
                lengths: vec![0, 3, 2, 1]
            }))
        );
        Ok(())
    }

    #[test]
    fn access_plan_round_trips() -> Result<()> {
        let mut plan = ParquetAccessPlan::new(vec![
            RowGroupAccess::Skip,
            RowGroupAccess::Scan,
            RowGroupAccess::Selection(selectors()),
        ]);
        plan.mark_fully_matched(1);
        let node = ParquetAccessPlanNode::try_from(&plan)?;
        assert_eq!(ParquetAccessPlan::try_from(&node)?, plan);
        Ok(())
    }

    #[test]
    fn invalid_selections_are_errors() {
        for (selection, expected) in [
            (
                Selection::Runs(ParquetRowRuns {
                    lengths: vec![u64::MAX, 1],
                }),
                "too many rows",
            ),
            (
                Selection::Mask(ParquetRowMask {
                    row_count: 9,
                    bits: vec![0xff],
                }),
                "1 bytes for 9 rows",
            ),
        ] {
            let selection = Some(selection);
            let err =
                decode_selection(&ParquetRowSelectionNode { selection }).unwrap_err();
            assert!(err.to_string().contains(expected), "{err}");
        }
    }
}
