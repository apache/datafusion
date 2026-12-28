// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Pruning of the batches [`BoundedWindowAggExec`] keeps across input batches.
//!
//! The operator extends them with `concat` and drops the rows it is done with.
//! A slice of a `Utf8View` / `BinaryView` array keeps the whole data buffer
//! list and `concat` copies the lists of its inputs, so with plain slices the
//! list would grow by the buffers of every batch received. [`prune_batch_prefix`]
//! rewrites the kept view columns to list only the buffers they reference.
//!
//! [`BoundedWindowAggExec`]: super::BoundedWindowAggExec

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, OffsetSizeTrait, RecordBatchOptions, UInt32Array,
    new_empty_array,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::take;
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion_common::utils::memory::RecordBatchMemoryCounter;
use datafusion_common::utils::{compact_view_buffers, offset_span};
use datafusion_common::{HashMap, Result};

use crate::byte_view::referenced_buffers;

/// See [`should_compact`].
const ROWS_PER_NEW_ENTRY: usize = 4096;

/// See [`copy_if_sparse`].
const EMITTED_PER_COPIED_ROW: usize = 4;

/// Whether the size of a row can vary, assumed for all nested types. A copied
/// dictionary shares its values, so only its keys count.
fn has_variable_width(data_type: &DataType) -> bool {
    !data_type.is_primitive()
        && !matches!(
            data_type,
            DataType::Null
                | DataType::Boolean
                | DataType::FixedSizeBinary(_)
                | DataType::Dictionary(_, _)
        )
}

/// The indices of the `Utf8View` and `BinaryView` columns of `schema`.
pub(super) fn view_column_indices(schema: &SchemaRef) -> Vec<usize> {
    schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            matches!(field.data_type(), DataType::Utf8View | DataType::BinaryView)
        })
        .map(|(index, _)| index)
        .collect()
}

/// Whether a view column with `n_rows` kept rows and `n_buffers` listed
/// buffers is due for compaction, given its `watermark`: the list length
/// right after its previous attempt (0 before the first).
///
/// An attempt scans the kept rows, so the list must have at least doubled
/// since the previous attempt (a frame referencing `W` buffers is rescanned
/// only after `W` new entries) and grown by one entry per
/// `ROWS_PER_NEW_ENTRY` kept rows (the scan is charged to the entries added).
/// A list that stops growing is re-examined only when pruning lowers the
/// row term enough, so it can keep buffers its rows no longer reference.
fn should_compact(n_rows: usize, n_buffers: usize, watermark: usize) -> bool {
    n_buffers >= (2 * watermark).max(watermark + n_rows / ROWS_PER_NEW_ENTRY + 1)
}

/// Returns `batch` without its first `n_prune` rows, like `batch.slice`, but
/// with each due view column listing only the data buffers its kept views
/// reference. `view_columns` are the batch's view columns
/// ([`view_column_indices`]) and `watermarks` their bookkeeping, updated here.
/// With nothing kept, the columns are empty arrays that hold no buffers.
/// Otherwise, with no view column due, this is exactly the plain slice.
pub(super) fn prune_batch_prefix(
    batch: &RecordBatch,
    n_prune: usize,
    view_columns: &[usize],
    watermarks: &mut [usize],
) -> Result<RecordBatch> {
    debug_assert_eq!(view_columns.len(), watermarks.len());
    let n_keep = batch.num_rows() - n_prune;
    if n_keep == 0 {
        watermarks.fill(0);
        return Ok(RecordBatch::new_empty(batch.schema()));
    }
    let kept = batch.slice(n_prune, n_keep);
    let due: Vec<usize> = (0..view_columns.len())
        .filter(|&i| {
            let n_buffers = view_buffer_count(batch.column(view_columns[i]));
            should_compact(n_keep, n_buffers, watermarks[i])
        })
        .collect();
    if due.is_empty() {
        return Ok(kept);
    }

    let mut columns = kept.columns().to_vec();
    // Columns that are the same array in `batch` are rewritten once and stay
    // shared.
    let mut rewritten: HashMap<*const (), ArrayRef> = HashMap::with_capacity(due.len());
    for i in due {
        let column = view_columns[i];
        let compacted = rewritten
            .entry(Arc::as_ptr(batch.column(column)).cast::<()>())
            .or_insert_with(|| {
                compact_view_column(&columns[column])
                    .unwrap_or_else(|| Arc::clone(&columns[column]))
            });
        watermarks[i] = view_buffer_count(compacted);
        columns[column] = Arc::clone(compacted);
    }
    Ok(RecordBatch::try_new_with_options(
        kept.schema(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(n_keep)),
    )?)
}

/// [`prune_batch_prefix`] for one array, such as the results a window
/// expression keeps for a partition; `watermark` is its bookkeeping, or `None`
/// if it is not a view array.
pub(super) fn prune_array_prefix(
    array: &ArrayRef,
    n_prune: usize,
    watermark: Option<&mut usize>,
) -> ArrayRef {
    let n_keep = array.len() - n_prune;
    let kept = if n_keep == 0 && array.get_buffer_memory_size() >= 1024 {
        new_empty_array(array.data_type())
    } else {
        array.slice(n_prune, n_keep)
    };
    let Some(watermark) = watermark else {
        return kept;
    };
    if n_keep == 0 {
        *watermark = 0;
    }
    if !should_compact(n_keep, view_buffer_count(&kept), *watermark) {
        return kept;
    }
    let pruned = compact_view_column(&kept).unwrap_or(kept);
    *watermark = view_buffer_count(&pruned);
    pruned
}

/// Applies [`copy_if_sparse`] to the columns of `batch`, which pay for its rows
/// once, and lowers the `watermarks` of the copied view columns.
pub(super) fn copy_batch_if_sparse(
    batch: &mut RecordBatch,
    view_columns: &[usize],
    watermarks: &mut [usize],
    copy_budget: &mut usize,
) -> Result<()> {
    debug_assert_eq!(view_columns.len(), watermarks.len());
    let mut columns: Option<Vec<ArrayRef>> = None;
    let mut budget_left = *copy_budget;
    for (i, column) in batch.columns().iter().enumerate() {
        let mut column_budget = *copy_budget;
        if let Some(copy) = copy_if_sparse(column, &mut column_budget)? {
            budget_left = budget_left.min(column_budget);
            columns.get_or_insert_with(|| batch.columns().to_vec())[i] = copy;
        }
    }
    *copy_budget = budget_left;
    if let Some(columns) = columns {
        for (&column, watermark) in view_columns.iter().zip(watermarks) {
            *watermark = (*watermark).min(view_buffer_count(&columns[column]));
        }
        *batch = RecordBatch::try_new(batch.schema(), columns)?;
    }
    Ok(())
}

/// [`copy_if_sparse`] in place, which lowers the `watermark` of a view array.
pub(super) fn copy_array_if_sparse(
    array: &mut ArrayRef,
    watermark: Option<&mut usize>,
    copy_budget: &mut usize,
) -> Result<()> {
    if let Some(copy) = copy_if_sparse(array, copy_budget)? {
        if let Some(watermark) = watermark {
            *watermark = (*watermark).min(view_buffer_count(&copy));
        }
        *array = copy;
    }
    Ok(())
}

/// Returns a copy of `array` if its rows use less than half of its backing
/// buffers and `copy_budget` covers the copy.
///
/// A variable-width column can be sparse again after every input batch, because
/// new rows bring all of their buffers, such as a Parquet page or the strings of
/// a whole sorted input. So that each value is copied a bounded number of times,
/// however wide the frame is, a copy of such a column spends
/// [`EMITTED_PER_COPIED_ROW`] per row, and the stream adds the rows it emits.
/// One budget for all partitions lets a few kept rows be copied right away.
fn copy_if_sparse(array: &ArrayRef, copy_budget: &mut usize) -> Result<Option<ArrayRef>> {
    let Ok(len) = u32::try_from(array.len()) else {
        return Ok(None);
    };
    let cost = if has_variable_width(array.data_type()) {
        array.len().saturating_mul(EMITTED_PER_COPIED_ROW)
    } else {
        0
    };
    if cost > *copy_budget {
        return Ok(None);
    }
    // `get_buffer_memory_size` counts a buffer each time it is listed, and `concat`
    // lists a Parquet dictionary page once per input. Pruning shortens such a list
    // only for a view column, so a nested column needs a copy to reset it.
    let held = if array.data_type().is_nested() {
        array.get_buffer_memory_size()
    } else {
        RecordBatchMemoryCounter::new().count_array(array)
    };
    if held <= 4096 || held <= used_memory(array)?.saturating_mul(2) {
        return Ok(None);
    }
    *copy_budget -= cost;
    let indices = UInt32Array::from_iter_values(0..len);
    Ok(Some(compact_view_buffers(take(array, &indices, None)?)))
}

/// Bytes of backing buffers actually referenced by `array`.
///
/// Unlike [`ArrayData::get_slice_memory_size`], excludes unreferenced view data
/// buffers and list elements. Dictionary values count as used because `take`
/// shares them.
///
/// [`ArrayData::get_slice_memory_size`]: arrow::array::ArrayData::get_slice_memory_size
fn used_memory(array: &dyn Array) -> Result<usize> {
    fn list<O: OffsetSizeTrait>(
        offsets: &OffsetBuffer<O>,
        values: &dyn Array,
    ) -> Result<usize> {
        let (start, len) = offset_span(offsets);
        Ok(size_of_val(offsets.as_ref()) + used_memory(&values.slice(start, len))?)
    }
    let nulls = array.nulls().map_or(0, |n| n.len().div_ceil(8));
    match array.data_type() {
        DataType::Utf8View => {
            let array = array.as_string_view();
            Ok(nulls
                + size_of_val(array.views().as_ref())
                + array.total_buffer_bytes_used())
        }
        DataType::BinaryView => {
            let array = array.as_binary_view();
            Ok(nulls
                + size_of_val(array.views().as_ref())
                + array.total_buffer_bytes_used())
        }
        DataType::List(_) => {
            let array = array.as_list::<i32>();
            Ok(nulls + list(array.offsets(), array.values())?)
        }
        DataType::LargeList(_) => {
            let array = array.as_list::<i64>();
            Ok(nulls + list(array.offsets(), array.values())?)
        }
        DataType::Map(_, _) => {
            let array = array.as_map();
            Ok(nulls + list(array.offsets(), array.entries())?)
        }
        DataType::FixedSizeList(_, _) => {
            Ok(nulls + used_memory(array.as_fixed_size_list().values())?)
        }
        DataType::Struct(_) => {
            let columns = array.as_struct().columns();
            let children: usize = columns
                .iter()
                .map(|column| used_memory(column))
                .sum::<Result<_>>()?;
            Ok(nulls + children)
        }
        _ => Ok(array.to_data().get_slice_memory_size()?),
    }
}

/// The number of data buffers a view column lists; 0 for other types.
pub(super) fn view_buffer_count(column: &ArrayRef) -> usize {
    match column.data_type() {
        DataType::Utf8View => column.as_string_view().data_buffers().len(),
        DataType::BinaryView => column.as_binary_view().data_buffers().len(),
        _ => 0,
    }
}

/// `column` listing only the buffers its views reference, or `None` if it
/// already does (see [`referenced_buffers`]).
fn compact_view_column(column: &ArrayRef) -> Option<ArrayRef> {
    match column.data_type() {
        DataType::Utf8View => referenced_buffers(column.as_string_view())
            .map(|array| Arc::new(array) as ArrayRef),
        DataType::BinaryView => referenced_buffers(column.as_binary_view())
            .map(|array| Arc::new(array) as ArrayRef),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::{BinaryViewArray, Int32Array, StringViewArray, StringViewBuilder};
    use arrow::buffer::{Buffer, NullBuffer};
    use arrow::compute::concat;

    fn long(i: usize) -> String {
        format!("a value longer than twelve bytes, number {i:06}")
    }

    /// `values.len()` rows listing as many data buffers.
    fn one_buffer_per_row(values: std::ops::Range<usize>) -> ArrayRef {
        let parts: Vec<_> = values
            .map(|i| StringViewArray::from(vec![long(i)]))
            .collect();
        concat(&parts.iter().map(|a| a as &dyn Array).collect::<Vec<_>>()).unwrap()
    }

    fn batch_of(columns: Vec<ArrayRef>) -> RecordBatch {
        let named = columns
            .into_iter()
            .enumerate()
            .map(|(i, c)| (format!("c{i}"), c));
        RecordBatch::try_from_iter(named).unwrap()
    }

    fn n_buffers(batch: &RecordBatch, column: usize) -> usize {
        view_buffer_count(batch.column(column))
    }

    fn strings(batch: &RecordBatch, column: usize) -> Vec<Option<String>> {
        let s = batch.column(column).as_string_view();
        s.iter().map(|v| v.map(str::to_string)).collect()
    }

    /// Nulls (one a long view masked null), inline values, an input slice
    /// with a non-zero offset, a `BinaryView` column and two columns that are
    /// the same array; then nothing kept; then only inline and null rows kept.
    #[test]
    fn remap_keeps_values_nulls_and_shared_columns() -> Result<()> {
        let mixed: StringViewArray = vec![Some("inline"), None, Some(long(6).as_str())]
            .into_iter()
            .collect();
        let all = concat(&[one_buffer_per_row(0..6).as_ref(), &mixed])?;
        let s = all.as_string_view();
        // Row 4, a long view into buffer 4, masked null.
        let nulls = NullBuffer::from_iter((0..9).map(|i| i != 4));
        let masked = StringViewArray::new(
            s.views().clone(),
            s.data_buffers().to_vec(),
            Some(nulls),
        );
        let masked: ArrayRef = Arc::new(masked.slice(1, 8));
        let binary: BinaryViewArray = (0..9).map(|i| Some(long(10 + i))).collect();
        let binary = concat(&[&binary.slice(1, 3), &binary.slice(4, 5)])?;
        let b = batch_of(vec![Arc::clone(&masked), masked, binary]);
        assert_eq!((n_buffers(&b, 0), n_buffers(&b, 2)), (7, 2));

        // Keep rows 3.. of the slice: masked null, 5, inline, null, 6.
        let mut watermarks = [0; 3];
        let pruned = prune_batch_prefix(&b, 3, &[0, 1, 2], &mut watermarks)?;
        assert_eq!(strings(&pruned, 0), strings(&b.slice(3, 5), 0));
        assert_eq!(pruned.column(0).as_string_view().views()[0], 0);
        assert!(Arc::ptr_eq(pruned.column(0), pruned.column(1)));
        assert_eq!(
            pruned.column(2).as_binary_view().value(4),
            long(18).as_bytes()
        );
        assert_eq!(watermarks, [2, 2, 1]);

        let emptied = prune_batch_prefix(&pruned, 5, &[0, 1, 2], &mut watermarks)?;
        assert_eq!((n_buffers(&emptied, 0), n_buffers(&emptied, 2)), (0, 0));
        assert_eq!(watermarks, [0; 3]);

        let short = concat(&[one_buffer_per_row(0..2).as_ref(), &mixed.slice(0, 2)])?;
        let mut watermarks = [1];
        let pruned =
            prune_batch_prefix(&batch_of(vec![short]), 2, &[0], &mut watermarks)?;
        assert_eq!(strings(&pruned, 0), [Some("inline".to_string()), None]);
        assert_eq!((pruned.num_rows(), n_buffers(&pruned, 0)), (2, 0));
        assert_eq!(watermarks, [0]);
        Ok(())
    }

    /// Repeated entries of one buffer are merged without copying it; entries
    /// exposing different ranges of one allocation stay separate.
    #[test]
    fn entries_are_identified_by_pointer_and_length() -> Result<()> {
        let repeated = Buffer::from_vec(vec![b'x'; 1024]);
        let allocation = Buffer::from_vec(vec![b'y'; 64]);
        let mut builder = StringViewBuilder::new();
        for _ in 0..100 {
            let block = builder.append_block(repeated.clone());
            builder.try_append_view(block, 0, 1024)?;
        }
        for offset in [0, 32] {
            let block = builder.append_block(allocation.slice_with_length(offset, 32));
            builder.try_append_view(block, 0, 32)?;
        }
        let b = batch_of(vec![Arc::new(builder.finish())]);

        let mut watermarks = [0];
        let pruned = prune_batch_prefix(&b, 1, &[0], &mut watermarks)?;
        let s = pruned.column(0).as_string_view();
        assert_eq!(s.data_buffers().len(), 3);
        assert_eq!(s.data_buffers()[0].as_ptr(), repeated.as_ptr());
        assert_eq!(
            (s.value(98).len(), s.value(100)),
            (1024, "y".repeat(32).as_str())
        );
        Ok(())
    }

    /// Without view columns, or with none due, the result is the plain slice.
    #[test]
    fn no_view_column_due_is_a_plain_slice() -> Result<()> {
        let numbers = batch_of(vec![Arc::new(Int32Array::from(vec![1, 2, 3]))]);
        for n_prune in 0..=3 {
            let pruned = prune_batch_prefix(&numbers, n_prune, &[], &mut [])?;
            assert_eq!(pruned, numbers.slice(n_prune, 3 - n_prune));
        }
        // Four buffers, only one referenced by the kept row, but the list
        // has not doubled since an attempt that left three.
        let b = batch_of(vec![one_buffer_per_row(0..4)]);
        let mut watermarks = [3];
        let pruned = prune_batch_prefix(&b, 3, &[0], &mut watermarks)?;
        assert_eq!(pruned, b.slice(3, 1));
        // The same views and data buffers, not copies.
        let ptrs = |b: &RecordBatch| {
            let s = b.column(0).as_string_view();
            let buffers: Vec<_> = s.data_buffers().iter().map(|b| b.as_ptr()).collect();
            (s.views().as_ptr(), buffers)
        };
        assert_eq!(ptrs(&pruned), ptrs(&b.slice(3, 1)));
        assert_eq!((n_buffers(&pruned, 0), watermarks[0]), (4, 3));
        Ok(())
    }

    /// The operator's loop over a frame spanning 100 batches: `s` keeps 100
    /// live buffers and is rescanned only once its list has doubled; `t`
    /// lists one buffer once per batch and is compacted on every prune,
    /// independently of `s`.
    #[test]
    fn attempts_are_amortized_per_column() -> Result<()> {
        assert!(!should_compact(1, 0, 0) && should_compact(1, 1, 0));
        assert!(!should_compact(1_000_000, 244, 0));
        assert!(!should_compact(1_000_000, 366, 122));
        assert!(should_compact(1_000_000, 367, 122));

        let t_all: ArrayRef = Arc::new(StringViewArray::from_iter_values(
            (0..200).map(|i| long(1000 + i)),
        ));
        let rows = |range: std::ops::Range<usize>| {
            let t = t_all.slice(range.start, range.len());
            batch_of(vec![one_buffer_per_row(range), t])
        };
        let mut kept = rows(0..100);
        let mut watermarks = [0, 0];
        kept = prune_batch_prefix(&kept, 0, &[0, 1], &mut watermarks)?;
        assert_eq!(watermarks, [100, 1]);
        for i in 100..200 {
            let extended =
                arrow::compute::concat_batches(&kept.schema(), [&kept, &rows(i..i + 1)])?;
            kept = prune_batch_prefix(&extended, 1, &[0, 1], &mut watermarks)?;
            // Untouched until the 100th addition doubles the list.
            let expected = if i < 199 { i + 1 } else { 100 };
            assert_eq!(n_buffers(&kept, 0), expected, "after batch {i}");
            assert_eq!((n_buffers(&kept, 1), watermarks), (1, [100, 1]));
        }
        let expected: Vec<_> = (100..200).map(|i| Some(long(i))).collect();
        assert_eq!(strings(&kept, 0), expected);
        Ok(())
    }

    /// `prune_array_prefix` amortizes its attempts like `prune_batch_prefix`
    /// and empties a fully pruned array.
    #[test]
    fn array_attempts_are_amortized() -> Result<()> {
        let mut watermark = 0;
        let mut kept =
            prune_array_prefix(&one_buffer_per_row(0..100), 0, Some(&mut watermark));
        assert_eq!(watermark, 100);
        for i in 100..200 {
            let extended =
                concat(&[kept.as_ref(), one_buffer_per_row(i..i + 1).as_ref()])?;
            kept = prune_array_prefix(&extended, 1, Some(&mut watermark));
            // Untouched until the 100th addition doubles the list.
            let expected = if i < 199 { i + 1 } else { 100 };
            assert_eq!(view_buffer_count(&kept), expected, "after row {i}");
        }
        let s = kept.as_string_view();
        let expected: Vec<_> = (100..200).map(long).collect();
        assert_eq!(s.iter().map(Option::unwrap).collect::<Vec<_>>(), expected);

        let emptied = prune_array_prefix(&kept, 100, Some(&mut watermark));
        assert_eq!(
            (emptied.len(), emptied.get_buffer_memory_size(), watermark),
            (0, 0, 0)
        );
        Ok(())
    }

    #[test]
    fn copies_rows_that_use_a_small_part_of_their_buffers() -> Result<()> {
        use arrow::array::{
            BooleanArray, DictionaryArray, FixedSizeBinaryArray, FixedSizeListArray,
            GenericListArray, Int64Array, MapArray, StringArray, StructArray,
        };
        use arrow::datatypes::{Field, Int32Type};

        const ROWS: usize = 10_000;
        let values: Vec<String> = (0..ROWS).map(long).collect();
        let view: ArrayRef = Arc::new(StringViewArray::from_iter_values(&values));
        let binary_view: ArrayRef = Arc::new(BinaryViewArray::from_iter_values(
            values.iter().map(String::as_bytes),
        ));
        fn list<O: OffsetSizeTrait>(values: ArrayRef) -> ArrayRef {
            let field =
                Arc::new(Field::new_list_field(values.data_type().clone(), false));
            let offsets = OffsetBuffer::<O>::from_repeated_length(1, ROWS);
            Arc::new(GenericListArray::new(field, offsets, values, None))
        }
        let ints: ArrayRef = Arc::new(Int64Array::from_iter_values(0..ROWS as i64));
        let few_values: DictionaryArray<Int32Type> =
            (0..ROWS).map(|i| ["a", "b"][i % 2]).collect();
        let field = Arc::new(Field::new("f", DataType::Utf8View, false));
        let entries = StructArray::from(vec![
            (
                Arc::new(Field::new("k", DataType::Int64, false)),
                Arc::clone(&ints),
            ),
            (Arc::clone(&field), Arc::clone(&view)),
        ]);
        let map = MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::from_repeated_length(1, ROWS),
            entries,
            None,
            false,
        );
        let item = Arc::new(Field::new_list_field(DataType::Utf8View, false));
        let columns: Vec<ArrayRef> = vec![
            Arc::clone(&ints),
            Arc::new(StringArray::from_iter_values(&values)),
            Arc::clone(&view),
            binary_view,
            Arc::new(few_values),
            Arc::new(FixedSizeBinaryArray::try_from_iter(values.iter())?),
            list::<i32>(Arc::clone(&ints)),
            list::<i32>(Arc::clone(&view)),
            list::<i64>(Arc::clone(&view)),
            Arc::new(FixedSizeListArray::new(item, 1, Arc::clone(&view), None)),
            Arc::new(map),
            Arc::new(StructArray::from(vec![(field, Arc::clone(&view))])),
        ];
        let mut budget = usize::MAX;
        for column in columns {
            let data_type = column.data_type();
            let size = column.get_buffer_memory_size();

            let slice = column.slice(ROWS - 100, 100);
            let copy = copy_if_sparse(&slice, &mut budget)?.unwrap();
            assert_eq!(&copy, &slice);
            let copy_size = copy.get_buffer_memory_size();
            assert!(copy_size < size / 10, "{data_type}: {copy_size} of {size}");
            let is_free = matches!(
                data_type,
                DataType::Int64
                    | DataType::Dictionary(_, _)
                    | DataType::FixedSizeBinary(_)
            );
            let without_budget = copy_if_sparse(&slice, &mut 0)?;
            assert_eq!(without_budget.is_some(), is_free, "{data_type}");

            let slice = column.slice(0, ROWS * 3 / 4);
            assert!(
                copy_if_sparse(&slice, &mut budget)?.is_none(),
                "{data_type}"
            );
        }

        let nulls = NullBuffer::from_iter((0..40_000).map(|i| i % 2 == 0));
        let empty_struct: ArrayRef =
            Arc::new(StructArray::new_empty_fields(40_000, Some(nulls)));
        assert!(empty_struct.get_buffer_memory_size() > 4096);
        assert!(copy_if_sparse(&empty_struct, &mut budget)?.is_none());

        let small: [ArrayRef; 2] = [
            Arc::new(BooleanArray::from(vec![true])),
            Arc::new(Int64Array::from(vec![Some(1), None])),
        ];
        for array in small {
            assert!(copy_if_sparse(&array, &mut budget)?.is_none());
        }
        Ok(())
    }

    /// `concat` lists a shared buffer, such as a Parquet dictionary page, once
    /// per input. A copy would repeat its values for every row.
    #[test]
    fn rows_that_share_a_repeated_buffer_are_not_copied() -> Result<()> {
        use arrow::array::StructArray;
        let page = Buffer::from_vec(vec![b'x'; 100_000]);
        let mut builder = StringViewBuilder::new();
        for _ in 0..10 {
            let block = builder.append_block(page.clone());
            for i in 0..100 {
                builder.try_append_view(block, i * 100, 100)?;
            }
        }
        let array: ArrayRef = Arc::new(builder.finish());
        assert!(array.get_buffer_memory_size() > 1_000_000);
        assert!(copy_if_sparse(&array, &mut { usize::MAX })?.is_none());

        // Pruning does not shorten the buffer list of a nested view array
        let nested: ArrayRef = Arc::new(StructArray::try_from(vec![("s", array)])?);
        let copy = copy_if_sparse(&nested, &mut { usize::MAX })?.unwrap();
        assert_eq!(view_buffer_count(copy.as_struct().column(0)), 1);
        Ok(())
    }

    #[test]
    fn variable_width_columns_of_a_batch_pay_for_its_rows_once() -> Result<()> {
        let ints: ArrayRef = Arc::new(Int32Array::from_iter_values(0..10_000));
        let views = one_buffer_per_row(0..200);
        let mut batch = batch_of(vec![
            ints.slice(0, 10),
            views.slice(0, 10),
            views.slice(190, 10),
        ]);
        let expected = batch.clone();
        let mut watermarks = [200, 1];

        let mut budget = 10 * EMITTED_PER_COPIED_ROW - 1;
        copy_batch_if_sparse(&mut batch, &[1, 2], &mut watermarks, &mut budget)?;
        assert!(batch.column(0).get_buffer_memory_size() < 100);
        assert_eq!((n_buffers(&batch, 1), n_buffers(&batch, 2)), (200, 200));
        assert_eq!((budget, watermarks), (39, [200, 1]));

        budget += 2;
        copy_batch_if_sparse(&mut batch, &[1, 2], &mut watermarks, &mut budget)?;
        assert_eq!((n_buffers(&batch, 1), n_buffers(&batch, 2)), (1, 1));
        assert_eq!((budget, watermarks), (1, [1, 1]));
        assert_eq!(batch, expected);

        let mut array = views.slice(0, 10);
        let (mut watermark, mut budget) = (200, 10 * EMITTED_PER_COPIED_ROW);
        copy_array_if_sparse(&mut array, Some(&mut watermark), &mut budget)?;
        assert_eq!((view_buffer_count(&array), watermark, budget), (1, 1, 0));
        assert_eq!(&array, expected.column(1));
        Ok(())
    }

    #[test]
    fn pruning_all_rows_releases_all_buffers() -> Result<()> {
        let ints: ArrayRef = Arc::new(Int32Array::from_iter_values(0..100));
        let batch = batch_of(vec![one_buffer_per_row(0..100), Arc::clone(&ints)]);
        let emptied = prune_batch_prefix(&batch, 100, &[0], &mut [0])?;
        assert_eq!(emptied, batch.slice(100, 0));
        assert_eq!(emptied.get_array_memory_size(), {
            RecordBatch::new_empty(batch.schema()).get_array_memory_size()
        });
        Ok(())
    }
}
