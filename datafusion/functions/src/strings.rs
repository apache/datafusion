// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::marker::PhantomData;
use std::mem::size_of;
use std::ops::Range;
use std::sync::Arc;

use datafusion_common::utils::offset_span_len;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err,
    plan_err,
};

use arrow::array::{
    Array, ArrayAccessor, ArrayDataBuilder, ArrayRef, BinaryArray, BinaryViewArray,
    ByteView, GenericByteArray, GenericByteViewArray, GenericStringArray,
    LargeBinaryArray, LargeStringArray, MAX_INLINE_VIEW_LEN, OffsetSizeTrait,
    StringArray, StringViewArray, as_largestring_array, make_view,
};
use arrow::buffer::{Buffer, MutableBuffer, NullBuffer, ScalarBuffer};
use arrow::datatypes::{
    ByteArrayType, ByteViewType, DataType, GenericBinaryType, GenericStringType,
    LargeUtf8Type, StringViewType, Utf8Type,
};
use arrow_buffer::ArrowNativeType;
use datafusion_common::cast::{
    as_binary_array, as_binary_view_array, as_large_binary_array, as_string_array,
    as_string_view_array,
};
use datafusion_expr_common::columnar_value::ColumnarValue;

/// Trait abstracting concatenating string and binary collections.
pub(crate) trait ConcatBuilder {
    fn write<const CHECK_VALID: bool>(
        &mut self,
        column: &ColumnarValueRef,
        i: usize,
    ) -> Result<()>;

    fn append_offset(&mut self) -> Result<()>;

    fn finish(self, null_buffer: Option<NullBuffer>) -> Result<ArrayRef>;
}

/// A [`ByteArrayType`] that [`ConcatByteArrayBuilder`] can build.
///
/// Like [`ByteViewType::IS_UTF8`], `IS_UTF8` tells string types from binary
/// ones. Using `T::DATA_TYPE.is_string()` in [`ColumnarValueRef::write_bytes`]
/// instead would build a `DataType` and call its destructor for every value.
pub(crate) trait ConcatByteArrayType: ByteArrayType {
    const IS_UTF8: bool;
}

impl<O: OffsetSizeTrait> ConcatByteArrayType for GenericStringType<O> {
    const IS_UTF8: bool = true;
}

impl<O: OffsetSizeTrait> ConcatByteArrayType for GenericBinaryType<O> {
    const IS_UTF8: bool = false;
}

/// Builder used by `concat`/`concat_ws` to assemble a [`GenericByteArray<T>`]
/// (`StringArray`, `LargeStringArray`, `BinaryArray` or `LargeBinaryArray`)
/// one row at a time from multiple input columns.
///
/// Each row is written via repeated `write` calls (one per input fragment)
/// followed by a single `append_offset` to commit the row.  The output null
/// buffer is computed in bulk by the caller and supplied to `finish`, avoiding
/// per-row NULL handling work.
///
/// For the common "produce one `&str` per row" pattern, prefer
/// `GenericStringArrayBuilder` instead.
pub(crate) struct ConcatByteArrayBuilder<T: ConcatByteArrayType> {
    offsets_buffer: MutableBuffer,
    value_buffer: MutableBuffer,
    _phantom: PhantomData<T>,
}
pub(crate) type ConcatStringBuilder = ConcatByteArrayBuilder<Utf8Type>;
pub(crate) type ConcatLargeStringBuilder = ConcatByteArrayBuilder<LargeUtf8Type>;

impl<T: ConcatByteArrayType> ConcatByteArrayBuilder<T> {
    pub fn with_capacity(item_capacity: usize, data_capacity: usize) -> Self {
        let capacity = item_capacity
            .checked_add(1)
            .map(|i| i.saturating_mul(size_of::<T::Offset>()))
            .expect("capacity integer overflow");

        let mut offsets_buffer = MutableBuffer::with_capacity(capacity);
        // SAFETY: the first offset value is definitely not going to exceed the bounds.
        unsafe { offsets_buffer.push_unchecked(T::Offset::usize_as(0)) };
        Self {
            offsets_buffer,
            value_buffer: MutableBuffer::with_capacity(data_capacity),
            _phantom: PhantomData,
        }
    }
}

impl<T: ConcatByteArrayType> ConcatBuilder for ConcatByteArrayBuilder<T> {
    fn write<const CHECK_VALID: bool>(
        &mut self,
        column: &ColumnarValueRef,
        i: usize,
    ) -> Result<()> {
        column.write_bytes::<CHECK_VALID>(i, T::IS_UTF8, |bytes| {
            self.value_buffer.extend_from_slice(bytes)
        })
    }

    fn append_offset(&mut self) -> Result<()> {
        let next_offset = T::Offset::from_usize(self.value_buffer.len())
            .ok_or_else(|| exec_datafusion_err!("byte array offset overflow"))?;
        self.offsets_buffer.push(next_offset);
        Ok(())
    }

    /// Finalize the builder into a concrete [`GenericByteArray<T>`].
    ///
    /// # Errors
    ///
    /// Returns an error when:
    ///
    /// - the provided `null_buffer` is not the same length as the `offsets_buffer`.
    fn finish(self, null_buffer: Option<NullBuffer>) -> Result<ArrayRef> {
        let row_count = self.offsets_buffer.len() / size_of::<T::Offset>() - 1;
        if let Some(ref null_buffer) = null_buffer
            && null_buffer.len() != row_count
        {
            return internal_err!(
                "Null buffer and offsets buffer must be the same length"
            );
        }
        let array_builder = ArrayDataBuilder::new(T::DATA_TYPE)
            .len(row_count)
            .add_buffer(self.offsets_buffer.into())
            .add_buffer(self.value_buffer.into())
            .nulls(null_buffer);
        // SAFETY: the values and offsets were created correctly, and when `T`
        // is a string type, `write_bytes` only wrote valid UTF-8
        let array_data = unsafe { array_builder.build_unchecked() };
        let array = GenericByteArray::<T>::from(array_data);
        Ok(Arc::new(array))
    }
}

/// Builder used by `concat`/`concat_ws` to assemble a
/// [`GenericByteViewArray<T>`] (`StringViewArray` or `BinaryViewArray`) one
/// row at a time from multiple input columns.
///
/// Each row is written via repeated `write` calls (one per input
/// fragment) followed by a single `append_offset` to commit the row
/// as a single view. The output null buffer is supplied by the caller
/// at `finish` time, avoiding per-row NULL handling work.
///
/// For the common "produce one `&str` per row" pattern, prefer
/// [`StringViewArrayBuilder`] instead.
pub(crate) struct ConcatByteViewBuilder<T: ByteViewType> {
    views: Vec<u128>,
    data: Vec<u8>,
    block: Vec<u8>,
    _phantom: PhantomData<T>,
}
pub(crate) type ConcatStringViewBuilder = ConcatByteViewBuilder<StringViewType>;

impl<T: ByteViewType> ConcatByteViewBuilder<T> {
    pub fn with_capacity(item_capacity: usize, data_capacity: usize) -> Self {
        Self {
            views: Vec::with_capacity(item_capacity),
            data: Vec::with_capacity(data_capacity),
            block: vec![],
            _phantom: PhantomData,
        }
    }
}

impl<T: ByteViewType> ConcatBuilder for ConcatByteViewBuilder<T> {
    fn write<const CHECK_VALID: bool>(
        &mut self,
        column: &ColumnarValueRef,
        i: usize,
    ) -> Result<()> {
        column.write_bytes::<CHECK_VALID>(i, T::IS_UTF8, |bytes| {
            self.block.extend_from_slice(bytes)
        })
    }

    /// Finalizes the current row by converting the accumulated data into a
    /// view and appending it to the views buffer.
    fn append_offset(&mut self) -> Result<()> {
        let v = &self.block;
        if v.len() > MAX_INLINE_LEN {
            let offset: u32 = self
                .data
                .len()
                .try_into()
                .map_err(|_| exec_datafusion_err!("byte array offset overflow"))?;
            self.data.extend_from_slice(v);
            self.views.push(make_view(v, 0, offset));
        } else {
            self.views.push(make_view(v, 0, 0));
        }

        self.block.clear();
        Ok(())
    }

    /// Finalize the builder into a concrete [`GenericByteViewArray<T>`].
    ///
    /// # Errors
    ///
    /// Returns an error when:
    ///
    /// - the provided `null_buffer` length does not match the row count.
    fn finish(self, null_buffer: Option<NullBuffer>) -> Result<ArrayRef> {
        if let Some(ref nulls) = null_buffer
            && nulls.len() != self.views.len()
        {
            return internal_err!(
                "Null buffer length ({}) must match row count ({})",
                nulls.len(),
                self.views.len()
            );
        }

        let buffers: Vec<Buffer> = if self.data.is_empty() {
            vec![]
        } else {
            vec![Buffer::from(self.data)]
        };

        // SAFETY: views were constructed with correct lengths, offsets, and
        // prefixes, and when `T` is `StringViewType`, `write_bytes` only
        // wrote valid UTF-8.
        let array = unsafe {
            GenericByteViewArray::<T>::new_unchecked(
                ScalarBuffer::from(self.views),
                buffers.into(),
                null_buffer,
            )
        };
        Ok(Arc::new(array))
    }
}

// ----------------------------------------------------------------------------
// Bulk-nulls builders
//
// These builders are similar to Arrow's `GenericStringBuilder` and
// `StringViewBuilder` but tuned for string UDFs along two axes:
//
//   * Bulk-NULL handling. The NULL bitmap is passed to `finish()` rather than
//     maintained per-row. Many string UDFs can compute the bitmap in bulk,
//     where this is significantly more efficient.
//   * Closure-based row emission. Beyond `append_value(&str)`, the builders
//     expose `append_with` (fragments written into the builder via a
//     `StringWriter`) and `append_byte_map` (byte-to-byte mapping of an input
//     slice), letting UDFs emit a row without first assembling it in a scratch
//     `String`.
// ----------------------------------------------------------------------------

/// Builder for a [`GenericStringArray<O>`]. Instantiate with `O = i32` for
/// [`StringArray`] (Utf8) or `O = i64` for [`LargeStringArray`] (LargeUtf8).
pub(crate) struct GenericStringArrayBuilder<O: OffsetSizeTrait> {
    offsets_buffer: MutableBuffer,
    value_buffer: MutableBuffer,
    placeholder_count: usize,
    _phantom: PhantomData<O>,
}

fn offset_overflow_error<O: OffsetSizeTrait>() -> DataFusionError {
    exec_datafusion_err!(
        "byte array offset overflow: output size exceeds {} bytes",
        O::MAX_OFFSET
    )
}

fn string_view_overflow_error(field: &str) -> DataFusionError {
    exec_datafusion_err!("byte array offset overflow: {field} exceeds i32::MAX")
}

fn try_offset<O: OffsetSizeTrait>(len: usize) -> Result<O> {
    if len > O::MAX_OFFSET {
        return Err(offset_overflow_error::<O>());
    }
    Ok(O::usize_as(len))
}

impl<O: OffsetSizeTrait> GenericStringArrayBuilder<O> {
    pub fn with_capacity(item_capacity: usize, data_capacity: usize) -> Self {
        let capacity = item_capacity
            .checked_add(1)
            .map(|i| i.saturating_mul(size_of::<O>()))
            .expect("capacity integer overflow");

        let mut offsets_buffer = MutableBuffer::with_capacity(capacity);
        offsets_buffer.push(O::usize_as(0));
        Self {
            offsets_buffer,
            value_buffer: MutableBuffer::with_capacity(data_capacity),
            placeholder_count: 0,
            _phantom: PhantomData,
        }
    }

    #[inline]
    fn try_push_offset_for_len(&mut self, len: usize) -> Result<()> {
        let next_offset = try_offset::<O>(len)?;
        self.offsets_buffer.push(next_offset);
        Ok(())
    }

    #[inline]
    fn try_append_bytes<F>(&mut self, additional_len: usize, append: F) -> Result<()>
    where
        F: FnOnce(&mut MutableBuffer),
    {
        let next_len = self
            .value_buffer
            .len()
            .checked_add(additional_len)
            .ok_or_else(offset_overflow_error::<O>)?;
        let next_offset = try_offset::<O>(next_len)?;
        append(&mut self.value_buffer);
        debug_assert_eq!(self.value_buffer.len(), next_len);
        self.offsets_buffer.push(next_offset);
        Ok(())
    }

    /// Fallible variant of [`Self::append_value`].
    ///
    /// # Errors
    ///
    /// Returns an error if the cumulative byte length exceeds this builder's
    /// offset type limit.
    #[inline]
    pub fn try_append_value(&mut self, value: &str) -> Result<()> {
        self.try_append_bytes(value.len(), |value_buffer| {
            value_buffer.extend_from_slice(value.as_bytes());
        })
    }

    /// Fallible variant of [`Self::append_placeholder`].
    ///
    /// # Errors
    ///
    /// Returns an error if the current cumulative byte length exceeds this
    /// builder's offset type limit.
    #[inline]
    pub fn try_append_placeholder(&mut self) -> Result<()> {
        self.try_push_offset_for_len(self.value_buffer.len())?;
        self.placeholder_count += 1;
        Ok(())
    }

    /// See [`BulkNullStringArrayBuilder::append_value`].
    ///
    /// Prefer [`Self::try_append_value`], which returns an error instead of
    /// panicking.
    ///
    /// # Panics
    ///
    /// Panics if the cumulative byte length exceeds `O::MAX`.
    #[inline]
    pub fn append_value(&mut self, value: &str) {
        self.try_append_value(value)
            .expect("byte array offset overflow");
    }

    /// See [`BulkNullStringArrayBuilder::append_placeholder`].
    ///
    /// Prefer [`Self::try_append_placeholder`], which returns an error instead
    /// of panicking.
    #[inline]
    pub fn append_placeholder(&mut self) {
        self.try_append_placeholder()
            .expect("byte array offset overflow");
    }

    /// Fallible variant of [`Self::append_byte_map`].
    ///
    /// # Safety
    ///
    /// The bytes produced by applying `map` to each byte of `src`, in order,
    /// must form valid UTF-8.
    ///
    /// # Errors
    ///
    /// Returns an error if the cumulative byte length exceeds this builder's
    /// offset type limit.
    #[inline]
    pub unsafe fn try_append_byte_map<F: FnMut(u8) -> u8>(
        &mut self,
        src: &[u8],
        mut map: F,
    ) -> Result<()> {
        self.try_append_bytes(src.len(), |value_buffer| {
            // Copy, then map the bytes in place: a plain loop over a slice,
            // which the compiler can vectorize.
            let old_len = value_buffer.len();
            value_buffer.extend_from_slice(src);
            for b in &mut value_buffer.as_slice_mut()[old_len..] {
                *b = map(*b);
            }
        })
    }

    /// See [`BulkNullStringArrayBuilder::append_byte_map`].
    ///
    /// Prefer [`Self::try_append_byte_map`], which returns an error instead of
    /// panicking.
    ///
    /// # Safety
    ///
    /// The bytes produced by applying `map` to each byte of `src`, in order,
    /// must form valid UTF-8.
    ///
    /// # Panics
    ///
    /// Panics if the cumulative byte length exceeds `O::MAX`.
    #[inline]
    pub unsafe fn append_byte_map<F: FnMut(u8) -> u8>(&mut self, src: &[u8], map: F) {
        // SAFETY: caller upholds this method's UTF-8 contract.
        unsafe { self.try_append_byte_map(src, map) }
            .expect("byte array offset overflow");
    }

    /// Fallible variant of [`Self::append_with`].
    ///
    /// # Errors
    ///
    /// Returns an error if the cumulative byte length exceeds this builder's
    /// offset type limit.
    #[inline]
    pub fn try_append_with<F>(&mut self, f: F) -> Result<()>
    where
        F: FnOnce(&mut GenericStringWriter<'_>),
    {
        let old_len = self.value_buffer.len();
        let mut writer = GenericStringWriter {
            value_buffer: &mut self.value_buffer,
        };
        f(&mut writer);
        let next_offset = match try_offset::<O>(self.value_buffer.len()) {
            Ok(offset) => offset,
            Err(e) => {
                // SAFETY: `old_len` was the initialized length before `f` wrote to
                // this owned buffer, so shrinking back preserves initialized data.
                unsafe { self.value_buffer.set_len(old_len) };
                return Err(e);
            }
        };
        self.offsets_buffer.push(next_offset);
        Ok(())
    }

    /// See [`BulkNullStringArrayBuilder::append_with`].
    ///
    /// Prefer [`Self::try_append_with`], which returns an error instead of
    /// panicking.
    ///
    /// # Panics
    ///
    /// Panics if the cumulative byte length exceeds `O::MAX`.
    #[inline]
    pub fn append_with<F>(&mut self, f: F)
    where
        F: FnOnce(&mut GenericStringWriter<'_>),
    {
        // Do not delegate to `try_append_with`: it rolls back value_buffer on
        // overflow before returning Err, which would change this infallible
        // method's state if its panic is caught.
        let mut writer = GenericStringWriter {
            value_buffer: &mut self.value_buffer,
        };
        f(&mut writer);
        let next_offset =
            O::from_usize(self.value_buffer.len()).expect("byte array offset overflow");
        self.offsets_buffer.push(next_offset);
    }

    /// Finalize into a [`GenericStringArray<O>`] using the caller-supplied
    /// null buffer.
    ///
    /// # Errors
    ///
    /// Returns an error when `null_buffer.len()` does not match the number of
    /// appended rows.
    pub fn finish(
        self,
        null_buffer: Option<NullBuffer>,
    ) -> Result<GenericStringArray<O>> {
        let row_count = self.offsets_buffer.len() / size_of::<O>() - 1;
        if let Some(ref n) = null_buffer
            && n.len() != row_count
        {
            return internal_err!(
                "Null buffer length ({}) must match row count ({row_count})",
                n.len()
            );
        }
        let null_count = null_buffer.as_ref().map_or(0, |n| n.null_count());
        debug_assert!(
            null_count >= self.placeholder_count,
            "{} placeholder rows but null buffer has {null_count} nulls",
            self.placeholder_count,
        );
        let array_data = ArrayDataBuilder::new(GenericStringArray::<O>::DATA_TYPE)
            .len(row_count)
            .add_buffer(self.offsets_buffer.into())
            .add_buffer(self.value_buffer.into())
            .nulls(null_buffer);
        // SAFETY: every appended value came from a `&str`, so the value
        // buffer is valid UTF-8 and offsets are monotonically non-decreasing.
        let array_data = unsafe { array_data.build_unchecked() };
        Ok(GenericStringArray::<O>::from(array_data))
    }
}

/// Starting size for the long-string data block used by `StringView`-style
/// arrays; matches Arrow's `GenericByteViewBuilder` default.
pub(crate) const STRING_VIEW_INIT_BLOCK_SIZE: u32 = 8 * 1024;
/// Maximum size each long-string data block in a `StringView`-style array
/// grows to; matches Arrow's `GenericByteViewBuilder` default.
pub(crate) const STRING_VIEW_MAX_BLOCK_SIZE: u32 = 2 * 1024 * 1024;

/// Append-only writer handed to closures passed to `append_with`.
pub(crate) trait StringWriter {
    fn write_str(&mut self, s: &str);
    fn write_char(&mut self, c: char);
}

/// [`StringWriter`] for [`GenericStringArrayBuilder`]. Writes go straight to
/// the value buffer.
pub(crate) struct GenericStringWriter<'a> {
    value_buffer: &'a mut MutableBuffer,
}

impl StringWriter for GenericStringWriter<'_> {
    #[inline(always)]
    fn write_str(&mut self, s: &str) {
        push_bytes_to_mutable_buffer(self.value_buffer, s.as_bytes());
    }

    #[inline(always)]
    fn write_char(&mut self, c: char) {
        push_char_to_mutable_buffer(self.value_buffer, c);
    }
}

/// Write `bytes` into `value_buffer`. For repeated small writes,
/// MutableBuffer::extend_from_slice can be slow (memcpy per call), so we extend
/// the buffer here directly and force inlining.
#[inline(always)]
fn push_bytes_to_mutable_buffer(value_buffer: &mut MutableBuffer, bytes: &[u8]) {
    let n = bytes.len();
    let old_len = value_buffer.len();
    value_buffer.reserve(n);

    // SAFETY: we reserved `n` bytes; the source and destination do not alias
    // because `bytes` was passed in by the caller and `value_buffer` is owned.
    unsafe {
        let dst = value_buffer.as_mut_ptr().add(old_len);
        let src = bytes.as_ptr();
        match n {
            0 => {}
            1 => std::ptr::copy_nonoverlapping(src, dst, 1),
            2 => std::ptr::copy_nonoverlapping(src, dst, 2),
            3 => std::ptr::copy_nonoverlapping(src, dst, 3),
            4 => std::ptr::copy_nonoverlapping(src, dst, 4),
            5 => std::ptr::copy_nonoverlapping(src, dst, 5),
            6 => std::ptr::copy_nonoverlapping(src, dst, 6),
            7 => std::ptr::copy_nonoverlapping(src, dst, 7),
            8 => std::ptr::copy_nonoverlapping(src, dst, 8),
            _ => std::ptr::copy_nonoverlapping(src, dst, n),
        }
        value_buffer.set_len(old_len + n);
    }
}

#[inline(always)]
fn push_char_to_mutable_buffer(value_buffer: &mut MutableBuffer, c: char) {
    let len = c.len_utf8();
    let old_len = value_buffer.len();
    value_buffer.reserve(len);

    // SAFETY: we reserved `len` bytes above, write valid UTF-8 into those
    // bytes, then update the initialized length to include them.
    unsafe {
        let dst = value_buffer.as_mut_ptr().add(old_len);
        if len == 1 {
            *dst = c as u8;
        } else {
            c.encode_utf8(std::slice::from_raw_parts_mut(dst, len));
        }
        value_buffer.set_len(old_len + len);
    }
}

/// Builder for a [`StringViewArray`].
///
/// Short strings (≤ 12 bytes) are inlined into the view itself; long strings
/// are appended into an in-progress data block. When the in-progress block
/// fills up it is flushed into `completed` and a new block — double the size
/// of the last, capped at [`STRING_VIEW_MAX_BLOCK_SIZE`] — is started.
pub(crate) struct StringViewArrayBuilder {
    views: Vec<u128>,
    in_progress: Vec<u8>,
    completed: Vec<Buffer>,
    block_size: u32,
    placeholder_count: usize,
}

impl StringViewArrayBuilder {
    pub fn with_capacity(item_capacity: usize) -> Self {
        Self {
            views: Vec::with_capacity(item_capacity),
            in_progress: Vec::new(),
            completed: Vec::new(),
            block_size: STRING_VIEW_INIT_BLOCK_SIZE,
            placeholder_count: 0,
        }
    }

    /// Doubles the block-size target and returns the new size.
    fn next_block_size(&mut self) -> u32 {
        if self.block_size < STRING_VIEW_MAX_BLOCK_SIZE {
            self.block_size = self.block_size.saturating_mul(2);
        }
        self.block_size
    }

    /// Fallible variant of [`Self::append_value`].
    ///
    /// # Errors
    ///
    /// Returns an error if the value length, in-progress buffer offset, or
    /// number of completed buffers exceeds `i32::MAX`. The ByteView spec uses
    /// signed 32-bit integers for these fields; exceeding `i32::MAX` would
    /// produce an array that does not round-trip through Arrow IPC (see
    /// <https://github.com/apache/arrow-rs/issues/6172>).
    #[inline]
    pub fn try_append_value(&mut self, value: &str) -> Result<()> {
        let v = value.as_bytes();
        let length: u32 = i32::try_from(v.len())
            .map_err(|_| string_view_overflow_error("value length"))?
            as u32;
        if length <= 12 {
            self.views.push(make_view(v, 0, 0));
            return Ok(());
        }

        self.try_ensure_long_capacity(length)?;

        let offset: u32 = i32::try_from(self.in_progress.len())
            .map_err(|_| string_view_overflow_error("offset"))?
            as u32;
        let buffer_index: u32 = i32::try_from(self.completed.len())
            .map_err(|_| string_view_overflow_error("buffer count"))?
            as u32;
        self.in_progress.extend_from_slice(v);
        self.views.push(Self::make_long_view_checked(
            length,
            buffer_index,
            offset,
            v,
        ));
        Ok(())
    }

    /// See [`BulkNullStringArrayBuilder::append_value`].
    ///
    /// Prefer [`Self::try_append_value`], which returns an error instead of
    /// panicking.
    ///
    /// # Panics
    ///
    /// Panics under the same conditions that [`Self::try_append_value`] returns
    /// an error.
    #[inline]
    pub fn append_value(&mut self, value: &str) {
        self.try_append_value(value)
            .expect("byte array offset overflow");
    }

    /// Fallible variant of [`Self::append_placeholder`].
    ///
    /// # Errors
    ///
    /// This currently cannot fail; it returns `Result` for API symmetry with
    /// other fallible append methods.
    #[inline]
    pub fn try_append_placeholder(&mut self) -> Result<()> {
        self.append_placeholder();
        Ok(())
    }

    /// See [`BulkNullStringArrayBuilder::append_placeholder`].
    #[inline]
    pub fn append_placeholder(&mut self) {
        // Zero-length inline view — `length` field is 0, no buffer ref.
        self.views.push(0);
        self.placeholder_count += 1;
    }

    /// Fallible variant of [`Self::ensure_long_capacity`].
    #[inline]
    fn try_ensure_long_capacity(&mut self, length: u32) -> Result<()> {
        let required_cap = self
            .in_progress
            .len()
            .checked_add(length as usize)
            .ok_or_else(|| string_view_overflow_error("string view block size"))?;
        if self.in_progress.capacity() < required_cap {
            self.flush_in_progress();
            let to_reserve = (length as usize).max(self.next_block_size() as usize);
            #[expect(
                clippy::disallowed_methods,
                reason = "StringView's block size bounds growth, so reserve cannot overflow capacity arithmetically. This hot loop intentionally avoids the extra `try_reserve` checks. It remains subject to allocator failure/OOM, which must be managed externally."
            )]
            self.in_progress.reserve(to_reserve);
        }
        Ok(())
    }

    /// Ensure the in-progress block has room for `length` more bytes,
    /// flushing the current block and starting a new (doubled) one if not.
    /// Caller must invoke this only when no bytes of the current row are
    /// yet in `in_progress` — flushing mid-row would orphan partial data.
    #[inline]
    fn ensure_long_capacity(&mut self, length: u32) {
        self.try_ensure_long_capacity(length)
            .expect("byte array offset overflow");
    }

    /// Encode a long-form view referencing `length` bytes already written
    /// into the in-progress block at `offset`. `prefix_bytes` is the row's
    /// data slice (or any slice starting with the row's first 4 bytes).
    ///
    /// Built inline rather than going through Arrow's `make_view`: that
    /// function is `[inline(never)]` and has to handle short strings, so
    /// building the view here ourselves is faster.
    #[inline]
    fn make_long_view_checked(
        length: u32,
        buffer_index: u32,
        offset: u32,
        prefix_bytes: &[u8],
    ) -> u128 {
        ByteView {
            length,
            // length > 12, so prefix_bytes has at least 4 bytes.
            prefix: u32::from_le_bytes(prefix_bytes[..4].try_into().unwrap()),
            buffer_index,
            offset,
        }
        .into()
    }

    #[inline]
    fn make_long_view(&self, length: u32, offset: u32, prefix_bytes: &[u8]) -> u128 {
        let buffer_index: u32 = i32::try_from(self.completed.len())
            .expect("buffer count exceeds i32::MAX")
            as u32;
        Self::make_long_view_checked(length, buffer_index, offset, prefix_bytes)
    }

    /// Fallible variant of [`Self::append_byte_map`].
    ///
    /// # Safety
    ///
    /// The bytes produced by applying `map` to each byte of `src`, in order,
    /// must form valid UTF-8.
    ///
    /// # Errors
    ///
    /// Returns an error under the same conditions as
    /// [`Self::try_append_value`].
    #[inline]
    pub unsafe fn try_append_byte_map<F: FnMut(u8) -> u8>(
        &mut self,
        src: &[u8],
        mut map: F,
    ) -> Result<()> {
        if src.len() <= MAX_INLINE_LEN {
            // An inline view holds the length in its low 4 bytes, followed by
            // the value zero-padded to 12 bytes. Writing the mapped bytes
            // straight into it is faster than going through `inline_view`.
            let mut view = (src.len() as u128).to_le_bytes();
            for (d, &b) in view[4..].iter_mut().zip(src) {
                *d = map(b);
            }
            self.views.push(u128::from_le_bytes(view));
            return Ok(());
        }

        let length: u32 = i32::try_from(src.len())
            .map_err(|_| string_view_overflow_error("value length"))?
            as u32;
        self.try_ensure_long_capacity(length)?;

        let cursor = self.in_progress.len();
        let offset: u32 = i32::try_from(cursor)
            .map_err(|_| string_view_overflow_error("offset"))?
            as u32;
        let buffer_index: u32 = i32::try_from(self.completed.len())
            .map_err(|_| string_view_overflow_error("buffer count"))?
            as u32;
        self.in_progress.extend(src.iter().map(|&b| map(b)));
        // The prefix comes from the mapped bytes, not from `src`.
        self.views.push(Self::make_long_view_checked(
            length,
            buffer_index,
            offset,
            &self.in_progress[cursor..],
        ));
        Ok(())
    }

    /// See [`BulkNullStringArrayBuilder::append_byte_map`].
    ///
    /// Prefer [`Self::try_append_byte_map`], which returns an error instead of
    /// panicking.
    ///
    /// # Safety
    ///
    /// The bytes produced by applying `map` to each byte of `src`, in order,
    /// must form valid UTF-8.
    ///
    /// # Panics
    ///
    /// Panics under the same conditions as [`Self::append_value`]: if
    /// `src.len()`, the in-progress buffer offset, or the number of completed
    /// buffers exceeds `i32::MAX`.
    #[inline]
    pub unsafe fn append_byte_map<F: FnMut(u8) -> u8>(&mut self, src: &[u8], map: F) {
        // SAFETY: caller upholds this method's UTF-8 contract.
        unsafe { self.try_append_byte_map(src, map) }
            .expect("byte array offset overflow");
    }

    /// See [`BulkNullStringArrayBuilder::append_with`].
    ///
    /// # Panics
    ///
    /// Panics under the same conditions as [`Self::append_value`]: if the
    /// row's byte length, the in-progress buffer offset, or the number of
    /// completed buffers exceeds `i32::MAX`.
    #[inline]
    pub fn append_with<F>(&mut self, f: F)
    where
        F: FnOnce(&mut StringViewWriter<'_>),
    {
        let mut writer = StringViewWriter {
            inline_buf: [0u8; 12],
            inline_len: 0,
            spill_cursor: None,
            builder: self,
        };
        f(&mut writer);
        // Destructure to release the borrow on `self` and pull out the
        // inline-buffer state by-value. Copy types only; the &mut self is
        // dropped here, ending the borrow.
        let StringViewWriter {
            inline_buf,
            inline_len,
            spill_cursor,
            ..
        } = writer;

        match spill_cursor {
            None => {
                self.views
                    .push(make_view(&inline_buf[..inline_len as usize], 0, 0));
            }
            Some(start) => {
                let end = self.in_progress.len();
                let length: u32 = i32::try_from(end - start)
                    .expect("value length exceeds i32::MAX")
                    as u32;
                let offset: u32 =
                    i32::try_from(start).expect("offset exceeds i32::MAX") as u32;
                self.views.push(self.make_long_view(
                    length,
                    offset,
                    &self.in_progress[start..],
                ));
            }
        }
    }

    fn flush_in_progress(&mut self) {
        if !self.in_progress.is_empty() {
            let block = std::mem::take(&mut self.in_progress);
            self.completed.push(Buffer::from_vec(block));
        }
    }

    /// Finalize into a [`StringViewArray`] using the caller-supplied null
    /// buffer.
    ///
    /// # Errors
    ///
    /// Returns an error when `null_buffer.len()` does not match the number of
    /// appended rows.
    pub fn finish(mut self, null_buffer: Option<NullBuffer>) -> Result<StringViewArray> {
        if let Some(ref n) = null_buffer
            && n.len() != self.views.len()
        {
            return internal_err!(
                "Null buffer length ({}) must match row count ({})",
                n.len(),
                self.views.len()
            );
        }
        let null_count = null_buffer.as_ref().map_or(0, |n| n.null_count());
        debug_assert!(
            null_count >= self.placeholder_count,
            "{} placeholder rows but null buffer has {null_count} nulls",
            self.placeholder_count,
        );
        self.flush_in_progress();
        // SAFETY: every long-string view references bytes we wrote ourselves
        // into `self.completed`, with prefixes derived from those same bytes.
        // Inline views were built from valid `&str`. Placeholder views are
        // zero-length with no buffer reference.
        let array = unsafe {
            StringViewArray::new_unchecked(
                ScalarBuffer::from(self.views),
                self.completed.into(),
                null_buffer,
            )
        };
        Ok(array)
    }
}

/// Builder for a [`StringViewArray`] whose rows are either views into the data
/// buffers of an existing array or newly written strings.
///
/// The existing buffers are shared, not copied, and are left out of the result
/// when no row points into them.
pub(crate) struct ZeroCopyStringViewBuilder<'a> {
    source_buffers: &'a Arc<[Buffer]>,
    uses_source_buffers: bool,
    /// `completed` starts with `source_buffers` once a long string has been
    /// written, so that buffer indexes are the same for both kinds of rows.
    inner: StringViewArrayBuilder,
}

impl<'a> ZeroCopyStringViewBuilder<'a> {
    pub fn with_capacity(
        item_capacity: usize,
        source_buffers: &'a Arc<[Buffer]>,
    ) -> Self {
        Self {
            source_buffers,
            uses_source_buffers: false,
            inner: StringViewArrayBuilder::with_capacity(item_capacity),
        }
    }

    #[inline]
    pub fn append_null(&mut self) {
        self.inner.append_placeholder();
    }

    /// Appends an existing view without copying the string it refers to.
    ///
    /// # Safety
    ///
    /// `view` must be a valid view of a UTF-8 string that is either inline or
    /// stored in the source buffers.
    #[inline]
    pub unsafe fn append_view(&mut self, view: u128) {
        let is_long = view as u32 as usize > MAX_INLINE_LEN;
        debug_assert!(
            !is_long
                || (ByteView::from(view).buffer_index as usize)
                    < self.source_buffers.len(),
            "long view buffer_index out of bounds for source_buffers"
        );
        self.uses_source_buffers |= is_long;
        self.inner.views.push(view);
    }

    /// Appends a string by copying it.
    ///
    /// # Errors
    ///
    /// See [`StringViewArrayBuilder::try_append_value`].
    pub fn try_append_value(&mut self, value: &str) -> Result<()> {
        if value.len() > MAX_INLINE_LEN
            && self.inner.completed.is_empty()
            && !self.source_buffers.is_empty()
        {
            self.inner
                .completed
                .extend(self.source_buffers.iter().cloned());
        }
        self.inner.try_append_value(value)
    }

    /// Finalize into a [`StringViewArray`] using the caller-supplied null
    /// buffer.
    ///
    /// # Errors
    ///
    /// Returns an error when `null_buffer.len()` does not match the number of
    /// appended rows.
    pub fn finish(self, null_buffer: Option<NullBuffer>) -> Result<StringViewArray> {
        let Self {
            source_buffers,
            uses_source_buffers,
            mut inner,
        } = self;
        if let Some(ref n) = null_buffer
            && n.len() != inner.views.len()
        {
            return internal_err!(
                "Null buffer length ({}) must match row count ({})",
                n.len(),
                inner.views.len()
            );
        }
        let null_count = null_buffer.as_ref().map_or(0, |n| n.null_count());
        debug_assert!(
            null_count >= inner.placeholder_count,
            "{} placeholder rows but null buffer has {null_count} nulls",
            inner.placeholder_count,
        );

        inner.flush_in_progress();
        let buffers = if inner.completed.is_empty() {
            if uses_source_buffers {
                Arc::clone(source_buffers)
            } else {
                Arc::from([])
            }
        } else {
            if !uses_source_buffers && !source_buffers.is_empty() {
                inner.completed.drain(..source_buffers.len());
                let removed = source_buffers.len() as u32;
                for view in &mut inner.views {
                    if *view as u32 as usize > MAX_INLINE_LEN {
                        let mut long = ByteView::from(*view);
                        long.buffer_index -= removed;
                        *view = long.as_u128();
                    }
                }
            }
            inner.completed.into()
        };

        // SAFETY: `append_view` requires valid views into `source_buffers`, which
        // keep their indexes in `buffers` whenever a long view refers to them.
        // The other views were built by `inner` from `&str` values, and their
        // indexes were adjusted above if the source buffers were removed.
        Ok(unsafe {
            StringViewArray::new_unchecked(
                ScalarBuffer::from(inner.views),
                buffers,
                null_buffer,
            )
        })
    }
}

/// [`StringWriter`] for [`StringViewArrayBuilder`].
///
/// The writer accumulates the first up-to-12 bytes of a row in a stack
/// buffer; if the row stays inline-sized, it never touches the data block.
/// On the first write that would exceed 12 bytes, the stack buffer is
/// spilled into the builder's in-progress block and subsequent writes go
/// directly there.
pub(crate) struct StringViewWriter<'a> {
    inline_buf: [u8; 12],
    inline_len: u8,
    /// `None` while the row fits inline; becomes `Some(start)` (offset of
    /// the row's first byte in `in_progress`) at first spill.
    spill_cursor: Option<usize>,
    builder: &'a mut StringViewArrayBuilder,
}

impl StringWriter for StringViewWriter<'_> {
    #[inline]
    fn write_str(&mut self, s: &str) {
        let bytes = s.as_bytes();
        if self.spill_cursor.is_some() {
            self.builder.in_progress.extend_from_slice(bytes);
            return;
        }

        let inline_len = self.inline_len as usize;
        let new_len = inline_len + bytes.len();
        if new_len <= 12 {
            self.inline_buf[inline_len..new_len].copy_from_slice(bytes);
            self.inline_len = new_len as u8;
            return;
        }

        // First spill of this row: `ensure_long_capacity` may flush the
        // current block, which is safe because no row-data for this row
        // is in it yet — the inline prefix is still in `inline_buf`.
        self.builder.ensure_long_capacity(new_len as u32);
        let cursor = self.builder.in_progress.len();
        self.builder
            .in_progress
            .extend_from_slice(&self.inline_buf[..inline_len]);
        self.builder.in_progress.extend_from_slice(bytes);
        self.spill_cursor = Some(cursor);
    }

    #[inline]
    fn write_char(&mut self, c: char) {
        let len = c.len_utf8();
        if self.spill_cursor.is_some() {
            push_char_to_vec(&mut self.builder.in_progress, c);
            return;
        }

        let inline_len = self.inline_len as usize;
        let new_len = inline_len + len;
        if new_len <= 12 {
            c.encode_utf8(&mut self.inline_buf[inline_len..new_len]);
            self.inline_len = new_len as u8;
            return;
        }

        self.builder.ensure_long_capacity(new_len as u32);
        let cursor = self.builder.in_progress.len();
        self.builder
            .in_progress
            .extend_from_slice(&self.inline_buf[..inline_len]);
        push_char_to_vec(&mut self.builder.in_progress, c);
        self.spill_cursor = Some(cursor);
    }
}

#[inline]
fn push_char_to_vec(v: &mut Vec<u8>, c: char) {
    let mut buf = [0u8; 4];
    v.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
}

/// Trait abstracting over the bulk-NULL string array builders.
///
/// Similar to Arrow's `StringLikeArrayBuilder`, this allows generic dispatch
/// over the three string array types (Utf8, LargeUtf8, Utf8View) when the
/// function body is uniform across them.
///
/// Three methods append a non-null row; which method to pick depends on how the
/// row is produced:
///
/// - [`append_value`](Self::append_value) pushes an already-finished `&str`.
///   Use it when the row is forwarded from an existing slice (e.g. an input
///   column) — there is nothing to elide.
/// - [`append_byte_map`](Self::append_byte_map) emits a row whose bytes are a
///   byte-to-byte mapping of an input slice. Output length is known up front
///   and the inner loop is straight-line, so this is the fastest path when the
///   shape fits.
/// - [`append_with`](Self::append_with) emits a row by feeding fragments to a
///   [`StringWriter`]. Use it when the row is computed from multiple sources or
///   when the output length is not known up front. Bytes are written directly
///   into the builder, so it is typically faster than assembling a `String` and
///   calling `append_value(&scratch)`.
///
/// For a NULL row, call [`append_placeholder`](Self::append_placeholder) to
/// advance the row count without writing into the value buffer; the caller MUST
/// clear the corresponding bit in the null buffer passed to
/// [`finish`](Self::finish).
pub(crate) trait BulkNullStringArrayBuilder {
    /// Per-builder concrete writer type, exposed as a GAT so generic callers
    /// can use the inherent (non-`dyn`) writer methods without vtable
    /// dispatch.
    type Writer<'a>: StringWriter
    where
        Self: 'a;

    /// Append `value` as the next row.
    ///
    /// # Panics
    ///
    /// Panics if the resulting array would exceed the per-implementation
    /// size limit. See the inherent method on each builder for specifics.
    fn append_value(&mut self, value: &str);

    /// Append an empty placeholder row. The corresponding slot MUST be masked
    /// as null by the null buffer passed to [`finish`](Self::finish).
    fn append_placeholder(&mut self);

    /// Append a row whose bytes are produced by `f` calling write methods on
    /// the supplied [`StringWriter`].
    ///
    /// The closure can call `write_str` or `write_char` on the supplied
    /// `StringWriter` zero or more times. Zero calls produces a row containing
    /// the empty string.
    ///
    /// # Panics
    ///
    /// See [`append_value`](Self::append_value).
    fn append_with<F>(&mut self, f: F)
    where
        F: for<'a> FnOnce(&mut Self::Writer<'a>);

    /// Append a row whose bytes are produced by mapping each byte of `src`
    /// through `map`, in order. Output length equals `src.len()`.
    ///
    /// Because the output length is known up front and the inner loop is
    /// straight-line, this is more efficient than
    /// [`append_with`](Self::append_with) for byte-to-byte mappings and
    /// autovectorizes well.
    ///
    /// # Safety
    ///
    /// The bytes produced by applying `map` to each byte of `src`, in order,
    /// must form valid UTF-8.
    ///
    /// # Panics
    ///
    /// See [`append_value`](Self::append_value).
    unsafe fn append_byte_map<F: FnMut(u8) -> u8>(&mut self, src: &[u8], map: F);

    /// Finalize into a concrete array using the caller-supplied null buffer.
    ///
    /// # Errors
    ///
    /// Returns an error when `null_buffer.len()` does not match the number
    /// of appended rows.
    fn finish(self, nulls: Option<NullBuffer>) -> Result<ArrayRef>;
}

impl<O: OffsetSizeTrait> BulkNullStringArrayBuilder for GenericStringArrayBuilder<O> {
    type Writer<'a> = GenericStringWriter<'a>;

    #[inline]
    fn append_value(&mut self, value: &str) {
        GenericStringArrayBuilder::<O>::append_value(self, value)
    }
    #[inline]
    fn append_placeholder(&mut self) {
        GenericStringArrayBuilder::<O>::append_placeholder(self)
    }
    #[inline]
    fn append_with<F>(&mut self, f: F)
    where
        F: for<'a> FnOnce(&mut Self::Writer<'a>),
    {
        GenericStringArrayBuilder::<O>::append_with(self, f)
    }
    #[inline]
    unsafe fn append_byte_map<F: FnMut(u8) -> u8>(&mut self, src: &[u8], map: F) {
        // SAFETY: contract forwarded.
        unsafe { GenericStringArrayBuilder::<O>::append_byte_map(self, src, map) }
    }
    fn finish(self, nulls: Option<NullBuffer>) -> Result<ArrayRef> {
        Ok(Arc::new(GenericStringArrayBuilder::<O>::finish(
            self, nulls,
        )?))
    }
}

impl BulkNullStringArrayBuilder for StringViewArrayBuilder {
    type Writer<'a> = StringViewWriter<'a>;

    #[inline]
    fn append_value(&mut self, value: &str) {
        StringViewArrayBuilder::append_value(self, value)
    }
    #[inline]
    fn append_placeholder(&mut self) {
        StringViewArrayBuilder::append_placeholder(self)
    }
    #[inline]
    fn append_with<F>(&mut self, f: F)
    where
        F: for<'a> FnOnce(&mut Self::Writer<'a>),
    {
        StringViewArrayBuilder::append_with(self, f)
    }
    #[inline]
    unsafe fn append_byte_map<F: FnMut(u8) -> u8>(&mut self, src: &[u8], map: F) {
        // SAFETY: contract forwarded.
        unsafe { StringViewArrayBuilder::append_byte_map(self, src, map) }
    }
    fn finish(self, nulls: Option<NullBuffer>) -> Result<ArrayRef> {
        Ok(Arc::new(StringViewArrayBuilder::finish(self, nulls)?))
    }
}

/// Values of at most this many bytes are stored inline in their view.
pub(crate) const MAX_INLINE_LEN: usize = MAX_INLINE_VIEW_LEN as usize;

/// Returns the view for a substring of the value an existing view refers to.
///
/// # Arguments
/// - view: The original view value
/// - source: The bytes the original view refers to
/// - range: The byte range within `source` of the substring to return a view for
///
/// Substrings longer than 12 bytes point into the same data buffer as `view`;
/// shorter ones are stored inline in the new view.
///
/// This uses shifts and masks rather than [`make_view`], which picks copy code
/// based on the substring's length; the CPU often mispredicts that choice when
/// lengths vary from row to row.
#[inline]
pub(crate) fn sub_view(view: u128, source: &[u8], range: Range<usize>) -> u128 {
    debug_assert!(range.start <= range.end && range.end <= source.len());

    let len = range.end - range.start;
    if len > MAX_INLINE_LEN {
        // The substring has more than 12 bytes, so its 4-byte prefix is in bounds.
        let prefix = source[range.start..range.start + 4].try_into().unwrap();
        let original = ByteView::from(view);
        return ByteView {
            length: len as u32,
            prefix: u32::from_le_bytes(prefix),
            offset: original.offset + range.start as u32,
            ..original
        }
        .as_u128();
    }

    // The substring's bytes, in the low-order bits. Any bits past the end of
    // the substring are masked off by `inline_view`.
    let bytes = if source.len() <= MAX_INLINE_LEN {
        // `source` is stored in `view` itself, after its 4-byte length.
        (view >> 32) >> (8 * range.start)
    } else {
        // `source` has more than 12 bytes, so read the 12 bytes starting at
        // `range.start`, or the last 12 bytes if that would run past the end,
        // and skip any that come before `range.start`.
        let window_start = range.start.min(source.len() - MAX_INLINE_LEN);
        let window = source[window_start..window_start + MAX_INLINE_LEN]
            .try_into()
            .unwrap();
        read_12_bytes(window) >> (8 * (range.start - window_start))
    };
    inline_view(bytes, len)
}

/// Returns the view for `substr`, which must be a slice of `string`, the value
/// `view` refers to. See [`sub_view`].
#[inline]
pub(crate) fn substr_view(view: u128, string: &str, substr: &str) -> u128 {
    let start = substr.as_ptr() as usize - string.as_ptr() as usize;
    sub_view(view, string.as_bytes(), start..start + substr.len())
}

/// Reads `bytes` as a little-endian integer.
#[inline]
fn read_12_bytes(bytes: &[u8; 12]) -> u128 {
    let low = u64::from_le_bytes(bytes[..8].try_into().unwrap());
    let high = u32::from_le_bytes(bytes[8..].try_into().unwrap());
    u128::from(low) | (u128::from(high) << 64)
}

/// Returns an inline view of the `len` low-order bytes of `bytes`.
#[inline]
fn inline_view(bytes: u128, len: usize) -> u128 {
    debug_assert!(len <= MAX_INLINE_LEN);
    let mask = (1u128 << (8 * len)) - 1;
    ((bytes & mask) << 32) | len as u128
}

#[derive(Debug)]
pub(crate) enum ColumnarValueRef<'a> {
    Scalar(&'a [u8]),
    NullableArray(&'a StringArray),
    NonNullableArray(&'a StringArray),
    NullableLargeStringArray(&'a LargeStringArray),
    NonNullableLargeStringArray(&'a LargeStringArray),
    NullableStringViewArray(&'a StringViewArray),
    NonNullableStringViewArray(&'a StringViewArray),
    NullableBinaryArray(&'a BinaryArray),
    NonNullableBinaryArray(&'a BinaryArray),
    NullableLargeBinaryArray(&'a LargeBinaryArray),
    NonNullableLargeBinaryArray(&'a LargeBinaryArray),
    NullableBinaryViewArray(&'a BinaryViewArray),
    NonNullableBinaryViewArray(&'a BinaryViewArray),
}

impl ColumnarValueRef<'_> {
    #[inline]
    pub fn is_valid(&self, i: usize) -> bool {
        match &self {
            Self::Scalar(_)
            | Self::NonNullableArray(_)
            | Self::NonNullableLargeStringArray(_)
            | Self::NonNullableStringViewArray(_)
            | Self::NonNullableBinaryArray(_)
            | Self::NonNullableLargeBinaryArray(_)
            | Self::NonNullableBinaryViewArray(_) => true,
            Self::NullableArray(array) => array.is_valid(i),
            Self::NullableStringViewArray(array) => array.is_valid(i),
            Self::NullableLargeStringArray(array) => array.is_valid(i),
            Self::NullableBinaryArray(array) => array.is_valid(i),
            Self::NullableLargeBinaryArray(array) => array.is_valid(i),
            Self::NullableBinaryViewArray(array) => array.is_valid(i),
        }
    }

    #[inline]
    pub fn nulls(&self) -> Option<NullBuffer> {
        match &self {
            Self::Scalar(_)
            | Self::NonNullableArray(_)
            | Self::NonNullableStringViewArray(_)
            | Self::NonNullableLargeStringArray(_)
            | Self::NonNullableBinaryArray(_)
            | Self::NonNullableLargeBinaryArray(_)
            | Self::NonNullableBinaryViewArray(_) => None,
            Self::NullableArray(array) => array.nulls().cloned(),
            Self::NullableStringViewArray(array) => array.nulls().cloned(),
            Self::NullableLargeStringArray(array) => array.nulls().cloned(),
            Self::NullableBinaryArray(array) => array.nulls().cloned(),
            Self::NullableLargeBinaryArray(array) => array.nulls().cloned(),
            Self::NullableBinaryViewArray(array) => array.nulls().cloned(),
        }
    }

    /// Calls `write` with the bytes of the value at row `i`, for appending to a
    /// string (`utf8`) or binary array, unless the value is null.
    ///
    /// Validity is only checked if `CHECK_VALID` is true, so callers passing
    /// `false` must have checked it already.
    ///
    /// # Errors
    ///
    /// String arrays only take values from string arrays and valid UTF-8
    /// scalars, and binary arrays only from binary arrays and scalars. Returns
    /// an error, without calling `write`, for any other value.
    #[inline]
    pub fn write_bytes<const CHECK_VALID: bool>(
        &self,
        i: usize,
        utf8: bool,
        write: impl FnOnce(&[u8]),
    ) -> Result<()> {
        match self {
            Self::Scalar(s) => {
                if utf8 && std::str::from_utf8(s).is_err() {
                    return exec_err!("concat: scalar bytes are not valid UTF-8");
                }
                write(s)
            }
            Self::NullableArray(array) if utf8 => {
                if !CHECK_VALID || array.is_valid(i) {
                    write(array.value(i).as_bytes())
                }
            }
            Self::NonNullableArray(array) if utf8 => write(array.value(i).as_bytes()),
            Self::NullableLargeStringArray(array) if utf8 => {
                if !CHECK_VALID || array.is_valid(i) {
                    write(array.value(i).as_bytes())
                }
            }
            Self::NonNullableLargeStringArray(array) if utf8 => {
                write(array.value(i).as_bytes())
            }
            Self::NullableStringViewArray(array) if utf8 => {
                if !CHECK_VALID || array.is_valid(i) {
                    write(array.value(i).as_bytes())
                }
            }
            Self::NonNullableStringViewArray(array) if utf8 => {
                write(array.value(i).as_bytes())
            }
            Self::NullableBinaryArray(array) if !utf8 => {
                if !CHECK_VALID || array.is_valid(i) {
                    write(array.value(i))
                }
            }
            Self::NonNullableBinaryArray(array) if !utf8 => write(array.value(i)),
            Self::NullableLargeBinaryArray(array) if !utf8 => {
                if !CHECK_VALID || array.is_valid(i) {
                    write(array.value(i))
                }
            }
            Self::NonNullableLargeBinaryArray(array) if !utf8 => write(array.value(i)),
            Self::NullableBinaryViewArray(array) if !utf8 => {
                if !CHECK_VALID || array.is_valid(i) {
                    write(array.value(i))
                }
            }
            Self::NonNullableBinaryViewArray(array) if !utf8 => write(array.value(i)),
            _ => {
                let kind = if utf8 { "string" } else { "binary" };
                return exec_err!(
                    "concat: unexpected column type for {kind} builder: {self:?}"
                );
            }
        }
        Ok(())
    }

    /// Parse a [`ColumnarValue`] argument into `ColumnarValueRef`.
    /// Returns `None` when the argument is null or null scalar
    /// Returns an error when a columnar value type is not supported.
    /// Shared by `concat` and `concat_ws`.
    pub(crate) fn from_columnar_value<'a>(
        col: &'a ColumnarValue,
        data_size: &mut usize,
        len: usize,
        size_factor: usize,
        convert_to_str: bool,
    ) -> Result<Option<ColumnarValueRef<'a>>> {
        match col {
            ColumnarValue::Scalar(ScalarValue::Utf8(maybe_value))
            | ColumnarValue::Scalar(ScalarValue::LargeUtf8(maybe_value))
            | ColumnarValue::Scalar(ScalarValue::Utf8View(maybe_value)) => {
                if let Some(s) = maybe_value {
                    *data_size += s.len() * len * size_factor;
                    Ok(Some(ColumnarValueRef::Scalar(s.as_bytes())))
                } else {
                    Ok(None)
                }
            }
            ColumnarValue::Scalar(ScalarValue::Binary(maybe_value))
            | ColumnarValue::Scalar(ScalarValue::LargeBinary(maybe_value))
            | ColumnarValue::Scalar(ScalarValue::BinaryView(maybe_value))
            | ColumnarValue::Scalar(ScalarValue::FixedSizeBinary(_, maybe_value)) => {
                if let Some(b) = maybe_value {
                    *data_size += b.len() * len * size_factor;
                    Ok(Some(ColumnarValueRef::Scalar(b.as_slice())))
                } else {
                    Ok(None)
                }
            }
            ColumnarValue::Scalar(scalar) if scalar.is_null() => {
                // null scalar is skipped
                Ok(None)
            }
            ColumnarValue::Scalar(scalar) if convert_to_str => {
                match scalar.try_as_str() {
                    Some(Some(s)) => {
                        *data_size += s.len() * len * size_factor;
                        Ok(Some(ColumnarValueRef::Scalar(s.as_bytes())))
                    }
                    Some(None) => unreachable!("null handled above"),
                    None => {
                        internal_err!("Expected string or binary, got {scalar:?}")
                    }
                }
            }
            ColumnarValue::Array(array) => match array.data_type() {
                DataType::Utf8 => {
                    let string_array = as_string_array(array)?;
                    *data_size += offset_span_len(string_array.offsets()) * size_factor;
                    let column = if array.is_nullable() {
                        ColumnarValueRef::NullableArray(string_array)
                    } else {
                        ColumnarValueRef::NonNullableArray(string_array)
                    };
                    Ok(Some(column))
                }
                DataType::LargeUtf8 => {
                    let string_array = as_largestring_array(array);
                    *data_size += offset_span_len(string_array.offsets()) * size_factor;
                    let column = if array.is_nullable() {
                        ColumnarValueRef::NullableLargeStringArray(string_array)
                    } else {
                        ColumnarValueRef::NonNullableLargeStringArray(string_array)
                    };
                    Ok(Some(column))
                }
                DataType::Utf8View => {
                    let string_array = as_string_view_array(array)?;
                    *data_size += string_array.total_buffer_bytes_used() * size_factor;
                    let column = if array.is_nullable() {
                        ColumnarValueRef::NullableStringViewArray(string_array)
                    } else {
                        ColumnarValueRef::NonNullableStringViewArray(string_array)
                    };
                    Ok(Some(column))
                }
                DataType::Binary => {
                    let binary_array = as_binary_array(array)?;
                    *data_size += offset_span_len(binary_array.offsets()) * size_factor;
                    let column = if array.is_nullable() {
                        ColumnarValueRef::NullableBinaryArray(binary_array)
                    } else {
                        ColumnarValueRef::NonNullableBinaryArray(binary_array)
                    };
                    Ok(Some(column))
                }
                DataType::LargeBinary => {
                    let binary_array = as_large_binary_array(array)?;
                    *data_size += offset_span_len(binary_array.offsets()) * size_factor;
                    let column = if array.is_nullable() {
                        ColumnarValueRef::NullableLargeBinaryArray(binary_array)
                    } else {
                        ColumnarValueRef::NonNullableLargeBinaryArray(binary_array)
                    };
                    Ok(Some(column))
                }
                DataType::BinaryView => {
                    let binary_array = as_binary_view_array(array)?;
                    *data_size += binary_array.total_buffer_bytes_used() * size_factor;
                    let column = if array.is_nullable() {
                        ColumnarValueRef::NullableBinaryViewArray(binary_array)
                    } else {
                        ColumnarValueRef::NonNullableBinaryViewArray(binary_array)
                    };
                    Ok(Some(column))
                }
                other => {
                    plan_err!(
                        "Input was {other} which is not a supported datatype for concat function"
                    )
                }
            },
            _ => {
                plan_err!(
                    "Input was {col} which is not a supported datatype for concat function"
                )
            }
        }
    }
}

/// Return the widest binary type found in `types`.
/// Order: `BinaryView` > `LargeBinary` / `FixedSizeBinary` > `Binary`.
pub(crate) fn widest_binary_type(types: &[DataType]) -> DataType {
    if types.iter().any(|t| matches!(t, DataType::BinaryView)) {
        DataType::BinaryView
    } else if types
        .iter()
        .any(|t| matches!(t, DataType::LargeBinary | DataType::FixedSizeBinary(_)))
    {
        DataType::LargeBinary
    } else {
        DataType::Binary
    }
}

/// Return the widest string type found in `types`.
/// Order: `Utf8View` > `LargeUtf8` > `Utf8`.
pub(crate) fn widest_string_type(types: &[DataType]) -> DataType {
    if types.iter().any(|t| matches!(t, DataType::Utf8View)) {
        DataType::Utf8View
    } else if types.iter().any(|t| matches!(t, DataType::LargeUtf8)) {
        DataType::LargeUtf8
    } else {
        DataType::Utf8
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binaries::{
        ConcatBinaryBuilder, ConcatBinaryViewBuilder, ConcatLargeBinaryBuilder,
    };
    use crate::utils::test::sliced_byte_array;

    #[test]
    fn sub_view_matches_make_view() {
        let buffer_index = 3;
        let offset = 100;
        for source_len in 0..=40 {
            // Include bytes >= 0x80 so that masking errors would show up.
            let source: Vec<u8> = (0..source_len).map(|i| (i * 37 + 11) as u8).collect();
            let view = make_view(&source, buffer_index, offset);
            for start in 0..=source_len {
                for end in start..=source_len {
                    let expected = make_view(
                        &source[start..end],
                        buffer_index,
                        offset + start as u32,
                    );
                    assert_eq!(
                        sub_view(view, &source, start..end),
                        expected,
                        "source_len={source_len}, range={start}..{end}"
                    );
                }
            }
        }
    }

    #[test]
    fn concat_capacity_uses_visible_bytes() -> Result<()> {
        for data_type in [
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Binary,
            DataType::LargeBinary,
        ] {
            let array = sliced_byte_array(&[Some("abc")], &data_type)?;
            for len in [0, 1] {
                let input = ColumnarValue::Array(array.slice(0, len));
                let mut data_size = 0;
                ColumnarValueRef::from_columnar_value(
                    &input,
                    &mut data_size,
                    len,
                    2,
                    false,
                )?;
                assert_eq!(data_size, 6 * len, "{data_type}");
            }
        }
        Ok(())
    }

    /// Run `scenario` against `builder`, finish with a null buffer derived
    /// from `expected` (a bit is set wherever `expected[i].is_some()`), and
    /// assert the resulting array equals the corresponding
    /// `*Array::from(expected)`.
    ///
    /// The caller is responsible for driving NULLs in `scenario` — usually
    /// by calling `append_placeholder` at each index where `expected[i]` is
    /// `None`.
    fn run_scenario<B, F>(mut builder: B, expected: &[Option<&str>], scenario: F)
    where
        B: BulkNullStringArrayBuilder,
        F: FnOnce(&mut B),
    {
        scenario(&mut builder);
        let bits: Vec<bool> = expected.iter().map(|x| x.is_some()).collect();
        let nulls = if bits.iter().any(|v| !v) {
            Some(NullBuffer::from(bits))
        } else {
            None
        };
        let array = builder.finish(nulls).unwrap();
        let owned: Vec<Option<&str>> = expected.to_vec();
        if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
            assert_eq!(a, &StringArray::from(owned));
        } else if let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() {
            assert_eq!(a, &LargeStringArray::from(owned));
        } else if let Some(a) = array.as_any().downcast_ref::<StringViewArray>() {
            assert_eq!(a, &StringViewArray::from(owned));
        } else {
            panic!("unexpected array type");
        }
    }

    /// Run `$scenario` against all three bulk-null builders, asserting each
    /// produces an array equivalent to `$expected`. `$scenario` is a closure
    /// `|builder| { ... }`; it is duplicated syntactically at each call site
    /// so the `BulkNullStringArrayBuilder::Writer` GAT can specialize per
    /// builder.
    macro_rules! check_on_all_builders {
        ($expected:expr, $scenario:expr $(,)?) => {{
            let expected = $expected;
            run_scenario(
                GenericStringArrayBuilder::<i32>::with_capacity(0, 0),
                expected,
                $scenario,
            );
            run_scenario(
                GenericStringArrayBuilder::<i64>::with_capacity(0, 0),
                expected,
                $scenario,
            );
            run_scenario(
                StringViewArrayBuilder::with_capacity(0),
                expected,
                $scenario,
            );
        }};
    }

    fn assert_finish_errs_on_length_mismatch<B>(mut builder: B)
    where
        B: BulkNullStringArrayBuilder,
    {
        builder.append_value("a");
        builder.append_value("b");
        let nulls = NullBuffer::from(vec![true, false, true]);
        assert!(builder.finish(Some(nulls)).is_err());
    }

    #[test]
    #[should_panic(expected = "capacity integer overflow")]
    fn test_overflow_concat_string_builder() {
        let _builder = ConcatStringBuilder::with_capacity(usize::MAX, usize::MAX);
    }

    #[test]
    #[should_panic(expected = "capacity integer overflow")]
    fn test_overflow_concat_large_string_builder() {
        let _builder = ConcatLargeStringBuilder::with_capacity(usize::MAX, usize::MAX);
    }

    /// Asserts that builders made by `new` accept the `valid` columns and
    /// reject the `invalid` ones.
    fn check_concat_inputs<B: ConcatBuilder>(
        new: impl Fn() -> B,
        valid: &[&ColumnarValueRef],
        invalid: &[&ColumnarValueRef],
    ) {
        for column in valid {
            assert!(new().write::<true>(column, 0).is_ok(), "{column:?}");
        }
        for column in invalid {
            assert!(new().write::<true>(column, 0).is_err(), "{column:?}");
        }
    }

    #[test]
    fn concat_builders_check_input_types() {
        let strings = StringArray::from(vec!["a"]);
        let large_strings = LargeStringArray::from(vec!["a"]);
        let string_views = StringViewArray::from(vec!["a"]);
        let binaries = BinaryArray::from_vec(vec![b"a"]);
        let large_binaries = LargeBinaryArray::from_vec(vec![b"a"]);
        let binary_views = BinaryViewArray::from_iter_values([b"a"]);
        let string_columns = [
            ColumnarValueRef::NullableArray(&strings),
            ColumnarValueRef::NonNullableArray(&strings),
            ColumnarValueRef::NullableLargeStringArray(&large_strings),
            ColumnarValueRef::NonNullableLargeStringArray(&large_strings),
            ColumnarValueRef::NullableStringViewArray(&string_views),
            ColumnarValueRef::NonNullableStringViewArray(&string_views),
        ];
        let binary_columns = [
            ColumnarValueRef::NullableBinaryArray(&binaries),
            ColumnarValueRef::NonNullableBinaryArray(&binaries),
            ColumnarValueRef::NullableLargeBinaryArray(&large_binaries),
            ColumnarValueRef::NonNullableLargeBinaryArray(&large_binaries),
            ColumnarValueRef::NullableBinaryViewArray(&binary_views),
            ColumnarValueRef::NonNullableBinaryViewArray(&binary_views),
        ];
        let utf8_scalar = ColumnarValueRef::Scalar(b"a");
        let non_utf8_scalar = ColumnarValueRef::Scalar(&[0xff]);

        // String builders take string arrays and UTF-8 scalars
        let valid: Vec<_> = string_columns.iter().chain([&utf8_scalar]).collect();
        let invalid: Vec<_> = binary_columns.iter().chain([&non_utf8_scalar]).collect();
        check_concat_inputs(
            || ConcatStringBuilder::with_capacity(1, 1),
            &valid,
            &invalid,
        );
        check_concat_inputs(
            || ConcatLargeStringBuilder::with_capacity(1, 1),
            &valid,
            &invalid,
        );
        check_concat_inputs(
            || ConcatStringViewBuilder::with_capacity(1, 1),
            &valid,
            &invalid,
        );

        // Binary builders take binary arrays and any scalar
        let valid: Vec<_> = binary_columns
            .iter()
            .chain([&utf8_scalar, &non_utf8_scalar])
            .collect();
        let invalid: Vec<_> = string_columns.iter().collect();
        check_concat_inputs(
            || ConcatBinaryBuilder::with_capacity(1, 1),
            &valid,
            &invalid,
        );
        check_concat_inputs(
            || ConcatLargeBinaryBuilder::with_capacity(1, 1),
            &valid,
            &invalid,
        );
        check_concat_inputs(
            || ConcatBinaryViewBuilder::with_capacity(1, 1),
            &valid,
            &invalid,
        );
    }

    #[test]
    fn bulk_append_value_with_nulls() {
        check_on_all_builders!(
            &[
                Some("a string longer than twelve bytes"),
                None,
                Some("short"),
                None,
            ],
            |b| {
                b.append_value("a string longer than twelve bytes");
                b.append_placeholder();
                b.append_value("short");
                b.append_placeholder();
            },
        );
    }

    #[test]
    fn bulk_empty_builder() {
        check_on_all_builders!(&[], |_b| {});
    }

    #[test]
    fn bulk_all_placeholders() {
        check_on_all_builders!(&[None, None, None], |b| {
            b.append_placeholder();
            b.append_placeholder();
            b.append_placeholder();
        });
    }

    #[test]
    fn bulk_append_value_no_nulls() {
        check_on_all_builders!(
            &[
                Some("foo"),
                Some(""),
                Some("a string longer than twelve bytes")
            ],
            |b| {
                b.append_value("foo");
                b.append_value("");
                b.append_value("a string longer than twelve bytes");
            },
        );
    }

    #[test]
    fn bulk_append_with() {
        check_on_all_builders!(
            &[
                Some("hello"),
                None,
                Some("hello world"),
                Some("a long string of 25 bytes"),
                Some(""),
            ],
            |b| {
                b.append_with(|w| w.write_str("hello"));
                b.append_placeholder();
                b.append_with(|w| {
                    w.write_str("hello ");
                    w.write_str("world");
                });
                b.append_with(|w| w.write_str("a long string of 25 bytes"));
                b.append_with(|_w| {});
            },
        );
    }

    #[test]
    fn bulk_append_with_chars() {
        check_on_all_builders!(&[Some("hé!"), Some("x")], |b| {
            b.append_with(|w| {
                w.write_char('h');
                w.write_char('é');
                w.write_char('!');
            });
            b.append_with(|w| w.write_char('x'));
        });
    }

    #[test]
    fn bulk_append_byte_map() {
        // SAFETY: ASCII inputs and ASCII outputs in every call.
        check_on_all_builders!(&[Some("HELLO"), Some("aXcaX"), Some("")], |b| unsafe {
            b.append_byte_map(b"hello", |x| x.to_ascii_uppercase());
            b.append_byte_map(b"abcab", |x| if x == b'b' { b'X' } else { x });
            b.append_byte_map(b"", |x| x);
        },);
    }

    #[test]
    fn bulk_finish_errors_on_null_buffer_length_mismatch() {
        assert_finish_errs_on_length_mismatch(
            GenericStringArrayBuilder::<i32>::with_capacity(2, 4),
        );
        assert_finish_errs_on_length_mismatch(
            GenericStringArrayBuilder::<i64>::with_capacity(2, 4),
        );
        assert_finish_errs_on_length_mismatch(StringViewArrayBuilder::with_capacity(2));
    }

    #[test]
    fn generic_string_builder_try_append_success_path() {
        let mut builder = GenericStringArrayBuilder::<i32>::with_capacity(4, 16);
        builder.try_append_value("abc").unwrap();
        builder.try_append_placeholder().unwrap();
        // SAFETY: ASCII input and output.
        unsafe {
            builder
                .try_append_byte_map(b"de", |b| b.to_ascii_uppercase())
                .unwrap();
        }
        builder
            .try_append_with(|w| {
                w.write_str("f");
                w.write_char('é');
            })
            .unwrap();

        let nulls = Some(NullBuffer::from(vec![true, false, true, true]));
        let array = builder.finish(nulls).unwrap();
        assert_eq!(
            &array,
            &StringArray::from(vec![Some("abc"), None, Some("DE"), Some("fé")])
        );
    }

    #[test]
    fn generic_string_builder_mixed_append_success_path() {
        let mut builder = GenericStringArrayBuilder::<i32>::with_capacity(4, 16);
        builder.append_value("ab");
        builder.try_append_value("cd").unwrap();
        // SAFETY: ASCII input and output.
        unsafe {
            builder.append_byte_map(b"ef", |b| b.to_ascii_uppercase());
            builder
                .try_append_byte_map(b"gh", |b| b.to_ascii_uppercase())
                .unwrap();
        }

        let array = builder.finish(None).unwrap();
        assert_eq!(
            &array,
            &StringArray::from(vec![Some("ab"), Some("cd"), Some("EF"), Some("GH")])
        );
    }

    #[test]
    fn string_view_builder_try_append_success_path() {
        let mut builder = StringViewArrayBuilder::with_capacity(5);
        builder.try_append_value("abc").unwrap();
        builder.try_append_placeholder().unwrap();
        builder.try_append_value("a long string value").unwrap();
        // SAFETY: ASCII inputs and ASCII outputs.
        unsafe {
            builder
                .try_append_byte_map(b"de", |b| b.to_ascii_uppercase())
                .unwrap();
            builder
                .try_append_byte_map(b"a long mapped value", |b| b.to_ascii_uppercase())
                .unwrap();
        }

        let nulls = Some(NullBuffer::from(vec![true, false, true, true, true]));
        let array = builder.finish(nulls).unwrap();
        array.to_data().validate_full().unwrap();
        assert_eq!(array.value(0), "abc");
        assert!(array.is_null(1));
        assert_eq!(array.value(2), "a long string value");
        assert_eq!(array.value(3), "DE");
        assert_eq!(array.value(4), "A LONG MAPPED VALUE");
    }

    #[test]
    fn generic_string_builder_try_offset_overflow() {
        let err = try_offset::<i32>(i32::MAX as usize + 1)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("byte array offset overflow"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn generic_string_builder_try_append_bytes_overflow() {
        let mut builder = GenericStringArrayBuilder::<i32>::with_capacity(0, 0);
        let err = builder
            .try_append_bytes(i32::MAX as usize + 1, |_| unreachable!())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("byte array offset overflow"),
            "unexpected error: {err}"
        );
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "placeholder rows")]
    fn string_array_builder_placeholder_without_null_mask() {
        let mut builder = GenericStringArrayBuilder::<i32>::with_capacity(2, 4);
        builder.append_value("a");
        builder.append_placeholder();
        // Slot 1 is a placeholder but the null buffer doesn't mark it null.
        let nulls = NullBuffer::from(vec![true, true]);
        let _ = builder.finish(Some(nulls));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "placeholder rows")]
    fn string_array_builder_placeholder_with_none_null_buffer() {
        let mut builder = GenericStringArrayBuilder::<i32>::with_capacity(1, 4);
        builder.append_placeholder();
        let _ = builder.finish(None);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "placeholder rows")]
    fn string_view_array_builder_placeholder_without_null_mask() {
        let mut builder = StringViewArrayBuilder::with_capacity(2);
        builder.append_value("a");
        builder.append_placeholder();
        let nulls = NullBuffer::from(vec![true, true]);
        let _ = builder.finish(Some(nulls));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "placeholder rows")]
    fn string_view_array_builder_placeholder_with_none_null_buffer() {
        let mut builder = StringViewArrayBuilder::with_capacity(1);
        builder.append_placeholder();
        let _ = builder.finish(None);
    }

    #[test]
    fn string_view_array_builder_append_with_inline() {
        // Rows that stay ≤ 12 bytes never touch the data block.
        let mut builder = StringViewArrayBuilder::with_capacity(4);
        let inputs = ["hello", "world!", "", "0123456789ab"];
        for s in &inputs {
            builder.append_with(|w| w.write_str(s));
        }
        let array = builder.finish(None).unwrap();
        assert_eq!(array.len(), inputs.len());
        for (i, s) in inputs.iter().enumerate() {
            assert_eq!(array.value(i), *s);
        }
        assert_eq!(array.data_buffers().len(), 0);
    }

    #[test]
    fn string_view_array_builder_append_byte_map() {
        let mut builder = StringViewArrayBuilder::with_capacity(4);
        // SAFETY: ASCII inputs and ASCII outputs in every call.
        unsafe {
            builder.append_byte_map(b"hello", |b| b.to_ascii_uppercase());
            builder.append_byte_map(b"a long string of 25 bytes", |b| {
                if b == b' ' { b'_' } else { b }
            });
            // 12 bytes — exactly at the inline boundary.
            builder.append_byte_map(b"abcdefghijkl", |b| b);
            builder.append_byte_map(b"", |b| b);
        }
        let array = builder.finish(None).unwrap();
        assert_eq!(array.value(0), "HELLO");
        assert_eq!(array.value(1), "a_long_string_of_25_bytes");
        assert_eq!(array.value(2), "abcdefghijkl");
        assert_eq!(array.value(3), "");
        assert_eq!(array.data_buffers().len(), 1);
        assert_eq!(array.data_buffers()[0].len(), 25);
    }

    #[test]
    fn string_view_array_builder_append_with_at_inline_boundary() {
        // Building exactly 12 bytes via several writes should still go inline.
        let mut builder = StringViewArrayBuilder::with_capacity(2);
        builder.append_with(|w| {
            w.write_str("hello");
            w.write_str(" world!");
        });
        builder.append_with(|w| {
            for _ in 0..6 {
                w.write_str("ab");
            }
        });
        let array = builder.finish(None).unwrap();
        assert_eq!(array.value(0), "hello world!");
        assert_eq!(array.value(1), "abababababab");
        assert_eq!(array.data_buffers().len(), 0);
    }

    #[test]
    fn string_view_array_builder_append_with_spill_on_overflow() {
        // 12 bytes from one write, +1 byte from another → spill at boundary.
        let mut builder = StringViewArrayBuilder::with_capacity(1);
        builder.append_with(|w| {
            w.write_str("hello world!");
            w.write_str("X");
        });
        let array = builder.finish(None).unwrap();
        assert_eq!(array.value(0), "hello world!X");
        assert_eq!(array.data_buffers().len(), 1);
        assert_eq!(array.data_buffers()[0].len(), 13);
    }

    #[test]
    fn string_view_array_builder_append_with_long_single_write() {
        // A single write larger than 12 bytes spills immediately with an
        // empty inline_buf prefix.
        let mut builder = StringViewArrayBuilder::with_capacity(1);
        builder.append_with(|w| w.write_str("a long string of 25 bytes"));
        let array = builder.finish(None).unwrap();
        assert_eq!(array.value(0), "a long string of 25 bytes");
        assert_eq!(array.data_buffers().len(), 1);
        assert_eq!(array.data_buffers()[0].len(), 25);
    }

    #[test]
    fn string_view_array_builder_append_with_many_small_writes_spilling() {
        // 30 × "ab" (60 bytes total): first 6 fit inline, remainder spills.
        let mut builder = StringViewArrayBuilder::with_capacity(1);
        builder.append_with(|w| {
            for _ in 0..30 {
                w.write_str("ab");
            }
        });
        let array = builder.finish(None).unwrap();
        assert_eq!(array.value(0), "ab".repeat(30));
        assert_eq!(array.data_buffers().len(), 1);
        assert_eq!(array.data_buffers()[0].len(), 60);
    }

    #[test]
    fn string_view_array_builder_append_with_chars() {
        // write_char with multi-byte UTF-8: row 0 stays inline (3 bytes),
        // row 1 spills (40 bytes).
        let mut builder = StringViewArrayBuilder::with_capacity(2);
        builder.append_with(|w| {
            w.write_char('é');
            w.write_char('!');
        });
        builder.append_with(|w| {
            for _ in 0..10 {
                w.write_char('🦀');
            }
        });
        let array = builder.finish(None).unwrap();
        assert_eq!(array.value(0), "é!");
        assert_eq!(array.value(1), "🦀".repeat(10));
    }

    #[test]
    fn string_view_array_builder_append_with_block_rotation() {
        // 40 long rows, 500 bytes each, exceeds the first doubled block
        // (~16 KiB). Forces the builder to rotate blocks between rows.
        const STR_LEN: usize = 500;
        const N: usize = 40;
        let s = "x".repeat(STR_LEN);
        let mut builder = StringViewArrayBuilder::with_capacity(N);
        for _ in 0..N {
            builder.append_with(|w| w.write_str(&s));
        }
        let array = builder.finish(None).unwrap();
        assert_eq!(array.len(), N);
        assert!(
            array.data_buffers().len() >= 2,
            "expected multiple data buffers, got {}",
            array.data_buffers().len()
        );
        let total: usize = array.data_buffers().iter().map(|b| b.len()).sum();
        assert_eq!(total, N * STR_LEN);
        for i in 0..N {
            assert_eq!(array.value(i), s);
        }
    }

    #[test]
    fn string_view_array_builder_flushes_full_blocks() {
        // Each value is 300 bytes. The first data block is 2 × STRING_VIEW_INIT_BLOCK_SIZE
        // = 16 KiB, so ~50 values saturate it and the rest spill into additional
        // blocks.
        let value = "x".repeat(300);
        let mut builder = StringViewArrayBuilder::with_capacity(100);
        for _ in 0..100 {
            builder.append_value(&value);
        }
        let array = builder.finish(None).unwrap();
        assert_eq!(array.len(), 100);
        assert!(
            array.data_buffers().len() > 1,
            "expected multiple data buffers, got {}",
            array.data_buffers().len()
        );
        for i in 0..100 {
            assert_eq!(array.value(i), value);
        }
    }

    #[test]
    fn zero_copy_string_view_builder_combines_buffers() {
        let blocks = [
            "first source block, long string",
            "second source block, long string",
        ];
        let source_buffers: Arc<[Buffer]> =
            blocks.iter().map(|s| Buffer::from(s.as_bytes())).collect();
        let source_views: Vec<u128> = (0..)
            .zip(blocks)
            .map(|(i, s)| make_view(s.as_bytes(), i, 0))
            .collect();
        let written = "x".repeat(STRING_VIEW_INIT_BLOCK_SIZE as usize);

        // (rows taken from the source, rows written, expected number of buffers)
        for (num_source, num_written, num_buffers) in
            [(0, 0, 0), (2, 0, 2), (0, 5, 2), (2, 5, 4)]
        {
            let mut builder =
                ZeroCopyStringViewBuilder::with_capacity(16, &source_buffers);
            let mut expected = vec![None, Some("short")];
            builder.append_null();
            builder.try_append_value("short").unwrap();
            for i in 0..num_source.max(num_written) {
                if i < num_written {
                    builder.try_append_value(&written).unwrap();
                    expected.push(Some(&written));
                }
                if i < num_source {
                    // SAFETY: the view refers to block `i` of `source_buffers`.
                    unsafe { builder.append_view(source_views[i]) };
                    expected.push(Some(blocks[i]));
                }
            }

            let nulls = expected.iter().map(Option::is_some).collect();
            let array = builder.finish(Some(nulls)).unwrap();
            array.to_data().validate_full().unwrap();
            assert_eq!(array.iter().collect::<Vec<_>>(), expected);
            assert_eq!(array.data_buffers().len(), num_buffers);
            assert_eq!(
                Arc::ptr_eq(array.data_buffers(), &source_buffers),
                num_source > 0 && num_written == 0
            );
        }

        let mut builder = ZeroCopyStringViewBuilder::with_capacity(2, &source_buffers);
        builder.try_append_value("a").unwrap();
        builder.try_append_value("b").unwrap();
        let wrong_len = NullBuffer::from(vec![true]);
        assert!(builder.finish(Some(wrong_len)).is_err());
    }
}
