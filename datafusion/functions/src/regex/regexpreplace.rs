// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Regex expressions
use memchr::memchr;

use crate::strings::{
    BulkNullStringArrayBuilder, GenericStringArrayBuilder, MAX_INLINE_LEN,
    StringViewArrayBuilder, StringWriter, sub_view,
};
use crate::utils::transform_leaf_type_preserving_encoding;
use arrow::array::GenericStringArray;
use arrow::array::{Array, ArrayRef, OffsetSizeTrait, StringArrayType};
use arrow::array::{ArrayAccessor, StringViewArray};
use arrow::array::{AsArray, new_null_array};
use arrow::buffer::{Buffer, NullBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field, FieldRef};
use arrow_select::dictionary::garbage_collect_any_dictionary;
use datafusion_common::ScalarValue;
use datafusion_common::cast::{
    as_large_string_array, as_string_array, as_string_view_array,
};
use datafusion_common::exec_err;
use datafusion_common::plan_err;
use datafusion_common::utils::{map_dictionary_values, offset_span_len};
use datafusion_common::{Result, cast::as_generic_string_array, internal_err};
use datafusion_expr::ColumnarValue;
use datafusion_expr::function::Hint;
use datafusion_expr::{
    Documentation, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_macros::user_doc;
use regex::{CaptureLocations, Regex};

use super::compile_regex;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

#[user_doc(
    doc_section(label = "Regular Expression Functions"),
    description = "Replaces substrings in a string that match a [regular expression](https://docs.rs/regex/latest/regex/#syntax).",
    syntax_example = "regexp_replace(str, regexp, replacement[, flags])",
    sql_example = r#"```sql
> select regexp_replace('foobarbaz', 'b(..)', 'X\\1Y', 'g');
+------------------------------------------------------------------------+
| regexp_replace(Utf8("foobarbaz"),Utf8("b(..)"),Utf8("X\1Y"),Utf8("g")) |
+------------------------------------------------------------------------+
| fooXarYXazY                                                            |
+------------------------------------------------------------------------+
SELECT regexp_replace('aBc', '(b|d)', 'Ab\\1a', 'i');
+-------------------------------------------------------------------+
| regexp_replace(Utf8("aBc"),Utf8("(b|d)"),Utf8("Ab\1a"),Utf8("i")) |
+-------------------------------------------------------------------+
| aAbBac                                                            |
+-------------------------------------------------------------------+
```
Additional examples can be found [here](https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/builtin_functions/regexp.rs)
"#,
    standard_argument(name = "str", prefix = "String"),
    argument(
        name = "regexp",
        description = "Regular expression to match against.
  Can be a constant, column, or function."
    ),
    argument(
        name = "replacement",
        description = "Replacement string expression to operate on. Can be a constant, column, or function, and any combination of operators."
    ),
    argument(
        name = "flags",
        description = r#"Optional regular expression flags that control the behavior of the regular expression. Refer to the flags reference above for supported flags."#
    )
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct RegexpReplaceFunc {
    signature: Signature,
}
impl Default for RegexpReplaceFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl RegexpReplaceFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RegexpReplaceFunc {
    fn name(&self) -> &str {
        "regexp_replace"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        transform_leaf_type_preserving_encoding(&arg_types[0], &regexp_replace_leaf_type)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let input = &args.arg_fields[0];
        let others_scalar = args.scalar_arguments.iter().skip(1).all(Option::is_some);
        let output_type = match input.data_type() {
            DataType::Dictionary(_, value_type) if !others_scalar => {
                regexp_replace_leaf_type(value_type.as_ref())?
            }
            other => self.return_type(std::slice::from_ref(other))?,
        };
        Ok(Arc::new(Field::new(self.name(), output_type, true)))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !(3..=4).contains(&arg_types.len()) {
            return plan_err!(
                "regexp_replace expects 3 or 4 arguments, got {}",
                arg_types.len()
            );
        }
        let leaf = match &arg_types[0] {
            DataType::Dictionary(_, v) => v.as_ref(),
            other => other,
        };
        let is_string_leaf = matches!(
            leaf,
            DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
        );
        let target = if is_string_leaf {
            regexp_replace_leaf_type(leaf)?
        } else {
            DataType::Utf8View
        };
        let first = match &arg_types[0] {
            DataType::Dictionary(k, _) if is_string_leaf => {
                DataType::Dictionary(k.clone(), Box::new(target.clone()))
            }
            _ => target.clone(),
        };
        let mut out = Vec::with_capacity(arg_types.len());
        out.push(first);
        for _ in 1..arg_types.len() {
            out.push(target.clone());
        }
        Ok(out)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let preserve_dictionary =
            matches!(args.return_field.data_type(), DataType::Dictionary(_, _));
        let mut args = args.args;

        let scalar_dict_key = if let Some(ColumnarValue::Scalar(
            ScalarValue::Dictionary(key_type, value),
        )) = args.first()
        {
            let key = key_type.clone();
            args[0] = ColumnarValue::Scalar(value.as_ref().clone());
            preserve_dictionary.then_some(key)
        } else {
            None
        };

        if let ColumnarValue::Array(array) = &args[0]
            && let DataType::Dictionary(_, value_type) = array.data_type().clone()
        {
            if preserve_dictionary {
                let compacted;
                let mut dict = array;
                if array.as_any_dictionary().values().len() > array.len() {
                    // Filtered batches and shared Parquet dictionaries can have more
                    // values than rows, so drop unreferenced values first.
                    compacted =
                        garbage_collect_any_dictionary(array.as_any_dictionary())?;
                    dict = &compacted;
                }
                let result = map_dictionary_values(dict, |values| {
                    let mut inner: Vec<ColumnarValue> = Vec::with_capacity(args.len());
                    inner.push(ColumnarValue::Array(Arc::clone(values)));
                    inner.extend_from_slice(&args[1..]);
                    regexp_replace_func(&inner)
                })?;
                return Ok(ColumnarValue::Array(result));
            }
            args[0] = ColumnarValue::Array(arrow::compute::cast(array, &value_type)?);
        }

        let len = args
            .iter()
            .fold(Option::<usize>::None, |acc, arg| match arg {
                ColumnarValue::Scalar(_) => acc,
                ColumnarValue::Array(a) => Some(a.len()),
            });

        let is_scalar = len.is_none();
        let result = regexp_replace_func(&args)?;
        let out = if is_scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?)
        } else {
            ColumnarValue::Array(result)
        };

        if let (Some(key_type), ColumnarValue::Scalar(scalar)) = (scalar_dict_key, &out) {
            return Ok(ColumnarValue::Scalar(ScalarValue::Dictionary(
                key_type,
                Box::new(scalar.clone()),
            )));
        }
        Ok(out)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

fn regexp_replace_leaf_type(dt: &DataType) -> Result<DataType> {
    use DataType::*;
    Ok(match dt {
        LargeUtf8 | LargeBinary => LargeUtf8,
        Utf8 | Binary => Utf8,
        Utf8View | BinaryView => Utf8View,
        Null => Null,
        other => {
            return plan_err!(
                "the regexp_replace can only accept strings but got {other:?}"
            );
        }
    })
}

fn regexp_replace_func(args: &[ColumnarValue]) -> Result<ArrayRef> {
    match args[0].data_type() {
        DataType::Utf8 => specialize_regexp_replace::<i32>(args),
        DataType::LargeUtf8 => specialize_regexp_replace::<i64>(args),
        DataType::Utf8View => specialize_regexp_replace::<i32>(args),
        other => {
            internal_err!("Unsupported data type {other:?} for function regexp_replace")
        }
    }
}

/// Replaces POSIX capture groups (`\1`, `\\1`, `\0`, etc.) with Rust regex
/// syntax (`${1}`, `${0}`), writing into `buf` only when a rewrite is needed.
fn regex_replace_posix_groups_into<'a>(
    replacement: &'a str,
    buf: &'a mut String,
) -> &'a str {
    let bytes = replacement.as_bytes();
    let (mut pos, mut last_end) = (0, 0);
    while let Some(rel) = memchr(b'\\', &bytes[pos..]) {
        let bs_start = pos + rel;
        let mut bs_end = bs_start + 1;
        while bytes.get(bs_end) == Some(&b'\\') {
            bs_end += 1;
        }
        let mut dig_end = bs_end;
        while bytes.get(dig_end).is_some_and(u8::is_ascii_digit) {
            dig_end += 1;
        }
        if dig_end > bs_end {
            if last_end == 0 {
                buf.clear();
            }
            let keep_end = bs_end - (bs_end - bs_start).min(2);
            buf.push_str(&replacement[last_end..keep_end]);
            buf.push_str("${");
            buf.push_str(&replacement[bs_end..dig_end]);
            buf.push('}');
            last_end = dig_end;
        }
        pos = dig_end;
    }
    if last_end == 0 {
        replacement
    } else {
        buf.push_str(&replacement[last_end..]);
        buf.as_str()
    }
}

#[derive(Clone, Copy)]
enum ReplacementSegment<'a> {
    Literal(&'a str),
    Group(usize),
}

enum ParsedReplacement<'a> {
    Literal(Cow<'a, str>),
    Template(Vec<ReplacementSegment<'a>>),
}

/// Yields literal and capture-group segments from a Rust regex replacement
/// string, matching `Regex::replacen` syntax.
#[inline]
fn for_each_replacement_segment<'a>(
    re: &Regex,
    mut rep: &'a str,
    mut on_seg: impl FnMut(ReplacementSegment<'a>),
) {
    let captures_len = re.captures_len();
    while !rep.is_empty() {
        let Some(dollar) = memchr(b'$', rep.as_bytes()) else {
            on_seg(ReplacementSegment::Literal(rep));
            return;
        };
        if dollar > 0 {
            on_seg(ReplacementSegment::Literal(&rep[..dollar]));
            rep = &rep[dollar..];
        }
        let bytes = rep.as_bytes();
        let cap_ref = match bytes.get(1) {
            Some(b'$') => {
                on_seg(ReplacementSegment::Literal("$"));
                rep = &rep[2..];
                continue;
            }
            Some(b'{') => memchr(b'}', &bytes[2..]).map(|c| (&rep[2..2 + c], 3 + c)),
            Some(_) => {
                let end = 1 + bytes[1..]
                    .iter()
                    .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_')
                    .count();
                (end > 1).then_some((&rep[1..end], end))
            }
            None => None,
        };
        let Some((cap, end)) = cap_ref else {
            on_seg(ReplacementSegment::Literal("$"));
            rep = &rep[1..];
            continue;
        };
        rep = &rep[end..];
        let idx = match cap.parse::<usize>() {
            Ok(i) => (i < captures_len).then_some(i),
            Err(_) => re
                .capture_names()
                .enumerate()
                .find_map(|(i, n)| (n == Some(cap)).then_some(i)),
        };
        if let Some(idx) = idx {
            on_seg(ReplacementSegment::Group(idx));
        }
    }
}

fn parse_replacement<'a>(re: &Regex, replacement: &'a str) -> ParsedReplacement<'a> {
    if memchr(b'$', replacement.as_bytes()).is_none() {
        return ParsedReplacement::Literal(Cow::Borrowed(replacement));
    }
    let mut segments = Vec::new();
    for_each_replacement_segment(re, replacement, |seg| segments.push(seg));
    if segments
        .iter()
        .any(|s| matches!(s, ReplacementSegment::Group(_)))
    {
        ParsedReplacement::Template(segments)
    } else {
        let lit = segments
            .into_iter()
            .filter_map(|s| match s {
                ReplacementSegment::Literal(lit) => Some(lit),
                ReplacementSegment::Group(_) => None,
            })
            .collect();
        ParsedReplacement::Literal(Cow::Owned(lit))
    }
}

#[inline]
fn write_segment<W: StringWriter>(
    seg: ReplacementSegment<'_>,
    locs: &CaptureLocations,
    val: &str,
    w: &mut W,
) {
    match seg {
        ReplacementSegment::Literal(s) => w.write_str(s),
        ReplacementSegment::Group(idx) => {
            if let Some((start, end)) = locs.get(idx) {
                w.write_str(&val[start..end]);
            }
        }
    }
}

#[inline]
fn write_literal_replace<B: BulkNullStringArrayBuilder>(
    re: &Regex,
    val: &str,
    rep: &str,
    replace_all: bool,
    builder: &mut B,
) {
    if !replace_all {
        match re.find(val) {
            None => builder.append_value(val),
            Some(m) => builder.append_with(|w| {
                w.write_str(&val[..m.start()]);
                w.write_str(rep);
                w.write_str(&val[m.end()..]);
            }),
        }
        return;
    }
    let mut it = re.find_iter(val);
    let Some(first) = it.next() else {
        builder.append_value(val);
        return;
    };
    builder.append_with(|w| {
        w.write_str(&val[..first.start()]);
        w.write_str(rep);
        let mut last_end = first.end();
        for m in it {
            w.write_str(&val[last_end..m.start()]);
            w.write_str(rep);
            last_end = m.end();
        }
        w.write_str(&val[last_end..]);
    });
}

#[inline]
fn write_capture_replace<B: BulkNullStringArrayBuilder>(
    re: &Regex,
    locs: &mut CaptureLocations,
    val: &str,
    replace_all: bool,
    builder: &mut B,
    mut expand: impl FnMut(&CaptureLocations, &mut B::Writer<'_>),
) {
    let Some(first) = re.captures_read(locs, val) else {
        builder.append_value(val);
        return;
    };
    builder.append_with(|w| {
        w.write_str(&val[..first.start()]);
        expand(locs, w);
        let mut last_end = first.end();
        if replace_all {
            while let Some(mut m) = re.captures_read_at(locs, val, last_end) {
                if m.is_empty() && m.end() == last_end {
                    // Advance past one char so repeated empty matches terminate,
                    // matching `regex`'s `Searcher` semantics.
                    let Some(ch) = val[last_end..].chars().next() else {
                        break;
                    };
                    let Some(next) =
                        re.captures_read_at(locs, val, last_end + ch.len_utf8())
                    else {
                        break;
                    };
                    m = next;
                }
                w.write_str(&val[last_end..m.start()]);
                expand(locs, w);
                last_end = m.end();
            }
        }
        w.write_str(&val[last_end..]);
    });
}

#[inline]
fn format_pattern_with_flags<'a>(
    pattern: &'a str,
    flags: &str,
    buf: &'a mut String,
) -> (&'a str, bool) {
    let replace_all = memchr(b'g', flags.as_bytes()).is_some();
    if flags.bytes().all(|b| b == b'g') {
        return (pattern, replace_all);
    }
    buf.clear();
    buf.push_str("(?");
    for part in flags.split('g') {
        buf.push_str(part);
    }
    buf.push(')');
    buf.push_str(pattern);
    (buf.as_str(), replace_all)
}

/// For anchored patterns like `^...(capture)....*$` where the replacement
/// is `\1`, build a shorter regex (stripping trailing `.*$`) and use
/// `captures_read` with `CaptureLocations` for direct extraction — no
/// `expand()`, no `String` allocation.
/// This pattern appears in ClickBench Q28: which uses a regexp like
/// `^https?://(?:www\.)?([^/]+)/.*$`
fn try_build_short_extract_regex(pattern: &str, replacement: &str) -> Option<Regex> {
    if replacement != "${1}" || !pattern.starts_with('^') || !pattern.ends_with(".*$") {
        return None;
    }
    let short = &pattern[..pattern.len() - 3];
    let re = Regex::new(short).ok()?;
    if re.captures_len() != 2 {
        return None;
    }
    Some(re)
}

#[inline]
fn apply_dynamic_replace<B: BulkNullStringArrayBuilder>(
    re: &Regex,
    locs: &mut Option<CaptureLocations>,
    val: &str,
    rep: &str,
    replace_all: bool,
    builder: &mut B,
) {
    if memchr(b'$', rep.as_bytes()).is_none() {
        write_literal_replace(re, val, rep, replace_all, builder);
    } else {
        let locs = locs.get_or_insert_with(|| re.capture_locations());
        write_capture_replace(re, locs, val, replace_all, builder, |locs, w| {
            for_each_replacement_segment(re, rep, |seg| write_segment(seg, locs, val, w));
        });
    }
}

fn regexp_replace_dynamic<'a, U, B>(
    string_array: &U,
    pattern_array: &U,
    replacement_array: &U,
    flags_array: Option<&U>,
    len: usize,
    nulls: Option<NullBuffer>,
    mut builder: B,
) -> Result<ArrayRef>
where
    U: ArrayAccessor<Item = &'a str>,
    B: BulkNullStringArrayBuilder,
{
    let mut patterns: HashMap<String, (Regex, Option<CaptureLocations>)> = HashMap::new();
    let mut pattern_buf = String::new();
    let mut replacement_buf = String::new();

    for i in 0..len {
        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            builder.append_placeholder();
            continue;
        }
        // SAFETY: `i < len <= arr.len()` and row `i` is non-null.
        let string = unsafe { string_array.value_unchecked(i) };
        let pattern = unsafe { pattern_array.value_unchecked(i) };
        let replacement = unsafe { replacement_array.value_unchecked(i) };
        let (full_pattern, replace_all) = match flags_array {
            Some(flags_arr) => {
                // SAFETY: `i < len <= flags_arr.len()` and row `i` is non-null.
                let flags = unsafe { flags_arr.value_unchecked(i) };
                format_pattern_with_flags(pattern, flags, &mut pattern_buf)
            }
            None => (pattern, false),
        };
        let rep = regex_replace_posix_groups_into(replacement, &mut replacement_buf);

        if let Some((re, locs)) = patterns.get_mut(full_pattern) {
            apply_dynamic_replace(re, locs, string, rep, replace_all, &mut builder);
        } else {
            let re = compile_regex("regexp_replace", full_pattern, None)?;
            let (re, locs) = patterns
                .entry(full_pattern.to_string())
                .or_insert((re, None));
            apply_dynamic_replace(re, locs, string, rep, replace_all, &mut builder);
        }
    }

    builder.finish(nulls)
}

/// Replaces substring(s) matching a PCRE-like regular expression.
///
/// The full list of supported features and syntax can be found at
/// <https://docs.rs/regex/latest/regex/#syntax>
///
/// Supported flags with the addition of 'g' can be found at
/// <https://docs.rs/regex/latest/regex/#grouping-and-flags>
///
/// # Examples
///
/// ```ignore
/// # use datafusion::prelude::*;
/// # use datafusion::error::Result;
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let ctx = SessionContext::new();
/// let df = ctx.read_csv("tests/data/regex.csv", CsvReadOptions::new()).await?;
///
/// // use the regexp_replace function to replace substring(s) without flags
/// let df = df.with_column(
///     "a",
///     regexp_replace(vec![col("values"), col("patterns"), col("replacement")])
/// )?;
/// // use the regexp_replace function to replace substring(s) with flags
/// let df = df.with_column(
///     "b",
///     regexp_replace(vec![col("values"), col("patterns"), col("replacement"), col("flags")]),
/// )?;
///
/// // literals can be used as well
/// let df = df.with_column(
///     "c",
///     regexp_replace(vec![lit("foobarbequebaz"), lit("(bar)(beque)"), lit(r"\2")]),
/// )?;
///
/// df.show().await?;
///
/// # Ok(())
/// # }
/// ```
#[expect(
    clippy::needless_pass_by_value,
    reason = "public API takes ArrayAccessor by value"
)]
pub fn regexp_replace<'a, T: OffsetSizeTrait, U>(
    string_array: U,
    pattern_array: U,
    replacement_array: U,
    flags_array: Option<U>,
) -> Result<ArrayRef>
where
    U: ArrayAccessor<Item = &'a str>,
{
    let datatype = string_array.data_type().to_owned();
    let len = string_array
        .len()
        .min(pattern_array.len())
        .min(replacement_array.len())
        .min(flags_array.as_ref().map_or(usize::MAX, Array::len));
    let raw_nulls = [
        string_array.nulls(),
        pattern_array.nulls(),
        replacement_array.nulls(),
        flags_array.as_ref().and_then(Array::nulls),
    ];
    let nulls = if raw_nulls.iter().all(|nb| nb.is_none_or(|n| n.len() == len)) {
        NullBuffer::union_many(raw_nulls)
    } else {
        let sliced = raw_nulls.map(|nb| nb.map(|n| n.slice(0, len)));
        NullBuffer::union_many(sliced.iter().map(Option::as_ref))
    };

    match datatype {
        DataType::Utf8 | DataType::LargeUtf8 => {
            let data_cap = string_array
                .as_any()
                .downcast_ref::<GenericStringArray<T>>()
                .map_or(0, |arr| offset_span_len(arr.offsets()));
            regexp_replace_dynamic(
                &string_array,
                &pattern_array,
                &replacement_array,
                flags_array.as_ref(),
                len,
                nulls,
                GenericStringArrayBuilder::<T>::with_capacity(len, data_cap),
            )
        }
        DataType::Utf8View => regexp_replace_dynamic(
            &string_array,
            &pattern_array,
            &replacement_array,
            flags_array.as_ref(),
            len,
            nulls,
            StringViewArrayBuilder::with_capacity(len),
        ),
        other => {
            exec_err!("Unsupported data type {other:?} for function regex_replace")
        }
    }
}

/// Get the first argument from the given string array.
///
/// Note: If the array is empty or the first argument is null,
/// then aborts early.
macro_rules! fetch_string_arg {
    ($ARG:expr, $NAME:expr, $ARRAY_SIZE:expr) => {{
        let string_array_type = ($ARG).data_type();
        match string_array_type {
            dt if $ARG.len() == 0 || $ARG.is_null(0) => {
                // Mimicking the existing behavior of regexp_replace, if any of the scalar arguments
                // are actually null, then the result will be an array of the same size as the first argument with all nulls.
                //
                // Also acts like an early abort mechanism when the input array is empty.
                return Ok(new_null_array(dt, $ARRAY_SIZE));
            }
            DataType::Utf8 => {
                let array = as_string_array($ARG)?;
                array.value(0)
            }
            DataType::LargeUtf8 => {
                let array = as_large_string_array($ARG)?;
                array.value(0)
            }
            DataType::Utf8View => {
                let array = as_string_view_array($ARG)?;
                array.value(0)
            }
            _ => unreachable!(
                "Invalid data type for regexp_replace: {}",
                string_array_type
            ),
        }
    }};
}

#[inline]
fn append_rows<'a, S: StringArrayType<'a> + Copy, B: BulkNullStringArrayBuilder>(
    input: S,
    nulls: Option<&NullBuffer>,
    range: std::ops::Range<usize>,
    builder: &mut B,
    mut on_value: impl FnMut(&'a str, &mut B),
) {
    if let Some(nulls) = nulls {
        for i in range {
            if nulls.is_null(i) {
                builder.append_placeholder();
            } else {
                // SAFETY: `i < input.len()` and row `i` is valid.
                on_value(unsafe { input.value_unchecked(i) }, builder);
            }
        }
    } else {
        for i in range {
            // SAFETY: `i < input.len()` and array has no nulls.
            on_value(unsafe { input.value_unchecked(i) }, builder);
        }
    }
}

fn static_replace_array<'a, S, B>(
    input_ref: &ArrayRef,
    input: S,
    re: &Regex,
    replacement: &str,
    replace_all: bool,
    make_builder: impl FnOnce() -> B,
) -> Result<ArrayRef>
where
    S: StringArrayType<'a> + Copy,
    B: BulkNullStringArrayBuilder,
{
    let len = input.len();
    let nulls = input.nulls();
    // SAFETY: `i < len` and row `i` is valid when `is_valid(i)` or `nulls` is `None`.
    let first_idx = match nulls {
        Some(n) => (0..len)
            .find(|&i| n.is_valid(i) && re.is_match(unsafe { input.value_unchecked(i) })),
        None => (0..len).find(|&i| re.is_match(unsafe { input.value_unchecked(i) })),
    };
    let Some(first_idx) = first_idx else {
        return Ok(Arc::clone(input_ref));
    };

    let mut builder = make_builder();
    append_rows(input, nulls, 0..first_idx, &mut builder, |val, b| {
        b.append_value(val);
    });
    match parse_replacement(re, replacement) {
        ParsedReplacement::Literal(rep) => {
            append_rows(input, nulls, first_idx..len, &mut builder, |val, b| {
                write_literal_replace(re, val, &rep, replace_all, b);
            });
        }
        ParsedReplacement::Template(segments) => {
            let mut locs = re.capture_locations();
            append_rows(input, nulls, first_idx..len, &mut builder, |val, b| {
                write_capture_replace(re, &mut locs, val, replace_all, b, |locs, w| {
                    for &seg in &segments {
                        write_segment(seg, locs, val, w);
                    }
                });
            });
        }
    }
    builder.finish(nulls.cloned())
}

#[inline(never)]
fn static_short_extract<'a, S, B>(
    input: S,
    re: &Regex,
    short_re: &Regex,
    mut builder: B,
) -> Result<ArrayRef>
where
    S: StringArrayType<'a> + Copy,
    B: BulkNullStringArrayBuilder,
{
    let nulls = input.nulls();
    let mut short_locs = short_re.capture_locations();
    let mut full_locs = None;
    append_rows(input, nulls, 0..input.len(), &mut builder, |val, b| {
        let Some(m) = short_re.captures_read(&mut short_locs, val) else {
            b.append_value(val);
            return;
        };
        if memchr(b'\n', &val.as_bytes()[m.end()..]).is_some() {
            let flocs = full_locs.get_or_insert_with(|| re.capture_locations());
            write_capture_replace(re, flocs, val, false, b, |locs, w| {
                write_segment(ReplacementSegment::Group(1), locs, val, w);
            });
        } else {
            b.append_value(short_locs.get(1).map_or("", |(s, e)| &val[s..e]));
        }
    });
    builder.finish(nulls.cloned())
}

fn static_short_extract_view(
    input: &StringViewArray,
    re: &Regex,
    short_re: &Regex,
) -> Result<ArrayRef> {
    let len = input.len();
    let views = input.views();
    let nulls = input.nulls();
    let mut short_locs = short_re.capture_locations();
    let mut full_locs = None;
    let mut new_views = Vec::with_capacity(len);
    let mut has_out_of_line = false;

    for i in 0..len {
        if nulls.is_some_and(|n| n.is_null(i)) {
            new_views.push(0);
            continue;
        }
        // SAFETY: `i < len` and row `i` is valid.
        let val = unsafe { input.value_unchecked(i) };
        let raw_view = views[i];

        let group1 = match short_re.captures_read(&mut short_locs, val) {
            None => None,
            Some(m) if memchr(b'\n', &val.as_bytes()[m.end()..]).is_some() => {
                let flocs = full_locs.get_or_insert_with(|| re.capture_locations());
                match re.captures_read(flocs, val) {
                    None => None,
                    Some(m) if m.start() == 0 && m.end() == val.len() => {
                        Some(flocs.get(1))
                    }
                    // Multiline partial match yields non-contiguous bytes; fall back.
                    Some(_) => {
                        return static_short_extract(
                            input,
                            re,
                            short_re,
                            StringViewArrayBuilder::with_capacity(len),
                        );
                    }
                }
            }
            Some(_) => Some(short_locs.get(1)),
        };

        let view = match group1 {
            None => raw_view,
            Some(Some((start, end))) => sub_view(raw_view, val.as_bytes(), start..end),
            Some(None) => 0,
        };
        has_out_of_line |= (view as u32) as usize > MAX_INLINE_LEN;
        new_views.push(view);
    }

    let data_buffers: Arc<[Buffer]> = if has_out_of_line {
        Arc::clone(input.data_buffers())
    } else {
        Arc::from([])
    };
    // SAFETY: each view is 0 (null/empty), copied from `views`, or a UTF-8
    // `sub_view` backed by `data_buffers`.
    let result = unsafe {
        StringViewArray::new_unchecked(
            ScalarBuffer::from(new_views),
            data_buffers,
            nulls.cloned(),
        )
    };
    Ok(Arc::new(result) as ArrayRef)
}

/// Special cased regex_replace implementation for the scenario where
/// the pattern, replacement and flags are static (arrays that are derived
/// from scalars). This means we can skip regex caching system and basically
/// hold a single Regex object for the replace operation. This also speeds
/// up the pre-processing time of the replacement string, since it only
/// needs to processed once.
fn regexp_replace_static_pattern_replace<T: OffsetSizeTrait>(
    args: &[ArrayRef],
) -> Result<ArrayRef> {
    let array_size = args[0].len();
    let pattern = fetch_string_arg!(&args[1], "pattern", array_size);
    let replacement = fetch_string_arg!(&args[2], "replacement", array_size);
    let flags = match args.len() {
        3 => None,
        4 => Some(fetch_string_arg!(&args[3], "flags", array_size)),
        other => {
            return exec_err!(
                "regexp_replace was called with {other} arguments. It requires at least 3 and at most 4."
            );
        }
    };

    let mut pattern_buf = String::new();
    let (pattern, replace_all) = flags.map_or((pattern, false), |f| {
        format_pattern_with_flags(pattern, f, &mut pattern_buf)
    });
    let re = compile_regex("regexp_replace", pattern, None)?;
    let mut rep_buf = String::new();
    let replacement = regex_replace_posix_groups_into(replacement, &mut rep_buf);
    let short_re = (!replace_all)
        .then(|| try_build_short_extract_regex(pattern, replacement))
        .flatten();

    match args[0].data_type() {
        DataType::Utf8 | DataType::LargeUtf8 => {
            let arr = as_generic_string_array::<T>(&args[0])?;
            let make_builder = || {
                GenericStringArrayBuilder::<T>::with_capacity(
                    arr.len(),
                    offset_span_len(arr.offsets()),
                )
            };
            if let Some(short_re) = short_re {
                static_short_extract(arr, &re, &short_re, make_builder())
            } else {
                static_replace_array(
                    &args[0],
                    arr,
                    &re,
                    replacement,
                    replace_all,
                    make_builder,
                )
            }
        }
        DataType::Utf8View => {
            let arr = as_string_view_array(&args[0])?;
            if let Some(short_re) = short_re {
                static_short_extract_view(arr, &re, &short_re)
            } else {
                static_replace_array(&args[0], arr, &re, replacement, replace_all, || {
                    StringViewArrayBuilder::with_capacity(arr.len())
                })
            }
        }
        other => unreachable!("Invalid data type for regexp_replace: {other}"),
    }
}

/// Determine which implementation of the regexp_replace to use based
/// on the given set of arguments.
fn specialize_regexp_replace<T: OffsetSizeTrait>(
    args: &[ColumnarValue],
) -> Result<ArrayRef> {
    // This will serve as a dispatch table where we can
    // leverage it in order to determine whether the scalarity
    // of the given set of arguments fits a better specialized
    // function.
    let (is_source_scalar, is_pattern_scalar, is_replacement_scalar, is_flags_scalar) = (
        matches!(args[0], ColumnarValue::Scalar(_)),
        matches!(args[1], ColumnarValue::Scalar(_)),
        matches!(args[2], ColumnarValue::Scalar(_)),
        // The forth argument (flags) is optional; so in the event that
        // it is not available, we'll claim that it is scalar.
        matches!(args.get(3), Some(ColumnarValue::Scalar(_)) | None),
    );
    let len = args
        .iter()
        .fold(Option::<usize>::None, |acc, arg| match arg {
            ColumnarValue::Scalar(_) => acc,
            ColumnarValue::Array(a) => Some(a.len()),
        });
    let inferred_length = len.unwrap_or(1);
    match (
        is_source_scalar,
        is_pattern_scalar,
        is_replacement_scalar,
        is_flags_scalar,
    ) {
        // This represents a very hot path for the case where the there is
        // a single pattern that is being matched against and a single replacement.
        // This is extremely important to specialize on since it removes the overhead
        // of DF's in-house regex pattern cache (since there will be at most a single
        // pattern) and the pre-processing of the same replacement pattern at each
        // query.
        //
        // The flags needs to be a scalar as well since each pattern is actually
        // constructed with the flags embedded into the pattern itself. This means
        // even if the pattern itself is scalar, if the flags are an array then
        // we will create many regexes and it is best to use the implementation
        // that caches it. If there are no flags, we can simply ignore it here,
        // and let the specialized function handle it.
        (_, true, true, true) => {
            let hints = [
                Hint::Pad,
                Hint::AcceptsSingular,
                Hint::AcceptsSingular,
                Hint::AcceptsSingular,
            ];
            let args = args
                .iter()
                .zip(hints.iter().chain(std::iter::repeat(&Hint::Pad)))
                .map(|(arg, hint)| {
                    // Decide on the length to expand this scalar to depending
                    // on the given hints.
                    let expansion_len = match hint {
                        Hint::AcceptsSingular => 1,
                        Hint::Pad => inferred_length,
                    };
                    arg.to_array(expansion_len)
                })
                .collect::<Result<Vec<_>>>()?;
            regexp_replace_static_pattern_replace::<T>(&args)
        }

        // If there are no specialized implementations, we'll fall back to the
        // generic implementation.
        (_, _, _, _) => {
            let args = args
                .iter()
                .map(|arg| arg.to_array(inferred_length))
                .collect::<Result<Vec<_>>>()?;

            match (
                args[0].data_type(),
                args[1].data_type(),
                args[2].data_type(),
                args.get(3).map(|a| a.data_type()),
            ) {
                (
                    DataType::Utf8,
                    DataType::Utf8,
                    DataType::Utf8,
                    Some(DataType::Utf8) | None,
                ) => {
                    let string_array = args[0].as_string::<i32>();
                    let pattern_array = args[1].as_string::<i32>();
                    let replacement_array = args[2].as_string::<i32>();
                    let flags_array = args.get(3).map(|a| a.as_string::<i32>());
                    regexp_replace::<i32, _>(
                        string_array,
                        pattern_array,
                        replacement_array,
                        flags_array,
                    )
                }
                (
                    DataType::Utf8View,
                    DataType::Utf8View,
                    DataType::Utf8View,
                    Some(DataType::Utf8View) | None,
                ) => {
                    let string_array = args[0].as_string_view();
                    let pattern_array = args[1].as_string_view();
                    let replacement_array = args[2].as_string_view();
                    let flags_array = args.get(3).map(|a| a.as_string_view());
                    regexp_replace::<i32, _>(
                        string_array,
                        pattern_array,
                        replacement_array,
                        flags_array,
                    )
                }
                (
                    DataType::LargeUtf8,
                    DataType::LargeUtf8,
                    DataType::LargeUtf8,
                    Some(DataType::LargeUtf8) | None,
                ) => {
                    let string_array = args[0].as_string::<i64>();
                    let pattern_array = args[1].as_string::<i64>();
                    let replacement_array = args[2].as_string::<i64>();
                    let flags_array = args.get(3).map(|a| a.as_string::<i64>());
                    regexp_replace::<i64, _>(
                        string_array,
                        pattern_array,
                        replacement_array,
                        flags_array,
                    )
                }
                other => {
                    exec_err!(
                        "Unsupported data type {other:?} for function regex_replace"
                    )
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use arrow::array::*;

    use super::*;

    fn regex_replace_posix_groups(replacement: &str) -> String {
        regex_replace_posix_groups_into(replacement, &mut String::new()).to_string()
    }

    #[test]
    fn test_regex_replace_posix_groups() {
        // Test that \1, \2, etc. are replaced with ${1}, ${2}, etc.
        assert_eq!(regex_replace_posix_groups(r"\1"), "${1}");
        assert_eq!(regex_replace_posix_groups(r"\12"), "${12}");
        assert_eq!(regex_replace_posix_groups(r"X\1Y"), "X${1}Y");
        assert_eq!(regex_replace_posix_groups(r"\1\2"), "${1}${2}");

        // Test double backslash (from SQL escaped strings like '\\1')
        assert_eq!(regex_replace_posix_groups(r"\\1"), "${1}");
        assert_eq!(regex_replace_posix_groups(r"X\\1Y"), "X${1}Y");
        assert_eq!(regex_replace_posix_groups(r"\\1\\2"), "${1}${2}");

        // Test 3 or 4 backslashes before digits to document expected behavior
        assert_eq!(regex_replace_posix_groups(r"\\\1"), r"\${1}");
        assert_eq!(regex_replace_posix_groups(r"\\\\1"), r"\\${1}");
        assert_eq!(regex_replace_posix_groups(r"\\\1\\\\2"), r"\${1}\\${2}");

        // Test that a lone backslash is NOT replaced (requires at least one digit)
        assert_eq!(regex_replace_posix_groups(r"\"), r"\");
        assert_eq!(regex_replace_posix_groups(r"foo\bar"), r"foo\bar");

        // Test that backslash followed by non-digit is preserved
        assert_eq!(regex_replace_posix_groups(r"\n"), r"\n");
        assert_eq!(regex_replace_posix_groups(r"\t"), r"\t");

        // Test \0 behavior: \0 is converted to ${0}, which in Rust's regex
        // replacement syntax substitutes the entire match. This is consistent
        // with POSIX behavior where \0 (or &) refers to the entire matched string.
        assert_eq!(regex_replace_posix_groups(r"\0"), "${0}");
        assert_eq!(
            regex_replace_posix_groups(r"prefix\0suffix"),
            "prefix${0}suffix"
        );
    }

    macro_rules! static_pattern_regexp_replace {
        ($name:ident, $T:ty, $O:ty) => {
            #[test]
            fn $name() {
                let values = vec!["abc", "acd", "abcd1234567890123", "123456789012abc"];
                let patterns = vec!["b"; 4];
                let replacement = vec!["foo"; 4];
                let expected =
                    vec!["afooc", "acd", "afoocd1234567890123", "123456789012afooc"];

                let values = <$T>::from(values);
                let patterns = <$T>::from(patterns);
                let replacements = <$T>::from(replacement);
                let expected = <$T>::from(expected);

                let re = regexp_replace_static_pattern_replace::<$O>(&[
                    Arc::new(values),
                    Arc::new(patterns),
                    Arc::new(replacements),
                ])
                .unwrap();

                assert_eq!(re.as_ref(), &expected);
            }
        };
    }

    static_pattern_regexp_replace!(string_array, StringArray, i32);
    static_pattern_regexp_replace!(string_view_array, StringViewArray, i32);
    static_pattern_regexp_replace!(large_string_array, LargeStringArray, i64);

    macro_rules! static_pattern_regexp_replace_with_flags {
        ($name:ident, $T:ty, $O: ty) => {
            #[test]
            fn $name() {
                let values = vec![
                    "abc",
                    "aBc",
                    "acd",
                    "abcd1234567890123",
                    "aBcd1234567890123",
                    "123456789012abc",
                    "123456789012aBc",
                ];
                let expected = vec![
                    "afooc",
                    "afooc",
                    "acd",
                    "afoocd1234567890123",
                    "afoocd1234567890123",
                    "123456789012afooc",
                    "123456789012afooc",
                ];

                let values = <$T>::from(values);
                let patterns = StringArray::from(vec!["b"; 7]);
                let replacements = StringArray::from(vec!["foo"; 7]);
                let flags = StringArray::from(vec!["i"; 5]);
                let expected = <$T>::from(expected);

                let re = regexp_replace_static_pattern_replace::<$O>(&[
                    Arc::new(values),
                    Arc::new(patterns),
                    Arc::new(replacements),
                    Arc::new(flags),
                ])
                .unwrap();

                assert_eq!(re.as_ref(), &expected);
            }
        };
    }

    static_pattern_regexp_replace_with_flags!(string_array_with_flags, StringArray, i32);
    static_pattern_regexp_replace_with_flags!(
        string_view_array_with_flags,
        StringViewArray,
        i32
    );
    static_pattern_regexp_replace_with_flags!(
        large_string_array_with_flags,
        LargeStringArray,
        i64
    );

    #[test]
    fn test_static_pattern_regexp_replace_early_abort() {
        let values = StringArray::from(vec!["abc"; 5]);
        let patterns = StringArray::from(vec![None::<&str>; 5]);
        let replacements = StringArray::from(vec!["foo"; 5]);
        let expected = StringArray::from(vec![None::<&str>; 5]);

        let re = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(values),
            Arc::new(patterns),
            Arc::new(replacements),
        ])
        .unwrap();

        assert_eq!(re.as_ref(), &expected);
    }

    #[test]
    fn test_static_pattern_regexp_replace_early_abort_when_empty() {
        let values = StringArray::from(Vec::<Option<&str>>::new());
        let patterns = StringArray::from(Vec::<Option<&str>>::new());
        let replacements = StringArray::from(Vec::<Option<&str>>::new());
        let expected = StringArray::from(Vec::<Option<&str>>::new());

        let re = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(values),
            Arc::new(patterns),
            Arc::new(replacements),
        ])
        .unwrap();

        assert_eq!(re.as_ref(), &expected);
    }

    #[test]
    fn test_static_pattern_regexp_replace_early_abort_flags() {
        let values = StringArray::from(vec!["abc"; 5]);
        let patterns = StringArray::from(vec!["a"; 5]);
        let replacements = StringArray::from(vec!["foo"; 5]);
        let flags = StringArray::from(vec![None::<&str>; 5]);
        let expected = StringArray::from(vec![None::<&str>; 5]);

        let re = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(values),
            Arc::new(patterns),
            Arc::new(replacements),
            Arc::new(flags),
        ])
        .unwrap();

        assert_eq!(re.as_ref(), &expected);
    }

    #[test]
    fn test_static_pattern_regexp_replace_empty_flags() {
        // An empty flags string must behave like no flags at all, matching
        // `compile_regex` in this module, which is used by the other regexp
        // functions.
        let values = StringArray::from(vec!["abc"; 3]);
        let patterns = StringArray::from(vec!["b"; 3]);
        let replacements = StringArray::from(vec!["X"; 3]);
        // `gg` collapses to an empty flags string once `g` is stripped.
        let flags = StringArray::from(vec![Some(""), Some("g"), Some("gg")]);
        let expected = StringArray::from(vec!["aXc"; 3]);

        let re = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(values),
            Arc::new(patterns),
            Arc::new(replacements),
            Arc::new(flags),
        ])
        .unwrap();

        assert_eq!(re.as_ref(), &expected);
    }

    #[test]
    fn test_regexp_replace_empty_flags() {
        let values = StringArray::from(vec!["abc"; 3]);
        let patterns = StringArray::from(vec!["b"; 3]);
        let replacements = StringArray::from(vec!["X"; 3]);
        let flags = StringArray::from(vec![Some(""), Some("g"), Some("gg")]);
        let expected = StringArray::from(vec!["aXc"; 3]);

        let re =
            regexp_replace::<i32, _>(&values, &patterns, &replacements, Some(&flags))
                .unwrap();

        assert_eq!(re.as_ref(), &expected);
    }

    #[test]
    fn test_static_pattern_regexp_replace_pattern_error() {
        let values = StringArray::from(vec!["abc"; 5]);
        // Deliberately using an invalid pattern to see how the single pattern
        // error is propagated on regexp_replace.
        let patterns = StringArray::from(vec!["["; 5]);
        let replacements = StringArray::from(vec!["foo"; 5]);

        let re = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(values),
            Arc::new(patterns),
            Arc::new(replacements),
        ]);
        let pattern_err = re.expect_err("broken pattern should have failed");
        assert_eq!(
            pattern_err.strip_backtrace(),
            "Execution error: Regular expression did not compile: regex parse error:\n    [\n    ^\nerror: unclosed character class"
        );
    }

    #[test]
    fn test_static_pattern_regexp_replace_with_null_buffers() {
        let values = StringArray::from(vec![
            Some("a"),
            None,
            Some("b"),
            None,
            Some("a"),
            None,
            None,
            Some("c"),
        ]);
        let patterns = StringArray::from(vec!["a"; 1]);
        let replacements = StringArray::from(vec!["foo"; 1]);
        let expected = StringArray::from(vec![
            Some("foo"),
            None,
            Some("b"),
            None,
            Some("foo"),
            None,
            None,
            Some("c"),
        ]);

        let re = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(values),
            Arc::new(patterns),
            Arc::new(replacements),
        ])
        .unwrap();

        assert_eq!(re.as_ref(), &expected);
        assert_eq!(re.null_count(), 4);
    }

    #[test]
    fn test_static_pattern_regexp_replace_with_sliced_null_buffer() {
        let values = StringArray::from(vec![
            Some("a"),
            None,
            Some("b"),
            None,
            Some("a"),
            None,
            None,
            Some("c"),
        ]);
        let values = values.slice(2, 5);
        let patterns = StringArray::from(vec!["a"; 1]);
        let replacements = StringArray::from(vec!["foo"; 1]);
        let expected = StringArray::from(vec![Some("b"), None, Some("foo"), None, None]);

        let re = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(values),
            Arc::new(patterns),
            Arc::new(replacements),
        ])
        .unwrap();
        assert_eq!(re.as_ref(), &expected);
        assert_eq!(re.null_count(), 3);
    }

    #[test]
    fn test_capture_expansion_matches_regex_replacen() {
        let cases: &[(&str, &str, &str, Option<&str>)] = &[
            ("foo_123 bar_456", r"([a-z]+)_(\d+)", r"\2-\1", None),
            ("foo_123 bar_456", r"([a-z]+)_(\d+)", r"\2-\1", Some("g")),
            (
                "foo_123 bar_456",
                r"(?P<w>[a-z]+)_(?P<n>\d+)",
                "$n:$w",
                Some("g"),
            ),
            ("foo_123", r"(?P<w>[a-z]+)_(?P<n>\d+)", "${n}_${w}", None),
            ("foo_123", r"([a-z]+)_(\d+)", "$1a-${1}a", None),
            (
                "foo_123",
                r"([a-z]+)_(\d+)",
                "$$100 $$ ${0} ${+1} ${01}",
                None,
            ),
            (
                "foo_123",
                r"([a-z]+)_(\d+)",
                "$ $ ${unclosed ${} $99 ${nope}",
                None,
            ),
            ("b", r"^(a)?(b)", r"\1-\2", None),
            ("", "", "($0)", Some("g")),
            ("a😀b", "", "($0)", Some("g")),
            ("ba", "a*", "[$0]", Some("g")),
            ("a", "a|(?:)", "[$0]", Some("g")),
            ("ab", "a?", "[$0]", Some("g")),
            ("a\nb\nc", "(?m)^", ">$0", Some("g")),
        ];

        let mut pat_buf = String::new();
        let to_view = |a: &StringArray| {
            arrow::compute::cast(a, &DataType::Utf8View)
                .unwrap()
                .as_string_view()
                .clone()
        };
        for &(input, pattern, replacement, flags) in cases {
            let processed = regex_replace_posix_groups(replacement);
            let (full_pat, replace_all) = flags.map_or((pattern, false), |f| {
                format_pattern_with_flags(pattern, f, &mut pat_buf)
            });
            let ref_re = Regex::new(full_pat).unwrap();
            let expected = if replace_all {
                ref_re.replace_all(input, processed.as_str())
            } else {
                ref_re.replace(input, processed.as_str())
            };

            let s = StringArray::from(vec![Some(input), None]);
            let pat = StringArray::from(vec![Some(pattern), Some("[invalid")]);
            let rep = StringArray::from(vec![Some(replacement), Some("x")]);
            let flg = flags.map(|f| StringArray::from(vec![Some(f), Some("g")]));

            let mut outputs = vec![
                regexp_replace::<i32, _>(&s, &pat, &rep, flg.as_ref()).unwrap(),
                regexp_replace::<i32, _>(
                    &to_view(&s),
                    &to_view(&pat),
                    &to_view(&rep),
                    flg.as_ref().map(to_view).as_ref(),
                )
                .unwrap(),
            ];
            for dt in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
                let mut args: Vec<ArrayRef> = vec![
                    arrow::compute::cast(&s, &dt).unwrap(),
                    Arc::new(StringArray::from(vec![pattern])),
                    Arc::new(StringArray::from(vec![replacement])),
                ];
                if let Some(f) = flags {
                    args.push(Arc::new(StringArray::from(vec![f])));
                }
                outputs.push(if dt == DataType::LargeUtf8 {
                    regexp_replace_static_pattern_replace::<i64>(&args).unwrap()
                } else {
                    regexp_replace_static_pattern_replace::<i32>(&args).unwrap()
                });
            }

            for out in outputs {
                let got = match out.data_type() {
                    DataType::Utf8 => out.as_string::<i32>().value(0),
                    DataType::LargeUtf8 => out.as_string::<i64>().value(0),
                    DataType::Utf8View => out.as_string_view().value(0),
                    _ => unreachable!(),
                };
                assert_eq!(
                    got,
                    expected.as_ref(),
                    "case=({input:?}, {pattern:?}, {replacement:?}, {flags:?})"
                );
                assert!(out.is_null(1));
            }
        }
    }

    #[test]
    fn test_static_no_match_reuses_input_array() {
        let rows = vec![
            Some("hello world long string"),
            None,
            Some("another long string"),
        ];
        for input in [
            Arc::new(StringArray::from(rows.clone())) as ArrayRef,
            Arc::new(StringViewArray::from(rows)) as ArrayRef,
        ] {
            for rep in ["X", r"\1"] {
                let out = regexp_replace_static_pattern_replace::<i32>(&[
                    Arc::clone(&input),
                    Arc::new(StringArray::from(vec!["(NEVER_MATCHES)"])),
                    Arc::new(StringArray::from(vec![rep])),
                ])
                .unwrap();
                assert!(Arc::ptr_eq(&input, &out));
            }
        }
    }

    #[test]
    fn test_short_extract_view_zero_copy_and_fallbacks() {
        let check = |pat: &str, vals: Vec<Option<&str>>, expected: Vec<Option<&str>>| {
            let input = Arc::new(StringViewArray::from(vals)) as ArrayRef;
            let out = regexp_replace_static_pattern_replace::<i32>(&[
                Arc::clone(&input),
                Arc::new(StringArray::from(vec![pat])),
                Arc::new(StringArray::from(vec![r"\1"])),
            ])
            .unwrap();
            assert_eq!(out.as_ref(), &StringViewArray::from(expected));
            (input, out)
        };

        let url_pat = r"^https?://(?:www\.)?([^/]+)/.*$";
        let (_, out) = check(
            url_pat,
            vec![
                Some("https://www.example.com/some/long/path"),
                None,
                Some("http://test.org/another/long/path"),
            ],
            vec![Some("example.com"), None, Some("test.org")],
        );
        assert!(out.as_string_view().data_buffers().is_empty());

        let (mixed_in, out) = check(
            url_pat,
            vec![
                Some("https://www.example.com/path"),
                None,
                Some("https://subdomain.example.org/path/to/page"),
                Some("not-a-url-with-more-than-twelve-bytes"),
                Some("http://x/\nrest-longer-than-twelve"),
            ],
            vec![
                Some("example.com"),
                None,
                Some("subdomain.example.org"),
                Some("not-a-url-with-more-than-twelve-bytes"),
                Some("http://x/\nrest-longer-than-twelve"),
            ],
        );
        assert!(Arc::ptr_eq(
            mixed_in.as_string_view().data_buffers(),
            out.as_string_view().data_buffers()
        ));

        check(
            r"^(?m)https?://([^/]+)/.*$",
            vec![
                Some("https://subdomain.example.org/path"),
                None,
                Some("http://domain.example.com/path\nrest-of-line"),
                Some("https://short.io/after"),
                None,
            ],
            vec![
                Some("subdomain.example.org"),
                None,
                Some("domain.example.com\nrest-of-line"),
                Some("short.io"),
                None,
            ],
        );
    }

    #[test]
    fn test_dynamic_regexp_replace_flags_and_mismatched_lengths() {
        let out = regexp_replace::<i32, _>(
            &StringArray::from(vec![Some("abAb"), Some("abAb"), None, Some("a")]),
            &StringArray::from(vec![Some("a"); 3]),
            &StringArray::from(vec![Some("X"); 3]),
            Some(&StringArray::from(vec![Some("gi"), Some("ig"), Some("g")])),
        )
        .unwrap();
        assert_eq!(
            out.as_ref(),
            &StringArray::from(vec![Some("XbXb"), Some("XbXb"), None])
        );
    }
}
