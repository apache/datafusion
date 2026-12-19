// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Regex expressions
use memchr::memchr;

use crate::strings::{ZeroCopyStringViewBuilder, sub_view};
use crate::utils::transform_leaf_type_preserving_encoding;
use arrow::array::ArrayDataBuilder;
use arrow::array::BufferBuilder;
use arrow::array::GenericStringArray;
use arrow::array::{Array, ArrayRef, OffsetSizeTrait};
use arrow::array::{ArrayAccessor, StringViewArray};
use arrow::array::{ArrayIter, AsArray, new_null_array};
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
    Documentation, ReturnFieldArgs, ScalarArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion_macros::user_doc;
use regex::{CaptureLocations, Regex};
use regex_automata::util::interpolate;
use regex_automata::util::iter::Searcher;
use regex_automata::{Input, Match};

use super::compile_regex;
use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, LazyLock, OnceLock};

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
pub struct RegexpReplaceFunc {
    signature: Signature,
    /// Per-expression compiled regex cache, created by
    /// [`ScalarUDFImpl::with_scalar_args`] when pattern, replacement, and
    /// flags are constant. `None` on the shared registry singleton.
    compiled: Option<OnceLock<CompiledStaticRegexp>>,
}

impl fmt::Debug for RegexpReplaceFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegexpReplaceFunc")
            .field("signature", &self.signature)
            .finish()
    }
}

impl PartialEq for RegexpReplaceFunc {
    fn eq(&self, other: &Self) -> bool {
        self.signature == other.signature
    }
}

impl Eq for RegexpReplaceFunc {}

impl Hash for RegexpReplaceFunc {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.signature.hash(state);
    }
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
            compiled: None,
        }
    }

    fn with_compiled_cache(&self) -> Self {
        Self {
            signature: self.signature.clone(),
            compiled: Some(OnceLock::new()),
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

    fn with_scalar_args(&self, args: ScalarArgs) -> Option<ScalarUDF> {
        let others_non_null_scalar = (3..=4).contains(&args.scalar_arguments.len())
            && args.scalar_arguments[1..]
                .iter()
                .all(|arg| arg.is_some_and(|v| !v.is_null()));
        if others_non_null_scalar {
            Some(ScalarUDF::new_from_impl(self.with_compiled_cache()))
        } else if self.compiled.is_some() {
            // Release cached state if literal arguments are rewritten to non-literals.
            Some(ScalarUDF::new_from_impl(Self::new()))
        } else {
            None
        }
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
                    regexp_replace_func(&inner, self.compiled.as_ref())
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
        let result = regexp_replace_func(&args, self.compiled.as_ref())?;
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

fn regexp_replace_func(
    args: &[ColumnarValue],
    compiled: Option<&OnceLock<CompiledStaticRegexp>>,
) -> Result<ArrayRef> {
    match args[0].data_type() {
        DataType::Utf8 => specialize_regexp_replace::<i32>(args, compiled),
        DataType::LargeUtf8 => specialize_regexp_replace::<i64>(args, compiled),
        DataType::Utf8View => specialize_regexp_replace::<i32>(args, compiled),
        other => {
            internal_err!("Unsupported data type {other:?} for function regexp_replace")
        }
    }
}

/// replace POSIX capture groups (like \1 or \\1) with Rust Regex group (like ${1})
/// used by regexp_replace
/// Handles both single backslash (\1) and double backslash (\\1) which can occur
/// when SQL strings with escaped backslashes are passed through
///
/// Note: \0 is converted to ${0}, which in Rust's regex replacement syntax
/// substitutes the entire match. This is consistent with POSIX behavior where
/// \0 (or &) refers to the entire matched string.
fn regex_replace_posix_groups(replacement: &str) -> String {
    static CAPTURE_GROUPS_RE_LOCK: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\\{1,2}(\d+)").unwrap());
    CAPTURE_GROUPS_RE_LOCK
        .replace_all(replacement, "$${$1}")
        .into_owned()
}

/// A `regexp_replace` call whose pattern, replacement and flags are constant.
struct StaticRegexp {
    opt_re: OptimizedRegex,
    /// 0 replaces every match, 1 replaces only the first.
    limit: usize,
    /// The replacement, in the syntax of the `regex` crate.
    replacement: String,
}

impl StaticRegexp {
    fn compile(pattern: &str, replacement: &str, flags: Option<&str>) -> Result<Self> {
        // Embed the flag (if it exists) into the pattern. Limit will determine
        // whether this is a global match (as in replace all) or just a single
        // replace operation.
        let (pattern, limit) = match flags {
            Some(flags) => {
                let limit = !flags.contains('g') as usize;
                let flags = flags.replace('g', "");
                let pattern = if flags.is_empty() {
                    pattern.to_string()
                } else {
                    format!("(?{flags}){pattern}")
                };
                (pattern, limit)
            }
            None => (pattern.to_string(), 1),
        };

        let re = compile_regex("regexp_replace", &pattern, None)?;

        // Replaces the posix groups in the replacement string
        // with rust ones.
        let replacement = regex_replace_posix_groups(replacement);

        Ok(Self {
            opt_re: OptimizedRegex::new(re, limit, &pattern, &replacement),
            limit,
            replacement,
        })
    }
}

/// Compiled [`StaticRegexp`] tagged with the raw arguments it was built from,
/// stored in a per-expression [`OnceLock`] cache and freed with the plan.
struct CompiledStaticRegexp {
    pattern: String,
    replacement: String,
    flags: Option<String>,
    compiled: StaticRegexp,
}

#[derive(Clone, Copy)]
enum Replaced<'a> {
    /// Result is a slice of the input (or `""`), eligible for zero-copy view slicing.
    Borrowed(&'a str),
    /// Result was written into the caller's reusable scratch buffer.
    Scratch,
}

#[derive(Clone)]
struct ShortRegex {
    /// Shortened anchored regex used to extract capture group 1 directly.
    /// See [`try_build_short_extract_regex`] for details.
    short_re: Regex,
    /// Reusable capture locations for `short_re` to avoid per-row allocation.
    locs: CaptureLocations,
}

/// Holds the normal compiled regex together with the optional fast path used
/// for `regexp_replace(str, '^...(capture)...*$', '\1')`.
#[derive(Clone)]
struct OptimizedRegex {
    /// Full regex used for the normal replacement path and as a correctness fallback.
    re: Regex,
    /// Reused by every replacement that contains `$`. `None` otherwise.
    locs: Option<CaptureLocations>,
    /// Precomputed state for the direct-extraction fast path, when applicable.
    short_re: Option<ShortRegex>,
}

impl OptimizedRegex {
    /// Builds any reusable state needed by the extraction fast path.
    ///
    /// The fast path is only enabled for single replacements where the pattern
    /// and replacement satisfy [`try_build_short_extract_regex`].
    fn new(re: Regex, limit: usize, pattern: &str, replacement: &str) -> Self {
        let short_re = if limit == 1 {
            try_build_short_extract_regex(pattern, replacement)
        } else {
            None
        };

        let short_re = short_re.map(|short_re| {
            let locs = short_re.capture_locations();
            ShortRegex { short_re, locs }
        });

        let locs = replacement.contains('$').then(|| re.capture_locations());

        Self { re, locs, short_re }
    }

    /// Same as [`Regex::replacen`], but reuses capture locations and `scratch`
    /// across values to avoid per-row allocations and shared `Arc<GroupInfo>`
    /// reference-count contention across cloned [`Regex`] instances.
    fn replacen_full<'a>(
        &mut self,
        val: &'a str,
        limit: usize,
        replacement: &str,
        scratch: &mut String,
    ) -> Replaced<'a> {
        let re = &self.re;
        let mut last_match = 0;
        let mut num_matches = 0;
        match self.locs.as_mut() {
            None => {
                debug_assert!(!replacement.contains('$'));
                for m in re.find_iter(val) {
                    if num_matches == 0 {
                        scratch.clear();
                        scratch.reserve(val.len());
                    }
                    scratch.push_str(&val[last_match..m.start()]);
                    scratch.push_str(replacement);
                    last_match = m.end();
                    num_matches += 1;
                    if num_matches == limit {
                        break;
                    }
                }
            }
            Some(locs) => {
                let mut searcher = Searcher::new(Input::new(val));
                while let Some(m) = searcher.advance(|input| {
                    if input.start() > val.len() {
                        return Ok(None);
                    }
                    let m = re.captures_read_at(locs, val, input.start());
                    Ok(m.map(|m| Match::must(0, m.range())))
                }) {
                    if num_matches == 0 {
                        scratch.clear();
                        scratch.reserve(val.len());
                    }
                    scratch.push_str(&val[last_match..m.start()]);
                    interpolate::string(
                        replacement,
                        |group, result| {
                            if let Some((start, end)) = locs.get(group) {
                                result.push_str(&val[start..end]);
                            }
                        },
                        |name| re.capture_names().position(|n| n == Some(name)),
                        scratch,
                    );
                    last_match = m.end();
                    num_matches += 1;
                    if num_matches == limit {
                        break;
                    }
                }
            }
        }
        if num_matches == 0 {
            return Replaced::Borrowed(val);
        }
        scratch.push_str(&val[last_match..]);
        Replaced::Scratch
    }

    /// Applies the direct-extraction fast path when it preserves the result of
    /// `Regex::replacen`; otherwise falls back to the full regex replacement.
    fn replacen<'a>(
        &mut self,
        val: &'a str,
        limit: usize,
        replacement: &str,
        scratch: &mut String,
    ) -> Replaced<'a> {
        // If this pattern is not eligible for direct extraction, use the full regex.
        let Some(ShortRegex { short_re, locs }) = self.short_re.as_mut() else {
            return self.replacen_full(val, limit, replacement, scratch);
        };

        // If the shortened regex does not match, the original anchored regex would
        // also leave the input unchanged.
        if short_re.captures_read(locs, val).is_none() {
            return Replaced::Borrowed(val);
        }

        // `captures_read` succeeded, so the overall shortened match is present.
        let match_end = locs.get(0).unwrap().1;
        if memchr(b'\n', &val.as_bytes()[match_end..]).is_some() {
            // If there is a newline after the match, we can't use the short
            // regex since it won't match across lines. Fall back to the full
            // regex replacement.
            return self.replacen_full(val, limit, replacement, scratch);
        }
        // The fast path only applies to `${1}` replacements, so the result is
        // either capture group 1 or the empty string if that group did not match.
        if let Some((start, end)) = locs.get(1) {
            Replaced::Borrowed(&val[start..end])
        } else {
            Replaced::Borrowed("")
        }
    }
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

/// Appends the result of a replacement in `val`, sharing the data buffer of
/// `val` when the result is a slice of it.
///
/// # Safety
///
/// `view` must be the view of `val`, and refer to the source buffers of `builder`.
#[inline(always)]
unsafe fn append_replaced(
    builder: &mut ZeroCopyStringViewBuilder<'_>,
    view: u128,
    val: &str,
    result: Replaced<'_>,
    scratch: &str,
) -> Result<()> {
    let result = match result {
        Replaced::Borrowed(s) => s,
        Replaced::Scratch => return builder.try_append_value(scratch),
    };
    let start = (result.as_ptr() as usize).wrapping_sub(val.as_ptr() as usize);
    if start > val.len() || result.len() > val.len() - start {
        return builder.try_append_value(result);
    }
    let view = if result.len() == val.len() {
        view
    } else {
        sub_view(view, val.as_bytes(), start..start + result.len())
    };
    // SAFETY: `result` is a `&str` within `val`, and the caller guarantees that
    // `view` is the view of `val`.
    unsafe { builder.append_view(view) };
    Ok(())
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
pub fn regexp_replace<'a, T: OffsetSizeTrait, U>(
    string_array: U,
    pattern_array: U,
    replacement_array: U,
    flags_array: Option<U>,
) -> Result<ArrayRef>
where
    U: ArrayAccessor<Item = &'a str>,
{
    // Default implementation for regexp_replace, assumes all args are arrays
    // and args is a sequence of 3 or 4 elements.

    // creating Regex is expensive so create hashmap for memoization
    let mut patterns: HashMap<String, Regex> = HashMap::new();

    let datatype = string_array.data_type().to_owned();

    let string_array_iter = ArrayIter::new(string_array);
    let pattern_array_iter = ArrayIter::new(pattern_array);
    let replacement_array_iter = ArrayIter::new(replacement_array);

    match flags_array {
        None => {
            let result_iter = string_array_iter
                .zip(pattern_array_iter)
                .zip(replacement_array_iter)
                .map(|((string, pattern), replacement)| {
                    match (string, pattern, replacement) {
                        (Some(string), Some(pattern), Some(replacement)) => {
                            let replacement = regex_replace_posix_groups(replacement);
                            // if patterns hashmap already has regexp then use else create and return
                            let re = match patterns.get(pattern) {
                                Some(re) => Ok(re),
                                None => {
                                    match compile_regex("regexp_replace", pattern, None) {
                                        Ok(re) => {
                                            patterns.insert(pattern.to_string(), re);
                                            Ok(patterns.get(pattern).unwrap())
                                        }
                                        Err(err) => Err(err),
                                    }
                                }
                            };

                            Some(re.map(|re| re.replace(string, replacement.as_str())))
                                .transpose()
                        }
                        _ => Ok(None),
                    }
                });

            match datatype {
                DataType::Utf8 | DataType::LargeUtf8 => {
                    let result =
                        result_iter.collect::<Result<GenericStringArray<T>>>()?;
                    Ok(Arc::new(result) as ArrayRef)
                }
                DataType::Utf8View => {
                    let result = result_iter.collect::<Result<StringViewArray>>()?;
                    Ok(Arc::new(result) as ArrayRef)
                }
                other => {
                    exec_err!(
                        "Unsupported data type {other:?} for function regex_replace"
                    )
                }
            }
        }
        Some(flags_array) => {
            let flags_array_iter = ArrayIter::new(flags_array);
            // Reused across rows to build the pattern cache key
            let mut pattern_buf = String::new();

            let result_iter = string_array_iter
                .zip(pattern_array_iter)
                .zip(replacement_array_iter)
                .zip(flags_array_iter)
                .map(|(((string, pattern), replacement), flags)| {
                    match (string, pattern, replacement, flags) {
                        (Some(string), Some(pattern), Some(replacement), Some(flags)) => {
                            let replacement = regex_replace_posix_groups(replacement);

                            // format flags into rust pattern
                            let replace_all = flags.contains('g');
                            let flags = flags.replace('g', "");
                            pattern_buf.clear();
                            if !flags.is_empty() {
                                pattern_buf.push_str("(?");
                                pattern_buf.push_str(&flags);
                                pattern_buf.push(')');
                            }
                            pattern_buf.push_str(pattern);
                            let pattern = pattern_buf.as_str();

                            // if patterns hashmap already has regexp then use else create and return
                            let re = match patterns.get(pattern) {
                                Some(re) => Ok(re),
                                None => {
                                    match compile_regex("regexp_replace", pattern, None) {
                                        Ok(re) => {
                                            patterns.insert(pattern.to_string(), re);
                                            Ok(patterns.get(pattern).unwrap())
                                        }
                                        Err(err) => Err(err),
                                    }
                                }
                            };

                            Some(re.map(|re| {
                                if replace_all {
                                    re.replace_all(string, replacement.as_str())
                                } else {
                                    re.replace(string, replacement.as_str())
                                }
                            }))
                            .transpose()
                        }
                        _ => Ok(None),
                    }
                });

            match datatype {
                DataType::Utf8 | DataType::LargeUtf8 => {
                    let result =
                        result_iter.collect::<Result<GenericStringArray<T>>>()?;
                    Ok(Arc::new(result) as ArrayRef)
                }
                DataType::Utf8View => {
                    let result = result_iter.collect::<Result<StringViewArray>>()?;
                    Ok(Arc::new(result) as ArrayRef)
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

/// Specialized `regexp_replace` for constant pattern, replacement, and flags.
///
/// `compiled` keeps the compiled regex for later batches. Threads that find it
/// empty at the same time each compile the regex, and one result is kept.
fn regexp_replace_static_pattern_replace_with_cache<T: OffsetSizeTrait>(
    args: &[ArrayRef],
    compiled: Option<&OnceLock<CompiledStaticRegexp>>,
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

    let owned;
    let (mut opt_re, limit, replacement) = match compiled {
        Some(cell) => {
            let cached = match cell.get() {
                Some(cached) => cached,
                None => {
                    let compiled = CompiledStaticRegexp {
                        pattern: pattern.to_string(),
                        replacement: replacement.to_string(),
                        flags: flags.map(str::to_string),
                        compiled: StaticRegexp::compile(pattern, replacement, flags)?,
                    };
                    cell.get_or_init(|| compiled)
                }
            };
            if cached.pattern == pattern
                && cached.replacement == replacement
                && cached.flags.as_deref() == flags
            {
                // Threads that share a `Regex` contend for its scratch space on
                // every row. A clone has its own, and still shares the compiled
                // program.
                (
                    cached.compiled.opt_re.clone(),
                    cached.compiled.limit,
                    cached.compiled.replacement.as_str(),
                )
            } else {
                owned = StaticRegexp::compile(pattern, replacement, flags)?;
                (owned.opt_re, owned.limit, owned.replacement.as_str())
            }
        }
        None => {
            owned = StaticRegexp::compile(pattern, replacement, flags)?;
            (owned.opt_re, owned.limit, owned.replacement.as_str())
        }
    };

    let mut scratch = String::new();
    let string_array_type = args[0].data_type();
    match string_array_type {
        DataType::Utf8 | DataType::LargeUtf8 => {
            let string_array = as_generic_string_array::<T>(&args[0])?;

            // We are going to create the underlying string buffer from its parts
            // to be able to re-use the existing null buffer for sparse arrays.
            let mut vals =
                BufferBuilder::<u8>::new(offset_span_len(string_array.offsets()));
            let mut new_offsets = BufferBuilder::<T>::new(string_array.len() + 1);
            new_offsets.append(T::zero());

            string_array.iter().for_each(|val| {
                if let Some(val) = val {
                    let result =
                        match opt_re.replacen(val, limit, replacement, &mut scratch) {
                            Replaced::Borrowed(s) => s,
                            Replaced::Scratch => scratch.as_str(),
                        };
                    vals.append_slice(result.as_bytes());
                }
                new_offsets.append(T::from_usize(vals.len()).unwrap());
            });

            let data = ArrayDataBuilder::new(GenericStringArray::<T>::DATA_TYPE)
                .len(string_array.len())
                .nulls(string_array.nulls().cloned())
                .buffers(vec![new_offsets.finish(), vals.finish()])
                .build()?;
            let result_array = GenericStringArray::<T>::from(data);
            Ok(Arc::new(result_array) as ArrayRef)
        }
        DataType::Utf8View => {
            let string_view_array = as_string_view_array(&args[0])?;
            let views = string_view_array.views();
            let mut builder = ZeroCopyStringViewBuilder::with_capacity(
                views.len(),
                string_view_array.data_buffers(),
            );

            let nulls = if string_view_array.null_count() == 0 {
                for (i, &raw_view) in views.iter().enumerate() {
                    // SAFETY: `i < views.len() == string_view_array.len()`.
                    let val = unsafe { string_view_array.value_unchecked(i) };
                    let result = opt_re.replacen(val, limit, replacement, &mut scratch);
                    // SAFETY: `raw_view` is the view of `val`.
                    unsafe {
                        append_replaced(&mut builder, raw_view, val, result, &scratch)?
                    };
                }
                None
            } else {
                for (i, &raw_view) in views.iter().enumerate() {
                    if string_view_array.is_null(i) {
                        builder.append_null();
                    } else {
                        // SAFETY: `i < views.len()` and non-null checked above.
                        let val = unsafe { string_view_array.value_unchecked(i) };
                        let result =
                            opt_re.replacen(val, limit, replacement, &mut scratch);
                        // SAFETY: `raw_view` is the view of `val`.
                        unsafe {
                            append_replaced(
                                &mut builder,
                                raw_view,
                                val,
                                result,
                                &scratch,
                            )?
                        };
                    }
                }
                string_view_array.nulls().cloned()
            };

            let result = builder.finish(nulls)?;
            Ok(Arc::new(result) as ArrayRef)
        }
        _ => unreachable!(
            "Invalid data type for regexp_replace: {}",
            string_array_type
        ),
    }
}

/// Determine which implementation of the regexp_replace to use based
/// on the given set of arguments.
fn specialize_regexp_replace<T: OffsetSizeTrait>(
    args: &[ColumnarValue],
    compiled: Option<&OnceLock<CompiledStaticRegexp>>,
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
            regexp_replace_static_pattern_replace_with_cache::<T>(&args, compiled)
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

    fn regexp_replace_static_pattern_replace<T: OffsetSizeTrait>(
        args: &[ArrayRef],
    ) -> Result<ArrayRef> {
        regexp_replace_static_pattern_replace_with_cache::<T>(args, None)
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
    fn test_replacen_full_matches_regex() {
        let inputs = [
            "",
            "a",
            "éa",
            "😀a",
            "aéb aab",
            "a\nb",
            "2024-12-17 and 1999-01-02",
            "日本",
        ];
        let patterns = [
            "",
            "a*",
            "(a)|(é)",
            "(a)?(b)",
            "b*|(a)",
            r"\b",
            "$",
            "(?m)^",
            "(?m)$",
            r"(?<year>\d{4})-(?<month>\d\d)",
        ];
        let replacements = [
            "",
            "x",
            "$",
            "$$",
            "[$0]",
            "${2}-${1}",
            "$1x",
            "${month}/$year",
            "$9",
        ];
        let mut scratch = String::new();
        for pat in patterns {
            let re = Regex::new(pat).unwrap();
            for replacement in replacements {
                for limit in [0, 1, 2] {
                    let mut opt_re =
                        OptimizedRegex::new(re.clone(), limit, pat, replacement);
                    for input in inputs {
                        let actual = match opt_re.replacen(
                            input,
                            limit,
                            replacement,
                            &mut scratch,
                        ) {
                            Replaced::Borrowed(s) => s,
                            Replaced::Scratch => scratch.as_str(),
                        };
                        assert_eq!(
                            actual,
                            re.replacen(input, limit, replacement),
                            "{pat:?}, {replacement:?}, limit {limit}, input {input:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_zero_copy_string_view_buffers() {
        let pat = r"^https?://(?:www\.)?([^/]+)/.*$";

        // 1. Borrowed >12-byte substrings share the input data_buffers zero-copy.
        let long_urls = StringViewArray::from(vec![
            "https://www.subdomain.example.com/path/one",
            "http://another.long.domain.org/path/two",
        ]);
        let res = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(long_urls.clone()),
            Arc::new(StringViewArray::from(vec![pat])),
            Arc::new(StringViewArray::from(vec![r"\1"])),
        ])
        .unwrap();
        res.to_data().validate_full().unwrap();
        let res_view = res.as_string_view();
        assert_eq!(res_view.value(0), "subdomain.example.com");
        assert_eq!(res_view.value(1), "another.long.domain.org");
        assert!(Arc::ptr_eq(
            res_view.data_buffers(),
            long_urls.data_buffers()
        ));

        // 2. All-inline (<=12B) extractions drop input data_buffers completely.
        let short_domain_urls = StringViewArray::from(vec![
            "https://www.example.com/very/long/path/that/lives/in/a/buffer",
            "http://a.org/another/very/long/path/that/lives/in/a/buffer",
        ]);
        assert!(!short_domain_urls.data_buffers().is_empty());
        let res = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(short_domain_urls),
            Arc::new(StringViewArray::from(vec![pat])),
            Arc::new(StringViewArray::from(vec![r"\1"])),
        ])
        .unwrap();
        res.to_data().validate_full().unwrap();
        let res_view = res.as_string_view();
        assert_eq!(res_view.value(0), "example.com");
        assert_eq!(res_view.value(1), "a.org");
        assert!(res_view.data_buffers().is_empty());

        // 3. All-owned >12B replacements do not retain input buffers.
        let input = StringViewArray::from(vec![
            "long_input_string_one_with_match",
            "long_input_string_two_with_match",
        ]);
        let res = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(input.clone()),
            Arc::new(StringViewArray::from(vec!["match"])),
            Arc::new(StringViewArray::from(vec!["replaced_long_value"])),
        ])
        .unwrap();
        res.to_data().validate_full().unwrap();
        let res_view = res.as_string_view();
        assert_eq!(
            res_view.value(0),
            "long_input_string_one_with_replaced_long_value"
        );
        assert_eq!(
            res_view.value(1),
            "long_input_string_two_with_replaced_long_value"
        );
        assert_eq!(res_view.data_buffers().len(), 1);
        assert!(!Arc::ptr_eq(res_view.data_buffers(), input.data_buffers()));

        // 4. Mixed batch (borrowed >12B, owned >12B, inline, empty, nulls) + sliced array.
        let mixed = StringViewArray::from(vec![
            Some("skip_first_row"),
            Some("long_unmatched_string_kept_zero_copy"),
            Some("long_string_with_target_replaced_to_owned"),
            Some("short_target"),
            Some(""),
            None,
        ]);
        let sliced = mixed.slice(1, 5);
        let res = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(sliced),
            Arc::new(StringViewArray::from(vec!["target"])),
            Arc::new(StringViewArray::from(vec!["NEW_VALUE"])),
        ])
        .unwrap();
        res.to_data().validate_full().unwrap();
        let res_view = res.as_string_view();
        assert_eq!(res_view.len(), 5);
        assert_eq!(res_view.value(0), "long_unmatched_string_kept_zero_copy");
        assert_eq!(
            res_view.value(1),
            "long_string_with_NEW_VALUE_replaced_to_owned"
        );
        assert_eq!(res_view.value(2), "short_NEW_VALUE");
        assert_eq!(res_view.value(3), "");
        assert!(res_view.is_null(4));

        // 5. Unmatched optional capture group 1 in the direct-extraction fast
        // path returns `""` (not a slice of the input) and drops input buffers.
        let optional_group = StringViewArray::from(vec![
            "prefix/very_long_tail_that_lives_in_a_buffer",
            "prefix-opt/another_very_long_tail_in_a_buffer",
        ]);
        assert!(!optional_group.data_buffers().is_empty());
        let res = regexp_replace_static_pattern_replace::<i32>(&[
            Arc::new(optional_group),
            Arc::new(StringViewArray::from(vec![r"^prefix(?:-([^/]+))?/.*$"])),
            Arc::new(StringViewArray::from(vec![r"\1"])),
        ])
        .unwrap();
        res.to_data().validate_full().unwrap();
        let res_view = res.as_string_view();
        assert_eq!(res_view.value(0), "");
        assert_eq!(res_view.value(1), "opt");
        assert!(res_view.data_buffers().is_empty());
    }

    #[test]
    fn test_per_expression_compiled_cache() {
        use datafusion_common::config::ConfigOptions;
        use std::hash::DefaultHasher;

        let base = RegexpReplaceFunc::new();
        assert!(base.compiled.is_none());

        // Non-scalar, null, or invalid-arity args do not allocate a cache.
        let pat_sv = ScalarValue::Utf8View(Some("a".to_string()));
        let rep_sv = ScalarValue::Utf8View(Some("x".to_string()));
        let null_sv = ScalarValue::Utf8View(None);
        assert!(
            base.with_scalar_args(ScalarArgs::new(&[None, None, Some(&rep_sv)]))
                .is_none()
        );
        assert!(
            base.with_scalar_args(ScalarArgs::new(&[
                None,
                Some(&pat_sv),
                Some(&null_sv)
            ]))
            .is_none()
        );
        assert!(
            base.with_scalar_args(ScalarArgs::new(&[
                None,
                Some(&pat_sv),
                Some(&rep_sv),
                Some(&rep_sv),
                Some(&rep_sv),
            ]))
            .is_none()
        );

        // Constant non-null args produce an equal, same-hash UDF with an empty cache.
        let specialized = base
            .with_scalar_args(ScalarArgs::new(&[None, Some(&pat_sv), Some(&rep_sv)]))
            .unwrap();
        let base_udf = ScalarUDF::new_from_impl(RegexpReplaceFunc::new());
        assert_eq!(specialized, base_udf);
        let hash_of = |udf: &ScalarUDF| {
            let mut h = DefaultHasher::new();
            udf.hash(&mut h);
            h.finish()
        };
        assert_eq!(hash_of(&specialized), hash_of(&base_udf));

        let inner = specialized
            .inner()
            .downcast_ref::<RegexpReplaceFunc>()
            .unwrap();
        let cell = inner.compiled.as_ref().unwrap();
        assert!(cell.get().is_none());

        let invoke = |values: Vec<&str>, pat: &str, rep: &str, flags: Option<&str>| {
            let mut args = vec![
                ColumnarValue::Array(Arc::new(StringViewArray::from(values))),
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some(pat.to_string()))),
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some(rep.to_string()))),
            ];
            if let Some(f) = flags {
                args.push(ColumnarValue::Scalar(ScalarValue::Utf8View(Some(
                    f.to_string(),
                ))));
            }
            let arg_fields = args
                .iter()
                .map(|_| Arc::new(Field::new("arg", DataType::Utf8View, true)))
                .collect();
            specialized.invoke_with_args(ScalarFunctionArgs {
                args,
                arg_fields,
                number_rows: 2,
                return_field: Arc::new(Field::new("res", DataType::Utf8View, true)),
                config_options: Arc::new(ConfigOptions::default()),
            })
        };

        // An invalid regex returns an error without poisoning/initializing the cache.
        assert!(invoke(vec!["a", "b"], "a(", "x", None).is_err());
        assert!(cell.get().is_none());

        // First valid batch initializes the cache; subsequent batches reuse it.
        let res1 = invoke(vec!["aba", "bbb"], "a", "x", None)
            .unwrap()
            .to_array(2)
            .unwrap();
        assert_eq!(res1.as_string_view().value(0), "xba");
        assert_eq!(res1.as_string_view().value(1), "bbb");
        let first_ptr = std::ptr::from_ref(cell.get().unwrap());

        let res2 = invoke(vec!["aaa", "cab"], "a", "x", None)
            .unwrap()
            .to_array(2)
            .unwrap();
        assert_eq!(res2.as_string_view().value(0), "xaa");
        assert_eq!(res2.as_string_view().value(1), "cxb");
        assert_eq!(std::ptr::from_ref(cell.get().unwrap()), first_ptr);

        // Mismatched arguments still produce the right result via fallback compilation.
        let res3 = invoke(vec!["aba", "aaa"], "a", "y", Some("g"))
            .unwrap()
            .to_array(2)
            .unwrap();
        assert_eq!(res3.as_string_view().value(0), "yby");
        assert_eq!(res3.as_string_view().value(1), "yyy");

        // Rewriting a specialized UDF to non-literal args drops its compiled cache.
        let unspecialized = specialized
            .with_scalar_args(ScalarArgs::new(&[None, None, Some(&rep_sv)]))
            .unwrap();
        assert_eq!(unspecialized, base_udf);
        assert!(
            unspecialized
                .inner()
                .downcast_ref::<RegexpReplaceFunc>()
                .unwrap()
                .compiled
                .is_none()
        );
    }
}
