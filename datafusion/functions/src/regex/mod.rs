// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! "regex" DataFusion functions

use arrow::array::ArrayRef;
use arrow::compute::kernels::{cmp::eq, nullif::nullif};
use datafusion_common::{Result, ScalarValue};
use regex::{Captures, Match, Regex};
use std::sync::Arc;

pub(crate) use datafusion_physical_expr_common::regex::explain_regexp_kernel_error;
// The compilation of a regular expression is shared with the physical
// expressions, so that every caller reports a failure in the same way. These
// re-exports keep the paths that callers of this crate already use.
pub use datafusion_physical_expr_common::regex::{
    compile_and_cache_regex, compile_regex,
};
pub mod regexpcount;
pub mod regexpinstr;
pub mod regexplike;
pub mod regexpmatch;
pub mod regexpreplace;

/// Arrow's regex kernels treat null flags as no flags, but reject empty flags.
/// Normalize empty strings without copying the string buffers.
fn normalize_empty_flags(flags: &ArrayRef) -> Result<ArrayRef> {
    let empty =
        ScalarValue::try_from_string(String::new(), flags.data_type())?.to_scalar()?;
    Ok(nullif(flags, &eq(flags, &empty)?)?)
}

// create UDFs
make_udf_function!(regexpcount::RegexpCountFunc, regexp_count);
make_udf_function!(regexpinstr::RegexpInstrFunc, regexp_instr);
make_udf_function!(regexpmatch::RegexpMatchFunc, regexp_match);
make_udf_function!(regexplike::RegexpLikeFunc, regexp_like);
make_udf_function!(regexpreplace::RegexpReplaceFunc, regexp_replace);

pub mod expr_fn {
    use datafusion_expr::Expr;

    /// Returns the number of consecutive occurrences of a regular expression in a string.
    pub fn regexp_count(
        values: Expr,
        regex: Expr,
        start: Option<Expr>,
        flags: Option<Expr>,
    ) -> Expr {
        let mut args = vec![values, regex];
        if let Some(start) = start {
            args.push(start);
        }

        if let Some(flags) = flags {
            args.push(flags);
        }
        super::regexp_count().call(args)
    }

    /// Returns a list of regular expression matches in a string.
    pub fn regexp_match(values: Expr, regex: Expr, flags: Option<Expr>) -> Expr {
        let mut args = vec![values, regex];
        if let Some(flags) = flags {
            args.push(flags);
        }
        super::regexp_match().call(args)
    }

    /// Returns index of regular expression matches in a string.
    pub fn regexp_instr(
        values: Expr,
        regex: Expr,
        start: Option<Expr>,
        n: Option<Expr>,
        endoption: Option<Expr>,
        flags: Option<Expr>,
        subexpr: Option<Expr>,
    ) -> Expr {
        let mut args = vec![values, regex];
        if let Some(start) = start {
            args.push(start);
        }
        if let Some(n) = n {
            args.push(n);
        }
        if let Some(endoption) = endoption {
            args.push(endoption);
        }
        if let Some(flags) = flags {
            args.push(flags);
        }
        if let Some(subexpr) = subexpr {
            args.push(subexpr);
        }
        super::regexp_instr().call(args)
    }
    /// Returns true if a regex has at least one match in a string, false otherwise.
    pub fn regexp_like(values: Expr, regex: Expr, flags: Option<Expr>) -> Expr {
        let mut args = vec![values, regex];
        if let Some(flags) = flags {
            args.push(flags);
        }
        super::regexp_like().call(args)
    }

    /// Replaces substrings in a string that match.
    pub fn regexp_replace(
        string: Expr,
        pattern: Expr,
        replacement: Expr,
        flags: Option<Expr>,
    ) -> Expr {
        let mut args = vec![string, pattern, replacement];
        if let Some(flags) = flags {
            args.push(flags);
        }
        super::regexp_replace().call(args)
    }
}

/// Returns all DataFusion functions defined in this package
pub fn functions() -> Vec<Arc<datafusion_expr::ScalarUDF>> {
    vec![
        regexp_count(),
        regexp_match(),
        regexp_instr(),
        regexp_like(),
        regexp_replace(),
    ]
}

/// Maps `start`, a 1-based character position, to a byte offset in `value`.
/// Positions `1..=n` (for an `n`-character string) map to the corresponding
/// character's first byte; position `n + 1`, the end of the string, maps to
/// `value.len()`. Returns `None` for larger positions. Callers must validate
/// `start >= 1`.
pub(crate) fn start_to_byte_offset(value: &str, start: i64) -> Option<usize> {
    // If `start - 1` does not fit in `usize`, it is necessarily past the end
    // of the string.
    let start_index = usize::try_from(start - 1).ok()?;
    value
        .char_indices()
        .map(|(offset, _)| offset)
        .chain(std::iter::once(value.len()))
        .nth(start_index)
}

/// Returns the byte offset at which the search for the next match should
/// resume after a match spanning `start..end` in `value`, or `None` when no
/// further match is possible. An empty match advances past the following
/// character so that it is not found again, mirroring
/// [`Regex::find_iter`].
fn next_search_start(value: &str, start: usize, end: usize) -> Option<usize> {
    if end > start {
        Some(end)
    } else if end < value.len() {
        let next_char_len = value[end..].chars().next()?.len_utf8();
        Some(end + next_char_len)
    } else {
        None
    }
}

/// Whether a match spanning `start..end` should be yielded, given the end
/// of the previously yielded match. [`Regex::find_iter`] does not yield an
/// empty match that starts where the previous match ended, so `a*` on
/// `"aa"` yields only the match spanning the whole string.
fn is_yielded_match(start: usize, end: usize, last_match_end: Option<usize>) -> bool {
    start != end || last_match_end != Some(start)
}

/// Iterates over the non-overlapping matches of `pattern` in `value` whose
/// search begins at byte offset `start`, like [`Regex::find_iter`] but
/// starting partway through the string.
///
/// The search runs against the whole string rather than the substring
/// `&value[start..]`, so anchors and word boundaries (`^`, `\A`, `\b`)
/// are evaluated with the preceding characters as context. Slicing first
/// would make `start` look like the beginning of the string.
pub(crate) fn matches_at<'r, 'h>(
    pattern: &'r Regex,
    value: &'h str,
    start: usize,
) -> impl Iterator<Item = Match<'h>> + 'r
where
    'h: 'r,
{
    let mut search_start = Some(start);
    let mut last_match_end = None;
    std::iter::from_fn(move || {
        loop {
            let matched = pattern.find_at(value, search_start?)?;
            search_start = next_search_start(value, matched.start(), matched.end());
            if is_yielded_match(matched.start(), matched.end(), last_match_end) {
                last_match_end = Some(matched.end());
                return Some(matched);
            }
        }
    })
}

/// Like [`matches_at`], but yields the capture groups of each match, like
/// [`Regex::captures_iter`] starting partway through the string.
pub(crate) fn captures_at<'r, 'h>(
    pattern: &'r Regex,
    value: &'h str,
    start: usize,
) -> impl Iterator<Item = Captures<'h>> + 'r
where
    'h: 'r,
{
    let mut search_start = Some(start);
    let mut last_match_end = None;
    std::iter::from_fn(move || {
        loop {
            let captures = pattern.captures_at(value, search_start?)?;
            let matched = captures.get(0)?;
            search_start = next_search_start(value, matched.start(), matched.end());
            if is_yielded_match(matched.start(), matched.end(), last_match_end) {
                last_match_end = Some(matched.end());
                return Some(captures);
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::{captures_at, matches_at, start_to_byte_offset};
    use regex::Regex;

    #[test]
    fn empty_flags_match_omitted_flags() {
        use arrow::array::StringArray;
        use arrow::compute::cast;
        use arrow::datatypes::{DataType, Field};
        use datafusion_common::config::ConfigOptions;
        use datafusion_expr::{ColumnarValue, ScalarFunctionArgs};

        use super::*;

        for udf in [regexp_like(), regexp_match()] {
            for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
                // Exercise every scalar/array combination, bypassing simplification.
                for shape in 0..8 {
                    for pattern in ["b..", "B..", "", "(b)(..)"] {
                        let args = ["foobarbaz", pattern, ""]
                            .into_iter()
                            .enumerate()
                            .map(|(i, value)| {
                                let scalar = ScalarValue::try_from_string(
                                    value.to_string(),
                                    &data_type,
                                )
                                .unwrap();
                                if shape & (1 << i) == 0 {
                                    ColumnarValue::Scalar(scalar)
                                } else {
                                    ColumnarValue::Array(
                                        scalar.to_array_of_size(3).unwrap(),
                                    )
                                }
                            })
                            .collect::<Vec<_>>();
                        let invoke = |args: Vec<ColumnarValue>| {
                            let types = args
                                .iter()
                                .map(ColumnarValue::data_type)
                                .collect::<Vec<_>>();
                            let return_type = udf.return_type(&types).unwrap();
                            udf.invoke_with_args(ScalarFunctionArgs {
                                arg_fields: types
                                    .into_iter()
                                    .map(|t| Arc::new(Field::new("arg", t, true)))
                                    .collect(),
                                args,
                                number_rows: 3,
                                return_field: Arc::new(Field::new(
                                    "result",
                                    return_type,
                                    true,
                                )),
                                config_options: Arc::new(ConfigOptions::default()),
                            })
                            .unwrap()
                            .to_array(3)
                            .unwrap()
                        };
                        assert_eq!(
                            &invoke(args.clone()),
                            &invoke(args[..2].to_vec()),
                            "{} {data_type:?} shape={shape} pattern={pattern:?}",
                            udf.name()
                        );
                    }
                }

                // Empty and null flags both mean no flags; preserve nonempty flags
                // and null values/patterns in the same batch.
                let arrays = [
                    vec![
                        Some("abc"),
                        Some("ABC"),
                        Some("ABC"),
                        None,
                        Some("abc"),
                        Some("abc"),
                    ],
                    vec![Some("a"), Some("a"), Some("a"), Some("a"), None, Some("a")],
                    vec![Some(""), Some("i"), Some(""), Some(""), Some(""), None],
                ]
                .map(|values| cast(&StringArray::from(values), &data_type).unwrap());
                let expected_flags = cast(
                    &StringArray::from(vec![None, Some("i"), None, None, None, None]),
                    &data_type,
                )
                .unwrap();
                let kernel = if udf.name() == "regexp_like" {
                    regexplike::regexp_like
                } else {
                    regexpmatch::regexp_match
                };
                let expected = kernel(&[
                    Arc::clone(&arrays[0]),
                    Arc::clone(&arrays[1]),
                    expected_flags,
                ])
                .unwrap();
                assert_eq!(&kernel(&arrays).unwrap(), &expected);
            }
        }
    }

    #[test]
    fn start_to_byte_offset_ascii() {
        assert_eq!(start_to_byte_offset("abc", 1), Some(0));
        assert_eq!(start_to_byte_offset("abc", 3), Some(2));
        // The end of the string is a valid position.
        assert_eq!(start_to_byte_offset("abc", 4), Some(3));
        assert_eq!(start_to_byte_offset("abc", 5), None);
        assert_eq!(start_to_byte_offset("abc", i64::MAX), None);
    }

    #[test]
    fn start_to_byte_offset_empty_string() {
        assert_eq!(start_to_byte_offset("", 1), Some(0));
        assert_eq!(start_to_byte_offset("", 2), None);
    }

    #[test]
    fn start_to_byte_offset_multibyte() {
        assert_eq!(start_to_byte_offset("😀a", 1), Some(0));
        assert_eq!(start_to_byte_offset("😀a", 2), Some(4));
        assert_eq!(start_to_byte_offset("😀a", 3), Some(5));
        assert_eq!(start_to_byte_offset("😀a", 4), None);
    }

    #[test]
    fn matches_at_from_start_matches_find_iter() {
        // Starting at offset 0 must reproduce `find_iter` exactly, including
        // empty matches, so the start-position search cannot drift from the
        // plain search.
        for pattern in ["", "a*", "x*", "a?", ".*", ".?", r"\b", "^", "$", "aa"] {
            let regex = Regex::new(pattern).unwrap();
            for value in ["", "a", "aa", "ab", "ba", "aab", "a b"] {
                let expected: Vec<_> = regex
                    .find_iter(value)
                    .map(|m| (m.start(), m.end()))
                    .collect();
                let actual: Vec<_> = matches_at(&regex, value, 0)
                    .map(|m| (m.start(), m.end()))
                    .collect();
                assert_eq!(actual, expected, "pattern {pattern:?} on {value:?}");
                let actual: Vec<_> = captures_at(&regex, value, 0)
                    .map(|c| c.get(0).map(|m| (m.start(), m.end())))
                    .collect();
                let expected: Vec<_> = expected.into_iter().map(Some).collect();
                assert_eq!(actual, expected, "captures {pattern:?} on {value:?}");
            }
        }
    }

    #[test]
    fn matches_at_keeps_anchor_context() {
        let regex = Regex::new("^b").unwrap();
        assert_eq!(matches_at(&regex, "abc", 1).count(), 0);
        let regex = Regex::new(r"\bchew\b").unwrap();
        assert_eq!(matches_at(&regex, "eschew", 2).count(), 0);
        assert_eq!(matches_at(&regex, "a chew", 2).count(), 1);
        // A match may still start exactly at the start offset.
        let regex = Regex::new("aa").unwrap();
        let actual: Vec<_> = matches_at(&regex, "aaa", 1)
            .map(|m| (m.start(), m.end()))
            .collect();
        assert_eq!(actual, vec![(1, 3)]);
        // Empty matches from a nonzero offset in multibyte text.
        let regex = Regex::new("").unwrap();
        let actual: Vec<_> = matches_at(&regex, "😀a", 4)
            .map(|m| (m.start(), m.end()))
            .collect();
        assert_eq!(actual, vec![(4, 4), (5, 5)]);
        let regex = Regex::new("x*").unwrap();
        let actual: Vec<_> = matches_at(&regex, "a😀", 1)
            .map(|m| (m.start(), m.end()))
            .collect();
        assert_eq!(actual, vec![(1, 1), (5, 5)]);
        // A non-word-boundary before the start offset is still visible.
        let regex = Regex::new(r"\Bchew").unwrap();
        assert_eq!(matches_at(&regex, "eschew", 2).count(), 1);
    }
}
