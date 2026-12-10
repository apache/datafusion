// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Exact parsing and formatting of byte sizes such as `1.5G`.
//!
//! [`parse_byte_size`] and the crate-private `format_byte_size` use integer
//! math only, so `parse_byte_size(&format_byte_size(n, unit)) == Ok(n)` holds
//! for every `u64` and every [`ByteSizeDisplayUnit`].

use std::fmt;

/// Units in descending order: suffix and power-of-two shift.
const UNITS: [(char, u32); 3] = [('G', 30), ('M', 20), ('K', 10)];

/// The error [`parse_byte_size`] returns for an invalid input.
///
/// The [`Display`](fmt::Display) output names the reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseByteSizeError {
    kind: ErrorKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ErrorKind {
    Empty,
    Negative,
    InvalidNumber,
    FractionWithoutUnit,
    UnsupportedUnit(char),
    Overflow,
}

impl From<ErrorKind> for ParseByteSizeError {
    fn from(kind: ErrorKind) -> Self {
        Self { kind }
    }
}

impl fmt::Display for ParseByteSizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid byte size: ")?;
        match &self.kind {
            ErrorKind::Empty => write!(f, "empty input"),
            ErrorKind::Negative => write!(f, "the value must not be negative"),
            ErrorKind::InvalidNumber => write!(
                f,
                "expected digits with an optional fraction and unit, such as '1025' or '1.5G'"
            ),
            ErrorKind::FractionWithoutUnit => {
                write!(f, "a fraction needs a unit, expected K, M or G")
            }
            ErrorKind::UnsupportedUnit(unit) => {
                write!(f, "unsupported unit '{unit}', expected K, M or G")
            }
            ErrorKind::Overflow => write!(f, "the value is too large"),
        }
    }
}

impl std::error::Error for ParseByteSizeError {}

/// Parses a byte size into a number of bytes.
///
/// The grammar is a non-negative decimal number followed by an optional unit:
///
/// | Input   | Unit      | Bytes          |
/// |---------|-----------|----------------|
/// | `1025`  | none      | 1025           |
/// | `512K`  | 2^10      | 524288         |
/// | `1.5M`  | 2^20      | 1572864        |
/// | `0.25G` | 2^30      | 268435456      |
///
/// Units are upper case. A fraction needs a unit and at least one digit on
/// each side of the `.`. The function truncates a fractional byte count
/// toward zero, so `1.0001K` is 1024 bytes. It uses integer math only, so
/// every value up to `u64::MAX` parses exactly.
///
/// # Example
/// ```
/// use datafusion_execution::byte_size::parse_byte_size;
///
/// assert_eq!(parse_byte_size("1.5G"), Ok(1536 * 1024 * 1024));
/// assert_eq!(parse_byte_size("1025"), Ok(1025));
/// assert_eq!(
///     parse_byte_size("1T").unwrap_err().to_string(),
///     "invalid byte size: unsupported unit 'T', expected K, M or G"
/// );
/// ```
pub fn parse_byte_size(input: &str) -> Result<u64, ParseByteSizeError> {
    let last = input
        .chars()
        .next_back()
        .filter(|_| !input.trim().is_empty())
        .ok_or(ErrorKind::Empty)?;
    let (number, shift) = if last.is_ascii_digit() || last == '.' {
        (input, 0)
    } else {
        let (_, shift) = UNITS
            .iter()
            .find(|(unit, _)| *unit == last)
            .ok_or(ErrorKind::UnsupportedUnit(last))?;
        (&input[..input.len() - last.len_utf8()], *shift)
    };
    if number.starts_with('-') {
        return Err(ErrorKind::Negative.into());
    }

    let (whole, fraction) = match number.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (number, None),
    };
    let is_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !is_digits(whole) || !fraction.is_none_or(is_digits) {
        return Err(ErrorKind::InvalidNumber.into());
    }
    let fraction = fraction.unwrap_or("");
    if shift == 0 && !fraction.is_empty() {
        return Err(ErrorKind::FractionWithoutUnit.into());
    }

    let mut bytes: u128 = 0;
    for digit in whole.bytes() {
        bytes = bytes
            .checked_mul(10)
            .and_then(|b| b.checked_add(u128::from(digit - b'0')))
            .filter(|b| *b <= u128::from(u64::MAX))
            .ok_or(ErrorKind::Overflow)?;
    }
    bytes <<= shift;

    // `fraction * 2^shift / 10^len` equals `fraction / 5^shift` once the
    // fraction has exactly `shift` digits. Digits past `shift` cannot change
    // the truncated result, because `k / 2^shift` has at most `shift`
    // decimal digits.
    let mut scaled: u128 = 0;
    let mut digits = fraction.bytes();
    for _ in 0..shift {
        let digit = digits.next().map_or(0, |d| d - b'0');
        scaled = scaled * 10 + u128::from(digit);
    }
    bytes += scaled / 5u128.pow(shift);

    Ok(u64::try_from(bytes).map_err(|_| ErrorKind::Overflow)?)
}

/// The unit `SHOW` uses for runtime byte sizes, set by
/// `datafusion.runtime.byte_size_display_unit`.
///
/// Every unit prints the exact value, so [`parse_byte_size`] reads the output
/// back to the same byte count.
///
/// | Unit        | 1536 MiB    | 1025 bytes      |
/// |-------------|-------------|-----------------|
/// | `auto`      | `1536M`     | `1025`          |
/// | `K`         | `1572864K`  | `1.0009765625K` |
/// | `M`         | `1536M`     | `0.00097751617431640625M` |
/// | `G`         | `1.5G`      | `0.000000954605638980865478515625G` |
///
/// # Example
/// ```
/// use datafusion_execution::byte_size::ByteSizeDisplayUnit;
///
/// let unit: ByteSizeDisplayUnit = "G".parse().unwrap();
/// assert_eq!(unit, ByteSizeDisplayUnit::Gigabytes);
/// assert_eq!(unit.to_string(), "G");
/// assert_eq!(ByteSizeDisplayUnit::default().to_string(), "auto");
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ByteSizeDisplayUnit {
    /// The largest unit that divides the value evenly, else plain bytes.
    #[default]
    Auto,
    /// `K` (2^10 bytes).
    Kilobytes,
    /// `M` (2^20 bytes).
    Megabytes,
    /// `G` (2^30 bytes).
    Gigabytes,
}

impl ByteSizeDisplayUnit {
    fn unit(self) -> Option<(char, u32)> {
        match self {
            Self::Auto => None,
            Self::Kilobytes => Some(UNITS[2]),
            Self::Megabytes => Some(UNITS[1]),
            Self::Gigabytes => Some(UNITS[0]),
        }
    }
}

impl fmt::Display for ByteSizeDisplayUnit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.unit() {
            None => write!(f, "auto"),
            Some((unit, _)) => write!(f, "{unit}"),
        }
    }
}

impl std::str::FromStr for ByteSizeDisplayUnit {
    type Err = String;

    /// Parses `auto`, `K`, `M` or `G`, ignoring ASCII case.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_uppercase().as_str() {
            "AUTO" => Ok(Self::Auto),
            "K" => Ok(Self::Kilobytes),
            "M" => Ok(Self::Megabytes),
            "G" => Ok(Self::Gigabytes),
            _ => Err(format!(
                "invalid byte size display unit '{s}', expected auto, K, M or G"
            )),
        }
    }
}

/// Formats a byte count in `unit`.
///
/// [`ByteSizeDisplayUnit::Auto`] picks the largest unit (`G`, `M` or `K`)
/// that divides the count evenly, or prints a plain byte count otherwise. A
/// fixed unit prints the exact quotient. The fraction ends at most `shift`
/// digits after the point, because `r / 2^shift == r * 5^shift / 10^shift`.
///
/// The output is exact: [`parse_byte_size`] returns the same count.
pub(crate) fn format_byte_size(bytes: u64, unit: ByteSizeDisplayUnit) -> String {
    let Some((unit, shift)) = unit.unit() else {
        return UNITS
            .iter()
            .find(|(_, shift)| bytes != 0 && bytes.trailing_zeros() >= *shift)
            .map_or_else(
                || bytes.to_string(),
                |(unit, shift)| format!("{}{unit}", bytes >> shift),
            );
    };
    let whole = bytes >> shift;
    let remainder = bytes & ((1 << shift) - 1);
    if remainder == 0 {
        return format!("{whole}{unit}");
    }
    // `remainder * 5^shift < 10^shift <= 10^30` fits in a u128.
    let scaled = u128::from(remainder) * 5u128.pow(shift);
    let width = shift as usize;
    let digits = format!("{scaled:0width$}");
    format!("{whole}.{}{unit}", digits.trim_end_matches('0'))
}

#[cfg(test)]
mod tests {
    use super::*;

    const K: u64 = 1 << 10;
    const M: u64 = 1 << 20;
    const G: u64 = 1 << 30;

    #[test]
    fn parse_valid() {
        for (input, want) in [
            ("0", 0),
            ("0K", 0),
            ("1025", 1025),
            ("1K", K),
            ("2M", 2 * M),
            ("1G", G),
            ("1.5K", 1536),
            ("1.5G", 3 * G / 2),
            ("1536M", 3 * G / 2),
            ("0.5K", 512),
            ("1.0009765625K", 1025),
            // Truncates the fractional byte toward zero.
            ("1.0001K", K),
            ("0.9999999999999999999999999999999999999K", 1023),
            ("2.5M", 5 * M / 2),
            ("007K", 7 * K),
            ("100G", 100 * G),
            ("9007199254740993", 9_007_199_254_740_993),
        ] {
            assert_eq!(parse_byte_size(input), Ok(want), "input {input:?}");
        }
    }

    #[test]
    fn parse_invalid() {
        use ErrorKind::*;
        for (input, want) in [
            ("", Empty),
            (" ", Empty),
            ("-1G", Negative),
            ("-1", Negative),
            ("G", InvalidNumber),
            (".K", InvalidNumber),
            ("1.K", InvalidNumber),
            (".5K", InvalidNumber),
            ("1.", InvalidNumber),
            (".5", InvalidNumber),
            ("1.2.3K", InvalidNumber),
            ("XYZG", InvalidNumber),
            ("infG", InvalidNumber),
            ("NaNK", InvalidNumber),
            ("+1K", InvalidNumber),
            ("1e3K", InvalidNumber),
            (" 1K", InvalidNumber),
            ("1.5", FractionWithoutUnit),
            ("1.0", FractionWithoutUnit),
            ("1B", UnsupportedUnit('B')),
            ("1T", UnsupportedUnit('T')),
            ("1k", UnsupportedUnit('k')),
            ("1\u{b5}", UnsupportedUnit('\u{b5}')),
            ("99999999999999999999999999999999999999999", Overflow),
        ] {
            assert_eq!(
                parse_byte_size(input),
                Err(ParseByteSizeError { kind: want }),
                "input {input:?}"
            );
        }
    }

    #[test]
    fn parse_near_u64_max() {
        let overflow = Err(ParseByteSizeError {
            kind: ErrorKind::Overflow,
        });
        assert_eq!(parse_byte_size("18446744073709551615"), Ok(u64::MAX));
        assert_eq!(parse_byte_size("18446744073709551616"), overflow);
        assert_eq!(parse_byte_size("17179869183G"), Ok(u64::MAX - (G - 1)));
        assert_eq!(parse_byte_size("17179869184G"), overflow);
        assert_eq!(
            parse_byte_size("17179869183.99999999813735485076904296875G"),
            Ok(u64::MAX - 1)
        );
    }

    #[test]
    fn error_display() {
        for (input, want) in [
            ("", "invalid byte size: empty input"),
            ("-1K", "invalid byte size: the value must not be negative"),
            (
                "1e3K",
                "invalid byte size: expected digits with an optional fraction and unit, such as '1025' or '1.5G'",
            ),
            (
                "1.5",
                "invalid byte size: a fraction needs a unit, expected K, M or G",
            ),
            (
                "1B",
                "invalid byte size: unsupported unit 'B', expected K, M or G",
            ),
            (
                "18446744073709551616",
                "invalid byte size: the value is too large",
            ),
        ] {
            assert_eq!(
                parse_byte_size(input).unwrap_err().to_string(),
                want,
                "input {input:?}"
            );
        }
    }

    #[test]
    fn format() {
        for (bytes, want) in [
            (0, "0"),
            (1, "1"),
            (1023, "1023"),
            (1024, "1K"),
            (1025, "1025"),
            (1536, "1536"),
            (3 * M / 2, "1536K"),
            (3 * G / 2, "1536M"),
            (G, "1G"),
            (5 * G, "5G"),
            (u64::MAX, "18446744073709551615"),
        ] {
            assert_eq!(
                format_byte_size(bytes, ByteSizeDisplayUnit::Auto),
                want,
                "bytes {bytes}"
            );
        }
    }

    #[test]
    fn format_fixed_unit() {
        use ByteSizeDisplayUnit::*;
        for (bytes, unit, want) in [
            (0, Kilobytes, "0K"),
            (0, Gigabytes, "0G"),
            (1, Kilobytes, "0.0009765625K"),
            (1025, Kilobytes, "1.0009765625K"),
            (1025, Megabytes, "0.00097751617431640625M"),
            (1025, Gigabytes, "0.000000954605638980865478515625G"),
            (3 * G / 2, Kilobytes, "1572864K"),
            (3 * G / 2, Megabytes, "1536M"),
            (3 * G / 2, Gigabytes, "1.5G"),
            (G - 1, Gigabytes, "0.999999999068677425384521484375G"),
            (u64::MAX, Kilobytes, "18014398509481983.9990234375K"),
            (
                u64::MAX,
                Gigabytes,
                "17179869183.999999999068677425384521484375G",
            ),
        ] {
            assert_eq!(
                format_byte_size(bytes, unit),
                want,
                "bytes {bytes} in {unit}"
            );
        }
    }

    #[test]
    fn parse_display_unit() {
        use ByteSizeDisplayUnit::*;
        for unit in [Auto, Kilobytes, Megabytes, Gigabytes] {
            assert_eq!(unit.to_string().parse(), Ok(unit));
        }
        assert_eq!("AUTO".parse(), Ok(Auto));
        assert_eq!("m".parse(), Ok(Megabytes));
        assert_eq!(
            "T".parse::<ByteSizeDisplayUnit>(),
            Err("invalid byte size display unit 'T', expected auto, K, M or G".into())
        );
    }

    #[test]
    fn round_trip_edge_values() {
        const P53: u64 = 1 << 53;
        let mut values = vec![
            0,
            1,
            1023,
            1024,
            1025,
            u64::MAX,
            u64::MAX - 1,
            u64::MAX >> 1,
            (u64::MAX >> 1) + 1,
            P53 - 1,
            P53,
            P53 + 1,
        ];
        for unit in [K, M, G] {
            values.extend([unit - 1, unit, unit + 1, 3 * unit, 1536 * unit]);
            values.extend([u64::MAX / unit * unit, (u64::MAX / unit - 1) * unit]);
            values.extend([P53 - unit, P53 + unit, P53 + 3 * unit]);
        }
        use ByteSizeDisplayUnit::*;
        for bytes in values {
            for unit in [Auto, Kilobytes, Megabytes, Gigabytes] {
                let formatted = format_byte_size(bytes, unit);
                assert_eq!(
                    parse_byte_size(&formatted),
                    Ok(bytes),
                    "bytes {bytes} formatted in {unit} as {formatted:?}"
                );
            }
        }
    }
}
