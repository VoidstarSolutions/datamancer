//! The plain decimal text that [`Price`](crate::Price) and [`Quantity`]
//! share.

use std::fmt;

use crate::Quantity;

/// Fractional digits a [`Price`](crate::Price) or a [`Quantity`] holds: both
/// count units of `1e-9`.
const FRACTION_DIGITS: usize = 9;

/// Why a text is not the decimal form of a [`Price`](crate::Price) or a
/// [`Quantity`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseDecimalError {
    /// The text is not an optional `-`, one or more ASCII digits, then
    /// optionally a `.` and one or more ASCII digits.
    #[error("not a plain decimal")]
    Malformed,
    /// The text has more than nine fractional digits, which the `1e-9`
    /// resolution cannot hold. Trailing zeros count.
    #[error("more than 9 fractional digits")]
    TooPrecise,
    /// The value is outside what the type's raw units can hold.
    #[error("out of range")]
    OutOfRange,
    /// The text is a `-` and a decimal of nine fractional digits or fewer,
    /// given for a [`Quantity`]. With more fractional digits it is
    /// [`TooPrecise`](Self::TooPrecise).
    #[error("a quantity cannot be negative")]
    Negative,
}

/// A plain decimal read from text: its sign, and its size in units of `1e-9`.
pub(crate) struct PlainDecimal {
    /// Whether the text began with `-`. True for `-0` as well.
    pub(crate) negative: bool,
    /// The value without its sign, in units of `1e-9`, or `None` when it is
    /// past `u64::MAX`, which is out of range for every caller.
    pub(crate) magnitude: Option<u64>,
}

/// Reads a plain decimal: an optional `-`, one or more ASCII digits, then
/// optionally a `.` and one to nine ASCII digits.
///
/// Returns [`ParseDecimalError::Malformed`] for any other shape and
/// [`ParseDecimalError::TooPrecise`] for a tenth fractional digit. The range
/// and the sign are the caller's to judge.
pub(crate) fn parse_plain_decimal(text: &str) -> Result<PlainDecimal, ParseDecimalError> {
    fn is_digits(part: &str) -> bool {
        !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit())
    }

    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    // Text without a point reads as if it ended in `.0`.
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, "0"));
    if !is_digits(whole) || !is_digits(fraction) {
        return Err(ParseDecimalError::Malformed);
    }
    let Some(padding) = FRACTION_DIGITS.checked_sub(fraction.len()) else {
        return Err(ParseDecimalError::TooPrecise);
    };
    let magnitude = whole
        .bytes()
        .chain(fraction.bytes())
        .chain(std::iter::repeat_n(b'0', padding))
        .try_fold(0_u64, |magnitude, digit| {
            magnitude
                .checked_mul(10)?
                .checked_add(u64::from(digit - b'0'))
        });
    Ok(PlainDecimal {
        negative,
        magnitude,
    })
}

/// Bytes of digits [`fmt_plain_decimal`] builds without allocating. The
/// longest text without extra precision is 21 bytes: eleven whole digits, the
/// point and nine fractional digits.
const STACK_DIGITS: usize = 32;

/// Digits and a point, built in place.
struct StackDigits {
    bytes: [u8; STACK_DIGITS],
    len: usize,
}

impl fmt::Write for StackDigits {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let end = self.len + text.len();
        self.bytes
            .get_mut(self.len..end)
            .ok_or(fmt::Error)?
            .copy_from_slice(text.as_bytes());
        self.len = end;
        Ok(())
    }
}

/// Writes `magnitude` units of `1e-9` as a plain decimal: a `-` when
/// `negative`, the whole part, then a `.` and the fractional digits without
/// trailing zeros, or no point at all for a whole value.
///
/// The formatter's precision is a minimum count of fractional digits, met
/// with zeros on the right; no digit is ever dropped. Its `+` flag, `0` flag,
/// width, fill and alignment apply as they do to an integer, so the text is
/// right-aligned unless the format string aligns it otherwise.
pub(crate) fn fmt_plain_decimal(
    f: &mut fmt::Formatter<'_>,
    negative: bool,
    magnitude: u64,
) -> fmt::Result {
    let whole = magnitude / Quantity::SCALE;
    let mut fraction = magnitude % Quantity::SCALE;
    let mut kept = FRACTION_DIGITS;
    while kept > 0 && fraction.is_multiple_of(10) {
        fraction /= 10;
        kept -= 1;
    }
    let zeros = f.precision().map_or(0, |least| least.saturating_sub(kept));
    let write_digits = |out: &mut dyn fmt::Write| {
        write!(out, "{whole}")?;
        if kept + zeros > 0 {
            out.write_char('.')?;
        }
        if kept > 0 {
            write!(out, "{fraction:0kept$}")?;
        }
        (0..zeros).try_for_each(|_| out.write_char('0'))
    };

    let mut stack = StackDigits {
        bytes: [0; STACK_DIGITS],
        len: 0,
    };
    let mut heap = String::new();
    let digits = if write_digits(&mut stack).is_ok() {
        std::str::from_utf8(&stack.bytes[..stack.len]).map_err(|_| fmt::Error)?
    } else {
        // Only a long precision's zeros overflow the stack.
        heap.reserve(STACK_DIGITS + zeros);
        write_digits(&mut heap)?;
        &heap
    };
    f.pad_integral(!negative, "", digits)
}

#[cfg(test)]
mod tests {
    use super::ParseDecimalError;
    use crate::{Price, Quantity};

    /// What a text reads as: its sign and its value in units of `1e-9`, or
    /// `None` past `i128`.
    fn reference(text: &str) -> Result<(bool, Option<i128>), ParseDecimalError> {
        let (negative, rest) = text
            .strip_prefix('-')
            .map_or((false, text), |rest| (true, rest));
        let (whole, fraction) = match rest.split_once('.') {
            Some((whole, fraction)) => (whole, Some(fraction)),
            None => (rest, None),
        };
        let digits = |part: &str| !part.is_empty() && part.chars().all(|c| c.is_ascii_digit());
        if !digits(whole) || fraction.is_some_and(|fraction| !digits(fraction)) {
            return Err(ParseDecimalError::Malformed);
        }
        let fraction = fraction.unwrap_or("");
        if fraction.len() > 9 {
            return Err(ParseDecimalError::TooPrecise);
        }
        let padded = format!("{whole}{fraction:0<9}");
        let value = padded.chars().try_fold(0_i128, |value, digit| {
            value
                .checked_mul(10)?
                .checked_add(i128::from(digit.to_digit(10)?))
        });
        Ok((negative, value))
    }

    fn reference_price(text: &str) -> Result<Price, ParseDecimalError> {
        let (negative, value) = reference(text)?;
        value
            .map(|value| if negative { -value } else { value })
            .and_then(|value| i64::try_from(value).ok())
            .map(Price)
            .ok_or(ParseDecimalError::OutOfRange)
    }

    fn reference_quantity(text: &str) -> Result<Quantity, ParseDecimalError> {
        let (negative, value) = reference(text)?;
        if negative {
            return Err(ParseDecimalError::Negative);
        }
        value
            .and_then(|value| u64::try_from(value).ok())
            .map(Quantity)
            .ok_or(ParseDecimalError::OutOfRange)
    }

    /// Texts built from the characters a decimal is made of, plus a few that
    /// it is not, in lengths that reach past both raw ranges.
    fn texts() -> impl Iterator<Item = String> {
        const ALPHABET: &[u8] = b"0123456789000999-.+e ";
        let mut state: u64 = 0x2545_f491_4f6c_dd1d;
        let mut next = move || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            state >> 33
        };
        std::iter::repeat_with(move || {
            let len = usize::try_from(next() % 32).unwrap();
            (0..len)
                .map(|_| {
                    let pick = usize::try_from(next()).unwrap() % ALPHABET.len();
                    char::from(ALPHABET[pick])
                })
                .collect()
        })
        .take(200_000)
    }

    #[test]
    fn parsing_agrees_with_a_reference_reading() {
        let edges = [
            "0",
            "-0",
            "-0.000000000",
            "00000000000000000000000000000000000001.5",
            "-00000000000000000000000000000000000009223372036.854775808",
            "9223372036.854775807",
            "9223372036.854775808",
            "-9223372036.854775808",
            "-9223372036.854775809",
            "18446744073.709551615",
            "18446744073.709551616",
            "18446744073709551615",
            "-18446744073.709551616",
            "1.000000000",
            "1.0000000000",
            "5.",
            ".5",
            "+5",
            "1e-9",
        ];
        for text in edges.into_iter().map(str::to_owned).chain(texts()) {
            assert_eq!(text.parse::<Price>(), reference_price(&text), "{text:?}");
            assert_eq!(
                text.parse::<Quantity>(),
                reference_quantity(&text),
                "{text:?}"
            );
        }
    }

    #[test]
    fn every_parsed_value_writes_back_to_its_canonical_text() {
        /// The text with leading whole zeros, trailing fractional zeros, a
        /// bare point and the sign of zero removed.
        fn canonical(text: &str) -> String {
            let (negative, rest) = text
                .strip_prefix('-')
                .map_or((false, text), |rest| (true, rest));
            let (whole, fraction) = rest.split_once('.').unwrap_or((rest, ""));
            let whole = whole.trim_start_matches('0');
            let whole = if whole.is_empty() { "0" } else { whole };
            let fraction = fraction.trim_end_matches('0');
            let sign = if negative && (whole != "0" || !fraction.is_empty()) {
                "-"
            } else {
                ""
            };
            if fraction.is_empty() {
                format!("{sign}{whole}")
            } else {
                format!("{sign}{whole}.{fraction}")
            }
        }

        let mut parsed = 0_u32;
        for text in texts() {
            if let Ok(price) = text.parse::<Price>() {
                parsed += 1;
                assert_eq!(price.to_string(), canonical(&text), "{text:?}");
            }
            if let Ok(quantity) = text.parse::<Quantity>() {
                assert_eq!(quantity.to_string(), canonical(&text), "{text:?}");
            }
        }
        assert!(parsed > 1_000, "only {parsed} texts parsed");
    }

    #[test]
    fn parse_errors_have_their_messages() {
        for (error, message) in [
            (ParseDecimalError::Malformed, "not a plain decimal"),
            (
                ParseDecimalError::TooPrecise,
                "more than 9 fractional digits",
            ),
            (ParseDecimalError::OutOfRange, "out of range"),
            (ParseDecimalError::Negative, "a quantity cannot be negative"),
        ] {
            assert_eq!(error.to_string(), message);
        }
    }
}
