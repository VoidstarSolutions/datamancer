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
