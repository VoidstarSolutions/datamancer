//! Fixed-point price representation used by every datamancer event.
//!
//! Datamancer defines its own [`Price`] rather than depending on a consumer's
//! type: `i64` nanos of currency, `1e-9` resolution. Consumers that need a
//! different representation convert at their own boundary.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::ParseDecimalError;
use crate::decimal::{fmt_plain_decimal, parse_plain_decimal};

/// A price in fixed-point units of `1e-9` of the quoted currency.
///
/// Universal scale across instruments — equities (2 dp), FX (5 dp), and
/// crypto (8 dp) all fit without truncation. Negative values are valid
/// (futures can settle negative; deltas and spreads are routinely signed).
///
/// The text form, written by [`Display`](fmt::Display) and read by
/// [`FromStr`], is the exact decimal value: `Price(1_500_000_000)` is `1.5`.
/// A format precision is a minimum number of fractional digits and never
/// rounds; see the [`Display`](fmt::Display) impl. The serde form is separate
/// and stays the raw integer.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default, Serialize, Deserialize,
)]
pub struct Price(pub i64);

impl Price {
    /// Internal units per one whole currency unit (10⁹).
    pub const SCALE: i64 = 1_000_000_000;

    /// Zero price.
    pub const ZERO: Self = Self(0);

    /// Construct from raw internal units.
    #[must_use]
    pub const fn from_raw(units: i64) -> Self {
        Self(units)
    }

    /// Construct from whole currency units. `from_units(150)` is `$150.00`.
    #[must_use]
    pub const fn from_units(units: i64) -> Self {
        Self(units * Self::SCALE)
    }

    /// Construct from an `f64`, rounding to the nearest internal unit.
    ///
    /// Lossy by definition; use only for fixtures, tests, or initial parsing
    /// where the source representation is itself `f64`.
    #[must_use]
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "lossy by contract — entire purpose of this constructor"
    )]
    pub fn from_f64_round(value: f64) -> Self {
        Self((value * Self::SCALE as f64).round() as i64)
    }

    /// Lossy conversion to `f64` for display or external interchange.
    #[must_use]
    #[allow(
        clippy::cast_precision_loss,
        reason = "lossy by contract — entire purpose of this conversion"
    )]
    pub fn to_f64(self) -> f64 {
        self.0 as f64 / Self::SCALE as f64
    }

    /// Raw internal units.
    #[must_use]
    pub const fn raw(self) -> i64 {
        self.0
    }
}

/// Writes the exact value as a plain decimal, with no rounding.
///
/// The form is canonical: a `-` for a negative value, the whole part in
/// ASCII digits, then a `.` and the fractional digits with trailing zeros
/// removed. A whole value has no point (`150`), and zero is `0`.
///
/// The format string's number flags apply as they do to an integer:
///
/// * A precision is a minimum count of fractional digits, met with zeros on
///   the right: `{:.2}` writes `150.00` and `1.50`. It never rounds or cuts,
///   so a value with more digits keeps them all (`1.23456789`), and `{:.0}`
///   changes nothing.
/// * `+` writes a `+` before a value that is not negative: `+1.5`, `+0`.
///   [`FromStr`] does not read that text back.
/// * A width pads the text with the fill, right-aligned unless aligned
///   otherwise: `{:6}` writes `   1.5`.
/// * `0` pads with zeros after the sign instead, whatever the fill and the
///   alignment: `{:08}` writes `-00001.5`, and `{:+08.2}` writes `+0001.50`.
///
/// ```
/// use datamancer_core::Price;
///
/// let price = Price::from_raw(1_500_000_000);
/// assert_eq!(price.to_string(), "1.5");
/// assert_eq!(format!("{price:.2}"), "1.50");
/// assert_eq!(format!("{price:+08.2}"), "+0001.50");
/// assert_eq!(format!("{:.2}", Price::from_raw(1_234_567_890)), "1.23456789");
/// ```
impl fmt::Display for Price {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_plain_decimal(f, self.0 < 0, self.0.unsigned_abs())
    }
}

/// Reads a price from a plain decimal, exactly.
///
/// The grammar is an optional `-`, one or more ASCII digits, then optionally
/// a `.` and one to nine ASCII digits. Nothing else is accepted: no `+`, no
/// exponent, no spaces, no digit separators, and a point needs a digit on
/// both sides. Leading zeros and trailing fractional zeros are accepted, and
/// `-0` is zero.
///
/// The text [`Display`](fmt::Display) writes parses back to the same price,
/// with or without a precision of nine or less. Nothing is promised of text
/// written with a width, with `+` or with a longer precision: it may not
/// parse.
///
/// # Errors
///
/// * [`ParseDecimalError::Malformed`] if the text does not fit the grammar
///   with any number of fractional digits.
/// * [`ParseDecimalError::TooPrecise`] if it has more than nine fractional
///   digits, even when the extra digits are zeros.
/// * [`ParseDecimalError::OutOfRange`] if the value is outside the `i64` raw
///   range, `-9223372036.854775808` to `9223372036.854775807`.
impl FromStr for Price {
    type Err = ParseDecimalError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let decimal = parse_plain_decimal(s)?;
        let raw = decimal.magnitude.and_then(|magnitude| {
            if decimal.negative {
                0_i64.checked_sub_unsigned(magnitude)
            } else {
                i64::try_from(magnitude).ok()
            }
        });
        raw.map(Self).ok_or(ParseDecimalError::OutOfRange)
    }
}

impl std::ops::Add for Price {
    type Output = Self;
    fn add(self, other: Self) -> Self {
        Self(self.0 + other.0)
    }
}

impl std::ops::Sub for Price {
    type Output = Self;
    fn sub(self, other: Self) -> Self {
        Self(self.0 - other.0)
    }
}

impl std::ops::AddAssign for Price {
    fn add_assign(&mut self, other: Self) {
        self.0 += other.0;
    }
}

impl std::ops::SubAssign for Price {
    fn sub_assign(&mut self, other: Self) {
        self.0 -= other.0;
    }
}

impl std::ops::Mul<i64> for Price {
    type Output = Self;
    fn mul(self, n: i64) -> Self {
        Self(self.0 * n)
    }
}

impl std::ops::Div<i64> for Price {
    type Output = Self;
    fn div(self, n: i64) -> Self {
        Self(self.0 / n)
    }
}

#[cfg(test)]
mod tests {
    use super::Price;
    use crate::ParseDecimalError;

    #[test]
    fn display_is_the_exact_canonical_decimal() {
        for (raw, text) in [
            (1_500_000_000, "1.5"),
            (150 * Price::SCALE, "150"),
            (0, "0"),
            (1, "0.000000001"),
            (-1, "-0.000000001"),
            (-500_000_000, "-0.5"),
            (-2 * Price::SCALE, "-2"),
            (1_234_567_890, "1.23456789"),
            (10_000_000_010, "10.00000001"),
            (i64::MAX, "9223372036.854775807"),
            (i64::MIN, "-9223372036.854775808"),
        ] {
            assert_eq!(Price(raw).to_string(), text);
        }
    }

    #[test]
    fn display_pads_to_a_width_with_the_fill() {
        let price = Price(-1_500_000_000);
        assert_eq!(format!("{price:>8}"), "    -1.5");
        assert_eq!(format!("{price:8}"), "    -1.5");
        assert_eq!(format!("{price:<8}|"), "-1.5    |");
        assert_eq!(format!("{price:*^9}"), "**-1.5***");
        assert_eq!(format!("{price:2}"), "-1.5");
        assert_eq!(format!("{:6}", crate::Quantity(250_000_000)), "  0.25");
    }

    #[test]
    fn a_precision_is_a_minimum_of_fractional_digits_and_never_rounds() {
        for (raw, text) in [
            (150 * Price::SCALE, "150.00"),
            (1_500_000_000, "1.50"),
            (-1_500_000_000, "-1.50"),
            (1_234_567_890, "1.23456789"),
            (1_250_000_000, "1.25"),
            (0, "0.00"),
            (1, "0.000000001"),
            (-1, "-0.000000001"),
            (i64::MAX, "9223372036.854775807"),
            (i64::MIN, "-9223372036.854775808"),
        ] {
            assert_eq!(format!("{:.2}", Price(raw)), text);
        }
        assert_eq!(format!("{:.1}", Price(-1_500_000_000)), "-1.5");
        assert_eq!(format!("{:.9}", Price(1_500_000_000)), "1.500000000");
        assert_eq!(format!("{:.9}", Price(0)), "0.000000000");
    }

    #[test]
    fn a_precision_of_zero_changes_nothing() {
        for (raw, text) in [
            (150 * Price::SCALE, "150"),
            (1_500_000_000, "1.5"),
            (0, "0"),
            (i64::MAX, "9223372036.854775807"),
            (i64::MIN, "-9223372036.854775808"),
        ] {
            assert_eq!(format!("{:.0}", Price(raw)), text);
        }
        assert_eq!(format!("{:8.0}", Price(-1_500_000_000)), "    -1.5");
    }

    #[test]
    fn a_precision_past_nine_digits_writes_more_zeros() {
        let zeros = |count: usize| "0".repeat(count);
        assert_eq!(format!("{:.10}", Price(1_500_000_000)), "1.5000000000");
        assert_eq!(
            format!("{:.12}", Price(i64::MIN)),
            "-9223372036.854775808000"
        );
        assert_eq!(format!("{:.40}", Price(0)), format!("0.{}", zeros(40)));
        assert_eq!(
            format!("{:.40}", Price(1_500_000_000)),
            format!("1.5{}", zeros(39))
        );
        assert_eq!(
            format!("{:.40}", Price(i64::MAX)),
            format!("9223372036.854775807{}", zeros(31))
        );
        assert_eq!(
            format!("{:.40}", Price(i64::MIN)),
            format!("-9223372036.854775808{}", zeros(31))
        );
        // Every precision around the longest text a small buffer could hold.
        for precision in 0..=80 {
            assert_eq!(
                format!("{:.precision$}", Price(i64::MIN)),
                format!(
                    "-9223372036.854775808{}",
                    zeros(precision.saturating_sub(9))
                ),
            );
            assert_eq!(
                format!("{:.precision$}", Price(7 * Price::SCALE)),
                if precision == 0 {
                    "7".to_owned()
                } else {
                    format!("7.{}", zeros(precision))
                },
            );
        }
        assert_eq!(
            format!("{:.1000}", Price(-500_000_000)),
            format!("-0.5{}", zeros(999))
        );
    }

    #[test]
    fn a_plus_flag_signs_a_value_that_is_not_negative() {
        assert_eq!(format!("{:+}", Price(1_500_000_000)), "+1.5");
        assert_eq!(format!("{:+}", Price(0)), "+0");
        assert_eq!(format!("{:+}", Price(-1_500_000_000)), "-1.5");
        assert_eq!(format!("{:+}", Price(i64::MAX)), "+9223372036.854775807");
        assert_eq!(format!("{:+}", Price(i64::MIN)), "-9223372036.854775808");
        assert_eq!(format!("{:+.2}", Price(150 * Price::SCALE)), "+150.00");
        assert_eq!(format!("{:+8}", Price(1_500_000_000)), "    +1.5");
        assert_eq!(format!("{:*<+8}", Price(1_500_000_000)), "+1.5****");
    }

    #[test]
    fn a_zero_flag_pads_with_zeros_after_the_sign() {
        assert_eq!(format!("{:08}", Price(-1_500_000_000)), "-00001.5");
        assert_eq!(format!("{:08}", Price(1_500_000_000)), "000001.5");
        assert_eq!(format!("{:+08.2}", Price(1_500_000_000)), "+0001.50");
        assert_eq!(format!("{:08.2}", Price(-1_500_000_000)), "-0001.50");
        assert_eq!(format!("{:05}", Price(0)), "00000");
        assert_eq!(format!("{:02}", Price(-1_500_000_000)), "-1.5");
        assert_eq!(
            format!("{:024}", Price(i64::MIN)),
            "-0009223372036.854775808"
        );
        // As for std's numbers, the flag overrides a fill and an alignment.
        assert_eq!(format!("{:*<08}", Price(-1_500_000_000)), "-00001.5");
        assert_eq!(format!("{:*^08}", Price(-1_500_000_000)), "-00001.5");
        assert_eq!(format!("{:*<08}", -15_i32), "-0000015");
        // Past the longest unpadded text too.
        assert_eq!(
            format!("{:050.40}", Price(-1_500_000_000)),
            format!("-{}1.5{}", "0".repeat(7), "0".repeat(39))
        );
    }

    #[test]
    fn a_precision_works_with_a_width_a_fill_and_an_alignment() {
        let price = Price(-1_500_000_000);
        assert_eq!(format!("{price:8.2}"), "   -1.50");
        assert_eq!(format!("{price:>8.2}"), "   -1.50");
        assert_eq!(format!("{price:<8.2}|"), "-1.50   |");
        assert_eq!(format!("{price:*^9.2}"), "**-1.50**");
        assert_eq!(format!("{price:*^+9.2}"), "**-1.50**");
        assert_eq!(format!("{price:3.2}"), "-1.50");
        assert_eq!(
            format!("{:_>+10.3}", Price(150 * Price::SCALE)),
            "__+150.000"
        );
        assert_eq!(
            format!("{:>45.40}", Price(0)),
            format!("   0.{}", "0".repeat(40))
        );
        assert_eq!(
            format!("{:*<45.40}", Price(0)),
            format!("0.{}***", "0".repeat(40))
        );
    }

    #[test]
    fn text_written_with_a_precision_of_nine_or_less_parses_back() {
        for raw in [
            i64::MIN,
            -Price::SCALE - 1,
            -1_500_000_000,
            -1,
            0,
            1,
            1_234_567_890,
            150 * Price::SCALE,
            i64::MAX,
        ] {
            let price = Price(raw);
            for precision in 0..=9 {
                let text = format!("{price:.precision$}");
                assert_eq!(text.parse(), Ok(price), "{text}");
            }
        }
    }

    #[test]
    fn text_written_with_a_plus_a_width_or_a_long_precision_does_not_parse_back() {
        let price = Price(1_500_000_000);
        for text in [
            format!("{price:+}"),
            format!("{price:8}"),
            format!("{price:<8}"),
        ] {
            assert_eq!(
                text.parse::<Price>(),
                Err(ParseDecimalError::Malformed),
                "{text:?}"
            );
        }
        assert_eq!(
            format!("{price:.10}").parse::<Price>(),
            Err(ParseDecimalError::TooPrecise)
        );
    }

    #[test]
    fn a_plain_decimal_parses_exactly() {
        for (text, raw) in [
            ("1.5", 1_500_000_000),
            ("150", 150 * Price::SCALE),
            ("0", 0),
            ("-0", 0),
            ("-0.0", 0),
            ("0.000000001", 1),
            ("-0.5", -500_000_000),
            ("1.50", 1_500_000_000),
            ("007.25", 7_250_000_000),
            ("123.456789012", 123_456_789_012),
            ("9223372036.854775807", i64::MAX),
            ("-9223372036.854775808", i64::MIN),
        ] {
            assert_eq!(text.parse(), Ok(Price(raw)), "{text}");
        }
    }

    #[test]
    fn text_that_is_not_a_plain_decimal_is_malformed() {
        for text in [
            "",
            "-",
            "+1",
            "1.",
            ".5",
            "-.5",
            "1e3",
            " 1",
            "1 ",
            "1 .5",
            "1_000",
            "1,5",
            "1.2.3",
            "--1",
            "1-",
            "0x10",
            "NaN",
            "inf",
            "١",
            "1.٥",
            "１",
            "1.x234567890",
        ] {
            assert_eq!(
                text.parse::<Price>(),
                Err(ParseDecimalError::Malformed),
                "{text:?}"
            );
        }
    }

    #[test]
    fn a_tenth_fractional_digit_is_too_precise() {
        for text in ["1.0000000000", "0.1234567891", "-1.0000000000"] {
            assert_eq!(
                text.parse::<Price>(),
                Err(ParseDecimalError::TooPrecise),
                "{text}"
            );
        }
    }

    #[test]
    fn a_value_past_the_raw_range_is_out_of_range() {
        for text in [
            "9223372036.854775808",
            "-9223372036.854775809",
            "9223372037",
            "-9223372037",
            "340282366920938463463374607431768211456",
            "-99999999999999999999999999999999999999999999999999",
        ] {
            assert_eq!(
                text.parse::<Price>(),
                Err(ParseDecimalError::OutOfRange),
                "{text}"
            );
        }
    }

    #[test]
    fn display_and_parse_round_trip() {
        let edges = [
            i64::MIN,
            i64::MIN + 1,
            -Price::SCALE - 1,
            -Price::SCALE,
            -Price::SCALE + 1,
            -1,
            0,
            1,
            Price::SCALE - 1,
            Price::SCALE,
            Price::SCALE + 1,
            i64::MAX - 1,
            i64::MAX,
        ];
        // A fixed multiplicative walk over the whole raw range.
        let mut raw: i64 = 1;
        let walk = std::iter::repeat_with(|| {
            raw = raw.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            raw
        })
        .take(10_000);
        for raw in edges.into_iter().chain(walk) {
            let price = Price(raw);
            assert_eq!(price.to_string().parse(), Ok(price), "{raw}");
        }
    }
}
