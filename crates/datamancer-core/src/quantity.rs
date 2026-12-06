//! Fixed-point size/volume representation used by every datamancer event.
//!
//! Datamancer defines its own [`Quantity`] rather than depending on a
//! consumer's type, mirroring [`crate::Price`]: `u64` units of `1e-9` of the
//! instrument's base unit (shares, coins, contracts). Consumers that need a
//! different representation convert at their own boundary.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::ParseDecimalError;
use crate::decimal::{fmt_plain_decimal, parse_plain_decimal};

/// A size or volume in fixed-point units of `1e-9` of the instrument's base
/// unit (shares, coins, contracts).
///
/// Universal scale across asset classes — whole equity shares and
/// satoshi-granular (`1e-8`) crypto sizes both fit without truncation. Sizes
/// are non-negative by definition, hence `u64` (unlike [`crate::Price`], which
/// is signed because prices and spreads can be negative).
///
/// The text form, written by [`Display`](fmt::Display) and read by
/// [`FromStr`], is the exact decimal value: `Quantity(1_500_000_000)` is
/// `1.5`. A format precision is a minimum number of fractional digits and
/// never rounds; see the [`Display`](fmt::Display) impl. The serde form is
/// separate and stays the raw integer.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default, Serialize, Deserialize,
)]
pub struct Quantity(pub u64);

impl Quantity {
    /// Internal units per one whole base unit (10⁹).
    pub const SCALE: u64 = 1_000_000_000;

    /// Zero quantity.
    pub const ZERO: Self = Self(0);

    /// Construct from raw internal units.
    #[must_use]
    pub const fn from_raw(units: u64) -> Self {
        Self(units)
    }

    /// Construct from whole base units. `from_units(100)` is 100 shares /
    /// 100 coins. Values above `u64::MAX / SCALE` (~1.8e10 whole units)
    /// saturate to `u64::MAX` internal units rather than wrapping — provider
    /// volumes feed this constructor, so a corrupt upstream value must not
    /// wrap into a plausible-looking small one.
    #[must_use]
    pub const fn from_units(units: u64) -> Self {
        Self(units.saturating_mul(Self::SCALE))
    }

    /// Construct from an `f64`, rounding to the nearest internal unit.
    ///
    /// Lossy by definition; provider wire formats are themselves `f64`. NaN,
    /// ±∞, and negative inputs collapse to [`Quantity::ZERO`] (non-finite is
    /// bad data, not a large size); *finite* values at or above the
    /// representable maximum saturate to `u64::MAX` internal units.
    #[must_use]
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "lossy by contract — entire purpose of this constructor. \
                  The f64→u64 cast is saturating: negatives clamp to 0, \
                  finite overflow clamps to u64::MAX — exactly the documented \
                  contract (non-finite is handled explicitly above the cast)."
    )]
    pub fn from_f64_round(value: f64) -> Self {
        if !value.is_finite() {
            return Self::ZERO;
        }
        Self((value * Self::SCALE as f64).round() as u64)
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
    pub const fn raw(self) -> u64 {
        self.0
    }
}

/// Writes the exact value as a plain decimal, with no rounding.
///
/// The form is canonical: the whole part in ASCII digits, then a `.` and the
/// fractional digits with trailing zeros removed. A whole value has no point
/// (`100`), and zero is `0`.
///
/// The format string's number flags apply as they do to an integer:
///
/// * A precision is a minimum count of fractional digits, met with zeros on
///   the right: `{:.2}` writes `100.00` and `1.50`. It never rounds or cuts,
///   so a value with more digits keeps them all (`1.23456789`), and `{:.0}`
///   changes nothing.
/// * `+` writes a `+` before every quantity: `+1.5`, `+0`. [`FromStr`] does
///   not read that text back.
/// * A width pads the text with the fill, right-aligned unless aligned
///   otherwise: `{:6}` writes `   1.5`.
/// * `0` pads with zeros after the sign instead, whatever the fill and the
///   alignment: `{:08}` writes `000001.5`, and `{:+08.2}` writes `+0001.50`.
///
/// ```
/// use datamancer_core::Quantity;
///
/// let quantity = Quantity::from_raw(1_500_000_000);
/// assert_eq!(quantity.to_string(), "1.5");
/// assert_eq!(format!("{quantity:.2}"), "1.50");
/// assert_eq!(format!("{quantity:+08.2}"), "+0001.50");
/// assert_eq!(format!("{:.2}", Quantity::from_raw(1_234_567_890)), "1.23456789");
/// ```
impl fmt::Display for Quantity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_plain_decimal(f, false, self.0)
    }
}

/// Reads a quantity from a plain decimal, exactly.
///
/// The grammar is one or more ASCII digits, then optionally a `.` and one to
/// nine ASCII digits. Nothing else is accepted: no sign, no exponent, no
/// spaces, no digit separators, and a point needs a digit on both sides.
/// Leading zeros and trailing fractional zeros are accepted.
///
/// The text [`Display`](fmt::Display) writes parses back to the same
/// quantity, with or without a precision of nine or less. Nothing is
/// promised of text written with a width, with `+` or with a longer
/// precision: it may not parse.
///
/// # Errors
///
/// * [`ParseDecimalError::Malformed`] if the text, after one leading `-` if
///   it has one, does not fit the grammar with any number of fractional
///   digits.
/// * [`ParseDecimalError::TooPrecise`] if it has more than nine fractional
///   digits, even when the extra digits are zeros.
/// * [`ParseDecimalError::Negative`] if it is a `-` followed by text that
///   fits the grammar, whatever the value: `-0` is refused too.
/// * [`ParseDecimalError::OutOfRange`] if the value is above the `u64` raw
///   range, which ends at `18446744073.709551615`.
impl FromStr for Quantity {
    type Err = ParseDecimalError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let decimal = parse_plain_decimal(s)?;
        if decimal.negative {
            return Err(ParseDecimalError::Negative);
        }
        decimal
            .magnitude
            .map(Self)
            .ok_or(ParseDecimalError::OutOfRange)
    }
}

impl std::ops::Add for Quantity {
    type Output = Self;
    fn add(self, other: Self) -> Self {
        Self(self.0 + other.0)
    }
}

impl std::ops::Sub for Quantity {
    type Output = Self;
    fn sub(self, other: Self) -> Self {
        Self(self.0 - other.0)
    }
}

impl std::ops::AddAssign for Quantity {
    fn add_assign(&mut self, other: Self) {
        self.0 += other.0;
    }
}

impl std::ops::SubAssign for Quantity {
    fn sub_assign(&mut self, other: Self) {
        self.0 -= other.0;
    }
}

impl std::ops::Mul<u64> for Quantity {
    type Output = Self;
    fn mul(self, n: u64) -> Self {
        Self(self.0 * n)
    }
}

impl std::ops::Div<u64> for Quantity {
    type Output = Self;
    fn div(self, n: u64) -> Self {
        Self(self.0 / n)
    }
}

#[cfg(test)]
mod tests {
    use super::Quantity;
    use crate::ParseDecimalError;

    #[test]
    fn from_units_scales_by_1e9() {
        assert_eq!(Quantity::from_units(100), Quantity(100 * Quantity::SCALE));
        assert_eq!(Quantity::from_units(1).raw(), 1_000_000_000);
    }

    #[test]
    fn from_units_saturates_instead_of_wrapping() {
        // Above u64::MAX / SCALE whole units: saturate, never wrap. Provider
        // bar volumes reach this constructor unchecked.
        assert_eq!(Quantity::from_units(u64::MAX), Quantity(u64::MAX));
        assert_eq!(
            Quantity::from_units(u64::MAX / Quantity::SCALE + 1),
            Quantity(u64::MAX)
        );
    }

    #[test]
    fn from_raw_is_verbatim() {
        assert_eq!(Quantity::from_raw(4_000_000).raw(), 4_000_000);
    }

    #[test]
    fn fractional_crypto_size_survives_exactly() {
        // The line the whole spec exists for: 0.004 BTC must not round to zero.
        assert_eq!(
            Quantity::from_f64_round(0.004),
            Quantity::from_raw(4_000_000)
        );
        assert_ne!(Quantity::from_f64_round(0.004), Quantity::ZERO);
    }

    #[test]
    fn from_f64_round_rounds_to_nearest_unit() {
        // 1.5 units -> 1_500_000_000 raw.
        assert_eq!(Quantity::from_f64_round(1.5).raw(), 1_500_000_000);
        // Sub-unit rounding: 2.5 raw units rounds to 3 (round-half-away or -even
        // both give an integer; assert on a value with an unambiguous nearest).
        assert_eq!(Quantity::from_f64_round(0.000_000_002_6).raw(), 3);
    }

    #[test]
    fn nan_and_infinities_collapse_to_zero() {
        assert_eq!(Quantity::from_f64_round(f64::NAN), Quantity::ZERO);
        assert_eq!(Quantity::from_f64_round(f64::INFINITY), Quantity::ZERO);
        assert_eq!(Quantity::from_f64_round(f64::NEG_INFINITY), Quantity::ZERO);
    }

    #[test]
    fn negative_inputs_collapse_to_zero() {
        assert_eq!(Quantity::from_f64_round(-1.0), Quantity::ZERO);
        assert_eq!(Quantity::from_f64_round(-0.004), Quantity::ZERO);
    }

    #[test]
    fn oversized_inputs_saturate() {
        // Above u64::MAX / SCALE whole units saturates rather than wrapping.
        assert_eq!(Quantity::from_f64_round(1e30), Quantity(u64::MAX));
    }

    #[test]
    fn to_f64_round_trips_representative_values() {
        assert!((Quantity::from_units(100).to_f64() - 100.0).abs() < 1e-9);
        assert!((Quantity::from_raw(4_000_000).to_f64() - 0.004).abs() < 1e-12);
        assert!(Quantity::ZERO.to_f64().abs() < f64::EPSILON);
    }

    #[test]
    fn arithmetic_mirrors_price() {
        assert_eq!(Quantity(10) + Quantity(5), Quantity(15));
        assert_eq!(Quantity(10) - Quantity(5), Quantity(5));
        assert_eq!(Quantity(10) * 3, Quantity(30));
        assert_eq!(Quantity(10) / 2, Quantity(5));
        let mut q = Quantity(10);
        q += Quantity(5);
        assert_eq!(q, Quantity(15));
        q -= Quantity(3);
        assert_eq!(q, Quantity(12));
    }

    #[test]
    fn display_is_the_exact_canonical_decimal() {
        for (raw, text) in [
            (1_500_000_000, "1.5"),
            (100 * Quantity::SCALE, "100"),
            (0, "0"),
            (1, "0.000000001"),
            (4_000_000, "0.004"),
            (10_000_000_010, "10.00000001"),
            (u64::MAX, "18446744073.709551615"),
        ] {
            assert_eq!(Quantity(raw).to_string(), text);
        }
    }

    #[test]
    fn display_pads_to_a_width_with_the_fill() {
        let quantity = Quantity(250_000_000);
        assert_eq!(format!("{quantity:6}"), "  0.25");
        assert_eq!(format!("{quantity:>6}"), "  0.25");
        assert_eq!(format!("{quantity:<6}|"), "0.25  |");
        assert_eq!(format!("{quantity:*^7}"), "*0.25**");
        assert_eq!(format!("{quantity:2}"), "0.25");
    }

    #[test]
    fn a_precision_is_a_minimum_of_fractional_digits_and_never_rounds() {
        for (raw, text) in [
            (100 * Quantity::SCALE, "100.00"),
            (1_500_000_000, "1.50"),
            (1_234_567_890, "1.23456789"),
            (0, "0.00"),
            (1, "0.000000001"),
            (u64::MAX, "18446744073.709551615"),
        ] {
            assert_eq!(format!("{:.2}", Quantity(raw)), text);
        }
        assert_eq!(format!("{:.9}", Quantity(4_000_000)), "0.004000000");
    }

    #[test]
    fn a_precision_of_zero_changes_nothing() {
        for (raw, text) in [
            (100 * Quantity::SCALE, "100"),
            (1_500_000_000, "1.5"),
            (0, "0"),
            (u64::MAX, "18446744073.709551615"),
        ] {
            assert_eq!(format!("{:.0}", Quantity(raw)), text);
        }
    }

    #[test]
    fn a_precision_past_nine_digits_writes_more_zeros() {
        let zeros = |count: usize| "0".repeat(count);
        assert_eq!(format!("{:.10}", Quantity(1_500_000_000)), "1.5000000000");
        assert_eq!(format!("{:.40}", Quantity(0)), format!("0.{}", zeros(40)));
        assert_eq!(
            format!("{:.40}", Quantity(u64::MAX)),
            format!("18446744073.709551615{}", zeros(31))
        );
        // Every precision around the longest text a small buffer could hold.
        for precision in 0..=80 {
            assert_eq!(
                format!("{:.precision$}", Quantity(u64::MAX)),
                format!(
                    "18446744073.709551615{}",
                    zeros(precision.saturating_sub(9))
                ),
            );
        }
        assert_eq!(
            format!("{:.1000}", Quantity(u64::MAX)),
            format!("18446744073.709551615{}", zeros(991))
        );
    }

    #[test]
    fn a_plus_flag_signs_every_quantity() {
        assert_eq!(format!("{:+}", Quantity(1_500_000_000)), "+1.5");
        assert_eq!(format!("{:+}", Quantity(0)), "+0");
        assert_eq!(
            format!("{:+}", Quantity(u64::MAX)),
            "+18446744073.709551615"
        );
        assert_eq!(format!("{:+.2}", Quantity(1_500_000_000)), "+1.50");
    }

    #[test]
    fn a_zero_flag_pads_with_zeros_after_the_sign() {
        assert_eq!(format!("{:08}", Quantity(1_500_000_000)), "000001.5");
        assert_eq!(format!("{:+08.2}", Quantity(1_500_000_000)), "+0001.50");
        assert_eq!(format!("{:05}", Quantity(0)), "00000");
        assert_eq!(format!("{:02}", Quantity(1_500_000_000)), "1.5");
        assert_eq!(
            format!("{:024}", Quantity(u64::MAX)),
            "00018446744073.709551615"
        );
        // As for std's numbers, the flag overrides a fill and an alignment.
        assert_eq!(format!("{:*<08}", Quantity(1_500_000_000)), "000001.5");
    }

    #[test]
    fn a_precision_works_with_a_width_a_fill_and_an_alignment() {
        let quantity = Quantity(1_500_000_000);
        assert_eq!(format!("{quantity:8.2}"), "    1.50");
        assert_eq!(format!("{quantity:<8.2}|"), "1.50    |");
        assert_eq!(format!("{quantity:*^9.2}"), "**1.50***");
        assert_eq!(format!("{quantity:_>+9.3}"), "___+1.500");
        assert_eq!(
            format!("{:>45.40}", Quantity(0)),
            format!("   0.{}", "0".repeat(40))
        );
    }

    #[test]
    fn text_written_with_a_precision_of_nine_or_less_parses_back() {
        for raw in [
            0,
            1,
            4_000_000,
            1_234_567_890,
            100 * Quantity::SCALE,
            u64::MAX,
        ] {
            let quantity = Quantity(raw);
            for precision in 0..=9 {
                let text = format!("{quantity:.precision$}");
                assert_eq!(text.parse(), Ok(quantity), "{text}");
            }
        }
    }

    #[test]
    fn text_written_with_a_plus_a_width_or_a_long_precision_does_not_parse_back() {
        let quantity = Quantity(1_500_000_000);
        for text in [format!("{quantity:+}"), format!("{quantity:8}")] {
            assert_eq!(
                text.parse::<Quantity>(),
                Err(ParseDecimalError::Malformed),
                "{text:?}"
            );
        }
        assert_eq!(
            format!("{quantity:.10}").parse::<Quantity>(),
            Err(ParseDecimalError::TooPrecise)
        );
    }

    #[test]
    fn a_plain_decimal_parses_exactly() {
        for (text, raw) in [
            ("1.5", 1_500_000_000),
            ("100", 100 * Quantity::SCALE),
            ("0", 0),
            ("0.0", 0),
            ("0.004", 4_000_000),
            ("0.000000001", 1),
            ("1.50", 1_500_000_000),
            ("007.25", 7_250_000_000),
            ("18446744073.709551615", u64::MAX),
        ] {
            assert_eq!(text.parse(), Ok(Quantity(raw)), "{text}");
        }
    }

    #[test]
    fn a_negative_plain_decimal_is_negative() {
        for text in [
            "-0",
            "-0.0",
            "-1",
            "-0.5",
            "-18446744073.709551616",
            "-99999999999999999999999999999999999999999999999999",
        ] {
            assert_eq!(
                text.parse::<Quantity>(),
                Err(ParseDecimalError::Negative),
                "{text}"
            );
        }
    }

    #[test]
    fn text_that_is_not_a_plain_decimal_is_malformed() {
        for text in [
            "", "-", "+1", "1.", ".5", "-.5", "-1.", "1e3", " 1", "1 ", "1_000", "1,5", "1.2.3",
            "--1", "١", "１",
        ] {
            assert_eq!(
                text.parse::<Quantity>(),
                Err(ParseDecimalError::Malformed),
                "{text:?}"
            );
        }
    }

    #[test]
    fn a_tenth_fractional_digit_is_too_precise() {
        for text in ["1.0000000000", "0.1234567891", "-1.0000000000"] {
            assert_eq!(
                text.parse::<Quantity>(),
                Err(ParseDecimalError::TooPrecise),
                "{text}"
            );
        }
    }

    #[test]
    fn a_value_past_the_raw_range_is_out_of_range() {
        for text in [
            "18446744073.709551616",
            "18446744074",
            "340282366920938463463374607431768211456",
        ] {
            assert_eq!(
                text.parse::<Quantity>(),
                Err(ParseDecimalError::OutOfRange),
                "{text}"
            );
        }
    }

    #[test]
    fn display_and_parse_round_trip() {
        let edges = [
            0,
            1,
            Quantity::SCALE - 1,
            Quantity::SCALE,
            Quantity::SCALE + 1,
            u64::MAX - 1,
            u64::MAX,
        ];
        // A fixed multiplicative walk over the whole raw range.
        let mut raw: u64 = 1;
        let walk = std::iter::repeat_with(|| {
            raw = raw.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            raw
        })
        .take(10_000);
        for raw in edges.into_iter().chain(walk) {
            let quantity = Quantity(raw);
            assert_eq!(quantity.to_string().parse(), Ok(quantity), "{raw}");
        }
    }
}
