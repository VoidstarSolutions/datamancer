//! Corporate-action adjustment mode for historical bar data.

use std::fmt;
use std::str::FromStr;

/// How corporate actions (splits, dividends, spin-offs) are folded into
/// historical bar prices.
///
/// This is a single source of truth carried by both the provider request and
/// the cache key so adjusted data can never be stored under a raw key (or vice
/// versa). The default is [`Adjustment::All`]: fully adjusted bars, so charts
/// built downstream do not fabricate phantom reversals at split boundaries.
///
/// Its one text form is [`Adjustment::as_str`]: `Display`, [`FromStr`] and
/// serde all use it, so every wire, file and store spells it the same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Adjustment {
    /// No adjustment; bars carry raw, as-traded prices.
    Raw,
    /// Split-adjusted only.
    Split,
    /// Dividend-adjusted only.
    Dividend,
    /// Spin-off-adjusted only.
    SpinOff,
    /// Fully adjusted: splits, dividends, and spin-offs.
    #[default]
    All,
}

impl Adjustment {
    /// Stable lowercase token used in cache row keys, coverage ids, and SQL
    /// binds. Changing these strings re-segregates existing cache rows.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Adjustment::Raw => "raw",
            Adjustment::Split => "split",
            Adjustment::Dividend => "dividend",
            Adjustment::SpinOff => "spinoff",
            Adjustment::All => "all",
        }
    }
}

impl fmt::Display for Adjustment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.as_str())
    }
}

/// The text names no [`Adjustment`].
/// It does not carry the text it refused, as [`std::num::ParseIntError`] does
/// not: report it beside the input.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown adjustment")]
pub struct UnknownAdjustment;

/// Reads an adjustment from its text, [`Adjustment::as_str`]. The match is
/// exact: case matters and nothing is trimmed.
///
/// # Errors
///
/// [`UnknownAdjustment`] for any other text.
impl FromStr for Adjustment {
    type Err = UnknownAdjustment;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "raw" => Ok(Adjustment::Raw),
            "split" => Ok(Adjustment::Split),
            "dividend" => Ok(Adjustment::Dividend),
            "spinoff" => Ok(Adjustment::SpinOff),
            "all" => Ok(Adjustment::All),
            _ => Err(UnknownAdjustment),
        }
    }
}

crate::text_serde::serde_as_text!(Adjustment, "adjustment");

#[cfg(test)]
mod tests {
    use super::{Adjustment, UnknownAdjustment};

    #[test]
    fn an_adjustment_serializes_as_its_text() {
        for (adjustment, text) in [
            (Adjustment::Raw, "raw"),
            (Adjustment::Split, "split"),
            (Adjustment::Dividend, "dividend"),
            (Adjustment::SpinOff, "spinoff"),
            (Adjustment::All, "all"),
        ] {
            let json = format!("\"{text}\"");
            assert_eq!(serde_json::to_string(&adjustment).unwrap(), json);
            assert_eq!(
                serde_json::from_str::<Adjustment>(&json).unwrap(),
                adjustment
            );
            assert_eq!(adjustment.to_string(), text);
            assert_eq!(text.parse::<Adjustment>(), Ok(adjustment));
        }
        assert!(serde_json::from_str::<Adjustment>("\"SpinOff\"").is_err());
        assert!(serde_json::from_str::<Adjustment>("\"spin_off\"").is_err());
    }

    #[test]
    fn default_is_all() {
        assert_eq!(Adjustment::default(), Adjustment::All);
    }

    #[test]
    fn tokens_are_distinct_and_stable() {
        let all = [
            Adjustment::Raw,
            Adjustment::Split,
            Adjustment::Dividend,
            Adjustment::SpinOff,
            Adjustment::All,
        ];
        let mut tokens: Vec<&str> = all.iter().map(|a| a.as_str()).collect();
        tokens.sort_unstable();
        tokens.dedup();
        assert_eq!(tokens.len(), all.len(), "tokens must be unique");
        assert_eq!(Adjustment::All.as_str(), "all");
        assert_eq!(Adjustment::Raw.as_str(), "raw");
    }

    #[test]
    fn parse_inverts_as_str() {
        for a in [
            Adjustment::Raw,
            Adjustment::Split,
            Adjustment::Dividend,
            Adjustment::SpinOff,
            Adjustment::All,
        ] {
            assert_eq!(a.as_str().parse::<Adjustment>(), Ok(a));
        }
        assert_eq!("nonsense".parse::<Adjustment>(), Err(UnknownAdjustment));
        assert_eq!("".parse::<Adjustment>(), Err(UnknownAdjustment));
        assert_eq!(" all".parse::<Adjustment>(), Err(UnknownAdjustment));
    }
}
