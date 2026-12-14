use std::fmt;

use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize, Serializer};

/// The mode the whole stack runs in: with simulated money or with real
/// money.
///
/// On the wire it is `"paper"` or `"live"`. The set is closed: any other
/// value is refused, and there is no fallback variant. A third mode would be
/// a new version of the wire. A reader that must keep working across such a
/// change reads the value as a string and decides for itself what a mode it
/// does not know means.
///
/// # Examples
///
/// ```
/// use datamancer_provider::Mode;
///
/// let mode: Mode = serde_json::from_str(r#""live""#)?;
/// assert_eq!(mode, Mode::Live);
/// assert_eq!(serde_json::to_string(&Mode::Paper)?, r#""paper""#);
/// assert!(serde_json::from_str::<Mode>(r#""Live""#).is_err());
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Mode {
    /// Simulated money.
    Paper,
    /// Real money.
    Live,
}

impl Mode {
    const ALL: [Self; 2] = [Self::Paper, Self::Live];

    const NAMES: [&'static str; Self::ALL.len()] = {
        let mut names = [""; Self::ALL.len()];
        let mut at = 0;
        while at < names.len() {
            names[at] = Self::ALL[at].as_str();
            at += 1;
        }
        names
    };

    /// The mode's wire name, as [`Mode`] reads and writes it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Paper => "paper",
            Self::Live => "live",
        }
    }

    /// The mode a wire name names, or `None` for a name this build does not
    /// know: the inverse of [`as_str`](Self::as_str).
    fn from_wire(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|mode| mode.as_str() == name)
    }
}

/// Parses a wire name, the inverse of [`Mode::as_str`]: for a reader holding
/// a mode as a string (a daemon's switch) that acts on the modes it knows. A
/// name this build does not know is [`UnknownMode`], for the reader to decide
/// what it means.
///
/// # Examples
///
/// ```
/// use datamancer_provider::Mode;
///
/// assert_eq!("live".parse::<Mode>(), Ok(Mode::Live));
/// assert_eq!(Mode::Paper.as_str().parse::<Mode>(), Ok(Mode::Paper));
/// assert!("Live".parse::<Mode>().is_err());
/// assert!("margin".parse::<Mode>().is_err());
/// ```
impl std::str::FromStr for Mode {
    type Err = UnknownMode;

    fn from_str(name: &str) -> Result<Self, UnknownMode> {
        Self::from_wire(name).ok_or(UnknownMode)
    }
}

/// A name that is not a [`Mode`]'s wire name. It does not quote the name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct UnknownMode;

impl fmt::Display for UnknownMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("not a mode name")
    }
}

impl std::error::Error for UnknownMode {}

impl Serialize for Mode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Mode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_str(Names)
    }
}

struct Names;

impl de::Visitor<'_> for Names {
    type Value = Mode;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a mode name")
    }

    fn visit_str<E: de::Error>(self, name: &str) -> Result<Mode, E> {
        Mode::from_wire(name).ok_or_else(|| E::unknown_variant(name, &Mode::NAMES))
    }
}
