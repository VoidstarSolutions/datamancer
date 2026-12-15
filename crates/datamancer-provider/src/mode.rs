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
            names[at] = Self::ALL[at].name();
            at += 1;
        }
        names
    };

    const fn name(self) -> &'static str {
        match self {
            Self::Paper => "paper",
            Self::Live => "live",
        }
    }
}

impl Serialize for Mode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.name())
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
        Mode::ALL
            .into_iter()
            .find(|mode| mode.name() == name)
            .ok_or_else(|| E::unknown_variant(name, &Mode::NAMES))
    }
}
