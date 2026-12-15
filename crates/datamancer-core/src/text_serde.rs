//! Serde through a type's text: it serializes as its [`Display`] and
//! deserializes through its [`FromStr`], so every wire and file spells it as
//! core does.
//!
//! [`Display`]: std::fmt::Display
//! [`FromStr`]: std::str::FromStr

/// Implement `Serialize` and `Deserialize` for `$ty` through its text; a
/// text `FromStr` refuses is an error naming `$what` and the text.
macro_rules! serde_as_text {
    ($ty:ty, $what:literal) => {
        impl serde::Serialize for $ty {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(self)
            }
        }

        impl<'de> serde::Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                // A visitor reads the borrowed text where the format lends it;
                // a `Cow<str>` would always allocate (serde never borrows it
                // without `#[serde(borrow)]`).
                struct TextVisitor;

                impl serde::de::Visitor<'_> for TextVisitor {
                    type Value = $ty;

                    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                        f.write_str(concat!($what, " text"))
                    }

                    fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<$ty, E> {
                        text.parse().map_err(|_| {
                            E::custom(format_args!(concat!("unknown ", $what, " `{}`"), text))
                        })
                    }
                }

                deserializer.deserialize_str(TextVisitor)
            }
        }
    };
}

pub(crate) use serde_as_text;
