use std::fmt;

use serde::de::{self, Deserializer};
use serde::{Deserialize, Serializer};
use subtle::ConstantTimeEq as _;
use zeroize::Zeroizing;

use crate::field_value::FieldValue;

/// A secret, such as the secret half of an API key pair.
///
/// It keeps four promises:
///
/// - [`Debug`](fmt::Debug) shows `Secret(********)`, and there is no
///   [`Display`](fmt::Display), so a secret does not end up in a log by
///   being formatted;
/// - its memory is cleared when it is dropped. That covers this value's own
///   memory only. A copy made outside it, by a decoder, an operating system
///   buffer or a store, is the concern of whoever holds that copy;
/// - two secrets compare in time that does not depend on their contents:
///   only their lengths can be told from how long a comparison takes;
/// - only a string reads as a secret, and the message this type writes for
///   anything else never quotes the value. A format may add context of its
///   own to that message: TOML's error shows the source line, which can hold
///   the secret, so log only the errors of a format that adds none, such as
///   JSON.
///
/// On the wire it is the plain string. It reads only from a format that
/// describes its own values, such as JSON or TOML. It has no `Serialize`, so
/// a type holding one cannot write it in clear by deriving: a field that must
/// write it names [`Secret::serialize_exposed`], and [`Secret::expose`] is the
/// one other way to read it.
///
/// # Examples
///
/// ```
/// use datamancer_provider::Secret;
///
/// let secret: Secret = serde_json::from_str(r#""s3cret""#)?;
/// assert_eq!(format!("{secret:?}"), "Secret(********)");
/// assert_eq!(secret.expose(), "s3cret");
/// assert_eq!(secret, Secret::new("s3cret".to_owned()));
///
/// let refused = serde_json::from_str::<Secret>("12345").unwrap_err();
/// assert!(!refused.to_string().contains("12345"));
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Clone)]
pub struct Secret(Zeroizing<String>);

impl Secret {
    /// Takes `text` as a secret.
    ///
    /// # Arguments
    ///
    /// * `text` - the secret; any text is one.
    #[must_use]
    pub fn new(text: String) -> Self {
        Self(Zeroizing::new(text))
    }

    pub(crate) fn from_zeroizing(text: Zeroizing<String>) -> Self {
        Self(text)
    }

    /// Writes the secret in clear, as the plain string the wire carries: the
    /// one way a secret is serialized, so each field that writes one says so.
    ///
    /// # Arguments
    ///
    /// * `secret` - the secret to write.
    /// * `serializer` - where to write it.
    ///
    /// # Errors
    ///
    /// Whatever `serializer` returns.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_provider::Secret;
    ///
    /// #[derive(serde::Serialize)]
    /// struct Login {
    ///     #[serde(serialize_with = "Secret::serialize_exposed")]
    ///     token: Secret,
    /// }
    ///
    /// let login = Login { token: Secret::new("s3cret".to_owned()) };
    /// assert_eq!(serde_json::to_string(&login)?, r#"{"token":"s3cret"}"#);
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    pub fn serialize_exposed<S: Serializer>(
        secret: &Self,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(secret.expose())
    }

    /// The secret itself. Never format, log or report what this returns.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl PartialEq for Secret {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_bytes().ct_eq(other.0.as_bytes()).into()
    }
}

impl Eq for Secret {}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(********)")
    }
}

impl<'de> Deserialize<'de> for Secret {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match FieldValue::deserialize(deserializer)? {
            FieldValue::Text(text) => Ok(Self::from_zeroizing(text)),
            _ => Err(de::Error::custom("a secret must be a string")),
        }
    }
}
