use std::fmt;

use serde::de::{self, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::ser::SerializeStruct as _;
use serde::{Deserialize, Serialize, Serializer};
use zeroize::Zeroizing;

use crate::Secret;
use crate::field_value::FieldValue;

/// One provider's credentials, tagged by their shape.
///
/// On the wire, with `type` written first:
///
/// ```
/// use datamancer_provider::ProviderCredentials;
///
/// for wire in [
///     r#"{"type":"api_key_pair","key_id":"AKID","secret":"s3cret"}"#,
///     r#"{"type":"api_key","key":"db-s3cret"}"#,
///     r#"{"type":"gateway","host":"127.0.0.1","port":4001,"client_id":7}"#,
/// ] {
///     let read: ProviderCredentials = serde_json::from_str(wire)?;
///     assert_eq!(serde_json::to_string(&read)?, wire);
/// }
/// # Ok::<(), serde_json::Error>(())
/// ```
///
/// # Reading
///
/// A writer sends `type` first. A reader takes the fields in any order and
/// skips fields it does not know, so a newer launcher can add fields without
/// breaking an older daemon. Each field the variant needs must be there once
/// and of its kind, and a number must fit its type. No message this type
/// writes quotes a value it refused, and [`Debug`](fmt::Debug) redacts a
/// secret through [`Secret`]'s own `Debug`, but serializing credentials
/// writes it in clear, as the wire needs.
///
/// # Format limits
///
/// These follow from what a format can hand over, not from the wire:
///
/// - a field of another variant is skipped whatever it holds once `type`
///   has been read; one that comes before `type` is read before it can be
///   known to be foreign, so it must be a value the format can decode;
/// - a value a format hands over as an enum variant cannot be skipped and
///   fails the parse; JSON, TOML and `MessagePack` hand over none;
/// - a field's name must decode as a string, so a name that does not (a lone
///   surrogate escape) fails the parse wherever it comes;
/// - credentials read only from a format that describes its own values, such
///   as JSON or TOML, and only as named fields: a format's array form of a
///   struct is refused;
/// - a format may add context of its own to an error message; see
///   [`Secret`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderCredentials {
    /// A key id and its secret.
    ApiKeyPair {
        /// The key's public name, which is not secret.
        key_id: String,
        /// The key's secret.
        secret: Secret,
    },
    /// A local companion process's endpoint, which holds no secret.
    Gateway {
        /// The companion's host.
        host: String,
        /// The companion's port.
        port: u16,
        /// The client id to connect as.
        client_id: u32,
    },
    /// One key, all of it secret, so it has no public name.
    ApiKey {
        /// The key.
        key: Secret,
    },
}

impl ProviderCredentials {
    /// The key's public name, for credentials that have one.
    #[must_use]
    pub fn key_id(&self) -> Option<&str> {
        match self {
            Self::ApiKeyPair { key_id, .. } => Some(key_id),
            Self::ApiKey { .. } | Self::Gateway { .. } => None,
        }
    }
}

impl Serialize for ProviderCredentials {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::ApiKeyPair { key_id, secret } => {
                let mut out = serializer.serialize_struct("ProviderCredentials", 3)?;
                out.serialize_field(Field::Type.name(), Shape::ApiKeyPair.name())?;
                out.serialize_field(Field::KeyId.name(), key_id)?;
                out.serialize_field(Field::Secret.name(), secret.expose())?;
                out.end()
            }
            Self::ApiKey { key } => {
                let mut out = serializer.serialize_struct("ProviderCredentials", 2)?;
                out.serialize_field(Field::Type.name(), Shape::ApiKey.name())?;
                out.serialize_field(Field::Key.name(), key.expose())?;
                out.end()
            }
            Self::Gateway {
                host,
                port,
                client_id,
            } => {
                let mut out = serializer.serialize_struct("ProviderCredentials", 4)?;
                out.serialize_field(Field::Type.name(), Shape::Gateway.name())?;
                out.serialize_field(Field::Host.name(), host)?;
                out.serialize_field(Field::Port.name(), port)?;
                out.serialize_field(Field::ClientId.name(), client_id)?;
                out.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for ProviderCredentials {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Fields)
    }
}

#[derive(Clone, Copy)]
enum Field {
    Type,
    KeyId,
    Secret,
    Key,
    Host,
    Port,
    ClientId,
}

impl Field {
    const ALL: [Self; 7] = [
        Self::Type,
        Self::KeyId,
        Self::Secret,
        Self::Key,
        Self::Host,
        Self::Port,
        Self::ClientId,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::Type => "type",
            Self::KeyId => "key_id",
            Self::Secret => "secret",
            Self::Key => "key",
            Self::Host => "host",
            Self::Port => "port",
            Self::ClientId => "client_id",
        }
    }

    fn shape(self) -> Option<Shape> {
        match self {
            Self::KeyId | Self::Secret => Some(Shape::ApiKeyPair),
            Self::Key => Some(Shape::ApiKey),
            Self::Host | Self::Port | Self::ClientId => Some(Shape::Gateway),
            Self::Type => None,
        }
    }
}

enum Name {
    Known(Field),
    Unknown,
}

fn not_a_name<E: de::Error>() -> E {
    E::custom("a field name must be a string")
}

impl<'de> Deserialize<'de> for Name {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Names;
        impl Visitor<'_> for Names {
            type Value = Name;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a field name")
            }
            refuse!(
                not_a_name;
                visit_bool(bool),
                visit_i64(i64),
                visit_u64(u64),
                visit_i128(i128),
                visit_u128(u128),
                visit_f64(f64),
            );
            fn visit_str<E: de::Error>(self, name: &str) -> Result<Name, E> {
                Ok(Field::ALL
                    .into_iter()
                    .find(|field| field.name() == name)
                    .map_or(Name::Unknown, Name::Known))
            }
        }
        deserializer.deserialize_identifier(Names)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Shape {
    ApiKeyPair,
    ApiKey,
    Gateway,
}

impl Shape {
    const ALL: [Self; 3] = [Self::ApiKeyPair, Self::ApiKey, Self::Gateway];

    const fn name(self) -> &'static str {
        match self {
            Self::ApiKeyPair => "api_key_pair",
            Self::ApiKey => "api_key",
            Self::Gateway => "gateway",
        }
    }

    fn named(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|shape| shape.name() == name)
    }
}

#[derive(Default)]
enum Slot {
    #[default]
    Empty,
    Once(FieldValue),
    Twice,
}

impl Slot {
    fn put(&mut self, value: FieldValue) {
        *self = match self {
            Self::Empty => Self::Once(value),
            _ => Self::Twice,
        };
    }

    fn text<E: de::Error>(self, field: Field) -> Result<Zeroizing<String>, E> {
        let name = field.name();
        match self.take(field)? {
            FieldValue::Text(text) => Ok(text),
            _ => Err(E::custom(format_args!("`{name}` must be a string"))),
        }
    }

    fn number<T: TryFrom<u64>, E: de::Error>(self, field: Field) -> Result<T, E> {
        let name = field.name();
        let number = match self.take(field)? {
            FieldValue::Whole(number) => T::try_from(number).ok(),
            FieldValue::OutsideU64 => None,
            _ => return Err(E::custom(format_args!("`{name}` must be a whole number"))),
        };
        number.ok_or_else(|| E::custom(format_args!("`{name}` is out of range")))
    }

    fn take<E: de::Error>(self, field: Field) -> Result<FieldValue, E> {
        match self {
            Self::Empty => Err(E::missing_field(field.name())),
            Self::Once(value) => Ok(value),
            Self::Twice => Err(E::duplicate_field(field.name())),
        }
    }
}

fn plain(mut text: Zeroizing<String>) -> String {
    std::mem::take(&mut *text)
}

struct Fields;

fn not_an_object<E: de::Error>() -> E {
    E::custom("credentials must be an object of fields")
}

impl<'de> Visitor<'de> for Fields {
    type Value = ProviderCredentials;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("credentials as an object of fields")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let (mut tag, mut key_id, mut secret) = (Slot::default(), Slot::default(), Slot::default());
        let mut key = Slot::default();
        let (mut host, mut port, mut client_id) =
            (Slot::default(), Slot::default(), Slot::default());
        let mut known_shape = None;
        while let Some(name) = map.next_key::<Name>()? {
            let foreign = matches!(name, Name::Known(field)
                if field.shape().is_some_and(|own| known_shape.is_some_and(|known| known != own)));
            let slot = match name {
                _ if foreign => None,
                Name::Known(Field::Type) => {
                    tag.put(map.next_value::<FieldValue>()?);
                    known_shape = match &tag {
                        Slot::Once(FieldValue::Text(text)) => Shape::named(text),
                        _ => None,
                    };
                    continue;
                }
                Name::Known(Field::KeyId) => Some(&mut key_id),
                Name::Known(Field::Secret) => Some(&mut secret),
                Name::Known(Field::Key) => Some(&mut key),
                Name::Known(Field::Host) => Some(&mut host),
                Name::Known(Field::Port) => Some(&mut port),
                Name::Known(Field::ClientId) => Some(&mut client_id),
                Name::Unknown => None,
            };
            match slot {
                Some(slot) => slot.put(map.next_value::<FieldValue>()?),
                None => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        match Shape::named(&tag.text(Field::Type)?) {
            Some(Shape::ApiKeyPair) => Ok(ProviderCredentials::ApiKeyPair {
                key_id: plain(key_id.text(Field::KeyId)?),
                secret: Secret::from_zeroizing(secret.text(Field::Secret)?),
            }),
            Some(Shape::ApiKey) => Ok(ProviderCredentials::ApiKey {
                key: Secret::from_zeroizing(key.text(Field::Key)?),
            }),
            Some(Shape::Gateway) => Ok(ProviderCredentials::Gateway {
                host: plain(host.text(Field::Host)?),
                port: port.number(Field::Port)?,
                client_id: client_id.number(Field::ClientId)?,
            }),
            None => Err(de::Error::custom(
                "`type` names no credential shape this reader knows",
            )),
        }
    }

    refuse!(
        not_an_object;
        visit_bool(bool),
        visit_i64(i64),
        visit_u64(u64),
        visit_i128(i128),
        visit_u128(u128),
        visit_f64(f64),
        visit_char(char),
        visit_str(&str),
        visit_bytes(&[u8]),
    );

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Err(not_an_object())
    }

    fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
        Err(not_an_object())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, _: A) -> Result<Self::Value, A::Error> {
        Err(not_an_object())
    }
}
