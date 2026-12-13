use std::fmt;

use serde::Deserialize;
use serde::de::{self, Deserializer, EnumAccess, IgnoredAny, MapAccess, SeqAccess, Visitor};
use zeroize::Zeroizing;

pub(crate) enum FieldValue {
    Text(Zeroizing<String>),
    Whole(u64),
    OutsideU64,
    Other,
}

impl<'de> Deserialize<'de> for FieldValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Values;
        impl<'de> Visitor<'de> for Values {
            type Value = FieldValue;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a field value")
            }
            fn visit_str<E: de::Error>(self, text: &str) -> Result<FieldValue, E> {
                Ok(FieldValue::Text(Zeroizing::new(text.to_owned())))
            }
            fn visit_string<E: de::Error>(self, text: String) -> Result<FieldValue, E> {
                Ok(FieldValue::Text(Zeroizing::new(text)))
            }
            fn visit_u64<E: de::Error>(self, number: u64) -> Result<FieldValue, E> {
                Ok(FieldValue::Whole(number))
            }
            fn visit_i64<E: de::Error>(self, number: i64) -> Result<FieldValue, E> {
                Ok(u64::try_from(number).map_or(FieldValue::OutsideU64, FieldValue::Whole))
            }
            fn visit_u128<E: de::Error>(self, number: u128) -> Result<FieldValue, E> {
                Ok(u64::try_from(number).map_or(FieldValue::OutsideU64, FieldValue::Whole))
            }
            fn visit_i128<E: de::Error>(self, number: i128) -> Result<FieldValue, E> {
                Ok(u64::try_from(number).map_or(FieldValue::OutsideU64, FieldValue::Whole))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<FieldValue, E> {
                Ok(FieldValue::Other)
            }
            fn visit_bytes<E: de::Error>(self, _: &[u8]) -> Result<FieldValue, E> {
                Ok(FieldValue::Other)
            }
            fn visit_char<E: de::Error>(self, _: char) -> Result<FieldValue, E> {
                Ok(FieldValue::Other)
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<FieldValue, E> {
                Ok(FieldValue::Other)
            }
            fn visit_unit<E: de::Error>(self) -> Result<FieldValue, E> {
                Ok(FieldValue::Other)
            }
            fn visit_none<E: de::Error>(self) -> Result<FieldValue, E> {
                Ok(FieldValue::Other)
            }
            fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<FieldValue, A::Error> {
                IgnoredAny.visit_seq(seq).map(|_| FieldValue::Other)
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<FieldValue, A::Error> {
                IgnoredAny.visit_map(map).map(|_| FieldValue::Other)
            }
            fn visit_some<D: Deserializer<'de>>(self, value: D) -> Result<FieldValue, D::Error> {
                IgnoredAny.visit_some(value).map(|_| FieldValue::Other)
            }
            fn visit_newtype_struct<D: Deserializer<'de>>(
                self,
                value: D,
            ) -> Result<FieldValue, D::Error> {
                IgnoredAny
                    .visit_newtype_struct(value)
                    .map(|_| FieldValue::Other)
            }
            fn visit_enum<A: EnumAccess<'de>>(self, value: A) -> Result<FieldValue, A::Error> {
                IgnoredAny.visit_enum(value).map(|_| FieldValue::Other)
            }
        }
        deserializer.deserialize_any(Values)
    }
}
