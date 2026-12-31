//! The wire a launcher and the daemon share, pinned value by value.

use datamancer_provider::{Mode, ProviderCredentials, ProviderId, Secret};
use serde::Deserialize;
use serde::de::value::{self, BytesDeserializer};

#[test]
fn provider_id_is_cores_type() {
    fn take(_: datamancer_core::ProviderId) {}
    let id: ProviderId = "alpaca".parse().expect("a well-formed id");
    assert_eq!(serde_json::to_string(&id).expect("json"), r#""alpaca""#);
    take(id);
    for bad in ["-acme", "Acme"] {
        assert!(bad.parse::<ProviderId>().is_err(), "{bad:?}");
    }
}

#[test]
fn mode_has_two_wire_names() {
    for (mode, text) in [(Mode::Paper, r#""paper""#), (Mode::Live, r#""live""#)] {
        assert_eq!(serde_json::to_string(&mode).expect("json"), text);
        assert_eq!(serde_json::from_str::<Mode>(text).expect("parse"), mode);
    }
    for bad in [r#""sandbox""#, r#""Live""#, "1"] {
        assert!(serde_json::from_str::<Mode>(bad).is_err(), "{bad}");
    }
}

fn secret(text: &str) -> Secret {
    Secret::new(text.to_owned())
}

#[test]
fn secret_is_a_plain_string_on_the_wire() {
    #[derive(serde::Serialize)]
    struct Written(#[serde(serialize_with = "Secret::serialize_exposed")] Secret);
    assert_eq!(
        serde_json::to_string(&Written(secret("s3cret"))).expect("json"),
        r#""s3cret""#
    );
    let read: Secret = serde_json::from_str(r#""s3cret""#).expect("parse");
    assert_eq!(read, secret("s3cret"));
    assert_eq!(read.expose(), "s3cret");
}

#[test]
fn secret_debug_never_shows_it() {
    assert!(!format!("{:?}", secret("s3cret")).contains("s3cret"));
}

#[test]
fn secrets_are_equal_only_when_every_byte_is() {
    assert_eq!(secret("abc"), secret("abc"));
    assert_ne!(secret("abc"), secret("abd"));
    assert_ne!(secret("abc"), secret("abcd"));
}

#[test]
fn a_secret_that_is_not_a_string_is_refused_without_quoting_it() {
    for json in [
        "42424242",
        "true",
        r#"{"k":"v-777"}"#,
        r#"["v-777"]"#,
        "-9.5",
    ] {
        let error = serde_json::from_str::<Secret>(json)
            .expect_err(json)
            .to_string();
        for leak in ["42424242", "v-777", "9.5"] {
            assert!(!error.contains(leak), "{json} -> {error}");
        }
    }
}

const PAIR: &str = r#"{"type":"api_key_pair","key_id":"AKID","secret":"s3cret"}"#;
const GATEWAY: &str = r#"{"type":"gateway","host":"127.0.0.1","port":4001,"client_id":7}"#;

fn pair() -> ProviderCredentials {
    ProviderCredentials::ApiKeyPair {
        key_id: "AKID".to_owned(),
        secret: secret("s3cret"),
    }
}

fn gateway() -> ProviderCredentials {
    ProviderCredentials::Gateway {
        host: "127.0.0.1".to_owned(),
        port: 4001,
        client_id: 7,
    }
}

fn read(json: &str) -> serde_json::Result<ProviderCredentials> {
    serde_json::from_str(json)
}

#[test]
fn credentials_match_the_wire() {
    for (value, json) in [(pair(), PAIR), (gateway(), GATEWAY)] {
        assert_eq!(serde_json::to_string(&value).expect("json"), json);
        assert_eq!(read(json).expect(json), value);
    }
}

const SINGLE: &str = r#"{"type":"api_key","key":"db-s3cret"}"#;

fn single() -> ProviderCredentials {
    ProviderCredentials::ApiKey {
        key: secret("db-s3cret"),
    }
}

#[test]
fn an_api_key_matches_the_wire() {
    assert_eq!(read(SINGLE).expect(SINGLE), single());
    assert_eq!(serde_json::to_string(&single()).expect("json"), SINGLE);
    assert_eq!(single().key_id(), None);
}

#[test]
fn an_api_key_reads_whatever_surrounds_it() {
    for json in [
        r#"{"key":"db-s3cret","type":"api_key"}"#,
        r#"{"type":"api_key","key":"db-s3cret","added_later":{"a":[1]}}"#,
        r#"{"type":"api_key","secret":7,"key_id":null,"port":"x","key":"db-s3cret"}"#,
        r#"{"secret":"other","key":"db-s3cret","type":"api_key"}"#,
    ] {
        assert_eq!(read(json).expect(json), single());
    }
}

#[test]
fn a_foreign_key_after_type_is_skipped() {
    for (base, own) in [(PAIR, pair()), (GATEWAY, gateway())] {
        let json = format!(r#"{},"key":7}}"#, base.trim_end_matches('}'));
        assert_eq!(read(&json).map_err(|e| e.to_string()), Ok(own), "{json}");
    }
}

#[test]
fn a_bad_api_key_is_refused_without_quoting_it() {
    for json in [
        r#"{"type":"api_key"}"#,
        r#"{"type":"api_key","key":8675309}"#,
        r#"{"type":"api_key","key":null}"#,
        r#"{"type":"api_key","key":["db-s3cret"]}"#,
        r#"{"type":"api_key","key":"db-s3cret","key":"db-s3cret"}"#,
        r#"{"type":"api_key","secret":"db-s3cret"}"#,
        r#"{"type":"api_key_pair","key_id":"AK","key":"db-s3cret"}"#,
    ] {
        let error = read(json).expect_err(json);
        let told = format!("{error}\n{error:?}");
        assert!(
            !told.contains("s3cret") && !told.contains("8675309"),
            "{json} -> {told}"
        );
    }
}

#[test]
fn an_api_key_debug_shows_nothing_of_it() {
    let shown = format!("{0:?}\n{0:#?}", single());
    for part in ["db-", "s3cret"] {
        assert!(!shown.contains(part), "{shown}");
    }
}

#[test]
fn key_id_is_readable() {
    assert_eq!(pair().key_id(), Some("AKID"));
    assert_eq!(gateway().key_id(), None);
}

#[test]
fn fields_read_in_any_order() {
    let json = r#"{"secret":"s3cret","key_id":"AKID","type":"api_key_pair"}"#;
    assert_eq!(read(json).expect(json), pair());
}

#[test]
fn unknown_fields_are_ignored_whatever_they_hold() {
    let extras = [
        r#""later":null"#,
        r#""later":{"a":[{"b":{"c":[1,2,{"d":true}]}}]}"#,
        r#""later":184467440737095516160"#,
        r#""port":"x""#,
    ];
    for extra in extras {
        for json in [
            format!(r#"{{{extra},"type":"api_key_pair","key_id":"AKID","secret":"s3cret"}}"#),
            format!(r#"{{"type":"api_key_pair","key_id":"AKID","secret":"s3cret",{extra}}}"#),
        ] {
            assert_eq!(read(&json).expect(&json), pair());
        }
    }
}

#[test]
fn a_needed_field_given_twice_is_refused() {
    assert!(read(r#"{"type":"api_key_pair","key_id":"AKID","secret":"a","secret":"b"}"#).is_err());
    let json = r#"{"type":"api_key_pair","key_id":"AKID","secret":"s3cret","later":1,"later":2}"#;
    assert_eq!(read(json).expect(json), pair());
}

#[test]
fn gateway_numbers_out_of_range_are_refused() {
    for json in [
        r#"{"type":"gateway","host":"h","port":65536,"client_id":7}"#,
        r#"{"type":"gateway","host":"h","port":4001,"client_id":-1}"#,
    ] {
        assert!(read(json).is_err(), "{json}");
    }
}

#[test]
fn a_malformed_secret_is_refused_without_quoting_it() {
    for value in ["42424242", r#"{"v":"v-777"}"#, r#"["v-777"]"#, "true"] {
        let json = format!(r#"{{"type":"api_key_pair","key_id":"AKID","secret":{value}}}"#);
        let error = read(&json).expect_err(&json).to_string();
        assert!(
            !error.contains("42424242") && !error.contains("v-777"),
            "{json} -> {error}"
        );
    }
}

#[test]
fn credentials_that_are_not_an_object_are_refused_without_quoting_them() {
    for json in [r#""s3cret""#, "[1]", "7"] {
        let error = read(json).expect_err(json).to_string();
        assert!(
            !error.contains("s3cret") && !error.contains('7'),
            "{json} -> {error}"
        );
    }
}

#[test]
fn missing_or_unknown_type_is_refused() {
    let error = read(r#"{"key_id":"AKID","secret":"s3cret"}"#)
        .expect_err("no type")
        .to_string();
    assert!(error.contains("type"), "{error}");
    assert!(read(r#"{"type":"oauth","key_id":"AKID","secret":"s3cret"}"#).is_err());
}

#[test]
fn an_unknown_type_is_refused_without_quoting_it() {
    let error = read(r#"{"type":"v-777-refused"}"#)
        .expect_err("unknown type")
        .to_string();
    assert!(!error.contains("v-777"), "{error}");
}

#[test]
fn another_variants_field_after_type_is_skipped_whatever_it_holds() {
    for (base, extra, shape) in [
        (PAIR, r#""host":"\ud800""#, pair()),
        (PAIR, r#""port":1e400"#, pair()),
        (GATEWAY, r#""secret":"\ud800""#, gateway()),
    ] {
        let json = format!("{},{extra}}}", base.trim_end_matches('}'));
        assert_eq!(read(&json).map_err(|e| e.to_string()), Ok(shape), "{json}");
    }
}

#[test]
fn mode_reads_only_from_a_string() {
    for json in [r#"{"live":null}"#, r#"{"paper":null}"#, r#"["live"]"#] {
        let read = serde_json::from_str::<Mode>(json);
        assert!(read.is_err(), "{json} read as {read:?}");
    }
}

#[test]
fn a_mode_given_as_bytes_is_refused() {
    let read = Mode::deserialize(BytesDeserializer::<value::Error>::new(b"live"));
    assert!(read.is_err(), "bytes read as {read:?}");
}

/// Reads a pair whose first field is a foreign `host` that `host_value` writes.
fn read_pair_after_foreign_host(
    host_value: impl FnOnce(&mut Vec<u8>),
) -> Result<ProviderCredentials, String> {
    let mut buf = Vec::new();
    rmp::encode::write_map_len(&mut buf, 4).unwrap();
    rmp::encode::write_str(&mut buf, "host").unwrap();
    host_value(&mut buf);
    for text in ["type", "api_key_pair", "key_id", "AKID", "secret", "s3cret"] {
        rmp::encode::write_str(&mut buf, text).unwrap();
    }
    rmp_serde::from_slice::<ProviderCredentials>(&buf).map_err(|e| e.to_string())
}

#[test]
fn a_foreign_field_holding_bytes_before_type_is_dropped() {
    let read = read_pair_after_foreign_host(|buf| rmp::encode::write_bin(buf, b"xx").unwrap());
    assert_eq!(read, Ok(pair()));
}

#[test]
fn a_foreign_field_holding_an_extension_before_type_is_dropped() {
    let read = read_pair_after_foreign_host(|buf| {
        rmp::encode::write_ext_meta(buf, 2, 5).unwrap();
        buf.extend_from_slice(b"xx");
    });
    assert_eq!(read, Ok(pair()));
}

/// The JSON an earlier build stored and sent, written as a serde derive
/// writes a tagged struct: `type` first, then the fields in order, each
/// value as `serde_json` writes it. Stored keys read as before.
#[test]
fn writes_and_reads_the_json_earlier_builds_wrote() {
    let text = "A\"\\\u{0}\u{2028}\u{1f600}z";
    let q = serde_json::to_string(text).expect("a string writes");
    let pairs = [
        (
            format!(r#"{{"type":"api_key_pair","key_id":{q},"secret":{q}}}"#),
            ProviderCredentials::ApiKeyPair {
                key_id: text.to_owned(),
                secret: secret(text),
            },
        ),
        (
            format!(
                r#"{{"type":"gateway","host":{q},"port":{},"client_id":{}}}"#,
                u16::MAX,
                u32::MAX
            ),
            ProviderCredentials::Gateway {
                host: text.to_owned(),
                port: u16::MAX,
                client_id: u32::MAX,
            },
        ),
    ];
    for (earlier, ours) in pairs {
        assert_eq!(
            serde_json::to_string(&ours).expect("this crate writes"),
            earlier
        );
        assert_eq!(read(&earlier).expect("this crate reads it"), ours);
    }
}

#[test]
fn a_field_name_that_is_not_a_string_is_refused_without_quoting_it() {
    let keys: [fn(&mut Vec<u8>); 3] = [
        |buf| rmp::encode::write_u64(buf, 42_424_242).unwrap(),
        |buf| rmp::encode::write_f64(buf, -9.5).unwrap(),
        |buf| rmp::encode::write_bool(buf, true).unwrap(),
    ];
    for key in keys {
        let mut buf = Vec::new();
        rmp::encode::write_map_len(&mut buf, 1).unwrap();
        key(&mut buf);
        rmp::encode::write_str(&mut buf, "x").unwrap();
        let error = rmp_serde::from_slice::<ProviderCredentials>(&buf)
            .expect_err("a non-string name")
            .to_string();
        for leak in ["42424242", "9.5", "true"] {
            assert!(!error.contains(leak), "{error}");
        }
    }
}

/// A pair whose `secret` a format hands over as a char.
struct CharSecret {
    at: usize,
}

impl<'de> serde::de::MapAccess<'de> for CharSecret {
    type Error = value::Error;

    fn next_key_seed<K: serde::de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, value::Error> {
        let Some(name) = ["type", "key_id", "secret"].get(self.at) else {
            return Ok(None);
        };
        seed.deserialize(value::StrDeserializer::new(name))
            .map(Some)
    }

    fn next_value_seed<V: serde::de::DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, value::Error> {
        let field = self.at;
        self.at += 1;
        match ["api_key_pair", "AKID"].get(field) {
            Some(text) => seed.deserialize(value::StrDeserializer::new(text)),
            None => seed.deserialize(value::CharDeserializer::new('x')),
        }
    }
}

#[test]
fn a_secret_given_as_a_char_is_refused_in_credentials_as_alone() {
    assert!(Secret::deserialize(value::CharDeserializer::<value::Error>::new('x')).is_err());
    let read =
        ProviderCredentials::deserialize(value::MapAccessDeserializer::new(CharSecret { at: 0 }));
    assert!(read.is_err(), "a char read as the secret: {read:?}");
}

#[test]
fn credentials_round_trip_through_toml() {
    for credentials in [pair(), single(), gateway()] {
        let text = toml::to_string(&credentials).unwrap();
        assert_eq!(
            toml::from_str::<ProviderCredentials>(&text).unwrap(),
            credentials
        );
    }
}

#[test]
fn an_unknown_toml_field_is_skipped_whatever_it_holds() {
    let text = "type = \"api_key_pair\"\nkey_id = \"AKID\"\nsecret = \"s3cret\"\n\
                later = 1979-05-27T07:32:00Z\n[nested]\ndeep = [[1], [2]]\n";
    assert_eq!(toml::from_str::<ProviderCredentials>(text).unwrap(), pair());
}

#[test]
fn a_toml_secret_that_is_not_a_string_is_refused_without_quoting_it() {
    let table: toml::Table =
        toml::from_str("type = \"api_key_pair\"\nkey_id = \"AKID\"\nsecret = 987654321\n").unwrap();
    let alone = table["secret"]
        .clone()
        .try_into::<Secret>()
        .unwrap_err()
        .to_string();
    assert!(!alone.contains("987654321"), "{alone}");
    let refused = toml::Value::Table(table)
        .try_into::<ProviderCredentials>()
        .unwrap_err()
        .to_string();
    assert!(!refused.contains("987654321"), "{refused}");
}

#[test]
fn mode_reads_from_a_toml_string_only() {
    #[derive(Deserialize)]
    struct Doc {
        mode: Mode,
    }
    assert_eq!(
        toml::from_str::<Doc>("mode = \"live\"").unwrap().mode,
        Mode::Live
    );
    assert!(toml::from_str::<Doc>("mode = { live = {} }").is_err());
}

#[test]
fn a_mode_names_itself_as_on_the_wire() {
    for mode in [Mode::Paper, Mode::Live] {
        assert_eq!(
            serde_json::to_string(&mode).unwrap(),
            format!("\"{}\"", mode.as_str())
        );
    }
}
