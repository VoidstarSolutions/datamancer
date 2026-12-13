//! The wire a launcher and the daemon share, pinned value by value.

use datamancer_provider::{Mode, ProviderId, Secret};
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
