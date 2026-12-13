//! The wire a launcher and the daemon share, pinned value by value.

use datamancer_provider::{Mode, ProviderId};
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
