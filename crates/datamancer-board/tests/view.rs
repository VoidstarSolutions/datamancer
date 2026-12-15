use std::fs;

use datamancer_board::{
    BrokerageFilter, ColumnSpec, Filter, FilterOp, SortKey, VIEW_FILE_VERSION, View, ViewError,
    ViewFile, load, save, symbol_change,
};
use datamancer_core::{AssetClass, Instrument, ProviderId};

fn inst(symbol: &str) -> Instrument {
    Instrument::new(
        ProviderId::from_static("alpaca"),
        AssetClass::Equity,
        symbol,
    )
}

fn sample() -> ViewFile {
    ViewFile {
        active: Some("watch".to_owned()),
        views: vec![
            View {
                name: "watch".to_owned(),
                columns: vec![
                    ColumnSpec {
                        id: "symbol".to_owned(),
                        visible: true,
                        width: Some(120),
                    },
                    ColumnSpec {
                        id: "last".to_owned(),
                        visible: false,
                        width: None,
                    },
                ],
                sort: vec![SortKey {
                    column: "symbol".to_owned(),
                    descending: true,
                }],
                filters: vec![Filter {
                    column: "last".to_owned(),
                    op: FilterOp::Gte,
                    value: "10".to_owned(),
                }],
                brokerages: BrokerageFilter::Only(vec!["alpaca".to_owned()]),
                symbols: vec![inst("AAPL"), inst("MSFT")],
            },
            View {
                name: "empty".to_owned(),
                columns: vec![],
                sort: vec![],
                filters: vec![],
                brokerages: BrokerageFilter::All,
                symbols: vec![],
            },
        ],
    }
}

#[test]
fn save_then_load_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    let file = sample();
    save(&path, &file).unwrap();
    assert_eq!(load(&path).unwrap(), file);
}

#[test]
fn save_writes_the_current_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    save(&path, &sample()).unwrap();
    let written: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(written["version"], serde_json::json!(VIEW_FILE_VERSION));
    assert_eq!(written["active"], "watch");
    assert_eq!(written["views"].as_array().unwrap().len(), 2);
}

#[test]
fn a_file_with_the_version_at_the_top_level_loads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    let bytes = br#"{
  "version": 1,
  "active": "watch",
  "views": [
    {
      "name": "watch",
      "columns": [{"id": "symbol", "visible": true, "width": 120}],
      "sort": [{"column": "symbol", "descending": false}],
      "filters": [{"column": "last", "op": "gte", "value": "10"}],
      "brokerages": "all",
      "symbols": []
    }
  ]
}"#;
    fs::write(&path, bytes).unwrap();
    let file = load(&path).unwrap();
    assert_eq!(file.active.as_deref(), Some("watch"));
    assert_eq!(file.views.len(), 1);
    assert_eq!(file.views[0].columns[0].width, Some(120));
    assert_eq!(file.views[0].filters[0].op, FilterOp::Gte);
    assert_eq!(file.views[0].brokerages, BrokerageFilter::All);
}
#[test]
fn load_missing_path_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    let file = load(&dir.path().join("none.json")).unwrap();
    assert!(file.views.is_empty());
    assert_eq!(file.active, None);
}

#[test]
fn load_newer_version_is_refused_and_file_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    let bytes = br#"{"version": 2, "active": null, "views": [{"future": true}]}"#;
    fs::write(&path, bytes).unwrap();
    let err = load(&path).unwrap_err();
    assert!(matches!(err, ViewError::NewerVersion { found: 2, .. }));
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn load_garbage_is_parse_error_and_file_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    fs::write(&path, b"not json").unwrap();
    let err = load(&path).unwrap_err();
    assert!(matches!(err, ViewError::Parse { .. }));
    assert_eq!(fs::read(&path).unwrap(), b"not json");
}

#[test]
fn unknown_view_field_is_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    save(&path, &sample()).unwrap();
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    value["views"][0]["somethingNew"] = serde_json::json!(42);
    value["somethingNewAtTheTop"] = serde_json::json!(true);
    fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
    assert_eq!(load(&path).unwrap(), sample());
}

#[test]
fn save_over_existing_leaves_no_temporary_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    save(&path, &sample()).unwrap();
    let mut changed = sample();
    changed.active = None;
    save(&path, &changed).unwrap();
    assert_eq!(load(&path).unwrap(), changed);
    let names: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, vec![std::ffi::OsString::from("views.json")]);
}

#[test]
fn save_into_missing_directory_is_io_error_with_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("absent").join("views.json");
    let err = save(&path, &sample()).unwrap_err();
    match err {
        ViewError::Io { path: p, .. } => assert_eq!(p, path),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn symbol_change_subscribes_new_and_unsubscribes_dropped() {
    let change = symbol_change(&[inst("A"), inst("B")], &[inst("B"), inst("C")]);
    assert_eq!(change.subscribe, vec![inst("C")]);
    assert_eq!(change.unsubscribe, vec![inst("A")]);
}

#[test]
fn symbol_change_counts_duplicates_once() {
    let change = symbol_change(&[], &[inst("A"), inst("A")]);
    assert_eq!(change.subscribe, vec![inst("A")]);
    assert!(change.unsubscribe.is_empty());
}

#[test]
fn symbol_change_equal_lists_is_empty() {
    let list = [inst("A"), inst("B")];
    let change = symbol_change(&list, &list);
    assert!(change.subscribe.is_empty());
    assert!(change.unsubscribe.is_empty());
}

#[test]
fn a_missing_or_non_numeric_version_is_a_parse_error_and_file_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    for bytes in [
        &br#"{"active": null, "views": []}"#[..],
        &br#"{"version": "x", "active": null, "views": []}"#[..],
    ] {
        fs::write(&path, bytes).unwrap();
        let err = load(&path).unwrap_err();
        assert!(matches!(err, ViewError::Parse { .. }), "{err:?}");
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
}

#[test]
fn save_to_a_path_without_a_file_name_is_refused_and_touches_no_other_file() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("sub")).unwrap();
    let bystander = dir.path().join(".tmp");
    fs::write(&bystander, b"precious").unwrap();

    let target = dir.path().join("sub").join("..");
    let err = save(&target, &sample()).unwrap_err();
    match err {
        ViewError::Io { path, source } => {
            assert_eq!(path, target);
            assert_eq!(source.kind(), std::io::ErrorKind::InvalidInput);
        }
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(fs::read(&bystander).unwrap(), b"precious");
}

/// Loads `bytes` as a view file and returns the error, checking the file is
/// left exactly as written.
fn load_err_leaving_file_untouched(bytes: &[u8]) -> ViewError {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    fs::write(&path, bytes).unwrap();
    let err = load(&path).unwrap_err();
    assert_eq!(fs::read(&path).unwrap(), bytes);
    err
}

fn assert_parse_error_and_untouched(bytes: &[u8]) {
    let err = load_err_leaving_file_untouched(bytes);
    assert!(
        matches!(err, ViewError::Parse { .. }),
        "{}: {err:?}",
        String::from_utf8_lossy(&bytes[..bytes.len().min(60)])
    );
}

fn assert_newer_and_untouched(bytes: &[u8], expected: u64) {
    let err = load_err_leaving_file_untouched(bytes);
    assert!(
        matches!(err, ViewError::NewerVersion { found, .. } if found == expected),
        "{err:?}"
    );
}

#[test]
fn a_version_above_supported_is_newer_version_and_file_untouched() {
    for (bytes, expected) in [
        (&br#"{"version": 2, "views": "anything"}"#[..], 2),
        (
            &br#"{"version": 4294967295, "views": "anything"}"#[..],
            4_294_967_295,
        ),
        (
            &br#"{"version": 4294967296, "views": "anything"}"#[..],
            4_294_967_296,
        ),
        (
            &br#"{"version": 18446744073709551615, "views": "anything"}"#[..],
            u64::MAX,
        ),
    ] {
        assert_newer_and_untouched(bytes, expected);
    }
}

#[test]
fn a_version_that_is_not_a_u64_integer_is_a_parse_error_and_file_untouched() {
    let huge = format!(r#"{{"version": {}, "views": "anything"}}"#, "9".repeat(400));
    let cases: [&[u8]; 12] = [
        br#"{"version": 2.0, "views": "anything"}"#,
        br#"{"version": 2.5, "views": "anything"}"#,
        br#"{"version": 1.5, "active": null, "views": []}"#,
        br#"{"version": 1.99999999999999999999, "views": "anything"}"#,
        br#"{"version": 2.99999999999999999999, "views": "anything"}"#,
        br#"{"version": 2e400, "views": "anything"}"#,
        br#"{"version": 2e3, "views": "anything"}"#,
        br#"{"version": 18446744073709551616, "views": "anything"}"#,
        br#"{"version": -1, "active": null, "views": []}"#,
        br#"{"version": "x", "active": null, "views": []}"#,
        br#"{"version": [2], "active": null, "views": []}"#,
        br#"{"active": null, "views": []}"#,
    ];
    for bytes in cases {
        assert_parse_error_and_untouched(bytes);
    }
    assert_parse_error_and_untouched(huge.as_bytes());
}

#[test]
fn a_top_level_that_is_not_an_object_is_a_parse_error_and_file_untouched() {
    let cases: [&[u8]; 6] = [
        b"[99, null, []]",
        b"[1, null, []]",
        br#""views""#,
        b"7",
        b"null",
        b"true",
    ];
    for bytes in cases {
        assert_parse_error_and_untouched(bytes);
    }
}
