use std::ffi::OsString;
use std::fs;
use std::path::Path;
use std::thread;

use datamancer_board::{
    ColumnSpec, Filter, FilterOp, InvalidReason, ProviderFilter, SortKey, VIEW_FILE_VERSION, View,
    ViewError, ViewFile,
};
use datamancer_core::{Instrument, ProviderId};

fn inst(symbol: &'static str) -> Instrument {
    Instrument::from_static(ProviderId::from_static("alpaca"), symbol)
}

/// The names of everything in `dir`.
fn names_in(dir: &Path) -> Vec<OsString> {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect()
}

fn sample() -> ViewFile {
    let mut watch = View::new("watch");
    watch.columns = vec![
        ColumnSpec::new("symbol", true, Some(120)),
        ColumnSpec::new("last", false, None),
    ];
    watch.sort = vec![SortKey::new("symbol", true)];
    watch.filters = vec![Filter::new("last", FilterOp::Gte, "10")];
    watch.providers = ProviderFilter::Only(vec![ProviderId::from_static("alpaca")]);
    watch.instruments = vec![inst("AAPL"), inst("MSFT")];
    let mut file = ViewFile::default();
    file.put(watch);
    file.put(View::new("empty"));
    assert!(file.set_active("watch"));
    file
}

/// The names of `file`'s views, in order.
fn view_names(file: &ViewFile) -> Vec<&str> {
    file.views().iter().map(|v| v.name.as_str()).collect()
}

/// A view file loaded from `json`.
fn loaded(json: &str) -> ViewFile {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    fs::write(&path, json).unwrap();
    ViewFile::load(&path).unwrap()
}

#[test]
fn the_active_view_is_the_view_of_the_active_name() {
    let mut file = sample();
    assert!(file.set_active("empty"));
    assert_eq!(file.active(), Some("empty"));
    assert_eq!(file.active_view(), Some(&file.views()[1]));
}

#[test]
fn a_file_with_no_active_name_gives_no_active_view() {
    let mut file = ViewFile::default();
    file.put(View::new("watch"));
    assert_eq!(file.active(), None);
    assert_eq!(file.active_view(), None);
}

#[test]
fn put_appends_a_view_with_a_new_name() {
    let mut file = sample();
    file.put(View::new("third"));
    assert_eq!(view_names(&file), ["watch", "empty", "third"]);
    assert_eq!(file.active(), Some("watch"));
}

#[test]
fn put_replaces_the_view_of_the_same_name_in_place() {
    let mut file = sample();
    let mut next = View::new("watch");
    next.instruments = vec![inst("SPY")];
    file.put(next.clone());
    assert_eq!(view_names(&file), ["watch", "empty"]);
    assert_eq!(file.active_view(), Some(&next));
}

#[test]
fn set_active_refuses_a_name_no_view_has_and_changes_nothing() {
    let mut file = sample();
    assert!(!file.set_active("gone"));
    assert_eq!(file, sample());
}

#[test]
fn removing_the_active_view_returns_it_and_clears_the_active_name() {
    let mut file = sample();
    let watch = file.views()[0].clone();
    assert_eq!(file.remove("watch"), Some(watch));
    assert_eq!(view_names(&file), ["empty"]);
    assert_eq!(file.active(), None);
}

#[test]
fn removing_another_view_keeps_the_active_name() {
    let mut file = sample();
    assert_eq!(file.remove("empty"), Some(View::new("empty")));
    assert_eq!(view_names(&file), ["watch"]);
    assert_eq!(file.active(), Some("watch"));
}

#[test]
fn removing_a_name_no_view_has_changes_nothing() {
    let mut file = sample();
    assert_eq!(file.remove("gone"), None);
    assert_eq!(file, sample());
}

#[test]
fn load_keeps_the_first_of_two_views_with_one_name() {
    let file = loaded(
        r#"{"version": 1, "active": "a", "views": [
            {"name": "a", "columns": [], "sort": [], "filters": [],
             "providers": "all", "instruments": []},
            {"name": "b", "columns": [], "sort": [], "filters": [],
             "providers": "all", "instruments": []},
            {"name": "a", "columns": [], "sort": [], "filters": [],
             "providers": "all", "instruments": [{"provider": "alpaca", "symbol": "SPY"}]}
        ]}"#,
    );
    assert_eq!(view_names(&file), ["a", "b"]);
    assert_eq!(file.active_view(), Some(&View::new("a")));
}

#[test]
fn load_clears_an_active_name_no_view_has() {
    let file = loaded(r#"{"version": 1, "active": "gone", "views": []}"#);
    assert_eq!(file.active(), None);
}

#[test]
fn save_then_load_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    let file = sample();
    file.save(&path).unwrap();
    assert_eq!(ViewFile::load(&path).unwrap(), file);
}

#[test]
fn save_writes_the_current_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    sample().save(&path).unwrap();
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
      "providers": "all",
      "instruments": [{"provider": "alpaca", "symbol": "AAPL"}]
    }
  ]
}"#;
    fs::write(&path, bytes).unwrap();
    let file = ViewFile::load(&path).unwrap();
    assert_eq!(file.active(), Some("watch"));
    assert_eq!(file.views().len(), 1);
    assert_eq!(file.views()[0].columns[0].width, Some(120));
    assert_eq!(file.views()[0].filters[0].op, FilterOp::Gte);
    assert_eq!(file.views()[0].providers, ProviderFilter::All);
    assert_eq!(file.views()[0].instruments, vec![inst("AAPL")]);
}

#[test]
fn load_missing_path_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    let file = ViewFile::load(dir.path().join("none.json")).unwrap();
    assert!(file.views().is_empty());
    assert_eq!(file.active(), None);
}

#[test]
fn load_newer_version_is_refused_and_file_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    let bytes = br#"{"version": 2, "active": null, "views": [{"future": true}]}"#;
    fs::write(&path, bytes).unwrap();
    let err = ViewFile::load(&path).unwrap_err();
    assert!(matches!(err, ViewError::NewerVersion { found: 2, .. }));
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn load_garbage_is_parse_error_and_file_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    fs::write(&path, b"not json").unwrap();
    let err = ViewFile::load(&path).unwrap_err();
    assert!(parser_error(&err).is_syntax(), "{err:?}");
    assert_eq!(fs::read(&path).unwrap(), b"not json");
}

#[test]
fn contents_of_the_wrong_shape_keep_the_parsers_error_as_the_source() {
    let err = load_err_leaving_file_untouched(br#"{"version": 1, "views": "anything"}"#);
    assert!(parser_error(&err).is_data(), "{err:?}");
}

#[test]
fn unknown_view_field_is_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    sample().save(&path).unwrap();
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    value["views"][0]["somethingNew"] = serde_json::json!(42);
    value["somethingNewAtTheTop"] = serde_json::json!(true);
    fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
    assert_eq!(ViewFile::load(&path).unwrap(), sample());
}

#[test]
fn save_over_existing_leaves_no_temporary_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    sample().save(&path).unwrap();
    let mut changed = sample();
    changed.remove("watch");
    changed.save(&path).unwrap();
    assert_eq!(ViewFile::load(&path).unwrap(), changed);
    assert_eq!(names_in(dir.path()), [OsString::from("views.json")]);
}

#[test]
fn save_leaves_a_file_at_the_old_fixed_temporary_name_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    let bystander = dir.path().join("views.json.tmp");
    fs::write(&bystander, b"keep").unwrap();
    sample().save(&path).unwrap();
    assert_eq!(ViewFile::load(&path).unwrap(), sample());
    assert_eq!(fs::read(&bystander).unwrap(), b"keep");
}

#[test]
fn concurrent_saves_leave_one_whole_file_and_no_temporary() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    let files: Vec<ViewFile> = (0..8)
        .map(|n| {
            let mut file = sample();
            let name = format!("v{n}");
            file.put(View::new(name.as_str()));
            assert!(file.set_active(&name));
            file
        })
        .collect();
    thread::scope(|scope| {
        for file in &files {
            let path = &path;
            scope.spawn(move || {
                for _ in 0..25 {
                    file.save(path).unwrap();
                }
            });
        }
    });
    let loaded = ViewFile::load(&path).unwrap();
    assert!(files.contains(&loaded), "{loaded:?}");
    assert_eq!(names_in(dir.path()), [OsString::from("views.json")]);
}

#[test]
fn a_failed_replace_leaves_no_temporary_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    fs::create_dir(&path).unwrap();
    let err = sample().save(&path).unwrap_err();
    assert!(matches!(err, ViewError::Io { .. }), "{err:?}");
    assert_eq!(names_in(dir.path()), [OsString::from("views.json")]);
}

#[cfg(unix)]
#[test]
fn the_saved_file_is_readable_and_writable_by_its_owner_only() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    fs::write(&path, b"old").unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    sample().save(&path).unwrap();
    let mode = fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
}

/// The directory is opened to sync the rename, so one that cannot be opened
/// fails the save before the target is replaced.
#[cfg(unix)]
#[test]
fn a_directory_that_cannot_be_synced_fails_the_save_and_keeps_the_target() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    sample().save(&path).unwrap();
    let before = fs::read(&path).unwrap();
    let mode = |m| fs::set_permissions(dir.path(), fs::Permissions::from_mode(m)).unwrap();
    mode(0o300);
    // A privileged user opens it anyway, so there is nothing to see.
    if fs::File::open(dir.path()).is_ok() {
        mode(0o700);
        return;
    }
    let mut next = sample();
    next.remove("watch");
    let saved = next.save(&path);
    mode(0o700);
    assert!(matches!(saved, Err(ViewError::Io { .. })), "{saved:?}");
    assert_eq!(fs::read(&path).unwrap(), before);
    assert_eq!(names_in(dir.path()), ["views.json"]);
}

#[test]
fn a_view_watching_a_symbol_with_a_colon_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    let watched = Instrument::from_static(ProviderId::from_static("databento"), "XNAS.ITCH:SPY");
    let mut file = sample();
    let mut watch = file.views()[0].clone();
    watch.instruments = vec![watched.clone()];
    file.put(watch);
    file.save(&path).unwrap();
    assert_eq!(
        ViewFile::load(&path).unwrap().views()[0].instruments,
        [watched]
    );
}

#[test]
fn save_into_missing_directory_is_io_error_with_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("absent").join("views.json");
    let err = sample().save(&path).unwrap_err();
    match err {
        ViewError::Io { path: p, .. } => assert_eq!(p, path),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn save_to_a_path_without_a_file_name_is_refused_and_touches_no_other_file() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("sub")).unwrap();
    let bystander = dir.path().join(".tmp");
    fs::write(&bystander, b"precious").unwrap();

    let target = dir.path().join("sub").join("..");
    let err = sample().save(&target).unwrap_err();
    match err {
        ViewError::NoFileName { path } => assert_eq!(path, target),
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(fs::read(&bystander).unwrap(), b"precious");
}

#[test]
fn save_to_an_empty_path_has_no_file_name() {
    let err = sample().save(Path::new("")).unwrap_err();
    assert!(matches!(err, ViewError::NoFileName { .. }), "{err:?}");
}

/// Loads `bytes` as a view file and returns the error, checking the file is
/// left exactly as written.
fn load_err_leaving_file_untouched(bytes: &[u8]) -> ViewError {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    fs::write(&path, bytes).unwrap();
    let err = ViewFile::load(&path).unwrap_err();
    assert_eq!(fs::read(&path).unwrap(), bytes);
    err
}

/// The parser's error behind a [`ViewError::Parse`].
fn parser_error(err: &ViewError) -> &serde_json::Error {
    assert!(matches!(err, ViewError::Parse { .. }), "{err:?}");
    std::error::Error::source(err)
        .and_then(|source| source.downcast_ref())
        .expect("a parser error as the source")
}

fn assert_invalid(err: &ViewError, expected: InvalidReason) {
    assert!(
        matches!(err, ViewError::Invalid { reason, .. } if *reason == expected),
        "{err:?}"
    );
}

fn assert_newer_and_untouched(bytes: &[u8], expected: u32) {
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
            u32::MAX,
        ),
    ] {
        assert_newer_and_untouched(bytes, expected);
    }
}

#[test]
fn a_version_that_is_not_a_u32_integer_is_invalid_and_file_untouched() {
    let huge = format!(r#"{{"version": {}, "views": "anything"}}"#, "9".repeat(400));
    let cases: [&[u8]; 13] = [
        br#"{"version": 4294967296, "views": "anything"}"#,
        br#"{"version": 18446744073709551615, "active": null, "views": []}"#,
        br#"{"version": 2.0, "views": "anything"}"#,
        br#"{"version": 2.5, "views": "anything"}"#,
        br#"{"version": 1.5, "active": null, "views": []}"#,
        br#"{"version": 1.99999999999999999999, "views": "anything"}"#,
        br#"{"version": 2.99999999999999999999, "views": "anything"}"#,
        br#"{"version": 2e3, "views": "anything"}"#,
        br#"{"version": 18446744073709551616, "views": "anything"}"#,
        br#"{"version": -1, "active": null, "views": []}"#,
        br#"{"version": "x", "active": null, "views": []}"#,
        br#"{"version": [2], "active": null, "views": []}"#,
        br#"{"active": null, "views": []}"#,
    ];
    for bytes in cases {
        let err = load_err_leaving_file_untouched(bytes);
        assert_invalid(&err, InvalidReason::Version);
    }
    // A number beyond the parser's range is not JSON to the parser, so even as
    // the `version` it never reaches the version check.
    for bytes in [
        &br#"{"version": 2e400, "views": "anything"}"#[..],
        huge.as_bytes(),
    ] {
        let err = load_err_leaving_file_untouched(bytes);
        assert!(parser_error(&err).is_syntax(), "{err:?}");
    }
}

#[test]
fn a_top_level_that_is_not_an_object_is_invalid_and_file_untouched() {
    let cases: [&[u8]; 6] = [
        b"[99, null, []]",
        b"[1, null, []]",
        br#""views""#,
        b"7",
        b"null",
        b"true",
    ];
    for bytes in cases {
        let err = load_err_leaving_file_untouched(bytes);
        assert_invalid(&err, InvalidReason::NotAnObject);
    }
}

#[test]
fn a_provider_filter_is_stored_as_the_providers_ids() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    sample().save(&path).unwrap();
    let written: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        written["views"][0]["providers"],
        serde_json::json!({"only": ["alpaca"]})
    );
}

/// A watched instrument is core's strict shape: an unknown field inside one
/// refuses the file as a parse error, and leaves it untouched.
#[test]
fn an_unknown_field_inside_a_watched_instrument_is_a_parse_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("views.json");
    sample().save(&path).unwrap();
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    value["views"][0]["instruments"][0]["somethingNew"] = serde_json::json!(42);
    let err = load_err_leaving_file_untouched(&serde_json::to_vec(&value).unwrap());
    parser_error(&err);
}

/// A long file name the file system accepts (up to 255 bytes on APFS and
/// ext4) is a valid target: `ViewFile::load` reads it, so `ViewFile::save`
/// writes it, with the temporary file's name cut to fit beside it.
#[test]
fn save_to_a_long_but_legal_file_name_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let name = format!("{}.json", "v".repeat(240));
    let path = dir.path().join(&name);
    fs::write(&path, b"{\"version\":1,\"views\":[]}").unwrap();
    assert_eq!(ViewFile::load(&path).unwrap(), ViewFile::default());
    sample().save(&path).unwrap();
    assert_eq!(ViewFile::load(&path).unwrap(), sample());
}
