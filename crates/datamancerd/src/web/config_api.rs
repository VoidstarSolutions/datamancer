//! The web UI's config API, `GET` and `PUT /api/config`, over the
//! [`ConfigHub`], the daemon's sole config writer. Both the read of the file
//! and the whole-config save run in the hub, under its lock, so a save's
//! revision check, the file read that restores an echoed secret and the
//! write are one step; the hub says when a config takes a restart.

use std::sync::Arc;

use crate::config::{EchoedConfig, RedactedConfig};
use crate::config_hub::{ConfigHub, ConfigView, NotReplaced, Precondition, Stale};
use crate::error::DaemonError;

use axum::Json;
use axum::extract::rejection::JsonRejection;
use axum::extract::{FromRef, FromRequestParts, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use crate::control::Code;

/// The `GET`/`PUT /api/config` success payload.
#[derive(Serialize)]
struct ConfigReply {
    config: RedactedConfig,
    restart_required: bool,
    path: String,
}

#[derive(Serialize)]
struct ConfigError {
    code: Code,
    message: String,
}

/// An error reply: `status`, with a body of `code` and `message`.
fn error_reply(status: StatusCode, code: Code, message: String) -> Response {
    (status, Json(ConfigError { code, message })).into_response()
}

/// A reply with code `bad_request` and fixed text.
fn bad_request(status: StatusCode, message: &'static str) -> Response {
    error_reply(status, Code::BadRequest, message.to_string())
}

/// A [`DaemonError`] as a `config` error reply, in its client-safe text
/// ([`DaemonError::client_message`]): `422` for a config the daemon would not
/// accept, `500` for a failure of the daemon's own. The only reply that
/// carries a `DaemonError`'s text.
fn daemon_error_response(e: &DaemonError) -> Response {
    let status = match e {
        DaemonError::ConfigInvalid(_) | DaemonError::ConfigSerialize(_) => {
            StatusCode::UNPROCESSABLE_ENTITY
        }
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    error_reply(status, Code::Config, e.client_message())
}

/// A config as the web answers it: the config (redacted), its restart flag
/// and the file's path.
fn reply(hub: &ConfigHub, view: ConfigView) -> Json<ConfigReply> {
    Json(ConfigReply {
        restart_required: view.restart_required,
        path: hub.path().display().to_string(),
        config: view.config.redacted(),
    })
}

/// A `200` for `GET`: a [save's answer](saved_view) with, as the `ETag`, the
/// revision a save made from it names. The tag names the running config, not
/// this body (a hand edit changes the body, not the revision), so the view is
/// never stored by a cache that would revalidate on it.
fn read_view(hub: &ConfigHub, view: ConfigView) -> Response {
    let etag = format!("\"{}\"", view.revision);
    ([(header::ETAG, etag)], saved_view(hub, view)).into_response()
}

/// A `200` for a save: the config saved, with no `ETag`. What is saved is not
/// the body sent (an echoed secret is restored, the file is rewritten), so
/// RFC 9110 9.3.4 forbids a validator here; a client reads the next revision
/// with a `GET`.
fn saved_view(hub: &ConfigHub, view: ConfigView) -> Response {
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
        reply(hub, view),
    )
        .into_response()
}

/// The revisions an `If-Match` value admits (every field line of the header,
/// joined by commas: RFC 9110 5.3): `*` admits any, else the revision whose
/// text is a strong entity tag listed (RFC 9110 13.1.1; `If-Match` compares
/// strongly, so a weak tag admits none, and a tag this daemon did not issue
/// matches none). `None` for a value that is neither `*` nor a list of
/// entity tags, which is the client's mistake rather than a stale view.
fn precondition(value: &[u8]) -> Option<Precondition> {
    if value.trim_ascii() == b"*" {
        return Some(Precondition::Any);
    }
    let mut tags = Vec::new();
    let mut rest = value;
    loop {
        // Empty list elements are allowed (RFC 9110 5.6.1).
        while let [b' ' | b'\t' | b',', tail @ ..] = rest {
            rest = tail;
        }
        if rest.is_empty() {
            return Some(Precondition::OneOf(tags));
        }
        let (weak, tag) = match rest.strip_prefix(b"W/") {
            Some(tag) => (true, tag),
            None => (false, rest),
        };
        let tag = tag.strip_prefix(b"\"")?;
        let end = tag.iter().position(|b| *b == b'"')?;
        let opaque = &tag[..end];
        // etagc: %x21 / %x23-7E / obs-text.
        if !opaque
            .iter()
            .all(|b| *b == 0x21 || (0x23..=0x7e).contains(b) || *b >= 0x80)
        {
            return None;
        }
        rest = &tag[end + 1..];
        while let [b' ' | b'\t', tail @ ..] = rest {
            rest = tail;
        }
        if rest.first().is_some_and(|b| *b != b',') {
            return None;
        }
        // A tag that is not UTF-8 names no revision, which is ASCII.
        if !weak && let Ok(tag) = std::str::from_utf8(opaque) {
            tags.push(tag.to_owned());
        }
    }
}

/// `GET /api/config` — the on-disk config (shows external hand-edits) plus the
/// restart-required flag and the file path.
pub(crate) async fn get_config(State(hub): State<Arc<ConfigHub>>) -> Response {
    match hub.read_file().await {
        Ok(read) => read_view(&hub, read),
        Err(e) => daemon_error_response(&e),
    }
}

/// `PUT /api/config` — validate and atomically write a full config, made from
/// the revision its `If-Match` names (the `ETag` of a `GET`), if that is
/// still the current one; a `412` with `config_changed`
/// otherwise, and a `428` without `If-Match`. The one
/// mutating route on the web surface; guarded by loopback bind (transport),
/// JSON content type ([`JsonContentType`]: 415 otherwise, before `If-Match` is
/// read; it also forces a CORS preflight for cross-origin scripts), and a same-origin Origin/Host
/// check (blocks non-preflighted cross-site sends).
pub(crate) async fn put_config(
    State(hub): State<Arc<ConfigHub>>,
    _: SameOrigin,
    _: JsonContentType,
    IfMatch(precondition): IfMatch,
    payload: std::result::Result<Json<EchoedConfig>, JsonRejection>,
) -> Response {
    let config = match payload {
        Ok(Json(config)) => config,
        // A body over the size limit is too large, not malformed.
        Err(JsonRejection::BytesRejection(e)) => {
            return error_reply(e.status(), Code::BadRequest, e.body_text());
        }
        // A body that is not a config.
        Err(e) => return error_reply(StatusCode::BAD_REQUEST, Code::BadRequest, e.to_string()),
    };
    match hub.replace(config, precondition).await {
        Ok(saved) => saved_view(&hub, saved),
        Err(NotReplaced::Stale(stale)) => changed(&stale),
        Err(e @ NotReplaced::Hosted) => {
            error_reply(StatusCode::CONFLICT, Code::Hosted, e.to_string())
        }
        Err(NotReplaced::Failed(e)) => daemon_error_response(&e),
    }
}

/// The `412` for a save made from a view that is not the current one: it
/// names no current revision, or keeps a secret the file no longer holds.
fn changed(stale: &Stale) -> Response {
    error_reply(
        StatusCode::PRECONDITION_FAILED,
        Code::ConfigChanged,
        stale.to_string(),
    )
}

/// A request whose `Origin` and `Host` are loopback, or absent; a `403`
/// otherwise. Taken from the request's head, before its body is read.
pub(crate) struct SameOrigin;

impl<S: Send + Sync> FromRequestParts<S> for SameOrigin {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Response> {
        if same_origin_ok(&parts.headers) {
            Ok(Self)
        } else {
            Err(bad_request(
                StatusCode::FORBIDDEN,
                "cross-origin config writes are not allowed",
            ))
        }
    }
}

/// A request whose `Content-Type` is JSON (`application/json` or an
/// `application/*+json` type), read as axum's `Json` reads it, so the body's
/// reader never refuses a type this passed; a `415` otherwise.
/// Taken from the request's head before `If-Match`, so a body that is not
/// JSON is `415` whatever the save's tag (RFC 9110 13.2.1).
pub(crate) struct JsonContentType;

impl<S: Send + Sync> FromRequestParts<S> for JsonContentType {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Response> {
        let json = parts
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<mime::Mime>().ok())
            .is_some_and(|mime| {
                mime.type_() == mime::APPLICATION
                    && (mime.subtype() == mime::JSON || mime.suffix() == Some(mime::JSON))
            });
        if json {
            Ok(Self)
        } else {
            Err(bad_request(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "config writes require Content-Type: application/json",
            ))
        }
    }
}

/// The revisions a save may be made from, as its `If-Match` names them: a
/// `428` when it has none, a `400` when it is not one, and a `412` with
/// `config_changed` when it names no current revision. Taken from the
/// request's head, so a save is judged on its precondition before its body
/// is read (RFC 9110 13.2.1).
pub(crate) struct IfMatch(Precondition);

impl<S> FromRequestParts<S> for IfMatch
where
    S: Send + Sync,
    Arc<ConfigHub>: FromRef<S>,
{
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Response> {
        let lines: Vec<&[u8]> = parts
            .headers
            .get_all(header::IF_MATCH)
            .iter()
            .map(axum::http::HeaderValue::as_bytes)
            .collect();
        if lines.is_empty() {
            return Err(bad_request(
                StatusCode::PRECONDITION_REQUIRED,
                "config writes require If-Match: the ETag of the config they were made from",
            ));
        }
        let Some(precondition) = precondition(&lines.join(&b", "[..])) else {
            return Err(bad_request(
                StatusCode::BAD_REQUEST,
                "If-Match is neither * nor a list of entity tags",
            ));
        };
        if Arc::<ConfigHub>::from_ref(state)
            .admits(&precondition)
            .await
        {
            Ok(Self(precondition))
        } else {
            Err(changed(&Stale::Changed))
        }
    }
}

/// `true` when every `Origin` and every `Host` the request carries (none
/// counts) is loopback.
/// The UI is same-origin on a loopback bind, so any non-loopback value means a
/// cross-site request that slipped past content-type preflighting.
fn same_origin_ok(headers: &HeaderMap) -> bool {
    /// A `host[:port]` whose host is `localhost` or a loopback address
    /// (IPv6 in brackets): what a browser sends as the host of a page served
    /// on a loopback bind.
    fn loopback_host(hostport: &str) -> bool {
        let (host, tail) = match hostport.strip_prefix('[') {
            Some(rest) => match rest.split_once(']') {
                Some(split) => split,
                None => return false,
            },
            None => hostport.split_at(hostport.find(':').unwrap_or(hostport.len())),
        };
        let port_ok = tail
            .strip_prefix(':')
            .map_or(tail.is_empty(), |p| p.bytes().all(|b| b.is_ascii_digit()));
        port_ok
            && (host.eq_ignore_ascii_case("localhost")
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback()))
    }
    let origin_ok = headers.get_all(header::ORIGIN).iter().all(|v| {
        v.to_str()
            .is_ok_and(|origin| origin.strip_prefix("http://").is_some_and(loopback_host))
    });
    let host_ok = headers
        .get_all(header::HOST)
        .iter()
        .all(|v| v.to_str().is_ok_and(loopback_host));
    origin_ok && host_ok
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AccountTypeCfg;
    use crate::config::Config;
    use crate::config::REDACTED_SECRET;
    use crate::provider_entries::{AlpacaEntry, ProviderSeeds, settings_rx};
    use datamancer_provider::Secret;
    use std::path::PathBuf;

    /// Save `config` with no revision to check against.
    async fn save(
        hub: &Arc<ConfigHub>,
        config: Config,
    ) -> std::result::Result<ConfigView, NotReplaced> {
        hub.replace(config.into(), Precondition::Any).await
    }

    const MINIMAL: &str = "[provider.alpaca]\naccount_type = \"paper\"\n";

    fn hub_at(path: PathBuf, boot: Config) -> Arc<ConfigHub> {
        booted_at(path, boot).0
    }

    /// [`hub_at`], with the seeds a test reads the settings watches through.
    fn booted_at(path: PathBuf, boot: Config) -> (Arc<ConfigHub>, ProviderSeeds) {
        let mode_file = crate::mode_file::ModeFile::beside(&path);
        crate::config_hub::ConfigHub::bootstrap(boot, path, mode_file)
    }

    /// A config file seeded with `text`, in a directory that lives as long as
    /// the returned guard, and the config it holds.
    fn seeded(text: &str) -> (tempfile::TempDir, PathBuf, Config) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = Config::parse(text).expect("parse");
        boot.seed(&path).expect("seed");
        (dir, path, boot)
    }

    fn booted_hub(dir: &std::path::Path) -> (Arc<ConfigHub>, Config) {
        let path = dir.join("config.toml");
        let boot = Config::parse(MINIMAL).expect("parse");
        boot.seed(&path).expect("seed file");
        (hub_at(path, boot.clone()), boot)
    }

    #[tokio::test]
    async fn restart_required_tracks_disk_vs_boot() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (hub, boot) = booted_hub(dir.path());
        assert!(!hub.restart_owed(), "boot hub matches disk");

        // A changed config flips the flag on write.
        let mut changed = boot.clone();
        changed.session.resume_buffer_events = 42;
        save(&hub, changed.clone()).await.expect("write");
        assert!(hub.restart_owed());
        assert_eq!(hub.read_file().await.expect("read").config, changed);

        // Restoring the boot config clears it (parsed equality, not bytes).
        save(&hub, boot).await.expect("restore");
        assert!(!hub.restart_owed());
    }

    #[tokio::test]
    async fn read_disk_reflects_external_edits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (hub, _boot) = booted_hub(dir.path());
        // Hand-edit on disk behind the daemon's back.
        std::fs::write(hub.path(), "[provider.alpaca]\naccount_type = \"live\"\n")
            .expect("hand edit");
        let disk = hub.read_file().await.expect("read").config;
        assert_eq!(
            disk.provider.alpaca.expect("alpaca").account_type,
            AccountTypeCfg::Live
        );
        assert!(hub.restart_owed(), "external edit shows up");
    }

    #[tokio::test]
    async fn write_invalid_config_changes_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (hub, boot) = booted_hub(dir.path());
        let invalid = Config::parse(
            "[cache]\nbackend = \"embedded\"\npath = \"./same.db\"\n\n[tap_log]\nbackend = \"embedded\"\npath = \"./same.db\"\n",
        )
        .expect("parse");
        save(&hub, invalid).await.expect_err("must reject");
        assert_eq!(hub.read_file().await.expect("read").config, boot);
        assert!(!hub.restart_owed());
    }

    const WITH_TOKEN: &str = "[provider.alpaca]\naccount_type = \"paper\"\n\n[ws]\nenabled = true\nauth_token = \"super-secret-token\"\n";

    fn token_of(config: &Config) -> Option<&str> {
        config
            .ws
            .as_ref()
            .and_then(|w| w.auth_token.as_ref().map(Secret::expose))
    }

    /// The token as a redacted read echoes it back.
    fn placeholder() -> Secret {
        Secret::new(REDACTED_SECRET.to_owned())
    }

    /// A hand edit with a typo on the token line, so parsing it fails.
    const TOKEN_LINE_TYPO: &str = "[ws]\nenabled = true\nauth_token = \"super-secret-token\" x\n";

    async fn body_text(resp: Response) -> String {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("body");
        String::from_utf8(bytes.to_vec()).expect("utf8")
    }

    #[tokio::test]
    async fn a_config_view_is_not_stored_by_a_cache() {
        let (_dir, path, boot) = seeded(WITH_TOKEN);
        let hub = hub_at(path, boot);

        let resp = get_config(State(hub)).await;
        assert_eq!(resp.headers()[header::CACHE_CONTROL], "no-store");
    }

    #[tokio::test]
    async fn get_config_response_never_contains_the_token() {
        let (_dir, path, boot) = seeded(WITH_TOKEN);
        let hub = hub_at(path, boot);

        let resp = get_config(State(hub)).await;
        let text = body_text(resp).await;
        assert!(!text.contains("super-secret-token"), "leaked token: {text}");
        assert!(text.contains(REDACTED_SECRET), "no placeholder: {text}");
    }

    #[tokio::test]
    async fn get_config_parse_error_never_contains_the_token() {
        let (_dir, path, boot) = seeded(WITH_TOKEN);
        let hub = hub_at(path.clone(), boot);
        std::fs::write(&path, TOKEN_LINE_TYPO).expect("hand edit");
        let resp = get_config(State(hub)).await;
        let text = body_text(resp).await;
        assert!(!text.contains("super-secret-token"), "leaked token: {text}");
    }

    /// The precondition of a save made from whichever revision is current
    /// (`If-Match: *`), so it reaches the hub.
    fn any_revision() -> IfMatch {
        IfMatch(Precondition::Any)
    }

    /// `If-Match` is judged against the hub as the request's head is read: a
    /// tag naming no current revision is `412` before any body is read.
    #[tokio::test]
    async fn if_match_naming_no_current_revision_is_412_from_the_head() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (hub, _boot) = booted_hub(dir.path());
        let (mut parts, ()) = axum::http::Request::builder()
            .header(header::IF_MATCH, "\"0-0\"")
            .body(())
            .unwrap()
            .into_parts();
        let refused = IfMatch::from_request_parts(&mut parts, &hub).await.err();
        let status = refused.map(|resp| resp.status());
        assert_eq!(status, Some(StatusCode::PRECONDITION_FAILED));
    }

    #[tokio::test]
    async fn put_echo_parse_error_never_contains_the_token() {
        let (_dir, path, boot) = seeded(WITH_TOKEN);
        let hub = hub_at(path.clone(), boot.clone());
        std::fs::write(&path, TOKEN_LINE_TYPO).expect("hand edit");
        let echoed = boot.redacted();
        let echoed: EchoedConfig =
            serde_json::from_value(serde_json::to_value(echoed).unwrap()).unwrap();
        let resp = put_config(
            State(hub),
            SameOrigin,
            JsonContentType,
            any_revision(),
            Ok(Json(echoed)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let text = body_text(resp).await;
        assert!(!text.contains("super-secret-token"), "leaked token: {text}");
    }

    /// A token saved as a string, then hand-edited to an unquoted number, so
    /// the parse error's own message names the value.
    const TOKEN_AS_STRING: &str = "[ws]\nenabled = true\nauth_token = \"987654321987\"\n";
    const TOKEN_UNQUOTED: &str = "[ws]\nenabled = true\nauth_token = 987654321987\n";

    #[tokio::test]
    async fn get_config_parse_error_never_names_a_mistyped_token() {
        let (_dir, path, boot) = seeded(TOKEN_AS_STRING);
        let hub = hub_at(path.clone(), boot);
        std::fs::write(&path, TOKEN_UNQUOTED).expect("hand edit");
        let text = body_text(get_config(State(hub)).await).await;
        assert!(!text.contains("987654321987"), "leaked token: {text}");
    }

    #[tokio::test]
    async fn get_config_parse_error_names_its_line_and_no_value() {
        let (_dir, path, boot) = seeded(TOKEN_AS_STRING);
        let hub = hub_at(path.clone(), boot);
        std::fs::write(&path, TOKEN_LINE_TYPO).expect("hand edit");
        let text = body_text(get_config(State(hub)).await).await;
        assert!(text.contains("at line 3"), "no line: {text}");
        assert!(!text.contains("super-secret-token"), "leaked token: {text}");
    }

    #[tokio::test]
    async fn put_echo_parse_error_never_names_a_mistyped_token() {
        let (_dir, path, boot) = seeded(TOKEN_AS_STRING);
        let hub = hub_at(path.clone(), boot.clone());
        std::fs::write(&path, TOKEN_UNQUOTED).expect("hand edit");
        let mut echoed = boot;
        echoed.ws.as_mut().unwrap().auth_token = Some(placeholder());
        let resp = put_config(
            State(hub),
            SameOrigin,
            JsonContentType,
            any_revision(),
            Ok(Json(echoed.into())),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let text = body_text(resp).await;
        assert!(!text.contains("987654321987"), "leaked token: {text}");
    }

    /// A save that keeps a secret the stored file no longer holds (removed by
    /// a hand edit since the page loaded) is refused as `412`, rather than
    /// saved without the secret: the page's view no longer matches the file.
    #[tokio::test]
    async fn a_save_keeping_a_secret_the_file_lacks_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot =
            Config::parse("[provider.alpaca]\naccount_type = \"paper\"\n\n[ws]\nenabled = true\n")
                .expect("parse");
        boot.seed(&path).expect("seed");
        let before = std::fs::read_to_string(&path).expect("read");
        let hub = hub_at(path.clone(), boot.clone());
        let mut echoed = boot.clone();
        echoed.ws.as_mut().unwrap().auth_token = Some(placeholder());
        let resp = put_config(
            State(hub.clone()),
            SameOrigin,
            JsonContentType,
            any_revision(),
            Ok(Json(echoed.into())),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::PRECONDITION_FAILED);
        let body = body_text(resp).await;
        assert!(body.contains("config_changed"), "{body}");
        // The tag it named is current (a hand edit moves no revision): the
        // answer says what did change, so a client does not resend the same
        // save.
        assert!(
            body.contains("secret") && !body.contains("revision"),
            "{body}"
        );
        assert_eq!(std::fs::read_to_string(&path).expect("read"), before);
    }

    #[tokio::test]
    async fn write_preserves_redacted_token_from_disk() {
        let (_dir, path, boot) = seeded(WITH_TOKEN);
        let hub = hub_at(path, boot.clone());

        // The UI echoes back the redacted view unchanged: token == placeholder.
        let mut echoed = boot.clone();
        echoed.ws.as_mut().unwrap().auth_token = Some(placeholder());
        save(&hub, echoed).await.expect("write");

        // The real token is restored on disk, and the round-trip is a no-op.
        let disk = hub.read_file().await.expect("read").config;
        assert_eq!(token_of(&disk), Some("super-secret-token"));
        assert!(
            !hub.restart_owed(),
            "placeholder round-trip must not flag restart"
        );
    }

    #[tokio::test]
    async fn write_sets_a_genuinely_new_token() {
        let (_dir, path, boot) = seeded(WITH_TOKEN);
        let hub = hub_at(path, boot.clone());

        let mut changed = boot.clone();
        changed.ws.as_mut().unwrap().auth_token = Some(Secret::new("rotated-token".to_owned()));
        save(&hub, changed).await.expect("write");
        assert_eq!(
            token_of(&hub.read_file().await.expect("read").config),
            Some("rotated-token")
        );
    }

    #[tokio::test]
    async fn write_never_persists_the_literal_placeholder() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        // Seed with NO stored token.
        let boot =
            Config::parse("[provider.alpaca]\naccount_type = \"paper\"\n\n[ws]\nenabled = true\n")
                .expect("parse");
        boot.seed(&path).expect("seed");
        let hub = hub_at(path, boot.clone());

        let mut echoed = boot.clone();
        echoed.ws.as_mut().unwrap().auth_token = Some(placeholder());
        // No token to restore -> refused, never the literal placeholder.
        assert!(matches!(
            save(&hub, echoed).await,
            Err(NotReplaced::Stale(Stale::SecretGone))
        ));
        assert_eq!(token_of(&hub.read_file().await.expect("read").config), None);
    }

    #[tokio::test]
    async fn write_aborts_rather_than_clearing_token_when_disk_unreadable() {
        let (_dir, path, boot) = seeded(WITH_TOKEN);
        let hub = hub_at(path.clone(), boot.clone());

        // The on-disk file is corrupted behind the daemon's back, so the real
        // token can no longer be recovered for a placeholder round-trip.
        std::fs::write(&path, "this is not valid toml {{{").expect("corrupt");

        let mut echoed = boot.clone();
        echoed.ws.as_mut().unwrap().auth_token = Some(placeholder());
        // The write must fail loudly, not silently clear auth on save.
        save(&hub, echoed)
            .await
            .expect_err("must not silently disable auth");

        // Nothing was written: the file is left exactly as it was, so no
        // cleared-auth config replaced it.
        let raw = std::fs::read_to_string(&path).expect("read raw");
        assert_eq!(raw, "this is not valid toml {{{");
    }

    #[tokio::test]
    async fn hot_only_web_edit_does_not_require_restart_and_applies_live() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let boot = Config::parse("[provider]\n").unwrap();
        boot.seed(&path).unwrap();
        let (hub, seeds) = booted_at(path, boot.clone());

        let mut edited = boot.clone();
        edited.provider.alpaca = Some(crate::config::AlpacaSection {
            account_type: crate::config::AccountTypeCfg::Live,
            history_feed: None,
        });
        save(&hub, edited).await.expect("write");
        assert!(
            !hub.restart_owed(),
            "hot-only edit must not require restart"
        );
        assert!(
            settings_rx::<AlpacaEntry>(&seeds).borrow().is_some(),
            "hot edit applies live"
        );
    }

    #[tokio::test]
    async fn cold_web_edit_requires_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let boot = Config::parse("[provider]\n").unwrap();
        boot.seed(&path).unwrap();
        let hub = hub_at(path, boot.clone());

        let mut edited = boot.clone();
        edited.session.resume_buffer_events = 42;
        save(&hub, edited).await.expect("write");
        assert!(hub.restart_owed());
    }

    /// `PUT /api/config` with `body`, through axum's own `Json` extractor.
    async fn put_body(hub: &Arc<ConfigHub>, body: &'static str) -> StatusCode {
        let request = axum::http::Request::builder()
            .method("PUT")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(body))
            .unwrap();
        let payload =
            <Json<EchoedConfig> as axum::extract::FromRequest<()>>::from_request(request, &())
                .await;
        put_config(
            State(hub.clone()),
            SameOrigin,
            JsonContentType,
            any_revision(),
            payload,
        )
        .await
        .status()
    }

    /// A body that is a JSON array is not a config, and neither is an array
    /// where a section is expected (#237).
    #[tokio::test]
    async fn put_of_an_array_where_an_object_is_expected_is_refused_and_changes_nothing() {
        let (_dir, path, boot) = seeded(WITH_TOKEN);
        let hub = hub_at(path.clone(), boot.clone());
        let before = std::fs::read_to_string(&path).unwrap();
        for body in [
            "[]",
            "[{}]",
            "[[]]",
            "[{}, null, null]",
            r#"{"provider": {"alpaca": ["live"]}}"#,
            r#"{"provider": []}"#,
        ] {
            let status = put_body(&hub, body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                before,
                "{body}: file changed"
            );
            assert_eq!(hub.current().await, boot, "{body}: running config changed");
        }
    }

    /// A save made from a view read before a control-socket provider change
    /// is refused and does not undo that change; made again from a fresh
    /// read, it is taken (#233).
    #[tokio::test]
    async fn a_save_from_a_view_older_than_a_provider_change_does_not_undo_it() {
        use datamancer::providers::alpaca_crypto;
        let dir = tempfile::tempdir().expect("tempdir");
        let (hub, _boot) = booted_hub(dir.path());
        let seen = hub.read_file().await.expect("read");

        let reply = hub
            .configure_provider(
                &alpaca_crypto::PROVIDER_ID,
                serde_json::json!({"account_type": "paper", "venue": "us"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");

        let mut edited = seen.config;
        edited.session.resume_buffer_events = 42;
        let made_from = Precondition::OneOf(vec![seen.revision.to_string()]);
        let refused = hub.replace(edited.into(), made_from).await;
        assert!(
            matches!(refused, Err(NotReplaced::Stale(Stale::Changed))),
            "{refused:?}"
        );
        assert!(
            hub.current().await.provider.alpaca_crypto.is_some(),
            "the provider change was undone in the running config"
        );
        let on_disk = Config::load(hub.path()).expect("reload");
        assert!(
            on_disk.provider.alpaca_crypto.is_some(),
            "the provider change was undone in the file"
        );

        let fresh = hub.read_file().await.expect("read");
        let mut edited = fresh.config;
        edited.session.resume_buffer_events = 42;
        let made_from = Precondition::OneOf(vec![fresh.revision.to_string()]);
        let saved = hub.replace(edited.into(), made_from).await.expect("save");
        assert!(saved.config.provider.alpaca_crypto.is_some());
        assert_eq!(saved.config.session.resume_buffer_events, 42);
        assert_ne!(
            saved.revision, fresh.revision,
            "a save moves the revision on"
        );
    }

    /// Each accepted write moves the revision on, a refused one does not.
    #[tokio::test]
    async fn only_an_accepted_write_moves_the_revision_on() {
        use datamancer::providers::alpaca;
        async fn at(s: &Arc<ConfigHub>) -> String {
            s.read_file().await.expect("read").revision.to_string()
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let (hub, _boot) = booted_hub(dir.path());
        let r0 = at(&hub).await;
        let refused = hub
            .configure_provider(&alpaca::PROVIDER_ID, serde_json::json!({"bogus": 1}))
            .await;
        assert!(!refused.is_ok());
        assert_eq!(at(&hub).await, r0, "a refused op");
        let removed = hub.remove_provider(&alpaca::PROVIDER_ID).await;
        assert!(removed.is_ok(), "{removed:?}");
        let r1 = at(&hub).await;
        assert_ne!(r1, r0, "remove-provider");
        let configured = hub
            .configure_provider(&alpaca::PROVIDER_ID, serde_json::json!({}))
            .await;
        assert!(configured.is_ok(), "{configured:?}");
        assert_ne!(at(&hub).await, r1, "configure-provider");
    }

    /// A save whose caller goes away once it has started (a client that
    /// disconnects) still runs to the end, the restart flag the stream
    /// reports included.
    #[tokio::test]
    async fn a_put_dropped_mid_write_still_updates_the_restart_flag() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (hub, boot) = booted_hub(dir.path());
        let path = hub.path().to_path_buf();
        let before = std::fs::read_to_string(&path).unwrap();
        let mut changed = boot.clone();
        changed.session.resume_buffer_events = 42; // a field that takes a restart
        let mut save = Box::pin(hub.replace(changed.clone().into(), Precondition::Any));
        assert!(
            futures::FutureExt::now_or_never(&mut save).is_none(),
            "the save is still in flight after one poll"
        );
        drop(save);
        assert!(
            crate::config_hub::tests::file_changed_from(&path, &before).await,
            "the write never landed"
        );
        // The write holds the hub's lock until it has committed.
        assert_eq!(hub.current().await, changed, "the hub committed it");
        assert_eq!(Config::load(&path).unwrap(), changed, "the file has it");
        assert!(hub.restart_owed(), "the streamed flag follows the write");
    }

    /// `If-Match` is `*` or a list of entity tags, `[W/] DQUOTE *etagc DQUOTE`
    /// separated by commas (RFC 9110 13.1.1, 8.8.3, 5.6.1). A value that is
    /// not is a bad request (`None`); a list is read even when its tags
    /// hold a comma or name no revision of this daemon's.
    #[test]
    fn if_match_is_read_as_rfc_9110_writes_it() {
        for malformed in [
            r#""a" "b""#,
            r#""a"b""#,
            r#""""""#,
            "abc-1",
            r#"*, "abc-1""#,
            r#""abc-1"#,
            "W/abc",
        ] {
            let got = precondition(malformed.as_bytes());
            assert_eq!(got, None, "If-Match: {malformed}");
        }
        for (list, tags) in [
            (r#""a,b""#, &["a,b"][..]),
            (r#"W/"x", "y""#, &["y"]),
            (r#" , "a" ,, "#, &["a"]),
            (r#""""#, &[""]),
            ("", &[]),
            (r#"W/"ab-1", "x", "ab-1""#, &["x", "ab-1"]),
        ] {
            let tags = tags.iter().map(ToString::to_string).collect();
            let got = precondition(list.as_bytes());
            assert_eq!(got, Some(Precondition::OneOf(tags)), "If-Match: {list}");
        }
        assert_eq!(precondition(" * ".as_bytes()), Some(Precondition::Any));
    }
}
