//! The daemon port: what the driver needs from a running daemon, and the real
//! implementation over the client crate's app facade.
//!
//! The driver is written against [`Connector`] and [`Daemon`] so it can be
//! tested with fakes; [`AppConnector`] and [`AppDaemon`] are the real pair.

use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};

use datamancer_board::DataKind;
use datamancer_client::app::{AppHandle, EnsureConfig, EnsureError};
use datamancer_client::iceoryx2::Iceoryx2ClientError;
use datamancer_client::spec::{SubscriptionSpec, UnsubscribeSpec};
use datamancer_client::{ClientError, codes};
use datamancer_core::{HealthView, Instrument, MarketEvent};
use futures::StreamExt;
use futures::stream::BoxStream;

use crate::machine::Failure;
use crate::settings::{Settings, daemon_binary, load};

/// Why the daemon did not take a subscription.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SubscribeRefusal {
    /// No provider serves this kind of data for the instrument.
    #[error("no provider serves this kind of data")]
    Unserved,
    /// The daemon or its provider refused, with this reason.
    #[error("{0}")]
    Refused(String),
    /// The connection to the daemon failed: the request did not reach it or
    /// its answer did not come back.
    #[error("the connection to the daemon failed")]
    LinkLost,
}

/// The connection to the daemon failed: a request did not reach it or its
/// answer did not come back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the connection to the daemon failed")]
pub struct Disconnected;

/// A connected daemon, as the driver uses it.
pub trait Daemon: Send + 'static {
    /// Asks the daemon to stream `kind` for `instrument`.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument to stream.
    /// * `kind` - the [`DataKind`] to stream.
    ///
    /// # Errors
    ///
    /// [`SubscribeRefusal::Unserved`] when no provider serves that kind,
    /// [`SubscribeRefusal::LinkLost`] when the connection to the daemon
    /// failed, and [`SubscribeRefusal::Refused`] with the reason for any other
    /// refusal. The driver bounds the wait for an answer and treats a
    /// subscribe left unanswered as [`SubscribeRefusal::LinkLost`].
    fn subscribe(
        &mut self,
        instrument: &Instrument,
        kind: DataKind,
    ) -> impl Future<Output = Result<(), SubscribeRefusal>> + Send;

    /// Asks the daemon to stop streaming `kind` for `instrument`.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument to stop streaming.
    /// * `kind` - the [`DataKind`] to stop streaming.
    ///
    /// # Errors
    ///
    /// [`Disconnected`] when the connection to the daemon failed. A refusal
    /// by the daemon is not an error: there is nothing to undo. The driver
    /// bounds the wait for an answer and treats an unsubscribe left
    /// unanswered as [`Disconnected`].
    fn unsubscribe(
        &mut self,
        instrument: &Instrument,
        kind: DataKind,
    ) -> impl Future<Output = Result<(), Disconnected>> + Send;
}

/// One connection to a daemon: the handle and the streams that came with it.
pub struct Link<D> {
    /// The handle commands go through.
    pub daemon: D,
    /// The version the daemon reported when the connection was made.
    pub daemon_version: String,
    /// Market events for every subscription on this connection.
    pub events: BoxStream<'static, MarketEvent>,
    /// The daemon's health, as it is published.
    pub health: BoxStream<'static, HealthView>,
}

impl<D: fmt::Debug> fmt::Debug for Link<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Link")
            .field("daemon", &self.daemon)
            .field("daemon_version", &self.daemon_version)
            .finish_non_exhaustive()
    }
}

/// Finds or starts a daemon and connects to it.
pub trait Connector: Send + 'static {
    /// The kind of daemon handle this connector produces.
    type Daemon: Daemon;

    /// Connects, as attempt number `serial`.
    ///
    /// # Arguments
    ///
    /// * `serial` - the driver's number for this connect, greater than that
    ///   of every connect it started before.
    ///
    /// # Errors
    ///
    /// [`Failure::Fatal`] when trying again cannot help until something
    /// changes, and [`Failure::Retryable`] otherwise.
    fn connect(
        &mut self,
        serial: u64,
    ) -> impl Future<Output = Result<Link<Self::Daemon>, Failure>> + Send;
}

/// Sorts a failed `ensure` into a retry or a stop. A daemon that cannot work
/// with this client, a missing path and a binary that cannot be run stay
/// broken until something changes; everything else may pass.
#[must_use]
fn classify(err: &EnsureError) -> Failure {
    let text = err.to_string();
    match err {
        EnsureError::VersionSkew { .. } | EnsureError::NoSocketPath => Failure::Fatal(text),
        EnsureError::SpawnFailed { source, .. }
            if matches!(
                source.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
            ) =>
        {
            Failure::Fatal(text)
        }
        _ => Failure::Retryable(text),
    }
}

/// Reads a failed subscribe: the daemon's "unsupported event kind" means the
/// kind is not served, a transport failure means the link is lost, and
/// anything else, an answer that could not be read included, is a refusal
/// with its reason.
#[must_use]
fn refusal(err: &ClientError<Iceoryx2ClientError>) -> SubscribeRefusal {
    match err {
        ClientError::Control { code, .. } if code == codes::UNSUPPORTED_EVENT_KIND => {
            SubscribeRefusal::Unserved
        }
        ClientError::Control { message, .. } => SubscribeRefusal::Refused(message.clone()),
        _ if disconnected(err) => SubscribeRefusal::LinkLost,
        other => SubscribeRefusal::Refused(other.to_string()),
    }
}

/// Whether `err` shows the connection to the daemon failed: a transport
/// failure other than an answer that came back unreadable.
fn disconnected(err: &ClientError<Iceoryx2ClientError>) -> bool {
    matches!(err, ClientError::Transport(e) if !matches!(e, Iceoryx2ClientError::Codec(_)))
}

/// The message shown when no daemon binary is configured.
pub(crate) fn missing_binary_message(settings_file: Option<&Path>) -> String {
    let place = settings_file.map_or_else(
        || "the desktop settings file".to_owned(),
        |path| path.display().to_string(),
    );
    format!("No daemon binary is set. Add \"daemonBinary\" to {place}.")
}

/// The real connector: finds or starts a daemon through the app facade.
///
/// The settings file is read at every connect, so a change to it takes
/// effect at the next attempt.
#[derive(Debug)]
pub struct AppConnector {
    settings_path: Option<PathBuf>,
}

impl AppConnector {
    /// A connector that reads its settings from `settings_path` at every
    /// connect. A file that cannot be used is a [`Failure::Fatal`] for that
    /// connect; no path, or no file there, means the default [`Settings`].
    ///
    /// # Arguments
    ///
    /// * `settings_path` - the settings file, normally
    ///   [`settings_path`](crate::settings::settings_path).
    #[must_use]
    pub fn new(settings_path: Option<PathBuf>) -> Self {
        Self { settings_path }
    }
}

impl Connector for AppConnector {
    type Daemon = AppDaemon;

    async fn connect(&mut self, serial: u64) -> Result<Link<AppDaemon>, Failure> {
        let settings = match &self.settings_path {
            Some(path) => load(path).map_err(|e| Failure::Fatal(e.to_string()))?,
            None => Settings::default(),
        };
        let binary = daemon_binary(&settings)
            .ok_or_else(|| Failure::Fatal(missing_binary_message(self.settings_path.as_deref())))?;
        let mut config =
            EnsureConfig::new(binary, format!("desktop-{}-{serial}", std::process::id()));
        config.config_path.clone_from(&settings.config_path);
        config.control_socket.clone_from(&settings.control_socket);
        let (handle, events) = AppHandle::ensure(config).await.map_err(|e| classify(&e))?;
        let health = handle.watch_health();
        Ok(Link {
            daemon_version: handle.daemon_version().to_owned(),
            daemon: AppDaemon(handle),
            events: events.boxed(),
            health: health.boxed(),
        })
    }
}

/// The real daemon handle, over the app facade.
pub struct AppDaemon(AppHandle);

impl fmt::Debug for AppDaemon {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppDaemon")
            .field("daemon_version", &self.0.daemon_version())
            .finish_non_exhaustive()
    }
}

impl Daemon for AppDaemon {
    async fn subscribe(
        &mut self,
        instrument: &Instrument,
        kind: DataKind,
    ) -> Result<(), SubscribeRefusal> {
        let spec = SubscriptionSpec::new(instrument, kind.into())
            .map_err(|e| SubscribeRefusal::Refused(e.to_string()))?;
        self.0
            .subscribe(&spec)
            .await
            .map(|_| ())
            .map_err(|e| refusal(&e))
    }

    async fn unsubscribe(
        &mut self,
        instrument: &Instrument,
        kind: DataKind,
    ) -> Result<(), Disconnected> {
        let Ok(spec) = UnsubscribeSpec::new(instrument, kind.into()) else {
            return Ok(());
        };
        match self.0.unsubscribe(&spec).await {
            Err(e) if disconnected(&e) => Err(Disconnected),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use datamancer_client::app::ReadyDiagnosis;

    use super::*;

    #[test]
    fn version_skew_is_fatal() {
        let err = EnsureError::VersionSkew {
            daemon: "0.10.0".into(),
            client: "0.11.1".into(),
        };
        let Failure::Fatal(s) = classify(&err) else {
            panic!("expected Fatal");
        };
        assert!(s.contains("0.10.0") && s.contains("0.11.1"), "{s}");
    }

    #[test]
    fn a_missing_binary_is_fatal() {
        let err = EnsureError::SpawnFailed {
            binary: "/x/datamancerd".into(),
            source: io::Error::from(io::ErrorKind::NotFound),
        };
        assert!(matches!(classify(&err), Failure::Fatal(_)));
    }

    #[test]
    fn a_slow_daemon_is_retryable() {
        let err = EnsureError::ReadyTimeout {
            timeout: Duration::from_secs(10),
            diagnosis: ReadyDiagnosis::Unresponsive {
                last_ping_failure: None,
            },
        };
        assert!(matches!(classify(&err), Failure::Retryable(_)));
    }

    #[test]
    fn unsupported_kind_is_unserved() {
        let unsupported = ClientError::<Iceoryx2ClientError>::Control {
            code: "unsupported_event_kind".into(),
            message: "no trades".into(),
        };
        assert_eq!(refusal(&unsupported), SubscribeRefusal::Unserved);
        let other = ClientError::<Iceoryx2ClientError>::Control {
            code: "provider".into(),
            message: "symbol limit exceeded".into(),
        };
        assert_eq!(
            refusal(&other),
            SubscribeRefusal::Refused("symbol limit exceeded".into())
        );
    }

    #[test]
    fn a_transport_failure_is_a_lost_link() {
        let broken = ClientError::Transport(Iceoryx2ClientError::Io(io::Error::from(
            io::ErrorKind::BrokenPipe,
        )));
        assert_eq!(refusal(&broken), SubscribeRefusal::LinkLost);
    }

    #[test]
    fn an_answer_that_came_back_unreadable_is_a_refusal() {
        let codec = serde_json::from_str::<u8>("not json").unwrap_err();
        let unreadable = ClientError::Transport(Iceoryx2ClientError::Codec(codec));
        assert!(matches!(refusal(&unreadable), SubscribeRefusal::Refused(_)));
    }

    #[test]
    fn the_missing_binary_message_names_the_setting_and_the_file() {
        let text = missing_binary_message(Some(Path::new("/a/settings.json")));
        assert!(text.contains("daemonBinary"), "{text}");
        assert!(text.contains("/a/settings.json"), "{text}");
    }

    async fn failure(connector: &mut AppConnector) -> Failure {
        match connector.connect(1).await {
            Err(failure) => failure,
            Ok(_) => panic!("expected a failure"),
        }
    }

    #[tokio::test]
    async fn a_settings_file_that_cannot_be_used_is_fatal_at_connect() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::write(&path, "not json").unwrap();
        let mut connector = AppConnector::new(Some(path.clone()));
        match failure(&mut connector).await {
            Failure::Fatal(s) => assert!(s.contains(&path.display().to_string()), "{s}"),
            other => panic!("expected Fatal, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_mended_settings_file_is_read_at_the_next_connect() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::write(&path, "not json").unwrap();
        let mut connector = AppConnector::new(Some(path.clone()));
        let broken = failure(&mut connector).await;

        let missing = dir.path().join("no-such-daemon");
        let socket = dir.path().join("control.sock");
        let mended = serde_json::json!({ "daemonBinary": missing, "controlSocket": socket });
        std::fs::write(&path, mended.to_string()).unwrap();
        match failure(&mut connector).await {
            Failure::Fatal(s) => {
                assert_ne!(Failure::Fatal(s.clone()), broken);
                assert!(s.contains("no-such-daemon"), "{s}");
            }
            other => panic!("expected Fatal, got {other:?}"),
        }
    }
}
