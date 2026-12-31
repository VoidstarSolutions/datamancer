//! The admin calls of a link that [`Ensure`](super::Ensure) made.

use std::fmt;
#[cfg(windows)]
use std::sync::Arc;

use datamancer_core::{HealthView, ProviderId};
#[cfg(windows)]
use tokio::net::windows::named_pipe::NamedPipeClient;

use super::{AdminError, Applied, DaemonConfig};
use crate::ProviderCredentials;
use crate::codes::Code;
use crate::error::ClientError;
#[cfg(not(windows))]
use crate::iceoryx2::Iceoryx2Client;
use crate::link::LinkEnd;
#[cfg(windows)]
use crate::pipe_control::PipeControlClient;
use crate::protocol::control::{BrokerageStatus, Check, Reply, Request};

/// The admin calls of one link: the daemon's health, its live/paper mode, its
/// credentials, its providers and config, and its shutdown.
///
/// A handle is valid while its link's client is open: drop it with the
/// [`Link`](crate::Link). What it does once the client is
/// [closed](crate::Client::close) is unspecified and differs by platform.
///
/// Off Windows it is a clone of the link's client and makes no connection of
/// its own: its calls share the client's session, run beside the client's
/// calls, and fail once that session has ended. While a handle is held the
/// session stays open, as it does for any clone of the client, until it is
/// closed.
///
/// Every method takes `&self`, and clones share the one session.
#[cfg(not(windows))]
#[derive(Clone)]
pub struct AdminHandle {
    client: Iceoryx2Client,
}

/// The admin calls of one link: the daemon's health, its live/paper mode, its
/// credentials, its providers and config, and its shutdown.
///
/// A handle is valid while its link's client is open: drop it with the
/// [`Link`](crate::Link). What it does once the client is
/// [closed](crate::Client::close) is unspecified and differs by platform.
///
/// On Windows its calls go over a control pipe that the link's client does
/// not use, and that closes when the last clone is dropped, not when the
/// client is closed. They take turns on the pipe,
/// one round trip each, and
/// [fail in their own way](Self#failures-common-to-every-admin-call). A call
/// may be dropped: its answer goes to no other call. One dropped while its
/// request is being written leaves the pipe unusable, and every later call
/// fails with [`ClientError::Transport`] until another link is made. So does
/// one whose answer is too large for the pipe to hold and goes unread for
/// [`STALL_LIMIT`](crate::STALL_LIMIT), since the daemon then closes the pipe.
///
/// Every method takes `&self`, and clones share the one pipe.
#[cfg(windows)]
#[derive(Clone)]
pub struct AdminHandle {
    /// Locked for one round trip: the pipe answers one request at a time.
    pipe: Arc<tokio::sync::Mutex<PipeControlClient<NamedPipeClient>>>,
}

impl fmt::Debug for AdminHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdminHandle").finish_non_exhaustive()
    }
}

/// # Failures common to every admin call
///
/// The `# Errors` of each call lists its own refusals. Each can also be
/// [`ClientError::Refused`], with a code that
/// [`Client`](crate::Client#failures-common-to-every-call) lists for every call
/// among others, or [`ClientError::RequestTooLong`], and can fail without an
/// answer it can use, which reads differently by platform.
///
/// On Unix the admin calls share the one connection with the client's calls:
///
/// - [`ClientError::Ended`] when the connection has ended, before the call or
///   while it waited;
/// - [`ClientError::TimedOut`] when no answer came within the daemon's own bound
///   and [`MISSED_BEATS`](crate::LinkWatch::MISSED_BEATS) beats more;
/// - [`ClientError::Transport`] when the reply cannot be read or lacks what was
///   asked for. The connection goes on.
///
/// On Windows they go over a control pipe of their own, one at a time, and
/// neither `Ended` nor `TimedOut` is returned:
///
/// - [`ClientError::Transport`] stands for all of it: a pipe that has closed,
///   before the call or while it waited, a read or write that failed, and a
///   reply that cannot be read or lacks what was asked for. Once the pipe has
///   closed or a write to it has failed, every later admin call fails so until
///   another link is made; after an unreadable reply the pipe goes on.
///   [`ClientError::verdict`] is `None` for all of them, and the client's
///   [`link`](crate::Client::link) says nothing of the pipe;
/// - a call has no limit on the client's side. It waits until the daemon answers,
///   which refuses it [`Code::TimedOut`] when its own bound runs out, or until
///   the pipe closes.
impl AdminHandle {
    /// The admin calls of `client`'s session.
    #[cfg(not(windows))]
    pub(super) fn over(client: Iceoryx2Client) -> Self {
        Self { client }
    }

    /// The admin calls made over `pipe`.
    #[cfg(windows)]
    pub(super) fn over(pipe: PipeControlClient<NamedPipeClient>) -> Self {
        Self {
            pipe: Arc::new(tokio::sync::Mutex::new(pipe)),
        }
    }

    /// Route an admin (control-plane) request and map the reply to the
    /// two-layer error model. Unix: the iceoryx2 client's UDS control. Windows:
    /// the owner-DACL named pipe — the reject-to-`ClientError::Refused` mapping
    /// (which `Iceoryx2Client::control_request` does on unix) is applied here.
    #[cfg(not(windows))]
    async fn admin_request(&self, req: &Request) -> Result<Reply, ClientError<AdminError>> {
        self.client.control_request(req).await
    }

    #[cfg(windows)]
    async fn admin_request(&self, req: &Request) -> Result<Reply, ClientError<AdminError>> {
        let reply = self.pipe.lock().await.request(req).await?;
        reply.into_result().map_err(ClientError::Refused)
    }

    /// The daemon's app-facing health view, reduced and stamped daemon-side
    /// (version, credential backend, `schema_version`). The version gate of
    /// [`Ensure`](super::Ensure) makes daemon/client schema skew
    /// unrepresentable in practice; the
    /// `schema_version` field is the detectable degradation if it ever isn't.
    ///
    /// # Errors
    ///
    /// The failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn health(&self) -> Result<HealthView, ClientError<AdminError>> {
        let reply = self.admin_request(&Request::Health).await?;
        reply
            .health
            .ok_or_else(|| admin_protocol_error("ok health reply missing health payload"))
    }

    /// Set the live/paper mode the whole daemon runs in. `Ok` means the
    /// daemon persisted the mode sent and now runs in it; the daemon persists
    /// the choice before it applies it. [`health`](Self::health) reports the
    /// switch as it stands.
    ///
    /// # Arguments
    ///
    /// - `mode`: the [`Mode`](crate::Mode) to run in.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them
    /// [`Code::PermissionDenied`], [`Code::Config`] (here it means only that
    /// the daemon could not write the mode file) or
    /// [`Code::Internal`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    ///
    /// Where [`ClientError::may_have_taken_effect`] is true of the error, the
    /// choice may be persisted, running or not: set it again, on another link
    /// if [`ClientError::verdict`] is
    /// [`Verdict::Relink`](crate::codes::Verdict::Relink) or the connection has
    /// ended. [`health`](Self::health) shows only the mode running. Any other
    /// error leaves the mode as it was.
    pub async fn set_mode(
        &self,
        mode: datamancer_provider::Mode,
    ) -> Result<(), ClientError<AdminError>> {
        self.admin_request(&Request::SetMode { mode }).await?;
        Ok(())
    }

    /// Check `credentials` against `brokerage` for `mode`. Nothing is stored
    /// or applied, and the running providers are not touched. The daemon ends
    /// the check within
    /// [`CHECK_DEADLINE`](crate::protocol::control::CHECK_DEADLINE): a provider
    /// that has not answered by then gives
    /// [`Outcome::Unreachable`](crate::protocol::control::Outcome::Unreachable).
    ///
    /// # Arguments
    ///
    /// - `brokerage`: the brokerage, such as `alpaca`.
    /// - `mode`: the mode to check the key for, whatever mode the daemon
    ///   runs in.
    /// - `credentials`: the key to check.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them
    /// [`Code::UnknownProvider`] (no such brokerage), [`Code::BadRequest`]
    /// (credentials of a shape the brokerage does not take) or
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn check_credentials(
        &self,
        brokerage: &ProviderId,
        mode: datamancer_provider::Mode,
        credentials: ProviderCredentials,
    ) -> Result<Check, ClientError<AdminError>> {
        self.check(brokerage, mode, Some(credentials)).await
    }

    /// Check the key `brokerage`'s entries hold for `mode`, as
    /// [`check_credentials`](Self::check_credentials) checks a given key.
    /// When no entry holds one, the check's outcome is
    /// [`Outcome::NothingHeld`](crate::protocol::control::Outcome::NothingHeld).
    ///
    /// # Arguments
    ///
    /// - `brokerage`: the brokerage, such as `alpaca`.
    /// - `mode`: the mode to check the key for, whatever mode the daemon
    ///   runs in.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them
    /// [`Code::UnknownProvider`] (no such brokerage) or
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn check_held_credentials(
        &self,
        brokerage: &ProviderId,
        mode: datamancer_provider::Mode,
    ) -> Result<Check, ClientError<AdminError>> {
        self.check(brokerage, mode, None).await
    }

    /// One `check-credentials` request: of `credentials`, or with `None` of
    /// the held key.
    async fn check(
        &self,
        brokerage: &ProviderId,
        mode: datamancer_provider::Mode,
        credentials: Option<ProviderCredentials>,
    ) -> Result<Check, ClientError<AdminError>> {
        let reply = self
            .admin_request(&Request::CheckCredentials {
                brokerage: brokerage.clone(),
                mode,
                credentials,
            })
            .await?;
        check_from(reply)
    }

    /// Report, per brokerage, whether its key was accepted, and per entry
    /// the key it holds and its state.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn provider_status(&self) -> Result<Vec<BrokerageStatus>, ClientError<AdminError>> {
        let reply = self.admin_request(&Request::ProviderStatus).await?;
        status_from(reply)
    }

    /// Store (create or rotate) provider credentials in the daemon's broker.
    /// Applies live: a configured provider reconnects with the new
    /// credentials. A key [`check_credentials`](Self::check_credentials)
    /// would answer unsendable for is refused and nothing is stored.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them [`Code::UnknownProvider`],
    /// [`Code::BadRequest`], [`Code::KeyUnsendable`] (a key no check would
    /// send), [`Code::CredentialBackendUnavailable`] or
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    ///
    /// Where [`ClientError::may_have_taken_effect`] is true of the error, the
    /// change may be stored, running or not: make the same call again, on
    /// another link if [`ClientError::verdict`] is
    /// [`Verdict::Relink`](crate::codes::Verdict::Relink) or the connection has
    /// ended.
    /// [`get_credentials`](Self::get_credentials) shows only what is stored.
    pub async fn set_credentials(
        &self,
        provider: &ProviderId,
        credentials: ProviderCredentials,
    ) -> Result<(), ClientError<AdminError>> {
        self.admin_request(&Request::SetCredentials {
            provider: provider.clone(),
            credentials,
        })
        .await
        .map(|_| ())
    }

    /// Read back stored credentials for `provider`; `None` when none are
    /// stored.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them [`Code::UnknownProvider`],
    /// [`Code::CredentialBackendUnavailable`] or [`Code::PermissionDenied`];
    /// and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn get_credentials(
        &self,
        provider: &ProviderId,
    ) -> Result<Option<ProviderCredentials>, ClientError<AdminError>> {
        let reply = self
            .admin_request(&Request::GetCredentials {
                provider: provider.clone(),
            })
            .await?;
        Ok(reply.credentials)
    }

    /// Remove stored credentials for `provider` and withdraw them from the
    /// running provider, which parks until
    /// [`set_credentials`](Self::set_credentials) delivers a pair. The reply
    /// does not wait for the key to be out of use; the full contract is on
    /// [`Request::ClearCredentials`].
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them [`Code::UnknownProvider`],
    /// [`Code::CredentialBackendUnavailable`] or [`Code::PermissionDenied`];
    /// and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    ///
    /// Where [`ClientError::may_have_taken_effect`] is true of the error, the
    /// change may be stored, running or not: make the same call again, on
    /// another link if [`ClientError::verdict`] is
    /// [`Verdict::Relink`](crate::codes::Verdict::Relink) or the connection has
    /// ended.
    /// [`get_credentials`](Self::get_credentials) shows only what is stored.
    pub async fn clear_credentials(
        &self,
        provider: &ProviderId,
    ) -> Result<(), ClientError<AdminError>> {
        self.admin_request(&Request::ClearCredentials {
            provider: provider.clone(),
        })
        .await
        .map(|_| ())
    }

    /// Fetch the daemon's current config.
    ///
    /// # Errors
    ///
    /// The failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn get_config(&self) -> Result<DaemonConfig, ClientError<AdminError>> {
        let reply = self.admin_request(&Request::GetConfig).await?;
        daemon_config_from(&reply)
    }

    /// Enable (or re-configure) a compiled-in provider. `settings` is the
    /// provider's config-section shape, e.g.
    /// `json!({"account_type": "live"})`; pass `json!({})` for defaults.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them [`Code::UnknownProvider`],
    /// [`Code::UnknownConfigField`], [`Code::BadRequest`] or
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    ///
    /// Where [`ClientError::may_have_taken_effect`] is true of the error, the
    /// change may be stored, running or not: make the same call again, on
    /// another link if [`ClientError::verdict`] is
    /// [`Verdict::Relink`](crate::codes::Verdict::Relink) or the connection has
    /// ended.
    /// [`get_config`](Self::get_config) shows only what is running.
    pub async fn configure_provider(
        &self,
        provider: &ProviderId,
        settings: serde_json::Value,
    ) -> Result<Applied, ClientError<AdminError>> {
        let reply = self
            .admin_request(&Request::ConfigureProvider {
                provider: provider.clone(),
                settings,
            })
            .await?;
        Ok(applied_from(&reply))
    }

    /// Disable a compiled-in provider. Stored credentials are untouched;
    /// re-enabling reuses them.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them [`Code::UnknownProvider`] or
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    ///
    /// Where [`ClientError::may_have_taken_effect`] is true of the error, the
    /// change may be stored, running or not: make the same call again, on
    /// another link if [`ClientError::verdict`] is
    /// [`Verdict::Relink`](crate::codes::Verdict::Relink) or the connection has
    /// ended.
    /// [`get_config`](Self::get_config) shows only what is running.
    pub async fn remove_provider(
        &self,
        provider: &ProviderId,
    ) -> Result<Applied, ClientError<AdminError>> {
        let reply = self
            .admin_request(&Request::RemoveProvider {
                provider: provider.clone(),
            })
            .await?;
        Ok(applied_from(&reply))
    }

    /// Deliberately stop the daemon (graceful drain). It returns once the
    /// daemon has accepted; the connection ends when the daemon has drained,
    /// and the calls after that fail. The link's event stream goes on
    /// to its end: its last item is
    /// [`ControlKind::SessionClosing`], unless the drain is cut short. Keep
    /// reading that stream, or drop it, if it is of the same-host client
    /// ([`Iceoryx2Client`](crate::iceoryx2::Iceoryx2Client)): one left unread
    /// can slow the daemon's drain, as one of a WebSocket client cannot.
    ///
    /// Returns `Ok` too when another shutdown or a stop signal got there first:
    /// the daemon answers [`Code::ShuttingDown`], or closes the connection
    /// saying that it is shutting down ([`LinkEnd::Shutdown`]).
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] with [`Code::PermissionDenied`], and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    /// One that says the connection failed can also mean that the daemon stopped
    /// before it could answer.
    ///
    /// [`ControlKind::SessionClosing`]: datamancer_core::ControlKind::SessionClosing
    pub async fn shutdown_daemon(&self) -> Result<(), ClientError<AdminError>> {
        shutdown_outcome(self.admin_request(&Request::Shutdown).await)
    }
}

/// An ok reply that lacks what was asked for, as the platform's
/// [`AdminError`].
fn admin_protocol_error(msg: &str) -> ClientError<AdminError> {
    ClientError::Transport(AdminError::Protocol(msg.to_string()))
}

/// Map an ok `get-config` reply to [`DaemonConfig`], or a transport error if
/// the reply is missing its `config` payload.
fn daemon_config_from(reply: &Reply) -> Result<DaemonConfig, ClientError<AdminError>> {
    let config = reply
        .config
        .clone()
        .ok_or_else(|| admin_protocol_error("ok get-config reply missing config payload"))?;
    Ok(DaemonConfig {
        config,
        restart_required: reply.restart_required.unwrap_or(false),
    })
}

/// A shutdown's outcome: the daemon stopping because of an earlier shutdown
/// or a stop signal is the outcome the asker wanted, whether it says so or
/// closes the connection before it answers.
fn shutdown_outcome(
    reply: Result<Reply, ClientError<AdminError>>,
) -> Result<(), ClientError<AdminError>> {
    match reply {
        Ok(_) | Err(ClientError::Ended(LinkEnd::Shutdown)) => Ok(()),
        Err(ClientError::Refused(refusal)) if refusal.code == Code::ShuttingDown => Ok(()),
        Err(e) => Err(e),
    }
}

/// The check carried by an ok `check-credentials` reply.
fn check_from(reply: Reply) -> Result<Check, ClientError<AdminError>> {
    reply
        .check
        .ok_or_else(|| admin_protocol_error("ok check-credentials reply missing check payload"))
}

/// The rows carried by an ok `provider-status` reply.
fn status_from(reply: Reply) -> Result<Vec<BrokerageStatus>, ClientError<AdminError>> {
    reply
        .brokerages
        .ok_or_else(|| admin_protocol_error("ok provider-status reply missing brokerages payload"))
}

/// How an ok config-mutation reply says it took effect; a reply that does
/// not say reads [`Applied::Live`].
fn applied_from(reply: &Reply) -> Applied {
    reply.applied.unwrap_or(Applied::Live)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codes::{Refusal, Verdict};

    /// A shutdown someone else already started still stops the daemon, so
    /// the asker hears it succeeded; other refusals and failures stay errors.
    #[test]
    fn a_shutdown_already_under_way_counts_as_done() {
        let refused = |code: Code| -> Result<Reply, ClientError<AdminError>> {
            Err(ClientError::Refused(Refusal::new(
                code,
                Verdict::Relink,
                "",
            )))
        };
        assert!(shutdown_outcome(Ok(Reply::ok())).is_ok());
        assert!(shutdown_outcome(refused(Code::ShuttingDown)).is_ok());
        assert!(matches!(
            shutdown_outcome(refused(Code::PermissionDenied)),
            Err(ClientError::Refused(Refusal { code, .. })) if code == Code::PermissionDenied
        ));
    }

    /// A daemon that said it was shutting down and closed the connection
    /// before its answer came has stopped; any other end says nothing of it.
    #[test]
    fn a_connection_the_shutdown_ended_counts_as_done() {
        assert!(shutdown_outcome(Err(ClientError::Ended(LinkEnd::Shutdown))).is_ok());
        for end in [
            LinkEnd::Closed,
            LinkEnd::lost("gone"),
            LinkEnd::unreadable("not JSON"),
        ] {
            let outcome = shutdown_outcome(Err(ClientError::Ended(end.clone())));
            assert!(
                matches!(&outcome, Err(ClientError::Ended(e)) if *e == end),
                "{outcome:?}"
            );
        }
    }

    #[test]
    fn applied_from_maps_restart_required() {
        let reply = Reply::applied_restart_required();
        assert_eq!(applied_from(&reply), Applied::RestartRequired);
    }

    #[test]
    fn applied_from_maps_live() {
        let reply = Reply::applied_live();
        assert_eq!(applied_from(&reply), Applied::Live);
    }

    #[test]
    fn applied_from_defaults_to_live_when_absent() {
        let reply = Reply::from_config(serde_json::json!({}), false);
        assert!(reply.applied.is_none());
        assert_eq!(applied_from(&reply), Applied::Live);
    }

    #[test]
    fn daemon_config_from_reads_config_and_restart_flag() {
        let reply = Reply::from_config(serde_json::json!({"providers": {}}), true);
        let config = daemon_config_from(&reply).expect("config payload present");
        assert_eq!(config.config, serde_json::json!({"providers": {}}));
        assert!(config.restart_required);
    }

    #[test]
    fn daemon_config_from_missing_config_is_transport_error() {
        let reply = Reply::applied_live();
        match daemon_config_from(&reply) {
            // The concrete transport type is `AdminError` (platform-specific);
            // assert on its `Display` so the test holds on both the iceoryx2
            // (unix) and named-pipe (Windows) admin errors.
            Err(ClientError::Transport(e)) => {
                assert!(e.to_string().contains("config"));
            }
            other => panic!("expected Transport(_), got {other:?}"),
        }
    }

    #[test]
    fn check_from_reads_the_check() {
        let check = Check::accepted();
        let reply = Reply::checked(check.clone());
        assert_eq!(check_from(reply).expect("check present"), check);
    }

    #[test]
    fn check_from_missing_check_is_transport_error() {
        match check_from(Reply::ok()) {
            Err(ClientError::Transport(e)) => assert!(e.to_string().contains("check")),
            other => panic!("expected Transport(_), got {other:?}"),
        }
    }

    #[test]
    fn status_from_reads_the_brokerages() {
        assert_eq!(
            status_from(Reply::from_status(
                datamancer_core::Switch::HostedWaiting,
                Vec::new()
            ))
            .expect("brokerages present"),
            Vec::new()
        );
    }

    #[test]
    fn status_from_missing_brokerages_is_transport_error() {
        match status_from(Reply::ok()) {
            Err(ClientError::Transport(e)) => assert!(e.to_string().contains("brokerages")),
            other => panic!("expected Transport(_), got {other:?}"),
        }
    }
}
