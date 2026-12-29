//! [`Ensure`]: find a running daemon or spawn one, then connect to it.

use super::error::EnsureError;
use super::lifecycle::{self, DaemonHello};
use super::{AdminHandle, AppClient, EnsureConfig, check_version, platform};
use crate::Client as _;
use crate::connect::{Connect, ConnectError, Link};
#[cfg(not(windows))]
use crate::iceoryx2::{Iceoryx2Client, Iceoryx2Config};
#[cfg(windows)]
use crate::pipe_control::PipeControlClient;
#[cfg(windows)]
use crate::ws::{WsClient, WsConfig};

/// Finds the daemon at the control socket, or spawns one and waits for it to
/// be ready, then connects: a [`Connect`] whose link carries an
/// [`AdminHandle`].
///
/// Every [`connect`](Connect::connect) looks for the daemon again, so a
/// daemon that has died is started again. The spawn is detached and
/// unsupervised: the daemon is a host service that outlives the app that
/// started it, and losing a spawn race to another app's daemon is success.
///
/// An attempt fails with a [`ConnectError`] that is not retried when no
/// socket or log path can be derived, when there is no binary to spawn, when
/// the daemon is of a version this client does not talk to, and when the
/// daemon refuses the session for good. It is retried when the spawn fails
/// with the binary there, when the daemon is not ready in time, and when the
/// connection fails.
pub struct Ensure {
    cfg: EnsureConfig,
}

impl Ensure {
    /// Find or spawn the daemon `cfg` names, on every attempt.
    #[must_use]
    pub fn new(cfg: EnsureConfig) -> Self {
        Self { cfg }
    }
}

impl Connect for Ensure {
    type Client = AppClient;
    type Admin = AdminHandle;

    async fn connect(
        &mut self,
        _attempt: u32,
    ) -> Result<Link<AppClient, AdminHandle>, ConnectError> {
        let (link, _hello) = find_or_spawn(&self.cfg).await?;
        Ok(link)
    }
}

/// Find a running daemon at the (default or configured) control socket, or
/// spawn `cfg.daemon_binary` detached and await readiness; then connect.
/// Returns the link and what the daemon's `ping` said of it.
pub(super) async fn find_or_spawn(
    cfg: &EnsureConfig,
) -> Result<(Link<AppClient, AdminHandle>, DaemonHello), EnsureError> {
    let socket = cfg
        .control_socket
        .clone()
        .or_else(crate::default_control_socket)
        .ok_or(EnsureError::NoSocketPath)?;
    let log_path = cfg
        .log_path
        .clone()
        .or_else(crate::paths::default_daemon_log)
        .ok_or(EnsureError::NoSocketPath)?;
    let daemon_hello = lifecycle::ensure_daemon(
        &platform::TokioEndpoint,
        &platform::ProcessSpawner::new(log_path),
        cfg,
        &socket,
    )
    .await?;
    check_version(&daemon_hello.version)?;

    #[cfg(not(windows))]
    {
        let mut shm = Iceoryx2Config::new(socket, cfg.client_name.clone());
        shm.poll_interval = cfg.poll_interval;
        shm.event_buffer = cfg.event_buffer;
        let (client, events) = Iceoryx2Client::connect(shm).await?;
        let admin = AdminHandle::over(client.clone());
        Ok((
            Link {
                client,
                events,
                admin,
            },
            daemon_hello,
        ))
    }

    // Windows hybrid: connect the admin plane (owner-verified pipe) and the
    // data plane (WS-loopback) as two independent connections. The pipe is
    // re-verified here (owner SID + integrity) even though `ensure_daemon`
    // already pinged it — `connect_verified` is the security boundary for
    // every privileged send, not a one-time probe.
    #[cfg(windows)]
    {
        let admin = AdminHandle::over(PipeControlClient::connect(&socket).await?);
        let url = cfg
            .ws_data_url
            .clone()
            .unwrap_or_else(|| super::DEFAULT_WS_DATA_ENDPOINT.to_string());
        let mut ws = WsConfig::new(url);
        ws.event_buffer = cfg.event_buffer;
        let (client, events) = WsClient::connect(ws).await?;
        Ok((
            Link {
                client,
                events,
                admin,
            },
            daemon_hello,
        ))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    use super::*;
    use crate::ConnectCause;
    use crate::protocol::uds::{Reply, RequestFrame};

    /// Answer one `ping` on `listener` as a daemon of `version`.
    async fn answer_one_ping(listener: tokio::net::UnixListener, version: &str) {
        let (stream, _) = listener.accept().await.unwrap();
        let (read, mut write) = stream.into_split();
        let line = BufReader::new(read).lines().next_line().await.unwrap();
        let request: RequestFrame = serde_json::from_str(&line.expect("a request")).unwrap();
        let pong = Reply::pong(version, "file", datamancer_core::Switch::HostedWaiting);
        let mut reply = serde_json::to_vec(&pong.with_id(request.id)).unwrap();
        reply.push(b'\n');
        write.write_all(&reply).await.unwrap();
    }

    /// With nothing at the socket the first connect tries to spawn; once a
    /// daemon answers there, the second finds it and spawns nothing.
    #[tokio::test]
    async fn a_second_connect_finds_or_spawns_again() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
        let binary = dir.path().join("no-such-datamancerd");
        let mut cfg = EnsureConfig::new(&binary, "test-client");
        cfg.control_socket = Some(socket.clone());
        cfg.log_path = Some(dir.path().join("daemon.log"));
        let mut ensure = Ensure::new(cfg);

        let Err(first) = ensure.connect(1).await else {
            panic!("connected to nothing");
        };
        assert_eq!(
            first,
            ConnectError::fatal(ConnectCause::DaemonMissing { binary })
        );

        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        tokio::spawn(answer_one_ping(listener, "999.0.0"));
        let Err(second) = ensure.connect(2).await else {
            panic!("connected to a fake daemon");
        };
        assert_eq!(
            second,
            ConnectError::fatal(ConnectCause::VersionSkew {
                daemon: "999.0.0".into(),
                client: env!("CARGO_PKG_VERSION").into(),
            })
        );
    }
}
