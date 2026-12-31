//! The WS listener: bind, accept, spawn one `handle_connection` per socket.
//! Its own bind/posture, separate from the loopback read-only web UI, because
//! this surface is mutating and network-reachable.

use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;

use super::Stop;
use super::conn::handle_connection;
use crate::config::WsConfig;
use crate::server::{Backends, ServerCommand};

/// How long the listener waits after a failed accept. One that has no file
/// descriptor to accept with fails again at once.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// Bind the WS client surface's listener on `cfg`'s address. Boot binds it
/// before it starts serving, so a port already taken refuses boot rather than
/// leaving the daemon up without WS.
///
/// # Errors
///
/// `InvalidInput` when `cfg` makes no address; otherwise the bind error, with
/// the address it was for.
pub async fn bind(cfg: &WsConfig) -> std::io::Result<TcpListener> {
    let addr = cfg
        .address()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string()))?;
    TcpListener::bind(addr)
        .await
        .map_err(|e| std::io::Error::new(e.kind(), format!("[ws] cannot bind {addr}: {e}")))
}

/// Serve the WS client surface on `listener` until `stop` has taken both its
/// steps, and then until every connection has ended, or has been cut off by
/// [`drain`]. A connection puts its session's requests to the actor on
/// `cmd_tx`, and is answered the rest from `backends`.
///
/// # Errors
///
/// Propagates the listener's address error.
pub async fn serve(
    listener: TcpListener,
    cfg: WsConfig,
    stop: Stop,
    cmd_tx: mpsc::Sender<ServerCommand>,
    backends: Backends,
) -> std::io::Result<()> {
    let addr = listener.local_addr()?;

    if cfg.auth_token.is_none() {
        if addr.ip().is_loopback() {
            tracing::warn!(%addr, "ws surface has no auth_token (loopback only; set [ws].auth_token before exposing)");
        } else {
            tracing::warn!(%addr, "ws surface bound OFF-LOOPBACK with NO auth_token — unauthenticated remote access; set [ws].auth_token");
        }
    }
    tracing::info!(%addr, "datamancerd ws client surface listening");

    let auth_token = cfg.auth_token.map(Arc::new);
    let channel_depth = cfg.channel_depth;

    let mut conns: JoinSet<()> = JoinSet::new();

    // Hard cap on concurrent connections. Each accept takes one owned permit,
    // moved into its task and released on drop when the connection ends — so an
    // abusive/runaway client cannot exhaust memory, FDs, or session state by
    // opening connections without bound. Accepts past the cap close immediately.
    let conn_limit = Arc::new(Semaphore::new(cfg.max_connections));

    loop {
        tokio::select! {
            () = stop.accepting.cancelled() => break,
            // Continuously reap finished connections. A `JoinSet` retains each
            // completed task's handle until it is joined, so without this the set
            // would grow unbounded over the daemon's lifetime as short-lived
            // clients come and go. Empty-set `join_next()` yields `None`, which
            // simply disables this branch for that iteration.
            Some(_) = conns.join_next() => {}
            accepted = listener.accept() => match accepted {
                Ok((tcp, peer)) => {
                    let Ok(permit) = Arc::clone(&conn_limit).try_acquire_owned() else {
                        tracing::warn!(
                            %peer,
                            max = cfg.max_connections,
                            "ws connection cap reached; rejecting new connection",
                        );
                        drop(tcp);
                        continue;
                    };
                    let connection = handle_connection(
                        tcp,
                        peer,
                        auth_token.clone(),
                        channel_depth,
                        stop.clone(),
                        cmd_tx.clone(),
                        backends.clone(),
                    );
                    conns.spawn(async move {
                        // Held for the connection's lifetime; releases on drop.
                        let _permit = permit;
                        connection.await;
                    });
                }
                Err(e) => {
                    tracing::warn!(error = %e, "ws accept failed");
                    tokio::select! {
                        () = stop.accepting.cancelled() => break,
                        () = tokio::time::sleep(ACCEPT_PAUSE) => {}
                    }
                }
            },
        }
    }

    drop(listener);
    stop.serving.cancelled().await;
    drain(conns).await;
    Ok(())
}

/// How long [`drain`] waits for the connections to end.
pub(super) const DRAIN_LIMIT: Duration = Duration::from_secs(3);

/// Wait up to [`DRAIN_LIMIT`] for the connections, which nothing more is read
/// from, to end. One still running then, its peer not reading, is aborted as
/// `conns` drops.
pub(super) async fn drain(mut conns: JoinSet<()>) {
    let _ = tokio::time::timeout(DRAIN_LIMIT, async {
        while conns.join_next().await.is_some() {}
    })
    .await;
}
