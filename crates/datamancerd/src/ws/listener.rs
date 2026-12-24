//! The WS listener: bind, accept, spawn one `handle_connection` per socket.
//! Its own bind/posture, separate from the loopback read-only web UI, because
//! this surface is mutating and network-reachable.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use datamancer::Datamancer;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, broadcast};
use tokio::task::JoinSet;

use crate::config::WsConfig;
use crate::ws::conn::handle_connection;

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

/// Serve the WS client surface on `listener` until `shutdown` resolves. New accepts stop once
/// shutdown fires; in-flight connections are then signalled to tear down (each
/// runs its `session.close()` → tap-log flush → clean WS Close), and their tasks
/// are drained under a bound shorter than the supervisor's own drain timeout.
///
/// # Errors
///
/// Propagates the listener's address error.
pub async fn serve(
    listener: TcpListener,
    dm: Datamancer,
    cfg: WsConfig,
    stamp: crate::server::Stamp,
    diag_interval: Duration,
    shutdown: impl Future<Output = ()> + Send + 'static,
    sessions: super::WsSessions,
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

    // Live connection tasks, plus a broadcast signal each one selects on so a
    // daemon-wide shutdown triggers their teardown (rather than leaving them
    // blocked on the socket read). Capacity 1: a single fan-out `()`.
    let mut conns: JoinSet<()> = JoinSet::new();
    let (conn_shutdown_tx, _) = broadcast::channel::<()>(1);

    // Hard cap on concurrent connections. Each accept takes one owned permit,
    // moved into its task and released on drop when the connection ends — so an
    // abusive/runaway client cannot exhaust memory, FDs, or session state by
    // opening connections without bound. Accepts past the cap close immediately.
    let conn_limit = Arc::new(Semaphore::new(cfg.max_connections));

    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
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
                    let dm = dm.clone();
                    let auth_token = auth_token.clone();
                    let conn_shutdown = conn_shutdown_tx.subscribe();
                    let sessions = sessions.clone();
                    let stamp = stamp.clone();
                    conns.spawn(async move {
                        // Held for the connection's lifetime; releases on drop.
                        let _permit = permit;
                        handle_connection(
                            tcp,
                            peer,
                            dm,
                            auth_token,
                            channel_depth,
                            stamp,
                            diag_interval,
                            conn_shutdown,
                            sessions,
                        )
                        .await;
                    });
                }
                Err(e) => tracing::warn!(error = %e, "ws accept failed"),
            },
        }
    }

    // New accepts have stopped (the accept loop broke).
    drain(&conn_shutdown_tx, conns).await;
    Ok(())
}

/// Signal every live connection to tear down, then drain their tasks under
/// a 3 s bound; a connection still running then is aborted as `conns`
/// drops. On a short `shutdown_timeout_secs` the supervisor's `ws_task`
/// await can fire first and abort the listener. The drain's second tap-log
/// flush covers what an aborted connection's session releases late.
pub(super) async fn drain(conn_shutdown_tx: &broadcast::Sender<()>, mut conns: JoinSet<()>) {
    let _ = conn_shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while conns.join_next().await.is_some() {}
    })
    .await;
}
