//! The WS listener: bind, accept, and for each socket a task that shakes hands
//! and then serves the connection.
//! Its own bind/posture, separate from the loopback read-only web UI, because
//! this surface is mutating and network-reachable.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::Stop;
use super::conn::{admit, serve_admitted};
use crate::config::WsConfig;
use crate::server::{Backends, ServerCommand};

/// How long the listener waits after a failed accept. One that has no file
/// descriptor to accept with fails again at once.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// How many connections may be in their handshake at once, or `max_connections` if
/// that is more, so that as many clients as there are places can come together.
/// They hold no place themselves, which would let a peer without the token keep
/// others out; past the limit, the oldest is let go for the newest.
const UNFINISHED_AT_LEAST: usize = 64;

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

    // Hard cap on concurrent connections. Each takes one place as its handshake
    // is accepted, and gives it back when it ends, so an abusive or runaway client
    // cannot exhaust memory, FDs, or session state by opening connections without
    // bound.
    let places = Arc::new(Semaphore::new(cfg.max_connections));
    let unfinished_limit = cfg.max_connections.max(UNFINISHED_AT_LEAST);
    // What ends each handshake under way, the oldest first.
    let mut unfinished: VecDeque<CancellationToken> = VecDeque::new();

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
                    unfinished.retain(|handshake| !handshake.is_cancelled());
                    if unfinished.len() == unfinished_limit
                        && let Some(oldest) = unfinished.pop_front()
                    {
                        tracing::warn!(
                            newest = %peer,
                            max = unfinished_limit,
                            "too many ws handshakes under way; dropping the oldest",
                        );
                        oldest.cancel();
                    }
                    let handshake = stop.accepting.child_token();
                    unfinished.push_back(handshake.clone());
                    let admitted = admit(
                        tcp,
                        peer,
                        auth_token.clone(),
                        Arc::clone(&places),
                        handshake.clone(),
                    );
                    let serving = stop.serving.clone();
                    let (cmd_tx, backends) = (cmd_tx.clone(), backends.clone());
                    conns.spawn(async move {
                        let admitted = admitted.await;
                        // It is under way no more.
                        handshake.cancel();
                        if let Some(admitted) = admitted {
                            serve_admitted(admitted, channel_depth, serving, cmd_tx, backends)
                                .await;
                        }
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

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use datamancer::transport_ws::WS_SUBPROTOCOL;
    use tokio::io::AsyncReadExt as _;
    use tokio::net::TcpStream;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
    use tokio_tungstenite::tungstenite::{self, http::StatusCode};
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

    use super::*;
    use crate::config::Config;
    use crate::server::tests::backends_in;

    /// A served surface, which ends with this.
    struct Surface {
        addr: SocketAddr,
        serve: tokio::task::JoinHandle<std::io::Result<()>>,
        _dir: tempfile::TempDir,
    }

    impl Drop for Surface {
        fn drop(&mut self) {
            self.serve.abort();
        }
    }

    impl Surface {
        /// One with this many places, for peers with the token "right".
        async fn with_places(places: usize) -> Self {
            let cfg =
                format!("[ws]\nport = 0\nmax_connections = {places}\nauth_token = \"right\"\n");
            let cfg = Config::parse(&cfg).expect("config").ws.expect("ws");
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let addr = listener.local_addr().expect("addr");
            let dir = tempfile::tempdir().expect("tempdir");
            let datamancer = datamancer::Datamancer::builder().build().expect("build");
            let backends = backends_in(datamancer, dir.path());
            let (cmd_tx, _) = mpsc::channel(1);
            let serve = tokio::spawn(serve(listener, cfg, Stop::default(), cmd_tx, backends));
            Self {
                addr,
                serve,
                _dir: dir,
            }
        }

        /// A peer that connects and says nothing.
        async fn silent(&self) -> TcpStream {
            TcpStream::connect(self.addr).await.expect("connect")
        }

        /// A client that connects with `token`, or the status it is refused with.
        async fn client(
            &self,
            token: &str,
        ) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>, StatusCode> {
            let mut request = format!("ws://{}/", self.addr)
                .into_client_request()
                .expect("request");
            let token = format!("Bearer {token}");
            for (name, value) in [
                ("authorization", &*token),
                ("sec-websocket-protocol", WS_SUBPROTOCOL),
            ] {
                let value = value.parse().expect("header");
                request.headers_mut().insert(name, value);
            }
            match tokio_tungstenite::connect_async(request).await {
                Ok((ws, _)) => Ok(ws),
                Err(tungstenite::Error::Http(refusal)) => Err(refusal.status()),
                Err(other) => panic!("no answer: {other}"),
            }
        }
    }

    /// Whether the daemon closes `peer`'s connection `within` this time.
    async fn is_let_go(peer: &mut TcpStream, within: Duration) -> bool {
        let mut byte = [0];
        let read = tokio::time::timeout(within, peer.read(&mut byte)).await;
        matches!(read, Ok(Ok(0) | Err(_)))
    }

    #[tokio::test]
    async fn peers_that_say_nothing_keep_no_client_out() {
        let surface = Surface::with_places(2).await;
        let mut silent = Vec::new();
        for _ in 0..UNFINISHED_AT_LEAST + 2 {
            silent.push(surface.silent().await);
        }
        surface.client("right").await.expect("a place is free");

        // The client and the last ones pushed the first ones out.
        for peer in &mut silent[..3] {
            assert!(is_let_go(peer, Duration::from_secs(1)).await, "still held");
        }
        let last = silent.last_mut().expect("one");
        let soon = Duration::from_millis(50);
        assert!(!is_let_go(last, soon).await, "the newest is let go");
    }

    /// As when every client comes back at once after the daemon restarts.
    #[tokio::test]
    async fn as_many_may_shake_hands_at_once_as_there_are_places() {
        let places = UNFINISHED_AT_LEAST + 10;
        let surface = Surface::with_places(places).await;
        let mut slow = Vec::new();
        for _ in 0..places {
            slow.push(surface.silent().await);
        }
        let soon = Duration::from_millis(200);
        assert!(!is_let_go(&mut slow[0], soon).await, "the oldest is let go");
    }

    #[tokio::test]
    async fn a_client_past_the_cap_is_told_so_and_one_without_the_token_is_not() {
        let surface = Surface::with_places(2).await;
        let first = surface.client("right").await.expect("a place");
        let _second = surface.client("right").await.expect("a place");
        let refused = surface.client("right").await.expect_err("both are taken");
        assert_eq!(refused, StatusCode::SERVICE_UNAVAILABLE);
        let refused = surface.client("wrong").await.expect_err("no token");
        assert_eq!(refused, StatusCode::UNAUTHORIZED);

        drop(first);
        let freed = async {
            while surface.client("right").await.is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let freed = tokio::time::timeout(Duration::from_secs(5), freed).await;
        freed.expect("its place is free again");
    }
}
