//! Standalone named-pipe control client for the Windows **hybrid** admin plane.
//!
//! Speaks the daemon's newline-JSON `Request`/`Reply` control vocabulary over
//! the owner-verified control pipe — the same framing as the iceoryx2 client's
//! `ControlConn`, factored out here so the app facade can drive admin ops
//! (`ping`/`health`/credentials/config/`shutdown`) on Windows **without** the
//! iceoryx2 shared-memory data plane, which does not run on Windows. The data
//! plane is carried separately by `WsClient`; this client is the control half.
//!
//! One call at a time. Each request carries an id, and a call takes only the
//! reply that echoes its own: a call that is dropped leaves its reply on the
//! pipe, and the next call skips it.

#[cfg(windows)]
use std::path::Path;

use tokio::io::{AsyncRead, AsyncWrite, ReadHalf, WriteHalf};
#[cfg(windows)]
use tokio::net::windows::named_pipe::NamedPipeClient;
use zeroize::Zeroizing;

use crate::error::ClientError;
#[cfg(windows)]
use crate::iceoryx2::Iceoryx2ClientError;
use crate::iceoryx2::write_request;
use crate::protocol::control::{
    Reply, Request, RequestFrame, RequestId, ServerLine, check_request_length, control_line,
};
use crate::reply_lines::ReplyLines;

/// Failure talking to the daemon over the control pipe. It is the
/// `AdminError` of the Windows `AdminHandle`
/// (`ClientError::Transport(PipeControlError)`); a daemon's refusal is
/// `ClientError::Refused`, not represented here.
#[derive(Debug, thiserror::Error)]
pub enum PipeControlError {
    #[error("control pipe I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("control JSON: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("{0}")]
    Protocol(String),
}

/// A serially-used named-pipe control connection. Mirrors
/// `iceoryx2::ControlConn`'s Windows arm but carries no iceoryx2 data plane.
///
/// Generic over the stream so that all but `connect` is tested on every
/// platform.
pub(crate) struct PipeControlClient<S> {
    /// The replies, in memory that is cleared: one may carry credentials.
    lines: ReplyLines<ReadHalf<S>>,
    write: WriteHalf<S>,
    /// The id the next request is sent with.
    next_id: u64,
    /// Whether a request line may be partly written, so that nothing can be
    /// sent after it.
    partly_written: bool,
}

#[cfg(windows)]
impl PipeControlClient<NamedPipeClient> {
    /// Connect to the daemon's control pipe and prepare for request/reply. The
    /// pipe's owner SID + this process's integrity are verified by
    /// [`crate::win_pipe::connect_verified`] before anything is sent, so
    /// credentials never flow to a foreign-owner endpoint.
    pub(crate) async fn connect(path: &Path) -> Result<Self, Iceoryx2ClientError> {
        let stream = crate::win_pipe::connect_verified(path).await?;
        Ok(Self::over(stream))
    }
}

impl<S: AsyncRead + AsyncWrite> PipeControlClient<S> {
    /// A client on `stream`, whose other end is trusted.
    fn over(stream: S) -> Self {
        let (read, write) = tokio::io::split(stream);
        Self {
            lines: ReplyLines::new(read),
            write,
            next_id: 1,
            partly_written: false,
        }
    }

    /// Send one `Request` and read on to its reply. One longer than the daemon
    /// takes is not sent, and the pipe goes on.
    ///
    /// Dropping the call is safe for the calls after it: its reply is skipped,
    /// and if its request was still being written, every later call fails
    /// without sending. The same holds after a write that failed. One that fails
    /// because the daemon has closed the pipe does not hide a refusal the daemon
    /// wrote first, which is then the reply.
    pub(crate) async fn request(
        &mut self,
        req: &Request,
    ) -> Result<Reply, ClientError<PipeControlError>> {
        let id = RequestId::new(self.next_id);
        self.next_id += 1;
        let line =
            control_line(&RequestFrame::new(id, req.clone())).map_err(PipeControlError::from)?;
        check_request_length(line.len() - 1)?;
        Ok(self.exchange(id, line).await?)
    }

    /// Send `line`, which carries `id`, and read on to its reply.
    async fn exchange(
        &mut self,
        id: RequestId,
        line: Zeroizing<Box<[u8]>>,
    ) -> Result<Reply, PipeControlError> {
        if self.partly_written {
            return Err(PipeControlError::Protocol(
                "the control pipe can carry no more requests: an earlier one was left partly \
                 written; connect again"
                    .to_string(),
            ));
        }
        let unsent = self.send(line).await?;
        loop {
            let Some(line) = self.lines.next().await? else {
                return Err(unsent.map_or_else(
                    || PipeControlError::Protocol("control connection closed mid-request".into()),
                    PipeControlError::Io,
                ));
            };
            match ServerLine::parse(&line) {
                Ok(ServerLine::Reply(reply)) if reply.id() == Some(id) => return Ok(*reply),
                // The refusal of the connection as a whole, which the daemon
                // then closes. A call's own refusal names it.
                Ok(ServerLine::Reply(reply)) if reply.id().is_none() && !reply.is_ok() => {
                    return Ok(*reply);
                }
                Err(unreadable) if unreadable.id == Some(id) => {
                    return Err(unreadable.source.into());
                }
                // The reply to a call that was dropped, or a line that names no
                // request.
                Ok(_) | Err(_) => {}
            }
        }
    }

    /// Write `line`, as [`write_request`] does. It may carry credentials, so
    /// its memory is cleared once it is written, once the write fails, and when
    /// the call is dropped.
    async fn send(
        &mut self,
        line: Zeroizing<Box<[u8]>>,
    ) -> std::io::Result<Option<std::io::Error>> {
        // Still set if the write fails or this call is dropped in it.
        self.partly_written = true;
        let unsent = write_request(&mut self.write, &line).await?;
        self.partly_written = unsent.is_some();
        Ok(unsent)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::FutureExt as _;
    use tokio::io::{
        AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader, DuplexStream,
    };

    use super::*;
    use crate::codes::Code;
    use crate::protocol::control::MAX_REQUEST_LINE;
    use crate::protocol::control::tests::{assert_too_long, request_of_length};

    /// The id a request line carries.
    pub(super) fn id_of(line: &str) -> u64 {
        let line: serde_json::Value = serde_json::from_str(line).expect("a JSON line");
        line["id"].as_u64().expect("the request carries an id")
    }

    /// A client and the daemon's end of a stream that holds `room` bytes.
    fn client_and_daemon(room: usize) -> (PipeControlClient<DuplexStream>, DuplexStream) {
        let (ours, daemon) = tokio::io::duplex(room);
        (PipeControlClient::over(ours), daemon)
    }

    /// A call dropped once its request was sent leaves its answer on the way.
    /// The next call skips it, and lines that name no request, and gets its own.
    #[tokio::test(start_paused = true)]
    async fn the_late_answer_to_a_dropped_call_is_not_taken_for_the_next_calls() {
        let (mut client, daemon) = client_and_daemon(4096);
        assert!(
            client.request(&Request::Shutdown).now_or_never().is_none(),
            "nothing has answered yet"
        );

        let served = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(daemon);
            let mut lines = BufReader::new(read).lines();
            let dropped = id_of(&lines.next_line().await.unwrap().unwrap());
            let asked = id_of(&lines.next_line().await.unwrap().unwrap());
            let replies = format!(
                "{{\"ok\":true,\"id\":{dropped}}}\n{{\"ok\":true}}\nnot json\n\
                 {{\"ok\":false,\"error\":\"no\",\"code\":\"permission_denied\",\
                 \"verdict\":\"never\",\"id\":{asked}}}\n"
            );
            write.write_all(replies.as_bytes()).await.unwrap();
        });
        let reply = tokio::time::timeout(Duration::from_secs(5), client.request(&Request::Ping))
            .await
            .expect("the second call is answered")
            .expect("a reply");
        assert_eq!(reply.code, Some(Code::PermissionDenied), "{reply:?}");
        served.await.unwrap();
    }

    /// A request one byte over the longest line is refused here and not sent, and
    /// the next call goes on.
    #[tokio::test(start_paused = true)]
    async fn a_request_over_the_line_limit_is_refused_and_not_sent() {
        let (mut client, daemon) = client_and_daemon(4096);
        let too_long = request_of_length(MAX_REQUEST_LINE + 1);

        let refused = client.request(&too_long).now_or_never();

        assert_too_long(&refused.expect("refused at once"));
        let served = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(daemon);
            let line = BufReader::new(read).lines().next_line().await;
            let reply = format!(
                "{{\"ok\":true,\"id\":{}}}\n",
                id_of(&line.unwrap().unwrap())
            );
            write.write_all(reply.as_bytes()).await.unwrap();
        });
        assert!(client.request(&Request::Ping).await.expect("a reply").ok);
        served.await.unwrap();
    }

    /// The line a daemon refuses a connection with. It names no request.
    const CONNECTION_REFUSED: &[u8] =
        b"{\"ok\":false,\"error\":\"no\",\"code\":\"integrity_rejected\",\
        \"verdict\":\"refused\"}\n";

    /// A refusal that names no request is of the connection as a whole, which
    /// the daemon then closes: the waiting call gets it.
    #[tokio::test(start_paused = true)]
    async fn a_refused_connection_says_why_to_the_call_that_waits() {
        let (mut client, mut daemon) = client_and_daemon(4096);
        daemon.write_all(CONNECTION_REFUSED).await.unwrap();
        daemon.shutdown().await.unwrap();
        let reply = client.request(&Request::Ping).await.expect("a reply");
        assert_eq!(reply.code, Some(Code::IntegrityRejected), "{reply:?}");
    }

    /// The same when the daemon has gone before the call writes: the refusal it
    /// wrote first is still there to read.
    #[tokio::test(start_paused = true)]
    async fn a_refused_connection_says_why_to_a_call_that_can_no_longer_write() {
        let (mut client, mut daemon) = client_and_daemon(4096);
        daemon.write_all(CONNECTION_REFUSED).await.unwrap();
        drop(daemon);
        let reply = client.request(&Request::Ping).await.expect("a reply");
        assert_eq!(reply.code, Some(Code::IntegrityRejected), "{reply:?}");
    }

    /// A call dropped with its request partly written leaves half a line on
    /// the stream. Every later call fails and sends nothing after it.
    #[tokio::test(start_paused = true)]
    async fn a_call_dropped_while_it_writes_leaves_the_client_unusable() {
        let (mut client, mut daemon) = client_and_daemon(8);
        assert!(
            client.request(&Request::Shutdown).now_or_never().is_none(),
            "the request does not fit"
        );

        let sent = tokio::spawn(async move {
            let mut sent = Vec::new();
            daemon.read_to_end(&mut sent).await.unwrap();
            sent
        });
        for _ in 0..2 {
            let later =
                tokio::time::timeout(Duration::from_secs(5), client.request(&Request::Ping))
                    .await
                    .expect("a later call does not wait");
            assert!(
                matches!(&later, Err(ClientError::Transport(PipeControlError::Protocol(why))) if why.contains("partly written")),
                "{later:?}"
            );
        }
        drop(client);
        assert_eq!(
            sent.await.unwrap().len(),
            8,
            "nothing follows the half line"
        );
    }

    /// An answer that cannot be read fails the call it answers, and the next
    /// call goes on.
    #[tokio::test(start_paused = true)]
    async fn an_unreadable_answer_fails_only_its_own_call() {
        let (mut client, daemon) = client_and_daemon(4096);
        let served = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(daemon);
            let mut lines = BufReader::new(read).lines();
            for ok in ["\"yes\"", "true"] {
                let id = id_of(&lines.next_line().await.unwrap().unwrap());
                let reply = format!("{{\"ok\":{ok},\"id\":{id}}}\n");
                write.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        let first = client.request(&Request::Ping).await;
        assert!(
            matches!(
                first,
                Err(ClientError::Transport(PipeControlError::Serde(_)))
            ),
            "{first:?}"
        );
        assert!(client.request(&Request::Ping).await.expect("a reply").ok);
        served.await.unwrap();
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
    use tokio::net::windows::named_pipe::{ClientOptions, ServerOptions};

    /// Exercises the request/reply **framing** over a real named pipe. The
    /// client is built over the raw pipe, deliberately bypassing the
    /// owner-SID check in `connect()` (`connect_verified`): that check requires
    /// the pipe to be owner-stamped as the token user, which fails on an
    /// elevated CI runner (the default pipe owner is Administrators). The
    /// owner-DACL/integrity path is covered by `datamancerd`'s `win_control`
    /// tests; here we prove the newline-JSON round-trip environment-independently.
    #[tokio::test]
    async fn request_round_trips_over_a_pipe() {
        let name = r"\\.\pipe\datamancer-test-pipectl-request";
        let server = ServerOptions::new()
            .first_pipe_instance(true)
            .create(name)
            .expect("create server pipe");
        let server_task = tokio::spawn(async move {
            server.connect().await.expect("accept");
            let (read, mut write) = tokio::io::split(server);
            let mut lines = BufReader::new(read).lines();
            if let Ok(Some(line)) = lines.next_line().await {
                let id = super::tests::id_of(&line);
                let reply = format!("{{\"ok\":true,\"id\":{id}}}\n");
                write.write_all(reply.as_bytes()).await.expect("reply");
            }
        });

        let client = ClientOptions::new().open(name).expect("client connect");
        let mut ctl = PipeControlClient::over(client);
        let reply = ctl.request(&Request::Ping).await.expect("request");
        assert!(reply.ok, "expected an ok reply");
        server_task.await.expect("server task");
    }

    /// The full `connect()` path (owner-SID + integrity self-check via
    /// `connect_verified`). `#[ignore]`d: on an elevated CI runner the default
    /// pipe owner is Administrators, so the owner check fails even for a
    /// same-process pipe. Run locally as a normal (Medium-integrity) user:
    ///   `cargo test -p datamancer-client --features app pipe_control -- --ignored`
    #[tokio::test]
    #[ignore = "owner-SID/integrity check fails on elevated CI; run locally as a normal user"]
    async fn connect_verifies_owner_and_round_trips() {
        let name = r"\\.\pipe\datamancer-test-pipectl-connect";
        let server = ServerOptions::new()
            .first_pipe_instance(true)
            .create(name)
            .expect("create server pipe");
        let server_task = tokio::spawn(async move {
            server.connect().await.expect("accept");
            let (read, mut write) = tokio::io::split(server);
            let mut lines = BufReader::new(read).lines();
            if let Ok(Some(line)) = lines.next_line().await {
                let id = super::tests::id_of(&line);
                let reply = format!("{{\"ok\":true,\"id\":{id}}}\n");
                write.write_all(reply.as_bytes()).await.expect("reply");
            }
        });

        let mut ctl = PipeControlClient::connect(Path::new(name))
            .await
            .expect("connect");
        let reply = ctl.request(&Request::Ping).await.expect("request");
        assert!(reply.ok, "expected an ok reply");
        server_task.await.expect("server task");
    }
}
