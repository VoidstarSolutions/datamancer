//! Test support shared by the live e2e suites that spawn the real
//! `datamancerd` binary: the commands that start it, a guard that stops it
//! when a test ends, and, on Unix, one spawn helper and a control connection.
//!
//! Not a test target itself (cargo only builds `tests/*.rs` as targets);
//! each suite pulls it in with `mod common;`.

#[cfg(unix)]
use std::io::{BufRead as _, BufReader, Write as _};
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
#[cfg(unix)]
use std::sync::atomic::{AtomicU32, Ordering};
#[cfg(unix)]
use std::time::{Duration, Instant};

#[cfg(unix)]
use datamancer_client::protocol::control::{Push, RequestId, ServerLine};

/// The variables a daemon's environment could carry Alpaca keys in.
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
pub const ALPACA_ENV: [&str; 4] = [
    "ALPACA_PAPER_API_KEY_ID",
    "ALPACA_PAPER_API_SECRET_KEY",
    "ALPACA_LIVE_API_KEY_ID",
    "ALPACA_LIVE_API_SECRET_KEY",
];

/// The command that starts the daemon under test from `config_path`.
///
/// iceoryx2's own log (dead-node detection, cleanup, service open/create
/// retries) goes to the daemon's inherited stderr at `trace`, so a rejected
/// open is diagnosable from the `--nocapture` output (#96). Set here once so
/// every suite's daemon logs the same way.
///
/// The credential store is pinned to a `credentials.json` beside the config,
/// and no `ALPACA_*` variable of the test's environment reaches the daemon.
pub fn daemon_command(config_path: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_datamancerd"));
    command
        .arg("--config")
        .arg(config_path)
        .env("IOX2_LOG_LEVEL", "trace")
        .env(
            "DATAMANCER_CREDENTIALS_FILE",
            config_path.with_file_name("credentials.json"),
        )
        .env(
            "DATAMANCER_MODE_FILE",
            config_path.with_file_name("mode.toml"),
        );
    for name in ALPACA_ENV {
        command.env_remove(name);
    }
    command
}

/// Store the paper key pair of the test's own environment for `provider`,
/// with `set-credentials` over the control socket at `socket`.
///
/// Panics, naming the variable, when one of the pair is missing.
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
pub async fn provision_paper(socket: &Path, provider: &str) {
    use datamancer_client::protocol::control::{Reply, Request};
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};

    let var = |name: &str| {
        std::env::var(name)
            .unwrap_or_else(|_| panic!("{name} must be set in the test's own environment"))
    };
    let request = Request::SetCredentials {
        provider: provider.parse().expect("provider id"),
        credentials: datamancer_provider::ProviderCredentials::ApiKeyPair {
            key_id: var("ALPACA_PAPER_API_KEY_ID"),
            secret: datamancer_provider::Secret::new(var("ALPACA_PAPER_API_SECRET_KEY")),
        },
    };
    let mut frame = serde_json::to_vec(&request).expect("encode set-credentials");
    frame.push(b'\n');

    #[cfg(unix)]
    let stream = tokio::net::UnixStream::connect(socket)
        .await
        .expect("connect socket");
    #[cfg(windows)]
    let stream = tokio::net::windows::named_pipe::ClientOptions::new()
        .open(socket)
        .expect("connect pipe");
    let mut stream = tokio::io::BufReader::new(stream);
    stream.write_all(&frame).await.expect("write");
    let mut line = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        stream.read_line(&mut line),
    )
    .await
    .expect("set-credentials reply in time")
    .expect("read reply");
    serde_json::from_str::<Reply>(&line)
        .expect("parse reply")
        .into_result()
        .unwrap_or_else(|refusal| panic!("set-credentials for {provider} refused: {refusal}"));
}

/// Makes every daemon's `service_prefix` unique (`<pid>-<n>`), so a reply's
/// advertised service name identifies the daemon that sent it.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
static PREFIX_SEQ: AtomicU32 = AtomicU32::new(0);

/// `path` as a TOML string, quoted and escaped.
#[allow(dead_code, reason = "not every suite writes its own config")]
pub fn toml_path(path: &Path) -> String {
    toml::Value::from(path.to_str().expect("a UTF-8 path")).to_string()
}

/// A `[server].service_prefix` no other daemon of this test process uses.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
pub fn unique_prefix() -> String {
    format!(
        "datamancerd-e2e-{}-{}",
        std::process::id(),
        PREFIX_SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// Serializes a suite's daemons: `datamancerd` takes a **global**
/// single-instance lock (`<data dir>/datamancerd.lock`, one per user per
/// host), so two daemons can never be up at once, and under cargo's default
/// parallelism every test but the lock winner would fail with "daemon socket
/// never appeared". The lock is not scoped to a config file, so an isolated
/// data dir per test is not an option; the tests take turns instead.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
static DAEMON_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// A daemon from [`spawn_daemon`]: the [`DaemonGuard`] plus the suite lock
/// and the prefix the daemon was configured with. A leaked daemon keeps
/// holding the single-instance lock and makes every later spawn fail, which
/// is why the stop lives in the guard's `Drop`.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
pub struct Daemon {
    // Field order is drop order: stop the child before releasing the lock, or
    // the next test races the dying daemon for the single-instance lock.
    guard: DaemonGuard,
    _lock: std::sync::MutexGuard<'static, ()>,
    /// The `[server].service_prefix` this daemon was started with.
    pub service_prefix: String,
}

#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
impl Daemon {
    /// The UDS control socket.
    pub fn socket(&self) -> &Path {
        self.guard.control_endpoint()
    }

    /// The daemon's process id, for a test that signals it directly.
    pub fn pid(&self) -> u32 {
        self.guard.id()
    }

    /// Simulate a crash; see [`DaemonGuard::kill_abruptly`]. Dropping the
    /// daemon afterwards releases the suite lock.
    pub fn kill_abruptly(&mut self) {
        self.guard.kill_abruptly();
    }

    /// Send `shutdown` and wait up to `timeout` for the daemon to exit
    /// cleanly. The error says which step failed.
    pub fn shutdown_within(&mut self, timeout: Duration) -> Result<(), ShutdownFailed> {
        request_shutdown(self.guard.control_endpoint()).map_err(ShutdownFailed::NotAccepted)?;
        self.exits_cleanly_within(timeout)
            .map_err(ShutdownFailed::Exit)
    }

    /// Wait up to `timeout` for the daemon to exit on its own, as after a
    /// shutdown a client asked for, and check it exited cleanly.
    pub fn exits_cleanly_within(&mut self, timeout: Duration) -> Result<(), ExitFailed> {
        match wait_for_exit_within(&mut self.guard.child, timeout) {
            Err(e) => Err(ExitFailed::CouldNotPoll(e)),
            Ok(None) => Err(ExitFailed::StillRunning),
            Ok(Some(status)) if !status.success() => Err(ExitFailed::Unclean(status)),
            Ok(Some(_)) => Ok(()),
        }
    }
}

/// Why [`Daemon::shutdown_within`] failed.
#[cfg(unix)]
#[derive(Debug)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it; the fields are read through Debug"
)]
pub enum ShutdownFailed {
    /// The daemon did not accept the shutdown.
    NotAccepted(NotAccepted),
    /// It accepted, but did not exit cleanly in time.
    Exit(ExitFailed),
}

/// Why the daemon did not accept a shutdown.
#[cfg(unix)]
#[derive(Debug)]
#[allow(dead_code, reason = "the fields are read only through Debug")]
pub enum NotAccepted {
    /// Reaching it, or sending or reading over the socket, failed, a reply
    /// that did not come within the read timeout included.
    Io(std::io::Error),
    /// It answered with a refusal.
    Refused(datamancer_client::codes::Refusal),
    /// It sent this instead of a reply: empty if it closed the connection
    /// without one.
    NoReply(String),
}

#[cfg(unix)]
impl From<std::io::Error> for NotAccepted {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

/// Why [`Daemon::exits_cleanly_within`] failed.
#[cfg(unix)]
#[derive(Debug)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it; the fields are read through Debug"
)]
pub enum ExitFailed {
    /// It was still running when the time ran out.
    StillRunning,
    /// Asking whether it had exited failed.
    CouldNotPoll(std::io::Error),
    /// It exited, but not cleanly.
    Unclean(std::process::ExitStatus),
}

/// Write a config with the `[provider.*]` sections in `providers`, this
/// daemon's `[server]` and `[diagnostics]`, and any further `sections`, start
/// the daemon from it with `command` ([`daemon_command`], or a suite's own
/// built on it), and wait for its control socket to appear.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
pub fn spawn_daemon(
    dir: &Path,
    service_prefix: String,
    providers: &str,
    sections: &str,
    command: fn(&Path) -> Command,
) -> Daemon {
    spawn_daemon_with_server(dir, service_prefix, providers, "", sections, command)
}

/// [`spawn_daemon`] with further `[server]` keys in `server`.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
pub fn spawn_daemon_with_server(
    dir: &Path,
    service_prefix: String,
    providers: &str,
    server: &str,
    sections: &str,
    command: fn(&Path) -> Command,
) -> Daemon {
    // Poisoning just means an earlier test panicked; its `Daemon` has already
    // stopped that daemon, so the lock is still meaningful.
    let lock = DAEMON_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let socket = dir.join("admin.sock");
    let config_path = dir.join("datamancerd.toml");
    let config = format!(
        r#"
{providers}

[server]
admin_socket = "{}"
service_prefix = "{service_prefix}"
{server}

[diagnostics]
publish_interval_ms = 200

{sections}
"#,
        socket.display()
    );
    std::fs::write(&config_path, config).expect("write config");

    let child = command(&config_path).spawn().expect("spawn datamancerd");
    let daemon = Daemon {
        guard: DaemonGuard::new(child, socket),
        _lock: lock,
        service_prefix,
    };

    let deadline = Instant::now() + Duration::from_secs(10);
    while !daemon.socket().exists() {
        assert!(Instant::now() < deadline, "daemon socket never appeared");
        std::thread::sleep(Duration::from_millis(50));
    }
    daemon
}

/// How long a [`Conn`] waits for a line, and for the reply or the close it is
/// after when beats keep arriving.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
const READ_LIMIT: Duration = Duration::from_secs(30);

/// A held control connection: any number of requests on the same
/// line-oriented socket, and a session once it has said `hello`.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
pub struct Conn {
    writer: UnixStream,
    reader: BufReader<UnixStream>,
    /// The id of the next request, once this connection has said `hello`.
    next_id: Option<RequestId>,
    /// Replies read while waiting for another id.
    early: std::collections::HashMap<RequestId, serde_json::Value>,
    /// Every push read so far but beats, in order.
    pub pushes: Vec<Push>,
}

#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
impl Conn {
    /// Connect to the control socket at `socket`. A read that sees no line
    /// within [`READ_LIMIT`] fails, so a wedged daemon fails its test.
    pub fn connect(socket: &Path) -> Self {
        let stream = UnixStream::connect(socket).expect("connect socket");
        stream
            .set_read_timeout(Some(READ_LIMIT))
            .expect("set read timeout");
        let writer = stream.try_clone().expect("clone");
        let reader = BufReader::new(stream);
        Self {
            writer,
            reader,
            next_id: None,
            early: std::collections::HashMap::new(),
            pushes: Vec::new(),
        }
    }

    /// Say `hello` as `name`; the reply. Later requests carry ids.
    pub fn hello(&mut self, name: &str) -> serde_json::Value {
        let reply = self.request(&format!(r#"{{"op":"hello","client":"{name}"}}"#));
        if reply["ok"] == true {
            self.next_id = Some(RequestId::new(1));
        }
        reply
    }

    /// Send one JSON line, with the next id once this is a session, and
    /// return that id.
    pub fn send(&mut self, line: &str) -> Option<RequestId> {
        self.write_line(line).expect("write")
    }

    fn write_line(&mut self, line: &str) -> std::io::Result<Option<RequestId>> {
        let id = self.next_id;
        let mut line = match id {
            Some(id) => {
                self.next_id = Some(RequestId::new(id.get() + 1));
                let mut frame: serde_json::Value = serde_json::from_str(line).expect("json line");
                frame["id"] = id.get().into();
                frame.to_string()
            }
            None => line.to_string(),
        };
        line.push('\n');
        self.writer.write_all(line.as_bytes())?;
        Ok(id)
    }

    /// Send `lines` and a newline as they are, in one write.
    pub fn send_raw(&mut self, lines: &str) {
        self.writer
            .write_all(format!("{lines}\n").as_bytes())
            .expect("write");
    }

    /// The reply to the request sent with `id`, or `None` if the connection
    /// closes first or beats go on past [`READ_LIMIT`] with no reply. Pushes
    /// read on the way are kept in `pushes`, but beats.
    pub fn wait(&mut self, id: Option<RequestId>) -> Option<serde_json::Value> {
        if let Some(reply) = id.and_then(|id| self.early.remove(&id)) {
            return Some(reply);
        }
        let started = Instant::now();
        while started.elapsed() < READ_LIMIT {
            let mut line = String::new();
            match self.reader.read_line(&mut line) {
                Ok(n) if n > 0 => {}
                _ => return None,
            }
            let reply = match ServerLine::parse(&line).expect("parse line") {
                ServerLine::Reply(reply) => reply,
                ServerLine::Push(push) => {
                    self.keep(push);
                    continue;
                }
                other => panic!("neither a reply nor a push: {other:?}"),
            };
            // The line as sent, for the tests to check its keys.
            let value = serde_json::from_str(&line).expect("parse line");
            if reply.id() == id {
                return Some(value);
            }
            if let Some(other) = reply.id() {
                self.early.insert(other, value);
            }
        }
        None
    }

    /// Whether the daemon closes this connection, with no reply left unread. It
    /// is given [`READ_LIMIT`], looked at between two lines, and each line is
    /// waited for as long, so this can take twice that. Pushes read on the way
    /// are kept, but beats.
    pub fn is_closed_by_the_daemon(&mut self) -> bool {
        let started = Instant::now();
        while started.elapsed() < READ_LIMIT {
            let mut line = String::new();
            match self.reader.read_line(&mut line) {
                Ok(0) => return true,
                // Linux reports a close over lines still unread as a reset.
                Err(e) => return e.kind() == std::io::ErrorKind::ConnectionReset,
                Ok(_) => match ServerLine::parse(&line).expect("parse line") {
                    ServerLine::Push(push) => self.keep(push),
                    _ => return false,
                },
            }
        }
        false
    }

    /// Keep `push` in `pushes`, unless it is a beat.
    fn keep(&mut self, push: Push) {
        if push != Push::beat() {
            self.pushes.push(push);
        }
    }

    /// Send one JSON line and read its reply.
    pub fn request(&mut self, line: &str) -> serde_json::Value {
        let id = self.send(line);
        self.wait(id).expect("read reply")
    }

    /// As `request`, or `None` if the connection closes first.
    pub fn try_request(&mut self, line: &str) -> Option<serde_json::Value> {
        let id = self.write_line(line).ok()?;
        self.wait(id)
    }

    /// Say `hello` as `name` and attach a data-plane subscriber to the
    /// service the reply names.
    pub fn open_session(
        &mut self,
        name: &str,
        node: &iceoryx2::node::Node<iceoryx2::prelude::ipc_threadsafe::Service>,
    ) -> datamancer::transport::DataSubscriber {
        let reply = self.hello(name);
        assert_eq!(reply["ok"], true, "hello rejected: {reply}");
        let service = reply["service"].as_str().expect("service name");
        let service_name: datamancer::transport::DataServiceName = service
            .parse()
            .unwrap_or_else(|e| panic!("not a data-service name: {service}: {e}"));
        datamancer::transport::DataSubscriber::open(node, &service_name).expect("subscriber")
    }
}

/// A connection of its own that has said `hello` as `name`, with nothing
/// attached to its data service.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
pub fn session_as(daemon: &Daemon, name: &str) -> Conn {
    let mut conn = Conn::connect(daemon.socket());
    let reply = conn.hello(name);
    assert_eq!(reply["ok"], true, "hello rejected: {reply}");
    conn
}

/// One request on a connection of its own, which closes once the reply is
/// read.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "not every suite that includes this module uses it"
)]
pub fn round_trip(socket: &Path, request: &str) -> serde_json::Value {
    Conn::connect(socket).request(request)
}

/// How long [`DaemonGuard`] waits for a graceful exit before it falls back to
/// a kill. The daemon's own drain is bounded by `shutdown_timeout_secs` (30 s
/// by default), but a test daemon with a handful of clients drains in well
/// under a second.
#[cfg(unix)]
pub const GRACEFUL_STOP: Duration = Duration::from_secs(15);

/// A spawned `datamancerd` that is stopped when the guard goes out of scope,
/// **including on panic**, which a bare stop at the end of a test body skips.
///
/// Unix: sends the `shutdown` control op over the control socket and waits up
/// to `GRACEFUL_STOP` for the process to exit, so the daemon's drain removes
/// its iceoryx2 services and node before the next test spawns a daemon. It
/// waits however the op was answered, since a daemon already stopping refuses
/// it, and kills, reported on stderr, only a daemon still running then; one
/// it cannot poll was reaped elsewhere, so its pid is left alone.
/// Killing one mid-teardown can leave a host-global iceoryx2 service marked
/// for destruction, failing every later daemon on the host. A drain that stops
/// working then shows up in the `--nocapture` log instead of silently leaving
/// services behind with a dead owner.
///
/// Windows: kill. The Windows daemon runs no iceoryx2 node, so there is
/// nothing for a drain to release between tests.
pub struct DaemonGuard {
    child: Child,
    control: PathBuf,
}

impl DaemonGuard {
    /// Take ownership of a spawned daemon and the control endpoint it was
    /// configured with (a UDS path on Unix, a named pipe on Windows).
    #[cfg_attr(not(unix), allow(dead_code))] // only the unix spawn helpers build one here
    pub fn new(child: Child, control: PathBuf) -> Self {
        Self { child, control }
    }

    /// The daemon's control endpoint.
    #[allow(dead_code)] // not every suite reads it back
    pub fn control_endpoint(&self) -> &Path {
        &self.control
    }

    /// The daemon's process id, for a test that signals it directly.
    #[allow(dead_code)] // only the SIGTERM test signals the daemon itself
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// Non-blocking exit check, for a test that stops the daemon itself and
    /// asserts on how it exited. Once the child has exited, `Drop` does
    /// nothing further.
    #[allow(dead_code)] // only the SIGTERM test waits on the daemon itself
    pub fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        self.child.try_wait()
    }

    /// Simulate a crash: kill the daemon outright and reap it, so it never
    /// runs its drain and its iceoryx2 node and per-client services stay
    /// registered with a dead owner. `Drop` then has nothing left to stop.
    #[allow(
        dead_code,
        reason = "not every suite that includes this module uses it"
    )]
    pub fn kill_abruptly(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for DaemonGuard {
    // Nothing here may panic: a panic in `Drop` while a failing test unwinds
    // aborts the process.
    fn drop(&mut self) {
        // `Child` keeps the status of a child already waited on, so this is
        // also how `Drop` learns a test reaped it.
        if matches!(self.child.try_wait(), Ok(Some(_))) {
            return;
        }
        #[cfg(unix)]
        {
            let _ = request_shutdown(&self.control);
            match wait_for_exit_within(&mut self.child, GRACEFUL_STOP) {
                Ok(Some(_)) => return,
                Ok(None) => eprintln!(
                    "e2e: the daemon was still running {GRACEFUL_STOP:?} after a shutdown; \
                     killing it (its iceoryx2 services are left behind)"
                ),
                // Polling fails once something else has reaped the child, so
                // its pid may be another process's by now: kill nothing.
                Err(e) => {
                    eprintln!("e2e: could not poll the daemon ({e}); leaving its pid alone");
                    return;
                }
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Send `Request::Shutdown` as one control frame and read its reply, which
/// the daemon writes before it drains. Blocking I/O is fine here: `Drop` is
/// synchronous.
///
/// # Errors
///
/// Why the daemon did not accept it.
#[cfg(unix)]
fn request_shutdown(socket: &Path) -> Result<(), NotAccepted> {
    use datamancer_client::protocol::control::{Reply, Request};

    let mut stream = std::os::unix::net::UnixStream::connect(socket)?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
    let mut frame = serde_json::to_vec(&Request::Shutdown).map_err(std::io::Error::from)?;
    frame.push(b'\n');
    stream.write_all(&frame)?;
    let mut line = String::new();
    std::io::BufReader::new(stream).read_line(&mut line)?;
    match serde_json::from_str::<Reply>(&line).map(Reply::into_result) {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(refusal)) => Err(NotAccepted::Refused(refusal)),
        Err(_) => Err(NotAccepted::NoReply(line)),
    }
}

/// Poll `child` until it exits or `timeout` passes. Returns how it exited, or
/// `None` if it had not exited by then.
///
/// # Errors
///
/// The error `try_wait` gave, if polling failed.
#[cfg(unix)]
fn wait_for_exit_within(
    child: &mut Child,
    timeout: Duration,
) -> std::io::Result<Option<std::process::ExitStatus>> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let status = child.try_wait()?;
        if status.is_some() || std::time::Instant::now() >= deadline {
            return Ok(status);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}
