//! What both clients take from the daemon's answer to `hello`, and the rule by
//! which both tell its shutdown from a lost connection.

use std::time::Duration;

use crate::link::{LinkEnd, LinkWatch};
use crate::protocol::control::{ANSWER_WITHIN, HEARTBEAT, Reply};

/// Why the answer to an accepted `hello` cannot be used.
#[derive(Debug)]
pub(crate) enum HelloFault {
    /// The daemon is of a version this client does not talk to.
    VersionSkew { daemon: String, client: String },
    /// The answer lacks something, or states what cannot be.
    Protocol(String),
}

/// Check that `daemon` is a version this client talks to.
pub(crate) fn check_version(daemon: &str) -> Result<(), HelloFault> {
    let client = env!("CARGO_PKG_VERSION");
    if crate::version::compatible(client, daemon) {
        return Ok(());
    }
    Err(HelloFault::VersionSkew {
        daemon: daemon.to_string(),
        client: client.to_string(),
    })
}

/// The daemon's version, which `reply` states, once it is one this client
/// talks to.
pub(crate) fn daemon_version(reply: &Reply) -> Result<&str, HelloFault> {
    let daemon = reply
        .version()
        .ok_or_else(|| HelloFault::Protocol("hello reply missing version".to_string()))?;
    check_version(daemon)?;
    Ok(daemon)
}

/// The daemon's own figures for the connection.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Figures {
    /// How often the daemon says it is alive.
    pub(crate) heartbeat: Duration,
    /// How long the daemon takes at most to answer a request.
    pub(crate) answer_within: Duration,
}

/// The longest a figure may be. It is far above any the daemon states, and
/// keeps sums of figures and clock readings from overflowing.
const LONGEST_FIGURE: Duration = Duration::from_hours(1);

impl Figures {
    /// What limits a [`connect`](crate::Client::connect), which has yet to hear
    /// the figures its daemon states.
    pub(crate) const CONNECT: Self = Self {
        heartbeat: HEARTBEAT,
        answer_within: ANSWER_WITHIN,
    };

    /// The figures `reply` states.
    pub(crate) fn stated_in(reply: &Reply) -> Result<Self, HelloFault> {
        Ok(Self {
            heartbeat: figure("heartbeat_ms", reply.heartbeat_ms())?,
            answer_within: figure("answer_within_ms", reply.answer_within_ms())?,
        })
    }

    /// How long the daemon may be silent before it is unresponsive.
    pub(crate) fn silence(self) -> Duration {
        self.heartbeat * LinkWatch::MISSED_BEATS
    }

    /// How long a call waits for its answer, counted from the call: past the
    /// daemon's own bound, so that a daemon still alive has usually answered,
    /// if only that it could not. The daemon counts its bound from taking the
    /// request, so one that had no room to take it at once can answer later.
    pub(crate) fn call(self) -> Duration {
        self.answer_within + self.silence()
    }
}

/// The figure `name` of a `hello` reply, which is neither zero nor over
/// [`LONGEST_FIGURE`].
fn figure(name: &str, stated: Option<u64>) -> Result<Duration, HelloFault> {
    let wrong = match stated.map(Duration::from_millis) {
        None => "missing",
        Some(Duration::ZERO) => "states a zero",
        Some(figure) if figure > LONGEST_FIGURE => "states too long a",
        Some(figure) => return Ok(figure),
    };
    Err(HelloFault::Protocol(format!("hello reply {wrong} {name}")))
}

/// The end of a connection this side did not close: the daemon's shutdown if
/// it was `closing`, and otherwise what was `seen`.
pub(crate) fn daemon_end(closing: bool, seen: LinkEnd) -> LinkEnd {
    if closing { LinkEnd::Shutdown } else { seen }
}
