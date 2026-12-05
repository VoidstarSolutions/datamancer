//! The daemon connection state machine: pure transitions, no I/O.
//!
//! The driver feeds [`Event`]s in and carries out the returned [`Effect`]s.
//! Timers and attempts are the driver's job; the machine only decides what
//! should happen next and ignores events that no longer fit its state.

use std::time::Duration;

/// Why a retry waits after an established link was lost.
const LINK_LOST: &str = "The daemon stopped answering";

/// Where the connection to the daemon stands.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Connection {
    /// An attempt to reach the daemon is in flight.
    Connecting {
        /// The attempt number, counting from 1.
        attempt: u32,
        /// Whether an established stream was lost before this attempt.
        after_loss: bool,
    },
    /// The daemon is reachable and streaming.
    Connected {
        /// The version the daemon reported.
        daemon_version: String,
    },
    /// The last attempt failed and a retry is scheduled.
    Waiting {
        /// The attempt that failed; a lost link counts as the first.
        attempt: u32,
        /// How long the wait before the retry is, from when it began.
        retry_in: Duration,
        /// Whether an established stream was lost before these attempts.
        after_loss: bool,
        /// Why the attempt failed.
        reason: String,
    },
    /// The daemon cannot be used; only a manual retry leaves this state.
    Refused {
        /// Why the connection was refused.
        reason: String,
        /// Whether an established stream was lost before the refusal.
        after_loss: bool,
    },
}

/// Why an attempt to reach the daemon failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Failure {
    /// Trying again later may succeed.
    #[error("{0}")]
    Retryable(String),
    /// Trying again will not help until something changes.
    #[error("{0}")]
    Fatal(String),
}

/// An input to the machine.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// The daemon is running and ready.
    Ensured {
        /// The version the daemon reported.
        daemon_version: String,
    },
    /// An attempt to reach the daemon failed.
    EnsureFailed(Failure),
    /// The event stream ended.
    StreamEnded,
    /// A retry timer fired.
    RetryDue {
        /// The attempt the timer was armed for.
        attempt: u32,
    },
    /// The user asked to retry now.
    RetryNow,
}

/// What the driver should do in response to an event.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Effect {
    /// Start or reach the daemon and report the outcome.
    Ensure,
    /// Fire [`Event::RetryDue`] for this attempt after the delay.
    ArmRetry {
        /// The attempt the timer belongs to.
        attempt: u32,
        /// The delay before the timer fires.
        after: Duration,
    },
    /// Rebuild the board and subscriptions from the connected daemon.
    Rebuild,
}

/// The connection state and its transitions.
#[derive(Debug, Clone)]
pub struct Machine {
    connection: Connection,
}

impl Machine {
    /// A machine making its first attempt, and the effects that start it.
    #[must_use]
    pub fn start() -> (Self, Vec<Effect>) {
        let machine = Self {
            connection: Connection::Connecting {
                attempt: 1,
                after_loss: false,
            },
        };
        (machine, vec![Effect::Ensure])
    }

    /// The current connection state.
    #[must_use]
    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    /// Applies an event and returns the effects to carry out.
    ///
    /// An event that does not fit the current state changes nothing and
    /// returns no effects.
    ///
    /// # Arguments
    ///
    /// * `event` - the [`Event`] to apply.
    #[must_use]
    pub fn apply(&mut self, event: Event) -> Vec<Effect> {
        let (next, effects) = match (&self.connection, event) {
            (Connection::Connecting { .. }, Event::Ensured { daemon_version }) => (
                Connection::Connected { daemon_version },
                vec![Effect::Rebuild],
            ),
            (
                Connection::Connecting {
                    attempt,
                    after_loss,
                },
                Event::EnsureFailed(Failure::Retryable(reason)),
            ) => {
                let after = backoff(*attempt);
                (
                    Connection::Waiting {
                        attempt: *attempt,
                        retry_in: after,
                        after_loss: *after_loss,
                        reason,
                    },
                    vec![Effect::ArmRetry {
                        attempt: *attempt,
                        after,
                    }],
                )
            }
            (
                Connection::Connecting { after_loss, .. },
                Event::EnsureFailed(Failure::Fatal(reason)),
            ) => (
                Connection::Refused {
                    reason,
                    after_loss: *after_loss,
                },
                Vec::new(),
            ),
            (Connection::Connected { .. }, Event::StreamEnded) => {
                let after = backoff(1);
                (
                    Connection::Waiting {
                        attempt: 1,
                        retry_in: after,
                        after_loss: true,
                        reason: LINK_LOST.to_owned(),
                    },
                    vec![Effect::ArmRetry { attempt: 1, after }],
                )
            }
            (
                Connection::Waiting {
                    attempt,
                    after_loss,
                    ..
                },
                event,
            ) if matches!(event, Event::RetryNow)
                || matches!(event, Event::RetryDue { attempt: due } if due == *attempt) =>
            {
                (
                    Connection::Connecting {
                        attempt: attempt.saturating_add(1),
                        after_loss: *after_loss,
                    },
                    vec![Effect::Ensure],
                )
            }
            (Connection::Refused { after_loss, .. }, Event::RetryNow) => (
                Connection::Connecting {
                    attempt: 1,
                    after_loss: *after_loss,
                },
                vec![Effect::Ensure],
            ),
            _ => return Vec::new(),
        };
        self.connection = next;
        effects
    }
}

/// The delay before retrying after the given failed attempt.
///
/// 1, 2, 4, 8 and 16 seconds for attempts 1 to 5, then 30 seconds.
///
/// # Arguments
///
/// * `attempt` - the number of the failed attempt, counting from 1 as
///   [`Connection::Waiting`] does.
#[must_use]
pub fn backoff(attempt: u32) -> Duration {
    match attempt {
        1 => Duration::from_secs(1),
        2 => Duration::from_secs(2),
        3 => Duration::from_secs(4),
        4 => Duration::from_secs(8),
        5 => Duration::from_secs(16),
        _ => Duration::from_secs(30),
    }
}
