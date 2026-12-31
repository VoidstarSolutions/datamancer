//! A feed's timing: how long a silent link is kept, and how its retries are
//! spaced.

use std::time::{Duration, Instant};

/// The wait taken in place of one that reaches past what an [`Instant`]
/// holds.
const LONGEST_WAIT: Duration = Duration::from_hours(365 * 24);

/// The time `wait` after `now`, and [`LONGEST_WAIT`] after it when `wait`
/// reaches past what an [`Instant`] holds.
pub(super) fn after(now: Instant, wait: Duration) -> Instant {
    now.checked_add(wait).unwrap_or(now + LONGEST_WAIT)
}

/// How many beats of a link's heartbeat the unresponsive limit in force is
/// never below.
const LIMIT_BEATS: u32 = 3;

/// A feed's timing: how long it keeps a link that has gone silent, and how it
/// spaces its retries.
///
/// One backoff schedule serves both kinds of retry, each with a count of its
/// own: connecting again after a link is lost or a connect fails, and asking
/// again for a pair whose subscribe the daemon said may succeed later. A wait
/// starts at [`backoff_start`](Self::backoff_start) and doubles with each
/// retry up to [`backoff_cap`](Self::backoff_cap), with no jitter. A pair's
/// schedule starts over when its subscribe is accepted. A link's starts over
/// when a link that came up ends for any reason but a
/// [`Relink`](crate::codes::Verdict::Relink) verdict: a link coming up does
/// not start it over, and a link the feed ends for that verdict takes its
/// next step, so a daemon that answers every link so is connected to no
/// faster than the schedule allows.
///
/// A pair the daemon refused for good takes a step of its schedule too: the
/// ask a change of its provider's state brings is sent no sooner than that
/// step after the refusal.
///
/// # Examples
///
/// Start from the default and change what differs:
///
/// ```
/// use std::time::Duration;
///
/// use datamancer_client::feed::FeedPolicy;
///
/// let mut policy = FeedPolicy::default();
/// assert_eq!(policy.unresponsive_limit, Duration::from_secs(10));
/// assert_eq!(policy.backoff_start, Duration::from_millis(500));
/// assert_eq!(policy.backoff_cap, Duration::from_secs(30));
///
/// policy.backoff_cap = Duration::from_secs(5);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FeedPolicy {
    /// How long a link may stay
    /// [`Unresponsive`](crate::LinkStatus::Unresponsive) before the feed ends
    /// it and connects again. On a link with a
    /// [heartbeat](crate::LinkWatch::heartbeat) the limit in force is never
    /// below three beats: a shorter one is raised to that for the link, with
    /// one warning logged. The default is 10 s.
    pub unresponsive_limit: Duration,
    /// The wait before a first retry. Zero retries at once, every time. The
    /// default is 500 ms.
    pub backoff_start: Duration,
    /// The longest wait between two retries; a
    /// [`backoff_start`](Self::backoff_start) above it waits this long. The
    /// default is 30 s.
    pub backoff_cap: Duration,
}

impl Default for FeedPolicy {
    fn default() -> Self {
        Self {
            unresponsive_limit: Duration::from_secs(10),
            backoff_start: Duration::from_millis(500),
            backoff_cap: Duration::from_secs(30),
        }
    }
}

/// One retry schedule: each wait is twice the one before it, from a policy's
/// `backoff_start` up to its `backoff_cap`.
#[derive(Debug, Clone)]
pub(super) struct Backoff {
    start: Duration,
    cap: Duration,
    next: Duration,
}

impl Backoff {
    /// A schedule at its start.
    ///
    /// # Arguments
    ///
    /// * `policy` - where the schedule's start and cap are read from.
    pub(super) fn new(policy: &FeedPolicy) -> Self {
        let start = policy.backoff_start.min(policy.backoff_cap);
        Self {
            start,
            cap: policy.backoff_cap,
            next: start,
        }
    }

    /// The wait before the next retry; the one after it is twice as long, up
    /// to the cap.
    pub(super) fn next(&mut self) -> Duration {
        let wait = self.next;
        self.next = wait.saturating_mul(2).min(self.cap);
        wait
    }

    /// Start the schedule over.
    pub(super) fn reset(&mut self) {
        self.next = self.start;
    }
}

/// The unresponsive limit in force on a link, and whether the policy's own
/// was raised to reach it.
///
/// # Arguments
///
/// * `policy` - the feed's policy, whose `unresponsive_limit` is asked for.
/// * `heartbeat` - the link's beat, `None` for a link that has none.
pub(super) fn unresponsive_limit(
    policy: &FeedPolicy,
    heartbeat: Option<Duration>,
) -> (Duration, bool) {
    let asked = policy.unresponsive_limit;
    match heartbeat.map(|beat| beat.saturating_mul(LIMIT_BEATS)) {
        Some(floor) if asked < floor => (floor, true),
        _ => (asked, false),
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::{Backoff, FeedPolicy, LONGEST_WAIT, after, unresponsive_limit};

    const fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    fn limit_of(limit: Duration) -> FeedPolicy {
        FeedPolicy {
            unresponsive_limit: limit,
            ..FeedPolicy::default()
        }
    }

    #[test]
    fn the_backoff_doubles_from_its_start_to_its_cap() {
        let mut backoff = Backoff::new(&FeedPolicy::default());
        let waits: Vec<Duration> = (0..9).map(|_| backoff.next()).collect();
        let expected = [
            500, 1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 30_000,
        ];
        assert_eq!(waits, expected.map(ms));
    }

    #[test]
    fn a_reset_backoff_starts_over() {
        let mut backoff = Backoff::new(&FeedPolicy::default());
        for _ in 0..4 {
            backoff.next();
        }
        backoff.reset();
        assert_eq!(backoff.next(), ms(500));
        assert_eq!(backoff.next(), ms(1_000));
    }

    #[test]
    fn a_start_above_the_cap_waits_the_cap() {
        let policy = FeedPolicy {
            backoff_start: ms(5_000),
            backoff_cap: ms(2_000),
            ..FeedPolicy::default()
        };
        let mut backoff = Backoff::new(&policy);
        assert_eq!(backoff.next(), ms(2_000));
        assert_eq!(backoff.next(), ms(2_000));
    }

    #[test]
    fn a_backoff_never_overflows() {
        let policy = FeedPolicy {
            backoff_start: Duration::MAX / 2 + ms(1),
            backoff_cap: Duration::MAX,
            ..FeedPolicy::default()
        };
        let mut backoff = Backoff::new(&policy);
        backoff.next();
        assert_eq!(backoff.next(), Duration::MAX);
    }

    #[test]
    fn a_wait_past_the_clock_is_the_longest_wait() {
        let now = Instant::now();
        assert_eq!(after(now, ms(500)), now + ms(500));
        assert_eq!(after(now, Duration::MAX), now + LONGEST_WAIT);
    }

    #[test]
    fn a_limit_below_three_beats_is_raised_to_three_beats() {
        let limit = unresponsive_limit(&limit_of(ms(1_000)), Some(ms(1_000)));
        assert_eq!(limit, (ms(3_000), true));
    }

    #[test]
    fn a_limit_at_or_above_three_beats_stands() {
        let at = unresponsive_limit(&limit_of(ms(3_000)), Some(ms(1_000)));
        assert_eq!(at, (ms(3_000), false));
        let above = unresponsive_limit(&FeedPolicy::default(), Some(ms(1_000)));
        assert_eq!(above, (ms(10_000), false));
    }

    #[test]
    fn a_link_with_no_heartbeat_keeps_the_limit_as_given() {
        let limit = unresponsive_limit(&limit_of(ms(1)), None);
        assert_eq!(limit, (ms(1), false));
    }
}
