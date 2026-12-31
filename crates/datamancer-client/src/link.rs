//! How a client's connection to the daemon stands, and why it ended.

use std::time::Duration;

use tokio::sync::watch;

/// How a client's connection to the daemon stands.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum LinkStatus {
    /// The daemon has been heard from within its time.
    Up,
    /// Nothing was heard for [`MISSED_BEATS`](LinkWatch::MISSED_BEATS) beats, on
    /// a link that has a [`heartbeat`](LinkWatch::heartbeat). Streams and calls
    /// go on; the next line from the daemon makes this `Up`.
    Unresponsive,
    /// The connection has ended, and with it the session. Final. The event
    /// stream may still have events to yield. On the same-host client it may
    /// also have ended first, as one that yielded its `SessionClosing` usually
    /// has. The WebSocket client reports the end before its stream ends.
    Ended(LinkEnd),
}

/// Why a connection ended.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum LinkEnd {
    /// This client was closed, or, on iceoryx2, its last clone was dropped.
    #[error("this client closed it")]
    Closed,
    /// The daemon said it was shutting down first. Only the same-host client
    /// reports this. The WebSocket client never does: a daemon's planned
    /// shutdown reads [`Lost`](Self::Lost) there.
    #[error("the daemon shut down")]
    Shutdown,
    /// This client closed it because it could not read what the daemon sent: a
    /// fault in the data or a mismatch of versions, not in the connection. A
    /// fresh connection to the same daemon will probably end the same way.
    /// Match it as `Unreadable { reason, .. }`, and make one with
    /// [`LinkEnd::unreadable`].
    #[non_exhaustive]
    #[error("what the daemon sent could not be read: {reason}")]
    Unreadable {
        /// What could not be read, for a log line.
        reason: String,
    },
    /// It ended in none of the other ways. On WebSocket that includes a daemon's
    /// planned shutdown, so there this alone does not say that anything went
    /// wrong.
    /// Match it as `Lost { reason, .. }`, and make one with [`LinkEnd::lost`].
    #[non_exhaustive]
    #[error("it was lost: {reason}")]
    Lost {
        /// What was seen, for a log line.
        reason: String,
    },
}

impl LinkEnd {
    /// A [`Lost`](Self::Lost) connection.
    ///
    /// # Arguments
    ///
    /// * `reason` - what was seen, for a log line.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_client::{LinkEnd, LinkStatus, LinkWatch};
    ///
    /// let (reporter, watch) = LinkWatch::channel(None);
    /// reporter.end(LinkEnd::lost("the test hung up"));
    /// assert!(matches!(
    ///     watch.status(),
    ///     LinkStatus::Ended(LinkEnd::Lost { reason, .. }) if reason == "the test hung up"
    /// ));
    /// ```
    #[must_use]
    pub fn lost(reason: impl Into<String>) -> Self {
        Self::Lost {
            reason: reason.into(),
        }
    }

    /// A connection closed over [`Unreadable`](Self::Unreadable) data.
    ///
    /// # Arguments
    ///
    /// * `reason` - what could not be read, for a log line.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_client::LinkEnd;
    ///
    /// let end = LinkEnd::unreadable("a text that is not JSON");
    /// assert!(matches!(end, LinkEnd::Unreadable { .. }));
    /// ```
    #[must_use]
    pub fn unreadable(reason: impl Into<String>) -> Self {
        Self::Unreadable {
            reason: reason.into(),
        }
    }
}

/// Watches one client's connection. A clone watches independently, and starts
/// with the status that [`changed`](Self::changed) last returned on the watch it
/// was cloned from, so it returns only what differs from that.
#[derive(Debug, Clone)]
pub struct LinkWatch {
    status: watch::Receiver<LinkStatus>,
    heartbeat: Option<Duration>,
    /// What [`changed`](Self::changed) last returned, or `Up` before it has.
    last_returned: LinkStatus,
}

impl LinkWatch {
    /// How many beats pass in silence before a link that has a
    /// [`heartbeat`](Self::heartbeat) reads
    /// [`Unresponsive`](LinkStatus::Unresponsive). A call on such a link waits
    /// for its answer this many beats past the daemon's own bound.
    pub const MISSED_BEATS: u32 = 3;

    /// A connection that is `Up`, and what reports on it: for a
    /// [`Client`](crate::Client) of one's own, a test's fake say.
    ///
    /// # Arguments
    ///
    /// * `heartbeat` - how often the daemon says it is alive, or `None` where
    ///   it does not.
    #[must_use]
    pub fn channel(heartbeat: Option<Duration>) -> (LinkReporter, Self) {
        let (reporter, status) = watch::channel(LinkStatus::Up);
        let reporter = LinkReporter {
            status: reporter,
            beats: heartbeat.is_some(),
        };
        let watch = Self {
            status,
            heartbeat,
            last_returned: LinkStatus::Up,
        };
        (reporter, watch)
    }

    /// The status as it stands.
    #[must_use]
    pub fn status(&self) -> LinkStatus {
        self.status.borrow().clone()
    }

    /// How often the daemon says it is alive, or `None` from a client that does
    /// not time it, as the WebSocket client does not. A link without one is never
    /// [`Unresponsive`](LinkStatus::Unresponsive).
    #[must_use]
    pub fn heartbeat(&self) -> Option<Duration> {
        self.heartbeat
    }

    /// Waits until the status differs from the last one this returned, and
    /// returns it, or `None` once it has returned `Ended`. A watch starts from
    /// `Up`, so the first call returns at once on a link that is not `Up`.
    ///
    /// Only the latest status is kept. A silence that came and went between two
    /// calls is not reported.
    ///
    /// # Cancel safety
    ///
    /// Cancel safe: a dropped call takes no status from the next one.
    pub async fn changed(&mut self) -> Option<LinkStatus> {
        if matches!(self.last_returned, LinkStatus::Ended(_)) {
            return None;
        }
        // Does not fail: the reporter says `Ended` before it goes, and that
        // differs from the last status returned.
        let status = self
            .status
            .wait_for(|status| *status != self.last_returned)
            .await
            .ok()?
            .clone();
        self.last_returned = status.clone();
        Some(status)
    }

    /// Why the connection ended: waits until it has, and returns at once if it
    /// already had. It can be asked any number of times, and changes nothing of
    /// what [`changed`](Self::changed) returns next.
    ///
    /// # Cancel safety
    ///
    /// Cancel safe: a dropped call loses nothing.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_client::{LinkEnd, LinkWatch};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (reporter, watch) = LinkWatch::channel(None);
    /// let hang_up = async { reporter.end(LinkEnd::Closed) };
    /// let (end, ()) = tokio::join!(watch.ended(), hang_up);
    /// assert_eq!(end, LinkEnd::Closed);
    /// # }
    /// ```
    pub async fn ended(&self) -> LinkEnd {
        let mut status = self.status.clone();
        loop {
            if let LinkStatus::Ended(end) = &*status.borrow_and_update() {
                return end.clone();
            }
            // The reporter says `Ended` before it goes, so this waits for it.
            let _ = status.changed().await;
        }
    }
}

/// Reports one connection's status to its [`LinkWatch`]es. The first end
/// reported is final. Dropped without one, it reports `Lost`.
#[derive(Debug)]
pub struct LinkReporter {
    status: watch::Sender<LinkStatus>,
    /// Whether the link has a heartbeat.
    beats: bool,
}

impl LinkReporter {
    /// The daemon was heard from.
    pub fn up(&self) {
        self.set(LinkStatus::Up);
    }

    /// The daemon has missed its beats. Does nothing on a link without a
    /// [`heartbeat`](LinkWatch::heartbeat), which has none to miss.
    pub fn unresponsive(&self) {
        if self.beats {
            self.set(LinkStatus::Unresponsive);
        }
    }

    /// The connection has ended.
    ///
    /// # Arguments
    ///
    /// * `end` - why it ended.
    pub fn end(&self, end: LinkEnd) {
        self.set(LinkStatus::Ended(end));
    }

    fn set(&self, next: LinkStatus) {
        self.status.send_if_modified(|status| {
            let changes = !matches!(status, LinkStatus::Ended(_)) && *status != next;
            if changes {
                *status = next;
            }
            changes
        });
    }
}

impl Drop for LinkReporter {
    fn drop(&mut self) {
        self.end(LinkEnd::lost("what served the connection stopped"));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::FutureExt as _;

    use super::{LinkEnd, LinkStatus, LinkWatch};

    /// Once an end is reported, neither another end nor a beat changes it.
    #[test]
    fn the_first_end_reported_is_final() {
        let (reporter, watch) = LinkWatch::channel(Some(Duration::from_secs(1)));
        reporter.end(LinkEnd::Shutdown);
        reporter.end(LinkEnd::lost("later"));
        reporter.up();
        reporter.unresponsive();
        assert_eq!(watch.status(), LinkStatus::Ended(LinkEnd::Shutdown));
        drop(reporter);
        assert_eq!(watch.status(), LinkStatus::Ended(LinkEnd::Shutdown));
    }

    #[test]
    fn a_link_without_a_heartbeat_is_never_unresponsive() {
        let (reporter, watch) = LinkWatch::channel(None);
        reporter.unresponsive();
        assert_eq!(watch.status(), LinkStatus::Up);
    }

    #[tokio::test]
    async fn a_reporter_dropped_without_an_end_reports_lost() {
        let (reporter, mut watch) = LinkWatch::channel(None);
        drop(reporter);
        let changed = watch.changed().await;
        assert!(
            matches!(changed, Some(LinkStatus::Ended(LinkEnd::Lost { .. }))),
            "{changed:?}"
        );
    }

    /// The end is returned once and `None` after it, though what reports on
    /// the connection lives on.
    #[tokio::test(start_paused = true)]
    async fn a_watch_returns_the_end_once_then_none() {
        let (reporter, mut watch) = LinkWatch::channel(None);
        reporter.end(LinkEnd::Closed);
        assert_eq!(
            watch.changed().await,
            Some(LinkStatus::Ended(LinkEnd::Closed))
        );
        for _ in 0..2 {
            let after = tokio::time::timeout(Duration::from_mins(1), watch.changed()).await;
            assert_eq!(after.expect("no wait after the end"), None);
        }
        drop(reporter);
        assert_eq!(watch.changed().await, None);
    }

    /// A watch cloned after the end, from one that has not returned it,
    /// returns it, whether or not the reporter is still there.
    #[tokio::test]
    async fn a_watch_taken_after_the_end_still_returns_it() {
        let (reporter, watch) = LinkWatch::channel(None);
        reporter.end(LinkEnd::Shutdown);
        let end = Some(LinkStatus::Ended(LinkEnd::Shutdown));
        assert_eq!(watch.clone().changed().await, end);
        drop(reporter);
        assert_eq!(watch.clone().changed().await, end);
    }

    /// `ended` waits through every other status, answers at once and again after
    /// the end, and leaves `changed` its own next status.
    #[tokio::test(start_paused = true)]
    async fn ended_waits_for_the_end_and_takes_nothing_from_changed() {
        let (reporter, mut watch) = LinkWatch::channel(Some(Duration::from_secs(1)));
        {
            let mut ended = std::pin::pin!(watch.ended());
            assert!(futures::poll!(&mut ended).is_pending());
            reporter.unresponsive();
            assert!(futures::poll!(&mut ended).is_pending());
            reporter.end(LinkEnd::Shutdown);
            assert_eq!(ended.await, LinkEnd::Shutdown);
        }
        drop(reporter);
        assert_eq!(watch.ended().await, LinkEnd::Shutdown);
        assert_eq!(
            watch.changed().await,
            Some(LinkStatus::Ended(LinkEnd::Shutdown))
        );
    }

    /// Each change of status wakes a watch once; a report of the status as it
    /// stands is no change.
    #[tokio::test(start_paused = true)]
    async fn a_status_reported_again_is_no_change() {
        let beat = Duration::from_secs(1);
        let (reporter, mut watch) = LinkWatch::channel(Some(beat));
        assert_eq!(watch.heartbeat(), Some(beat));
        reporter.up();
        let same = tokio::time::timeout(beat, watch.changed()).await;
        assert!(same.is_err(), "{same:?}");
        reporter.unresponsive();
        assert_eq!(watch.changed().await, Some(LinkStatus::Unresponsive));
        reporter.up();
        assert_eq!(watch.changed().await, Some(LinkStatus::Up));
    }

    /// Check that `watch` has nothing to return for as long as nothing is
    /// reported.
    #[track_caller]
    fn assert_nothing_to_return(watch: &mut LinkWatch) {
        let changed = watch.changed().now_or_never();
        assert!(changed.is_none(), "{changed:?}");
    }

    /// A silence that came and went between two calls yields nothing. One that
    /// lasts yields once.
    #[tokio::test(start_paused = true)]
    async fn a_silence_over_between_two_calls_is_not_returned() {
        let (reporter, mut watch) = LinkWatch::channel(Some(Duration::from_secs(1)));
        reporter.unresponsive();
        reporter.up();
        assert_nothing_to_return(&mut watch);

        reporter.unresponsive();
        assert_eq!(watch.changed().await, Some(LinkStatus::Unresponsive));
        assert_nothing_to_return(&mut watch);

        reporter.up();
        reporter.unresponsive();
        assert_nothing_to_return(&mut watch);
    }

    /// A call already waiting sleeps through a silence that is over by the time
    /// it looks, and returns the next change.
    #[tokio::test(start_paused = true)]
    async fn a_waiting_call_returns_only_a_status_that_differs() {
        let (reporter, mut watch) = LinkWatch::channel(Some(Duration::from_secs(1)));
        let mut changed = std::pin::pin!(watch.changed());
        assert!(futures::poll!(&mut changed).is_pending());
        reporter.unresponsive();
        reporter.up();
        assert!(futures::poll!(&mut changed).is_pending());
        reporter.end(LinkEnd::Closed);
        assert_eq!(changed.await, Some(LinkStatus::Ended(LinkEnd::Closed)));
    }

    /// A clone starts with the status its original last returned, and each
    /// returns what follows for itself.
    #[tokio::test(start_paused = true)]
    async fn a_clone_remembers_the_status_its_original_last_returned() {
        let (reporter, mut watch) = LinkWatch::channel(Some(Duration::from_secs(1)));
        let mut early = watch.clone();
        reporter.unresponsive();
        assert_eq!(watch.changed().await, Some(LinkStatus::Unresponsive));
        let mut late = watch.clone();
        assert_nothing_to_return(&mut late);
        assert_eq!(early.changed().await, Some(LinkStatus::Unresponsive));

        reporter.up();
        assert_eq!(late.changed().await, Some(LinkStatus::Up));
        assert_eq!(watch.changed().await, Some(LinkStatus::Up));

        reporter.end(LinkEnd::Closed);
        let end = Some(LinkStatus::Ended(LinkEnd::Closed));
        assert_eq!(watch.changed().await, end);
        assert_eq!(watch.clone().changed().await, None);
        assert_eq!(late.changed().await, end);
    }
}
