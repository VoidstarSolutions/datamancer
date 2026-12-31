//! The daemon's health, as a client that watches it is told it.

use std::fmt;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

use datamancer_core::HealthView;
use futures::future::{Either, select};
use futures::{Stream, StreamExt as _, stream};
use tokio::sync::watch;

use crate::link::{LinkStatus, LinkWatch};

/// The views a stream yields. `Sync` too, so that a client can hold a stream
/// its clones share.
type Views = Pin<Box<dyn Stream<Item = HealthView> + Send + Sync>>;

/// The daemon's health views as [`Client::watch_health`] tells them.
///
/// It yields the newest view first, if there is one yet, then each later view.
/// Only the newest is kept: a stream read too slowly skips the views between.
///
/// A view is the daemon's health as of when the daemon sent it. The
/// daemon sends one only when a provider or the live/paper switch changes, so
/// the newest view's `streams` and its times may be behind: a stream that has
/// since gone stale or quiet still reads as it did. The daemon's
/// [`health`](crate::protocol::control::Request::Health) request gives the current
/// view.
///
/// It ends when its client's [link](crate::Client::link) has ended, after a view
/// it had still to yield, and never before: whoever reads its end finds the link
/// [`Ended`](LinkStatus::Ended). With its [`HealthReporter`] gone and the link
/// not ended, it yields what it had still to yield, then waits for that end.
///
/// A clone reads for itself, and starts with the newest view whatever its
/// original has read. Dropping every stream does not end the session's watch:
/// the daemon goes on sending views to the session until it ends.
///
/// [`Client::watch_health`]: crate::Client::watch_health
pub struct HealthStream {
    /// What a clone starts from.
    latest: watch::Receiver<Option<HealthView>>,
    link: LinkWatch,
    views: Views,
}

impl HealthStream {
    /// A stream with no view yet, and what tells it views: for a
    /// [`Client`](crate::Client) of one's own, a test's fake say.
    ///
    /// # Arguments
    ///
    /// * `link` - a watch on the client's connection, whose end is the stream's.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use datamancer_client::{HealthStream, LinkEnd, LinkWatch};
    /// use futures::StreamExt as _;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (link_reporter, link) = LinkWatch::channel(Duration::from_secs(1));
    /// let (_reporter, mut stream) = HealthStream::channel(&link);
    /// link_reporter.end(LinkEnd::Closed);
    /// assert_eq!(stream.next().await, None);
    /// # }
    /// ```
    #[must_use]
    pub fn channel(link: &LinkWatch) -> (HealthReporter, Self) {
        let (reporter, latest) = watch::channel(None);
        let reporter = HealthReporter {
            latest: reporter,
            link: link.clone(),
        };
        (reporter, Self::over(latest, link.clone()))
    }

    /// A stream that has read nothing of `latest`, and ends by `link`.
    fn over(latest: watch::Receiver<Option<HealthView>>, link: LinkWatch) -> Self {
        let mut unread = latest.clone();
        unread.mark_changed();
        let views = stream::unfold((unread, link.clone()), |(mut unread, link)| async move {
            let view = next_view(&mut unread, &link).await?;
            Some((view, (unread, link)))
        });
        Self {
            latest,
            link,
            // Fused, since the end can be polled again.
            views: Box::pin(views.fuse()),
        }
    }
}

/// The newest view, once it is one that `unread` has not seen, or `None` once
/// `link` has ended with none left.
async fn next_view(
    unread: &mut watch::Receiver<Option<HealthView>>,
    link: &LinkWatch,
) -> Option<HealthView> {
    loop {
        let told = async {
            if unread.changed().await.is_err() {
                // The reporter has gone: only the link's end is left to come.
                std::future::pending::<()>().await;
            }
        };
        let told = match select(pin!(told), pin!(link.ended())).await {
            Either::Left(_) => true,
            Either::Right(_) => false,
        };
        // Looked at after the link's end too, so that a view told just before it
        // is not missed.
        let latest = unread.borrow_and_update();
        if (told || latest.has_changed()) && latest.is_some() {
            return latest.clone();
        }
        if !told {
            return None;
        }
    }
}

impl Stream for HealthStream {
    type Item = HealthView;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<HealthView>> {
        self.views.as_mut().poll_next(cx)
    }
}

impl Clone for HealthStream {
    fn clone(&self) -> Self {
        Self::over(self.latest.clone(), self.link.clone())
    }
}

impl fmt::Debug for HealthStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HealthStream")
            .field("latest", &self.latest)
            .field("link", &self.link)
            .finish_non_exhaustive()
    }
}

/// Tells one client's [`HealthStream`]s the daemon's health. Dropped, it leaves
/// them open: they end when the client's link does.
#[derive(Debug)]
pub struct HealthReporter {
    latest: watch::Sender<Option<HealthView>>,
    link: LinkWatch,
}

impl HealthReporter {
    /// The daemon told `view`, which takes the place of the one before it. Does
    /// nothing once the link has ended.
    ///
    /// # Arguments
    ///
    /// * `view` - the daemon's health, the newest there is.
    pub fn tell(&self, view: HealthView) {
        if !matches!(self.link.status(), LinkStatus::Ended(_)) {
            self.latest.send_replace(Some(view));
        }
    }

    /// The view told last.
    #[cfg(feature = "iceoryx2")]
    pub(crate) fn latest(&self) -> Option<HealthView> {
        self.latest.borrow().clone()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use datamancer_core::{CacheSnapshot, HealthView, SystemSnapshot, Timestamp};
    use futures::{FutureExt as _, StreamExt as _};

    use super::{HealthReporter, HealthStream};
    use crate::link::{LinkEnd, LinkReporter, LinkWatch};
    use crate::protocol::control::HEARTBEAT;

    /// A stream on a link that is up, and what reports on each.
    fn stream_on_a_link() -> (LinkReporter, HealthReporter, HealthStream) {
        let (link_reporter, link) = LinkWatch::channel(HEARTBEAT);
        let (reporter, stream) = HealthStream::channel(&link);
        (link_reporter, reporter, stream)
    }

    /// A view told apart from others by when it was captured.
    pub(crate) fn view(captured_at: i64) -> HealthView {
        let snapshot = SystemSnapshot::new(
            Timestamp(captured_at),
            vec![],
            CacheSnapshot::new(vec![], None),
            vec![],
            vec![],
        );
        HealthView::from_snapshot(&snapshot, HealthView::DEFAULT_QUIET_AFTER_NS)
    }

    /// Check that `stream` neither has a view to yield nor has ended.
    #[track_caller]
    pub(crate) fn assert_waits(stream: &mut HealthStream) {
        let next = stream.next().now_or_never();
        assert!(next.is_none(), "{next:?}");
    }

    #[tokio::test]
    async fn a_stream_made_after_a_view_reads_it_first() {
        let (_link, reporter, stream) = stream_on_a_link();
        reporter.tell(view(1));
        let mut late = stream.clone();
        assert_eq!(late.next().await, Some(view(1)));
        reporter.tell(view(2));
        assert_eq!(late.next().await, Some(view(2)));
    }

    /// It waits until there is one, which wakes it.
    #[tokio::test(start_paused = true)]
    async fn a_stream_with_no_view_yet_waits() {
        let (_link, reporter, mut stream) = stream_on_a_link();
        assert_waits(&mut stream);
        let reading = tokio::spawn(async move { stream.next().await });
        tokio::task::yield_now().await;
        reporter.tell(view(1));
        assert_eq!(reading.await.unwrap(), Some(view(1)));
    }

    /// A stream that has read nothing, or that waits and is polled only after
    /// several more views, reads the newest of them and then waits.
    #[tokio::test]
    async fn a_slow_reader_reads_the_latest_view_only() {
        let (_link, reporter, mut stream) = stream_on_a_link();
        for first in [1, 4] {
            for told in first..first + 3 {
                reporter.tell(view(told));
            }
            assert_eq!(stream.next().await, Some(view(first + 2)));
            assert_waits(&mut stream);
        }
    }

    /// A clone reads for itself: the newest view, though its original has read
    /// that already, and each view after it.
    #[tokio::test]
    async fn a_clone_starts_from_the_latest_view() {
        let (_link, reporter, mut stream) = stream_on_a_link();
        reporter.tell(view(1));
        assert_eq!(stream.next().await, Some(view(1)));
        let mut clone = stream.clone();
        assert_eq!(clone.next().await, Some(view(1)));
        assert_waits(&mut stream);
        reporter.tell(view(2));
        assert_eq!(clone.next().await, Some(view(2)));
        assert_eq!(stream.next().await, Some(view(2)));
    }

    /// What ends a stream is its link's end alone, which wakes it.
    #[tokio::test(start_paused = true)]
    async fn a_stream_does_not_end_while_its_link_is_up_though_its_reporter_is_gone() {
        let (link, reporter, mut stream) = stream_on_a_link();
        reporter.tell(view(1));
        drop(reporter);
        assert_eq!(stream.next().await, Some(view(1)));
        assert_waits(&mut stream);
        let reading = tokio::spawn(async move { stream.next().await });
        tokio::task::yield_now().await;
        assert!(!reading.is_finished());
        link.end(LinkEnd::Closed);
        assert_eq!(reading.await.unwrap(), None);
    }

    /// The reporter is still there.
    #[tokio::test(start_paused = true)]
    async fn a_stream_ends_when_its_link_ends_after_its_unread_view() {
        let (link, reporter, mut stream) = stream_on_a_link();
        reporter.tell(view(1));
        link.end(LinkEnd::Closed);
        assert_eq!(stream.next().await, Some(view(1)));
        assert_eq!(stream.next().await, None);
        drop(reporter);
        assert_eq!(stream.next().await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stream_made_on_an_ended_link_ends_at_once() {
        let (link_reporter, link) = LinkWatch::channel(HEARTBEAT);
        link_reporter.end(LinkEnd::Closed);
        let (_reporter, mut stream) = HealthStream::channel(&link);
        assert_eq!(stream.next().now_or_never(), Some(None));
    }

    /// Neither a stream that has not read its end nor a clone yields it.
    #[tokio::test(start_paused = true)]
    async fn a_view_told_after_the_links_end_is_not_yielded() {
        let (link, reporter, mut stream) = stream_on_a_link();
        reporter.tell(view(1));
        link.end(LinkEnd::Closed);
        reporter.tell(view(2));
        for stream in [&mut stream.clone(), &mut stream] {
            assert_eq!(stream.next().await, Some(view(1)));
            assert_eq!(stream.next().await, None);
        }
    }

    /// A view not read by then is still read, by a clone made later too, and
    /// the end is final.
    #[tokio::test(start_paused = true)]
    async fn an_ended_stream_stays_ended_and_its_clone_yields_the_last_view() {
        let (link, reporter, mut unread) = stream_on_a_link();
        let mut read = unread.clone();
        reporter.tell(view(1));
        assert_eq!(read.next().await, Some(view(1)));
        assert_waits(&mut read);
        drop(reporter);
        drop(link);
        assert_eq!(read.next().await, None);
        assert_eq!(read.next().await, None);
        assert_eq!(unread.next().await, Some(view(1)));
        assert_eq!(unread.next().await, None);
        let mut late = read.clone();
        assert_eq!(late.next().await, Some(view(1)));
        assert_eq!(late.next().await, None);
    }

    /// A stream can be shared and moved between tasks, as a client that holds
    /// one is.
    #[test]
    fn a_stream_is_what_a_shared_client_can_hold() {
        fn check<T: futures::Stream + Clone + Send + Sync + Unpin + 'static>() {}
        check::<HealthStream>();
    }
}
