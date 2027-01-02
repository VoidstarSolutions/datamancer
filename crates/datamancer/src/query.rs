//! A bounded read of one pair's history: what it asks for, and its stream.

use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use datamancer_core::{Error, EventKind, Instrument, Interruption, MarketEvent, Result, Timestamp};
use futures::stream::Stream;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::session::PersistenceOptions;

/// What a [`Datamancer::query`](crate::Datamancer::query) reads: one
/// `(instrument, kind)` pair over the source-time range `[from, to)`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct QueryRequest {
    /// The instrument, which names its provider.
    pub instrument: Instrument,
    /// The kind of event to read.
    pub kind: EventKind,
    /// Start of the source-time range, included.
    pub from: Timestamp,
    /// End of the source-time range, excluded.
    pub to: Timestamp,
    /// How the query uses the historical cache.
    pub persistence: PersistenceOptions,
}

impl QueryRequest {
    /// A request for `instrument`'s `kind` events over `[from, to)`, with
    /// [`PersistenceOptions::none`].
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument, which names its provider.
    /// * `kind` - which of its event kinds.
    /// * `from` - start of the source-time range, included.
    /// * `to` - end of the source-time range, excluded.
    ///   [`Datamancer::query`](crate::Datamancer::query) answers
    ///   [`Error::InvertedRange`] unless
    ///   `from <= to`.
    #[must_use]
    pub fn new(instrument: Instrument, kind: EventKind, from: Timestamp, to: Timestamp) -> Self {
        Self {
            instrument,
            kind,
            from,
            to,
            persistence: PersistenceOptions::none(),
        }
    }

    /// The same request with `persistence`.
    ///
    /// # Arguments
    ///
    /// * `persistence` - how the query uses the historical cache.
    #[must_use]
    pub fn with_persistence(mut self, persistence: PersistenceOptions) -> Self {
        self.persistence = persistence;
        self
    }
}

/// The stream of a bounded read, from
/// [`Datamancer::query`](crate::Datamancer::query).
///
/// # What it yields
///
/// The range's data events in source-time order as the provider and the cache
/// hold them, numbered by consecutive `seq` from 0. It carries data alone,
/// never a [`MarketEvent::Control`].
///
/// # How it ends
///
/// After its last event, when the whole range was delivered; a range with no
/// data ends with no item. Or after one `Err`, the first failure that stopped
/// it. The events before an `Err` are a prefix of the range: nothing after the
/// failure is delivered, cached or not. The `Err` is:
///
/// - the provider's own error, unchanged, when its fetch failed, one refused
///   as disabled apart (below);
/// - [`Error::Provider`] when its fetch panicked;
/// - [`Error::QueryInterrupted`] when the
///   query's own task panicked, for instance in the cache it reads, or was
///   cancelled, as when the runtime that ran
///   [`Datamancer::query`](crate::Datamancer::query) shuts down. It follows
///   the events already buffered, which may be the whole range;
/// - [`Error::ProviderDisabled`] when the
///   provider is disabled as an uncached stretch comes due, or refuses its
///   fetch with that error;
/// - the cache's own error when the read of a cached stretch failed, at its
///   start or part-way.
///
/// A clean end proves delivery, not that the range was stored: what is too
/// recent to be final is not. With
/// [`write_cache`](PersistenceOptions::write_cache), a failed cache write is
/// logged and does not end the query. The stream ends cleanly after each
/// write was attempted, except that a write does not run once the query's
/// runtime is shutting down.
///
/// A cache whose coverage cannot be read has the whole range fetched, as if
/// nothing were cached, when the provider is enabled as the query plans; with
/// the provider disabled then, the `Err` is the cache's error. A provider
/// disabled only after that, or one that refuses the fetch, ends the query
/// with `ProviderDisabled`.
///
/// The reason a fetch failed is also on the provider's history surface
/// ([`ProviderSurfaces::history`](crate::ProviderSurfaces::history)) and among
/// its notices. A fetch refused with
/// [`Error::ProviderDisabled`] is treated as a
/// disabled provider, not as a failure: the `Err` names the registered
/// provider. A disabled provider records no failure, and neither does a failed
/// read of the cache or an interrupted query; a panic of its task is logged
/// when the stream reads the outcome.
///
/// # Dropping it
///
/// Dropping the query cancels it: its provider fetch is stopped and its place
/// among identical queries released. There is no close call. A query that is
/// held and not read waits, and loses nothing.
///
/// # Identical queries
///
/// Queries of the same pair and range that read the cache take turns, so they
/// usually share one provider fetch; this is not guaranteed. A query keeps
/// its turn until it has delivered its range into its buffer and stored what
/// it fetched, however long its provider takes to answer. It gives the turn
/// up early once a single wait for its reader to make room lasts
/// [`STALL_LIMIT`](crate::STALL_LIMIT); a reader that makes room within
/// that limit each time keeps the turn for its whole range. A query that gave its
/// turn up still delivers its whole range as it is read. The next query then
/// goes ahead, and may fetch what the unread one is fetching too. Until a
/// range's end is a minute past (for bars, plus one bar's length), it is not
/// stored whole, so each query fetches the end of it again.
///
/// That timed wait needs a runtime with time enabled (`enable_time` or
/// `enable_all`). Without it, a query that must wait for room while it holds
/// its turn ends with [`Error::QueryInterrupted`] after the events already
/// buffered.
///
/// # Examples
///
/// ```
/// use datamancer::{Datamancer, QueryRequest, Result};
/// use futures::StreamExt;
///
/// async fn read(datamancer: &Datamancer, request: QueryRequest) -> Result<()> {
///     let mut query = datamancer.query(request).await?;
///     while let Some(event) = query.next().await {
///         let event = event?;
///         println!("{event:?}");
///     }
///     Ok(())
/// }
/// ```
#[derive(Debug)]
#[must_use = "dropping a query cancels it"]
pub struct Query {
    /// What was asked, which names the read in the log.
    request: QueryRequest,
    /// The range's events. It closes as the task ends, however it ends.
    events: mpsc::Receiver<MarketEvent>,
    /// The controller's task, whose result is how the read ended. `None` once
    /// the stream has told it.
    task: Option<JoinHandle<Result<()>>>,
    /// Ends the controller wherever it waits. The task is not aborted: it
    /// stops its provider fetch on its way out, which an abort would leave
    /// running.
    _cancel: CancelOnDrop,
}

impl Query {
    pub(crate) fn new(
        request: QueryRequest,
        events: mpsc::Receiver<MarketEvent>,
        task: JoinHandle<Result<()>>,
        cancel: CancelOnDrop,
    ) -> Self {
        Self {
            request,
            events,
            task: Some(task),
            _cancel: cancel,
        }
    }
}

impl Stream for Query {
    type Item = Result<MarketEvent>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(event) = ready!(self.events.poll_recv(cx)) {
            return Poll::Ready(Some(Ok(event)));
        }
        let Some(task) = self.task.as_mut() else {
            return Poll::Ready(None);
        };
        let ended = ready!(Pin::new(task).poll(cx));
        self.task = None;
        let error = match ended {
            Ok(Ok(())) => return Poll::Ready(None),
            Ok(Err(error)) => error,
            Err(stopped) => {
                let cause = if stopped.is_panic() {
                    let QueryRequest {
                        instrument,
                        kind,
                        from,
                        to,
                        ..
                    } = &self.request;
                    tracing::error!(
                        %instrument,
                        %kind,
                        from = from.0,
                        to = to.0,
                        error = %stopped,
                        "query task panicked"
                    );
                    Interruption::Panicked
                } else {
                    Interruption::Cancelled
                };
                Error::QueryInterrupted {
                    message: stopped.to_string(),
                    cause,
                }
            }
        };
        Poll::Ready(Some(Err(error)))
    }
}

/// Cancels its [`Cancelled`] when dropped.
#[derive(Debug)]
pub(crate) struct CancelOnDrop {
    _sender: mpsc::Sender<Infallible>,
}

/// Told once its [`CancelOnDrop`] is dropped.
pub(crate) struct Cancelled(mpsc::Receiver<Infallible>);

impl Cancelled {
    pub(crate) async fn wait(&mut self) {
        let None = self.0.recv().await;
    }
}

/// Why a replay stopped before the end of what it was to deliver.
pub(crate) enum Stop {
    /// The query was dropped, or the session closed.
    Cancelled,
    /// The query failed. A backfill, which holds no [`QueryIo`], cannot.
    Failed(QueryFailure),
}

impl Stop {
    /// How a query that stopped so ended. A dropped one has no reader left to
    /// tell.
    pub(crate) fn into_result(self) -> Result<()> {
        match self {
            Self::Cancelled => Ok(()),
            Self::Failed(QueryFailure(error)) => Err(error),
        }
    }
}

/// The error a query's stream yields last, from [`QueryIo::fail`] alone.
pub(crate) struct QueryFailure(Error);

/// A query's side of its replay.
pub(crate) struct QueryIo {
    cancelled: Cancelled,
}

impl QueryIo {
    pub(crate) fn new(cancelled: Cancelled) -> Self {
        Self { cancelled }
    }

    /// Await `work`, unless the query is dropped first.
    pub(crate) async fn serving<T>(&mut self, work: impl Future<Output = T>) -> Result<T, Stop> {
        tokio::select! {
            out = work => Ok(out),
            () = self.cancelled.wait() => Err(Stop::Cancelled),
        }
    }

    #[expect(
        clippy::unused_self,
        reason = "only the holder of a query's side can fail it"
    )]
    pub(crate) fn fail(&self, error: Error) -> Stop {
        Stop::Failed(QueryFailure(error))
    }
}

pub(crate) fn cancellation() -> (CancelOnDrop, Cancelled) {
    let (sender, receiver) = mpsc::channel(1);
    (CancelOnDrop { _sender: sender }, Cancelled(receiver))
}
