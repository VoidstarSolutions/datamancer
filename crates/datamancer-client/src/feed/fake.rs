//! A scripted [`Connect`] for the feed's tests: every connect, link, request
//! and health view is a test's to decide and to read back. With it, the
//! values those tests share.

use std::collections::{BTreeSet, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use datamancer_core::{
    EventKind, HealthView, Instrument, InstrumentCatalog, InstrumentEntry, LiveScope, MarketEvent,
    Price, ProviderId, Quantity, Seq, Subscribed, SubscriptionRef, SystemSnapshot, Timestamp,
    Trade,
};
use futures::Stream;
use futures::channel::mpsc as events;
use futures::stream::Empty;
use tokio::sync::{mpsc, oneshot};

use super::wanted::pair_of;
use crate::codes::{Code, Refusal, Verdict};
use crate::connect::{Connect, ConnectError, Link};
use crate::error::ClientError;
use crate::health::{HealthReporter, HealthStream};
use crate::link::{LinkEnd, LinkReporter, LinkWatch};
use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};
use crate::{Client, LinkStatus};

/// The version every scripted link's daemon states.
pub(super) const VERSION: &str = "scripted";

/// Instrument `symbol` of the provider every test's pairs are of.
pub(super) fn instrument(symbol: &'static str) -> Instrument {
    Instrument::from_static(ProviderId::from_static("alpaca"), symbol)
}

/// The trades pair of [`instrument`] `symbol`.
pub(super) fn pair(symbol: &'static str) -> SubscriptionRef {
    SubscriptionRef {
        instrument: instrument(symbol),
        kind: EventKind::Trade,
    }
}

/// A spec for [`pair`] `symbol`.
pub(super) fn spec(symbol: &'static str) -> SubscriptionSpec {
    SubscriptionSpec::new(instrument(symbol), EventKind::Trade)
}

/// Another spec for the same pair as [`spec`].
pub(super) fn backfill(symbol: &'static str) -> SubscriptionSpec {
    spec(symbol).with_backfill_from(Timestamp(1))
}

/// A spec for [`pair`] `A` that asks for a backfill from `from`.
pub(super) fn backfill_from(from: i64) -> SubscriptionSpec {
    spec("A").with_backfill_from(Timestamp(from))
}

/// A trade of `pair` at `source_ts`.
pub(super) fn trade_at(pair: &SubscriptionRef, source_ts: i64) -> MarketEvent {
    MarketEvent::Trade(Trade {
        instrument: pair.instrument.clone(),
        source_ts: Timestamp(source_ts),
        rx_ts: Timestamp(6),
        seq: Seq(1),
        price: Price(1),
        size: Quantity(1),
    })
}

/// What an accepted subscribe opens.
pub(super) fn opened() -> Subscribed {
    Subscribed::created(LiveScope::live())
}

/// What a consumer is told of a subscribe that opened [`opened`].
pub(super) fn held_opened() -> super::Held {
    super::Held::Opened(opened())
}

/// A refusal with `verdict`.
pub(super) fn refusal(verdict: Verdict) -> Refusal {
    Refusal::new(Code::Unauthenticated, verdict, "no")
}

/// The scripted client's transport error.
#[derive(Debug, thiserror::Error)]
#[error("scripted failure")]
pub(super) struct ScriptedError;

/// What a scripted call resolves with.
type Outcome<T> = Result<T, ClientError<ScriptedError>>;

/// What the next connect does.
enum Plan {
    Fail(ConnectError),
    Hold(oneshot::Receiver<Result<(), ConnectError>>),
}

struct Inner {
    plans: VecDeque<Plan>,
    attempts: Vec<u32>,
    connecting: usize,
    links: Vec<ScriptedLink>,
    closed: usize,
    heartbeat: Option<Duration>,
    health_failures: VecDeque<ClientError<ScriptedError>>,
    health_asks: usize,
    calls: Vec<&'static str>,
    subscribe_refusals: VecDeque<Code>,
}

/// The handle a test drives the fake with. Clones share one script.
#[derive(Clone)]
pub(super) struct Script {
    inner: Arc<Mutex<Inner>>,
    streams_dropped: Arc<AtomicUsize>,
    events_read: Arc<AtomicUsize>,
}

/// A connect held until its test lets it go. Dropped, the connect never
/// resolves.
pub(super) struct Held(oneshot::Sender<Result<(), ConnectError>>);

impl Held {
    /// The connect yields a link.
    pub(super) fn up(self) {
        let _ = self.0.send(Ok(()));
    }

    /// The connect fails.
    pub(super) fn fail(self, error: ConnectError) {
        let _ = self.0.send(Err(error));
    }
}

impl Script {
    /// A script whose every connect yields a link with a 1 s heartbeat.
    pub(super) fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                plans: VecDeque::new(),
                attempts: Vec::new(),
                connecting: 0,
                links: Vec::new(),
                closed: 0,
                heartbeat: Some(Duration::from_secs(1)),
                health_failures: VecDeque::new(),
                health_asks: 0,
                calls: Vec::new(),
                subscribe_refusals: VecDeque::new(),
            })),
            streams_dropped: Arc::new(AtomicUsize::new(0)),
            events_read: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The [`Connect`] to open a feed over.
    pub(super) fn connect(&self) -> ScriptedConnect {
        ScriptedConnect {
            script: self.clone(),
        }
    }

    /// The next connect not yet planned fails with `error`.
    pub(super) fn fail_next(&self, error: ConnectError) {
        self.inner().plans.push_back(Plan::Fail(error));
    }

    /// The next connect not yet planned waits for the handle returned.
    pub(super) fn hold_next(&self) -> Held {
        let (release, held) = oneshot::channel();
        self.inner().plans.push_back(Plan::Hold(held));
        Held(release)
    }

    /// The `attempt` each connect was given, in order.
    pub(super) fn attempts(&self) -> Vec<u32> {
        self.inner().attempts.clone()
    }

    /// How many connects are in flight.
    pub(super) fn connecting(&self) -> usize {
        self.inner().connecting
    }

    /// Link `number`, counted from 1 in the order the links were made.
    ///
    /// # Panics
    ///
    /// When no such link was made yet.
    pub(super) fn link(&self, number: u32) -> ScriptedLink {
        let index = usize::try_from(number).expect("a link number") - 1;
        self.inner().links.get(index).cloned().expect("such a link")
    }

    /// How many links were made.
    pub(super) fn links(&self) -> usize {
        self.inner().links.len()
    }

    /// How many clients were closed.
    pub(super) fn closed(&self) -> usize {
        self.inner().closed
    }

    /// How many event streams were dropped.
    pub(super) fn streams_dropped(&self) -> usize {
        self.streams_dropped.load(Ordering::SeqCst)
    }

    /// How many events were read from the links' streams, over every link.
    pub(super) fn events_read(&self) -> usize {
        self.events_read.load(Ordering::SeqCst)
    }

    /// The next `watch_health` not yet planned fails with `error`.
    pub(super) fn fail_health(&self, error: ClientError<ScriptedError>) {
        self.inner().health_failures.push_back(error);
    }

    /// How many times `watch_health` was asked, over every link.
    pub(super) fn health_asks(&self) -> usize {
        self.inner().health_asks
    }

    /// The next subscribe not yet planned, on whichever link it is sent, is
    /// refused with `code` and verdict `Refused`, and is not given to the
    /// test to answer.
    pub(super) fn refuse_next_subscribe(&self, code: Code) {
        self.inner().subscribe_refusals.push_back(code);
    }

    /// The lookup calls made, by name, over every link.
    pub(super) fn calls(&self) -> Vec<&'static str> {
        self.inner().calls.clone()
    }

    fn new_link(&self) -> Link<ScriptedClient, u32> {
        let mut inner = self.inner();
        let number = u32::try_from(inner.links.len()).expect("few links") + 1;
        let (reporter, watch) = LinkWatch::channel(inner.heartbeat);
        let (push, pushed) = events::unbounded();
        let (send, requests) = mpsc::unbounded_channel();
        let alive = Arc::new(());
        let link = ScriptedLink {
            script: self.clone(),
            parts: Arc::new(Parts {
                reporter,
                watch,
                events: Mutex::new(Some(push)),
                send,
                sent: tokio::sync::Mutex::new(requests),
                subscribes: Mutex::new(Vec::new()),
                held: Mutex::new(BTreeSet::new()),
                health: Mutex::new(None),
                closed: AtomicBool::new(false),
                clients: Arc::downgrade(&alive),
            }),
        };
        inner.links.push(link.clone());
        Link {
            client: ScriptedClient {
                link,
                _alive: alive,
            },
            events: ScriptedEvents {
                events: pushed,
                dropped: Arc::clone(&self.streams_dropped),
                read: Arc::clone(&self.events_read),
            },
            admin: number,
        }
    }
}

/// Counts one connect in flight for as long as it lives.
struct InFlight(Script);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.inner().connecting -= 1;
    }
}

/// The scripted [`Connect`]: each connect does what the script planned for
/// it, and yields a link where nothing was planned.
pub(super) struct ScriptedConnect {
    script: Script,
}

impl Connect for ScriptedConnect {
    type Client = ScriptedClient;
    /// The link's number.
    type Admin = u32;

    async fn connect(&mut self, attempt: u32) -> Result<Link<ScriptedClient, u32>, ConnectError> {
        let plan = {
            let mut inner = self.script.inner();
            inner.attempts.push(attempt);
            inner.connecting += 1;
            inner.plans.pop_front()
        };
        let _in_flight = InFlight(self.script.clone());
        match plan {
            None => {}
            Some(Plan::Fail(error)) => return Err(error),
            Some(Plan::Hold(held)) => match held.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(error),
                Err(_) => std::future::pending().await,
            },
        }
        Ok(self.script.new_link())
    }
}

/// What tells one `watch_health` stream, and the private link whose end is
/// that stream's, so that a test can end the stream with the client's link
/// still up.
struct Health {
    reporter: HealthReporter,
    link: LinkReporter,
}

struct Parts {
    reporter: LinkReporter,
    watch: LinkWatch,
    events: Mutex<Option<events::UnboundedSender<MarketEvent>>>,
    send: mpsc::UnboundedSender<Sent>,
    sent: tokio::sync::Mutex<mpsc::UnboundedReceiver<Sent>>,
    /// The spec of each subscribe the link's client was asked for, in order.
    subscribes: Mutex<Vec<SubscriptionSpec>>,
    held: Mutex<BTreeSet<SubscriptionRef>>,
    health: Mutex<Option<Health>>,
    closed: AtomicBool,
    /// Counts the link's clients, which each hold the strong side.
    clients: Weak<()>,
}

/// One scripted link, as a test drives it. Clones are the same link.
#[derive(Clone)]
pub(super) struct ScriptedLink {
    script: Script,
    parts: Arc<Parts>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl ScriptedLink {
    /// The daemon has missed its beats.
    pub(super) fn unresponsive(&self) {
        self.parts.reporter.unresponsive();
    }

    /// The daemon was heard from.
    pub(super) fn up(&self) {
        self.parts.reporter.up();
    }

    /// The link ends, and with it its event stream and its health stream.
    pub(super) fn end(&self, end: LinkEnd) {
        self.parts.reporter.end(end);
        self.end_events();
        self.end_health();
    }

    /// How the link stands.
    pub(super) fn status(&self) -> LinkStatus {
        self.parts.watch.status()
    }

    /// Put `event` on the link's stream. Nothing once the stream has ended.
    pub(super) fn push(&self, event: MarketEvent) {
        if let Some(events) = &*locked(&self.parts.events) {
            let _ = events.unbounded_send(event);
        }
    }

    /// End the link's stream, after what was pushed.
    pub(super) fn end_events(&self) {
        locked(&self.parts.events).take();
    }

    /// The next subscribe or unsubscribe the link's client was asked for,
    /// waited for if none is there yet.
    pub(super) async fn next_request(&self) -> Sent {
        let mut sent = self.parts.sent.lock().await;
        sent.recv().await.expect("the link holds its own sender")
    }

    /// The spec of each subscribe the link's client was asked for, in order,
    /// answered or not.
    pub(super) fn subscribes(&self) -> Vec<SubscriptionSpec> {
        locked(&self.parts.subscribes).clone()
    }

    /// The pairs the link's session holds.
    pub(super) fn held(&self) -> Vec<SubscriptionRef> {
        locked(&self.parts.held).iter().cloned().collect()
    }

    /// Tell the link's health stream `view`. Nothing while no stream was
    /// asked for.
    pub(super) fn tell_health(&self, view: HealthView) {
        if let Some(health) = &*locked(&self.parts.health) {
            health.reporter.tell(view);
        }
    }

    /// End the link's health stream, with the link as it is.
    pub(super) fn end_health(&self) {
        if let Some(health) = locked(&self.parts.health).take() {
            health.link.end(LinkEnd::Closed);
        }
    }

    /// How many clones of the link's client are held, by anything.
    pub(super) fn clients(&self) -> usize {
        self.parts.clients.strong_count()
    }

    /// Whether the link's client was closed.
    pub(super) fn closed(&self) -> bool {
        self.parts.closed.load(Ordering::SeqCst)
    }
}

/// A request a scripted client was asked for, with the means to answer it.
pub(super) enum Sent {
    Subscribe(SubscriptionSpec, Reply<Subscribed>),
    Unsubscribe(UnsubscribeSpec, Reply<()>),
}

/// The answer a request waits for. Dropped, the request ends as a lost link
/// does.
pub(super) struct Reply<T>(oneshot::Sender<Outcome<T>>);

impl<T> Reply<T> {
    /// The daemon carries the request out.
    pub(super) fn ok(self, value: T) {
        let _ = self.0.send(Ok(value));
    }

    /// The daemon refuses the request.
    pub(super) fn refuse(self, refusal: Refusal) {
        self.fail(ClientError::Refused(refusal));
    }

    /// The request fails.
    pub(super) fn fail(self, error: ClientError<ScriptedError>) {
        let _ = self.0.send(Err(error));
    }
}

/// A scripted link's event stream. It counts each event read from it, and
/// itself when dropped.
pub(super) struct ScriptedEvents {
    events: events::UnboundedReceiver<MarketEvent>,
    dropped: Arc<AtomicUsize>,
    read: Arc<AtomicUsize>,
}

impl Stream for ScriptedEvents {
    type Item = MarketEvent;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<MarketEvent>> {
        let event = Pin::new(&mut self.events).poll_next(cx);
        if matches!(event, Poll::Ready(Some(_))) {
            self.read.fetch_add(1, Ordering::SeqCst);
        }
        event
    }
}

impl Drop for ScriptedEvents {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

/// A scripted link's client.
#[derive(Clone)]
pub(super) struct ScriptedClient {
    link: ScriptedLink,
    /// Counted by the link, to say how many clones are held.
    _alive: Arc<()>,
}

impl ScriptedClient {
    /// Send a request to the test and wait for its answer.
    async fn ask<T>(&self, request: impl FnOnce(Reply<T>) -> Sent) -> Outcome<T> {
        let (reply, answer) = oneshot::channel();
        let _ = self.link.parts.send.send(request(Reply(reply)));
        let lost = || ClientError::Ended(LinkEnd::lost("the test dropped the request"));
        answer.await.unwrap_or_else(|_| Err(lost()))
    }

    /// Record a lookup call. It fails, as a client's does, once the link
    /// has ended.
    fn called(&self, name: &'static str) -> Outcome<()> {
        self.link.script.inner().calls.push(name);
        match self.link.status() {
            LinkStatus::Ended(end) => Err(ClientError::Ended(end)),
            LinkStatus::Up | LinkStatus::Unresponsive => Ok(()),
        }
    }
}

fn unsupported<T>() -> Outcome<T> {
    Err(ClientError::Refused(Refusal::new(
        Code::UnsupportedTransport,
        Verdict::Refused,
        "the scripted client serves no query",
    )))
}

impl Client for ScriptedClient {
    type Config = ();
    type Error = ScriptedError;
    type Events = ScriptedEvents;
    type Query = Empty<Outcome<MarketEvent>>;

    async fn connect((): ()) -> Outcome<(Self, ScriptedEvents)> {
        Err(ClientError::Transport(ScriptedError))
    }

    async fn subscribe(&self, spec: &SubscriptionSpec) -> Outcome<Subscribed> {
        let spec = spec.clone();
        let pair = pair_of(&spec);
        locked(&self.link.parts.subscribes).push(spec.clone());
        let refused = self.link.script.inner().subscribe_refusals.pop_front();
        if let Some(code) = refused {
            let refusal = Refusal::new(code, Verdict::Refused, "scripted");
            return Err(ClientError::Refused(refusal));
        }
        let subscribed = self.ask(|reply| Sent::Subscribe(spec, reply)).await?;
        locked(&self.link.parts.held).insert(pair);
        Ok(subscribed)
    }

    async fn unsubscribe(&self, spec: &UnsubscribeSpec) -> Outcome<()> {
        let spec = spec.clone();
        let pair = SubscriptionRef {
            instrument: spec.instrument.clone(),
            kind: spec.kind,
        };
        self.ask(|reply| Sent::Unsubscribe(spec, reply)).await?;
        locked(&self.link.parts.held).remove(&pair);
        Ok(())
    }

    async fn snapshot(&self) -> Outcome<SystemSnapshot> {
        self.called("snapshot")?;
        Err(ClientError::Transport(ScriptedError))
    }

    async fn instruments(&self, _provider: Option<&ProviderId>) -> Outcome<InstrumentCatalog> {
        self.called("instruments")?;
        Ok(InstrumentCatalog::default())
    }

    async fn capabilities(&self, _instruments: &[Instrument]) -> Outcome<Vec<InstrumentEntry>> {
        self.called("capabilities")?;
        Ok(Vec::new())
    }

    fn daemon_version(&self) -> &'static str {
        VERSION
    }

    fn link(&self) -> LinkWatch {
        self.link.parts.watch.clone()
    }

    async fn watch_health(&self) -> Outcome<HealthStream> {
        let failure = {
            let mut inner = self.link.script.inner();
            inner.health_asks += 1;
            inner.health_failures.pop_front()
        };
        if let Some(error) = failure {
            return Err(error);
        }
        let (link, watch) = LinkWatch::channel(None);
        let (reporter, stream) = HealthStream::channel(&watch);
        *locked(&self.link.parts.health) = Some(Health { reporter, link });
        Ok(stream)
    }

    async fn close(&self) {
        if !self.link.parts.closed.swap(true, Ordering::SeqCst) {
            self.link.script.inner().closed += 1;
        }
        self.link.end(LinkEnd::Closed);
    }

    async fn query(&self, _spec: &QuerySpec) -> Outcome<(QueryId, Self::Query)> {
        self.called("query")?;
        unsupported()
    }

    async fn cancel_query(&self, _query: QueryId) -> Outcome<()> {
        self.called("cancel_query")?;
        unsupported()
    }
}
