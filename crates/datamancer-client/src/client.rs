//! The generic client-transport trait: one multiplexed consumer handle,
//! transport chosen at compile time.

use datamancer_core::{
    Instrument, InstrumentCatalog, InstrumentEntry, MarketEvent, ProviderId, Subscribed,
    SystemSnapshot,
};
use futures::Stream;

use crate::error::ClientError;
use crate::health::HealthStream;
use crate::link::LinkWatch;
use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};

/// A connected datamancerd client, generic over transport.
///
/// # Contract (upheld by every implementation)
///
/// - **One connection = one client = one multiplexed stream**, ordered by
///   `(instrument, kind, seq)`; per-instrument demux is the consumer's concern.
/// - **A client is one value many tasks share.** Its clones share one session;
///   dropping the last asks the daemon to end it, as
///   [`close`](Client::close) does, and the event stream then goes on as after
///   that. Whoever reads only the stream so holds a clone for as long as the
///   session is to last. Calls on one client run at once. The daemon applies a
///   session's `subscribe`s and `unsubscribe`s in the order the calls were
///   first polled.
/// - **A pair belongs to the session**, not to a clone or a task: one
///   [`unsubscribe`](Client::unsubscribe) lets it go for every clone and every
///   task that subscribed to it.
/// - **A dropped call is not undone** once it is sent, except that what a
///   [`subscribe`](Client::subscribe) or a [`query`](Client::query) opened and
///   nobody was told of is given back. So a `timeout` or a `select!` around a
///   subscribe leaves no pair held that no caller knows of.
/// - The timestamp triple (`source_ts`, `seq`, `rx_ts`) crosses verbatim;
///   `rx_ts` is observability-only and never synthesized client-side.
/// - A refused request surfaces as [`ClientError::Refused`] with a
///   [`Refusal`](crate::codes::Refusal): its [`Code`](crate::codes::Code) and
///   the daemon's [`Verdict`](crate::codes::Verdict), identical across
///   transports.
/// - The daemon says how long it takes at most to answer. A call that has no
///   answer some time after that fails with [`ClientError::TimedOut`]. It may
///   still take effect. [`connect`](Client::connect) has a limit of its own over
///   WebSocket, and none on iceoryx2.
/// - [`link`](Client::link) says how the connection stands, and once it has
///   ended, why; a call it leaves without an answer, and every later one, fails
///   with [`ClientError::Ended`], which says the same. Over WebSocket a call
///   whose request could not be written can fail with
///   [`ClientError::Transport`] before the end is seen.
/// - **Loss is never silent.** What a consumer that falls behind misses is
///   told in-band as `ControlKind::Gap` (a numbered `seq` hole). On iceoryx2
///   the daemon tells it, when its resume buffer overflows. On WebSocket the
///   client also does, when its own event buffer does (`WsConfig::event_buffer`):
///   it reads its connection on, so an event stream left unread holds up nothing
///   and is not what a daemon disconnects a client for. A client that takes
///   nothing for [`STALL_LIMIT`](datamancer_core::STALL_LIMIT) is disconnected,
///   as an iceoryx2 one is whose stream is not read, and a WebSocket one whose
///   runtime is blocked: the stream ends, and the daemon closes the control
///   connection. On WebSocket, on an event frame of a known `type` that the
///   client cannot decode, or a text that is not JSON, the client closes the
///   connection, whose end reads
///   [`LinkEnd::Unreadable`](crate::LinkEnd::Unreadable): the stream ends,
///   pending and later control calls fail, and the daemon drops the client's subscriptions.
///   A frame of a `type` the client does not know (one
///   a newer server added) is skipped, and if it was data its `seq` slot
///   reads as a hole, as the WS wire's `WS_SUBPROTOCOL` documents. A stream
///   that ends after a `SessionClosing` control closed gracefully; one that
///   ends without it lost its tail: its connection was lost, say, or the daemon
///   gave up on it. `Iceoryx2Client` lists every way on its transport.
///   Reconnect policy is the consumer's choice.
/// - A provider's errors are no control and never ride the stream; read
///   them, with connectivity, from [`Client::snapshot`] (the provider's
///   `notices` and `last_error`).
///
/// # Failures common to every call
///
/// A method's `# Errors` lists the refusals and failures of its own. Every call
/// that asks the daemon something, [`connect`](Client::connect) aside, can also
/// fail with:
///
/// - [`ClientError::Ended`] when the connection has ended, before the call or
///   while it waited;
/// - [`ClientError::TimedOut`] when no answer came in time;
/// - [`ClientError::Transport`] when the reply cannot be read or lacks what was
///   asked for, or, over WebSocket, when the request could not be written;
/// - [`ClientError::RequestTooLong`] when the request is longer than the daemon
///   takes, as one that names very many instruments can be. The client does not
///   send it, and the session goes on;
/// - [`ClientError::Refused`] with one of these codes:
///   - [`Code::TimedOut`](crate::codes::Code::TimedOut): the daemon had no
///     answer within its own bound;
///   - [`Code::Internal`](crate::codes::Code::Internal) with
///     [`Verdict::Relink`](crate::codes::Verdict::Relink): the daemon lost the
///     answer, and the connection ends;
///   - [`Code::ShuttingDown`](crate::codes::Code::ShuttingDown): the daemon is
///     stopping.
///
/// [`ClientError::may_have_taken_effect`] says whether the request may have been
/// carried out all the same.
pub trait Client: Clone + Send + Sync + 'static {
    /// Per-transport connection parameters (URL/token vs socket-path/name).
    type Config;
    /// Transport-layer failure type. Control rejections are **not** this —
    /// they are [`ClientError::Refused`]. `Sync` so generic consumers can
    /// convert into `anyhow::Error`/`Box<dyn Error + Send + Sync>`.
    type Error: std::error::Error + Send + Sync + 'static;
    /// The multiplexed event stream, yielded in delivery order. `'static` so
    /// generic consumers can `tokio::spawn` the drain task. Unlike
    /// [`Client::Query`], its items are plain events: loss is reported in-band
    /// as the transport's loss contract says, and the stream's end does not say
    /// why it ended.
    type Events: Stream<Item = MarketEvent> + Send + Unpin + 'static;

    /// Connect and return the client and its event stream, separate values so
    /// a consumer can drain events while making calls. The client's clones all
    /// share this one session.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Transport`] when the daemon cannot be reached, its
    ///   answer cannot be used, or the event stream cannot be attached; over
    ///   WebSocket also when the daemon refuses the handshake (for the
    ///   wire version this client offers, for a bearer token that
    ///   is missing or wrong, or otherwise), when it answers the handshake
    ///   with no subprotocol or with another than this client
    ///   speaks, or when the config's URL or auth token cannot be made into a
    ///   request.
    /// - [`ClientError::Refused`] when the daemon refuses the session: with
    ///   [`Code::DuplicateClient`](crate::codes::Code::DuplicateClient) or
    ///   [`Code::ServiceCapExceeded`](crate::codes::Code::ServiceCapExceeded),
    ///   say. Over WebSocket also when the client's name is one the daemon does
    ///   not take, which this client says itself, with
    ///   [`Code::BadRequest`](crate::codes::Code::BadRequest).
    /// - [`ClientError::RequestTooLong`] on iceoryx2, when the client's name makes
    ///   a `hello` longer than the daemon reads.
    /// - [`ClientError::Ended`] when the daemon closes the connection before it
    ///   answers.
    /// - [`ClientError::TimedOut`] over WebSocket, when the connection was not
    ///   made and the session accepted in time. On iceoryx2 it has no time limit.
    fn connect(
        cfg: Self::Config,
    ) -> impl Future<Output = Result<(Self, Self::Events), ClientError<Self::Error>>> + Send;

    /// Add a subscription to this client's set and return what it opened.
    ///
    /// # Errors
    ///
    /// [`ClientError::ScopeNotHonored`] for a session created with a scope
    /// other than the one asked for, and [`ClientError::Transport`] for a
    /// reply that cannot be read, each with a best-effort unsubscribe, which
    /// an implementation of this trait makes itself, unless another call on this
    /// client was told that it holds the pair; [`ClientError::Refused`] for a
    /// refusal; and the failures
    /// [common to every call](Client#failures-common-to-every-call).
    ///
    /// A subscribe of a pair this client already holds as asked is a
    /// refusal too: [`Code::DuplicateSubscription`](crate::codes::Code::DuplicateSubscription)
    /// with [`Verdict::AlreadySo`](crate::codes::Verdict::AlreadySo), which a
    /// caller may treat as success. The held subscription's [`Subscribed`]
    /// is not returned on that path. The pair belongs to the session, not to a
    /// clone or a task, so one [`unsubscribe`](Client::unsubscribe) lets it go
    /// for every task that subscribed to it, one refused so included.
    fn subscribe(
        &self,
        spec: &SubscriptionSpec,
    ) -> impl Future<Output = Result<Subscribed, ClientError<Self::Error>>> + Send;

    /// Remove a subscription from this client's set. The pair belongs to the
    /// session, not to a clone or a task: this lets it go for every clone and
    /// every task that subscribed to it.
    ///
    /// A call that was dropped or timed out may leave the pair held: its
    /// request may never have been sent, or not be carried out. Calling it
    /// again settles it.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, and the failures
    /// [common to every call](Client#failures-common-to-every-call). An
    /// unsubscribe of a pair this client does not hold is a refusal too:
    /// [`Code::NotSubscribed`](crate::codes::Code::NotSubscribed) with
    /// [`Verdict::AlreadySo`](crate::codes::Verdict::AlreadySo), which a
    /// caller may treat as success.
    fn unsubscribe(
        &self,
        spec: &UnsubscribeSpec,
    ) -> impl Future<Output = Result<(), ClientError<Self::Error>>> + Send;

    /// The daemon's current diagnostics snapshot (provider connectivity,
    /// latency, gap counts). This is where connection-scoped provider state
    /// lives — it is deliberately not on the event stream.
    ///
    /// The snapshot may predate the call.
    /// [`SystemSnapshot::captured_at`] is when its live state was assembled;
    /// its [`cache`](SystemSnapshot::cache) was read before that, possibly
    /// before the call.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] with
    /// [`Code::Storage`](crate::codes::Code::Storage) when the cache could not
    /// be read, or with [`Code::Internal`](crate::codes::Code::Internal) and
    /// [`Verdict::Later`](crate::codes::Verdict::Later) when that read ended
    /// without a result; and the failures
    /// [common to every call](Client#failures-common-to-every-call).
    fn snapshot(
        &self,
    ) -> impl Future<Output = Result<SystemSnapshot, ClientError<Self::Error>>> + Send;

    /// The instrument catalog: which instruments each provider serves, which
    /// event kinds each supports, and each provider's data notes (look a
    /// row's note up with [`InstrumentCatalog::note`]). Pass `provider` to
    /// bound the reply (a full equities catalog is ~10k rows).
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] with
    /// [`Code::UnknownProvider`](crate::codes::Code::UnknownProvider) or
    /// [`Code::ProviderDisabled`](crate::codes::Code::ProviderDisabled) for the
    /// `provider` passed, or with the code of the first provider asked that
    /// could not list its instruments, such as
    /// [`Code::Provider`](crate::codes::Code::Provider); and the failures
    /// [common to every call](Client#failures-common-to-every-call).
    fn instruments(
        &self,
        provider: Option<&ProviderId>,
    ) -> impl Future<Output = Result<InstrumentCatalog, ClientError<Self::Error>>> + Send;

    /// On-demand per-instrument capabilities for `instruments`, each asked
    /// of its own provider: one [`InstrumentEntry`] per instrument, in input
    /// order. An instrument its provider does not resolve comes back as
    /// asked, with no asset class and no capabilities.
    ///
    /// The lookup is fail-fast: a provider that is unknown or disabled, or
    /// whose lookup fails, fails the whole request with its stable code. A
    /// disabled provider is never asked. An unknown provider anywhere in the
    /// request wins, then a disabled one anywhere, then the first failing
    /// lookup in input order.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] with
    /// [`Code::UnknownProvider`](crate::codes::Code::UnknownProvider),
    /// [`Code::ProviderDisabled`](crate::codes::Code::ProviderDisabled) or the
    /// failed lookup's code, such as
    /// [`Code::Provider`](crate::codes::Code::Provider); and the failures
    /// [common to every call](Client#failures-common-to-every-call).
    fn capabilities(
        &self,
        instruments: &[Instrument],
    ) -> impl Future<Output = Result<Vec<InstrumentEntry>, ClientError<Self::Error>>> + Send;

    /// The daemon's crate version, as it told it at connect.
    fn daemon_version(&self) -> &str;

    /// A watch on this client's connection, shared by every clone. It outlives
    /// them, and says why the connection ended.
    fn link(&self) -> LinkWatch;

    /// Watch the daemon's health on this client's session. The stream yields
    /// the newest [`HealthView`](datamancer_core::HealthView) the client was
    /// told first, or waits for one, then each later view, and skips those it
    /// is read too slowly for.
    ///
    /// The first view is there when this returns, and another follows when a
    /// provider's part of it or the live/paper switch changes.
    ///
    /// The stream ends when the session has, for whatever
    /// [`LinkEnd`](crate::LinkEnd), and never before [`link`](Client::link) says
    /// why. Dropping every stream does not end the session's watch: the daemon
    /// goes on sending views to the session until it ends.
    ///
    /// The session is watched once, for every clone. The first call asks the
    /// daemon, a call made before the answer waits for that same answer, and
    /// one made after it asks nothing. A call given up on once its request was
    /// sent leaves the session watched. After a refusal or an answer that
    /// cannot be used, the next call asks again. Where the answer could not be
    /// read, or over WebSocket the request not be written, so do the calls that
    /// waited for it, one asking for all of them.
    ///
    /// A request the daemon has not answered stands until it does or the
    /// connection ends, however long that is. An answer that does not say which
    /// request it is to counts as none. Every call made meanwhile waits for that
    /// one request, and may fail with [`ClientError::TimedOut`] and leave the
    /// request standing.
    ///
    /// # Errors
    ///
    /// The failures [common to every call](Client#failures-common-to-every-call):
    /// [`ClientError::Ended`], on a client that has watched health before too,
    /// [`ClientError::TimedOut`], [`ClientError::Refused`] and
    /// [`ClientError::Transport`]. A refusal is told to every call that waited
    /// for the request. An answer that could not be read, or over WebSocket a
    /// request that could not be written, is told only to the call that asked.
    ///
    /// A client not yet watching is refused
    /// [`Code::SessionClosed`](crate::codes::Code::SessionClosed) too, once the
    /// session is closing. One already watching is answered from the view it
    /// holds, with a stream about to end.
    fn watch_health(
        &self,
    ) -> impl Future<Output = Result<HealthStream, ClientError<Self::Error>>> + Send;

    /// Ask the daemon to end the session, and return once it has answered, or
    /// once the connection has ended or the answer is overdue. Every clone's
    /// session is this one. Calling it again changes nothing more.
    ///
    /// A `close` stands from its first poll. Dropping its future, as a caller's
    /// `timeout` does, does not withdraw it, whatever is ahead of it: the session
    /// ends, and [`link`](Client::link) ends
    /// [`LinkEnd::Closed`](crate::LinkEnd::Closed).
    ///
    /// This returns when the teardown starts, not when it ends. The event stream
    /// goes on: it yields what the daemon still publishes for the session, then
    /// the terminal `SessionClosing`, and ends. It ends without one if the tail
    /// was lost: the connection was lost first, or the tail was not taken in the
    /// few seconds the daemon gives the teardown, on iceoryx2 by the stream's
    /// reader and over WebSocket by the connection. Read it to its end, or drop
    /// it.
    ///
    /// Any other call made after this one is of no more use. On iceoryx2 the
    /// daemon may still answer it, a `subscribe` or an `unsubscribe` with
    /// [`Code::SessionClosed`](crate::codes::Code::SessionClosed). Over
    /// WebSocket it is not sent. A call without an answer fails with
    /// [`ClientError::Ended`] once the connection has ended.
    ///
    /// Dropping the client's last clone asks for the same end, and waits for
    /// nothing.
    fn close(&self) -> impl Future<Output = ()> + Send;

    /// A bounded historical event stream. Yields the query's events in source
    /// order, then ends after a terminal
    /// [`SessionClosing`](datamancer_core::ControlKind::SessionClosing), which
    /// means the whole range was delivered. A stream that does not get that
    /// far yields the error that ended it as its last item:
    ///
    /// - [`ClientError::Refused`], with the daemon's refusal, when the query
    ///   ended on an error in the daemon;
    /// - [`ClientError::QueryDropped`], which lists why else a daemon stops a
    ///   query early;
    /// - [`ClientError::Transport`] when receiving failed.
    ///
    /// A stream that ends without an error delivered everything the daemon
    /// published.
    ///
    /// After the terminal event, the stream ends once the daemon tells how the
    /// query ended. If that word does not come, the stream ends all the same,
    /// having waited at most
    /// [as long as a call waits for its answer](ClientError::TimedOut). Either
    /// way the items already yielded are final, and the terminal event means
    /// that the range was delivered whole.
    type Query: Stream<Item = Result<MarketEvent, ClientError<Self::Error>>>
        + Send
        + Unpin
        + 'static;

    /// Open a bounded historical query. Unlike [`Client::subscribe`], this is
    /// not part of the multiplexed live stream: the query owns its own channel
    /// and its own `seq` space.
    ///
    /// **Dropping the returned stream cancels the query**, so an abandoned
    /// backtest does not keep consuming provider rate limit. Call
    /// [`Client::cancel_query`] to abort one whose stream is still held.
    ///
    /// **Closing the client, or dropping its last clone, ends its running
    /// queries**: a stream still held then yields
    /// [`ClientError::QueryDropped`].
    ///
    /// The errors below are of opening the query. One that ends it later is the
    /// stream's last item, as [`Client::Query`] says.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] with:
    ///
    /// - [`Code::UnknownProvider`](crate::codes::Code::UnknownProvider),
    ///   [`Code::ProviderDisabled`](crate::codes::Code::ProviderDisabled),
    ///   [`Code::UnsupportedEventKind`](crate::codes::Code::UnsupportedEventKind)
    ///   or [`Code::PersistenceRequired`](crate::codes::Code::PersistenceRequired):
    ///   the provider, on its history surface, or the daemon's storage cannot
    ///   serve what was asked;
    /// - [`Code::BadRequest`](crate::codes::Code::BadRequest): the range is
    ///   inverted (`from > to`);
    /// - [`Code::ServiceCapExceeded`](crate::codes::Code::ServiceCapExceeded):
    ///   the daemon's `max_queries` cap is reached;
    /// - [`Code::Internal`](crate::codes::Code::Internal) and
    ///   [`Verdict::Later`](crate::codes::Verdict::Later): the query's data
    ///   service could not be created;
    /// - [`Code::UnsupportedTransport`](crate::codes::Code::UnsupportedTransport):
    ///   this transport cannot serve queries (WebSocket).
    ///
    /// [`ClientError::QueryDropped`] when the daemon gave up on the query before
    /// this call attached to it, and [`ClientError::Transport`] when the attach
    /// failed otherwise. [`ClientError::Ended`] and the other failures
    /// [common to every call](Client#failures-common-to-every-call).
    fn query(
        &self,
        spec: &QuerySpec,
    ) -> impl Future<Output = Result<(QueryId, Self::Query), ClientError<Self::Error>>> + Send;

    /// Abort an in-flight query. A stream of it still held yields what was
    /// published, then [`ClientError::QueryDropped`], or
    /// [`ClientError::Refused`] if the query had already ended on an error
    /// when the cancel reached it. It ends clean if its terminal event was
    /// published already.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, and the failures
    /// [common to every call](Client#failures-common-to-every-call). A cancel
    /// of a query the daemon has not in flight (it had already finished or been
    /// cancelled) is a refusal too:
    /// [`Code::UnknownQuery`](crate::codes::Code::UnknownQuery) with
    /// [`Verdict::AlreadySo`](crate::codes::Verdict::AlreadySo), which a
    /// caller may treat as success. A transport that cannot serve queries
    /// refuses with
    /// [`Code::UnsupportedTransport`](crate::codes::Code::UnsupportedTransport).
    fn cancel_query(
        &self,
        query: QueryId,
    ) -> impl Future<Output = Result<(), ClientError<Self::Error>>> + Send;
}

#[cfg(test)]
mod tests {
    use super::Client;
    use crate::codes::{Code, Refusal, Verdict};
    use crate::error::ClientError;
    use crate::health::HealthStream;
    use crate::link::LinkWatch;
    use crate::protocol::control::HEARTBEAT;
    use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};
    use datamancer_core::{
        Instrument, InstrumentCatalog, InstrumentEntry, MarketEvent, ProviderId, Subscribed,
        SystemSnapshot,
    };
    use futures::stream::{self, Empty};

    #[derive(Debug, thiserror::Error)]
    #[error("never")]
    struct NeverError;

    #[derive(Clone)]
    struct FakeClient {
        link: LinkWatch,
    }

    impl Client for FakeClient {
        type Config = ();
        type Error = NeverError;
        type Events = Empty<MarketEvent>;

        async fn connect(
            (): Self::Config,
        ) -> Result<(Self, Self::Events), ClientError<Self::Error>> {
            let (_reporter, link) = LinkWatch::channel(HEARTBEAT);
            Ok((FakeClient { link }, stream::empty()))
        }
        async fn subscribe(
            &self,
            spec: &SubscriptionSpec,
        ) -> Result<Subscribed, ClientError<Self::Error>> {
            Ok(Subscribed::created(spec.scope))
        }
        async fn unsubscribe(
            &self,
            _spec: &UnsubscribeSpec,
        ) -> Result<(), ClientError<Self::Error>> {
            Err(ClientError::Refused(Refusal::new(
                Code::NotSubscribed,
                Verdict::AlreadySo,
                "not subscribed",
            )))
        }
        async fn snapshot(&self) -> Result<SystemSnapshot, ClientError<Self::Error>> {
            Err(ClientError::Transport(NeverError))
        }
        async fn instruments(
            &self,
            _provider: Option<&ProviderId>,
        ) -> Result<InstrumentCatalog, ClientError<Self::Error>> {
            Ok(InstrumentCatalog::default())
        }
        async fn capabilities(
            &self,
            _instruments: &[Instrument],
        ) -> Result<Vec<InstrumentEntry>, ClientError<Self::Error>> {
            Ok(Vec::new())
        }
        fn daemon_version(&self) -> &'static str {
            "unknown"
        }
        fn link(&self) -> LinkWatch {
            self.link.clone()
        }
        async fn watch_health(&self) -> Result<HealthStream, ClientError<Self::Error>> {
            Ok(HealthStream::channel(&self.link).1)
        }
        async fn close(&self) {}

        type Query = Empty<Result<MarketEvent, ClientError<NeverError>>>;

        // `WsClient` has no cheap constructor for a disconnected instance (its
        // fields all come from a live socket split), so the
        // `unsupported_transport` regression the WS stub exists to prove is
        // asserted here instead, against these bodies mirroring `WsClient`'s
        // (brief-authorized fallback). Every other `FakeClient` method
        // succeeds; these two deliberately do not, so
        // `query_reports_unsupported_transport_code` below has something to
        // assert on.
        async fn query(
            &self,
            _spec: &QuerySpec,
        ) -> Result<(QueryId, Self::Query), ClientError<Self::Error>> {
            Err(ClientError::Refused(Refusal::new(
                Code::UnsupportedTransport,
                Verdict::Refused,
                "historical queries are not available on this transport",
            )))
        }

        async fn cancel_query(&self, _query: QueryId) -> Result<(), ClientError<Self::Error>> {
            Err(ClientError::Refused(Refusal::new(
                Code::UnsupportedTransport,
                Verdict::Refused,
                "historical queries are not available on this transport",
            )))
        }
    }

    /// The generic consumer shape the trait exists to make possible: code
    /// written once against `C: Client`, transport chosen by type.
    async fn generic_consumer<C: Client>(cfg: C::Config) -> Result<(), ClientError<C::Error>> {
        let (client, _events) = C::connect(cfg).await?;
        client.instruments(None).await?;
        client.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn trait_supports_generic_consumers() {
        generic_consumer::<FakeClient>(()).await.expect("fake ok");
    }

    /// A generic consumer can clone a client into tasks and drive each.
    #[tokio::test]
    async fn a_client_is_shared_between_tasks() {
        async fn ask_twice<C: Client>(client: C) -> bool {
            let other = client.clone();
            let asked = tokio::spawn(async move { other.instruments(None).await.is_ok() });
            client.instruments(None).await.is_ok() && asked.await.unwrap()
        }
        let (client, _events) = FakeClient::connect(()).await.unwrap();
        assert!(ask_twice(client).await);
    }

    #[tokio::test]
    async fn control_errors_carry_the_stable_code() {
        let (client, _events) = FakeClient::connect(()).await.unwrap();
        match client
            .unsubscribe(
                &serde_json::from_str::<UnsubscribeSpec>(
                    r#"{"provider":"p","symbol":"BTC/USD","kind":"trade"}"#,
                )
                .unwrap(),
            )
            .await
        {
            Err(ClientError::Refused(Refusal { code, .. })) => {
                assert_eq!(code, Code::NotSubscribed);
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    /// Stand-in for `ws_query_is_unsupported_on_this_transport`: `WsClient`
    /// has no cheap disconnected constructor, so this asserts the same
    /// `unsupported_transport` control code against `FakeClient`, whose
    /// `query`/`cancel_query` bodies mirror `WsClient`'s stubs.
    #[tokio::test]
    async fn query_reports_unsupported_transport_code() {
        let spec: QuerySpec = serde_json::from_str(
            r#"{"provider":"alpaca","symbol":"AAPL","kind":"bar1d","from":1,"to":2}"#,
        )
        .expect("parse");
        let (client, _events) = FakeClient::connect(()).await.unwrap();
        match client.query(&spec).await {
            Err(ClientError::Refused(Refusal { code, .. })) => {
                assert_eq!(code, Code::UnsupportedTransport);
            }
            other => panic!("expected an unsupported-transport refusal, got {other:?}"),
        }
        match client.cancel_query(1).await {
            Err(ClientError::Refused(Refusal { code, .. })) => {
                assert_eq!(code, Code::UnsupportedTransport);
            }
            other => panic!("expected an unsupported-transport refusal, got {other:?}"),
        }
    }
}
