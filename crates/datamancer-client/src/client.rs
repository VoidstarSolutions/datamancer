//! The generic client-transport trait: one multiplexed consumer handle,
//! transport chosen at compile time.

use datamancer_core::{
    Instrument, InstrumentCatalog, InstrumentEntry, MarketEvent, ProviderId, Subscribed,
    SystemSnapshot,
};
use futures::Stream;

use crate::error::ClientError;
use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};

/// A connected datamancerd client, generic over transport.
///
/// # Contract (upheld by every implementation)
///
/// - **One connection = one client = one multiplexed stream**, ordered by
///   `(instrument, kind, seq)`; per-instrument demux is the consumer's concern.
/// - The timestamp triple (`source_ts`, `seq`, `rx_ts`) crosses verbatim;
///   `rx_ts` is observability-only and never synthesized client-side.
/// - A refused request surfaces as [`ClientError::Refused`] with a
///   [`Refusal`](crate::codes::Refusal): its [`Code`](crate::codes::Code) and
///   the daemon's [`Verdict`](crate::codes::Verdict), identical across
///   transports.
/// - **Loss is never silent.** On iceoryx2, resume-buffer overflow surfaces
///   in-band as `ControlKind::Gap` (a numbered `seq` hole). On both
///   transports, a consumer that takes nothing for
///   [`STALL_LIMIT`](datamancer_core::STALL_LIMIT) is disconnected: the
///   stream ends, and the daemon closes the control connection. On
///   WebSocket, on an event frame of a
///   known `type` that the client cannot decode, or a text that is not JSON,
///   the client closes the connection: the stream ends, pending and later
///   control calls fail, and the daemon drops the client's subscriptions.
///   A frame of a `type` the client does not know (one
///   a newer server added) is skipped, and if it was data its `seq` slot
///   reads as a hole, as the WS wire's `WS_SUBPROTOCOL` documents. A stream
///   that ends after a `SessionClosing` control closed gracefully; one that
///   ends without it lost its connection, was given up on, failed inside the
///   daemon, or was stopped by its own client, as [`close`](Client::close)
///   says. Reconnect policy is the consumer's choice.
/// - A provider's errors are no control and never ride the stream; read
///   them, with connectivity, from [`Client::snapshot`] (the provider's
///   `notices` and `last_error`).
pub trait Client: Sized + Send {
    /// Per-transport connection parameters (URL/token vs socket-path/name).
    type Config;
    /// Transport-layer failure type. Control rejections are **not** this —
    /// they are [`ClientError::Refused`]. `Sync` so generic consumers can
    /// convert into `anyhow::Error`/`Box<dyn Error + Send + Sync>`.
    type Error: std::error::Error + Send + Sync + 'static;
    /// The multiplexed event stream, yielded in delivery order. `'static` so
    /// generic consumers can `tokio::spawn` the drain task — the point of
    /// the split `(handle, events)` pair. Unlike [`Client::Query`], its items
    /// are plain events: loss is reported in-band as the transport's loss
    /// contract says, and the stream's end does not say why it ended.
    type Events: Stream<Item = MarketEvent> + Send + Unpin + 'static;

    /// Connect and return the split pair: the control handle and the owned
    /// event stream, separate values so a consumer can drain events while
    /// issuing control calls.
    fn connect(
        cfg: Self::Config,
    ) -> impl Future<Output = Result<(Self, Self::Events), ClientError<Self::Error>>> + Send;

    /// Add a subscription to this client's set and return what it opened.
    ///
    /// # Errors
    ///
    /// [`ClientError::ScopeNotHonored`] for a session created with a scope
    /// other than the one asked for, and [`ClientError::Transport`] for a
    /// reply that cannot be read, each after a best-effort unsubscribe;
    /// [`ClientError::Transport`] or [`ClientError::Ended`] for a failed
    /// connection, with no unsubscribe; [`ClientError::Refused`] for a refusal.
    /// An implementation of this trait makes these checks itself.
    ///
    /// A subscribe of a pair this client already holds as asked is a
    /// refusal too: [`Code::DuplicateSubscription`](crate::codes::Code::DuplicateSubscription)
    /// with [`Verdict::AlreadySo`](crate::codes::Verdict::AlreadySo), which a
    /// caller may treat as success. The held subscription's [`Subscribed`]
    /// is not returned on that path.
    fn subscribe(
        &mut self,
        spec: &SubscriptionSpec,
    ) -> impl Future<Output = Result<Subscribed, ClientError<Self::Error>>> + Send;

    /// Remove a subscription from this client's set.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, and [`ClientError::Transport`]
    /// or [`ClientError::Ended`] for a failed connection. An unsubscribe of a pair this client does
    /// not hold is a refusal too:
    /// [`Code::NotSubscribed`](crate::codes::Code::NotSubscribed) with
    /// [`Verdict::AlreadySo`](crate::codes::Verdict::AlreadySo), which a
    /// caller may treat as success.
    fn unsubscribe(
        &mut self,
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
    fn snapshot(
        &mut self,
    ) -> impl Future<Output = Result<SystemSnapshot, ClientError<Self::Error>>> + Send;

    /// The instrument catalog: which instruments each provider serves, which
    /// event kinds each supports, and each provider's data notes (look a
    /// row's note up with [`InstrumentCatalog::note`]). Pass `provider` to
    /// bound the reply (a full equities catalog is ~10k rows).
    fn instruments(
        &mut self,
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
    fn capabilities(
        &mut self,
        instruments: &[Instrument],
    ) -> impl Future<Output = Result<Vec<InstrumentEntry>, ClientError<Self::Error>>> + Send;

    /// Graceful close: the daemon ends the session, whose stream it ends with
    /// a terminal `SessionClosing`. This returns when the teardown starts, not
    /// when it ends.
    ///
    /// Whether this client's own event stream yields the rest of the session
    /// and that `SessionClosing` depends on the transport:
    ///
    /// - the WebSocket client reads on until the daemon closes the connection,
    ///   so its stream yields them, unless the connection is lost first;
    /// - the iceoryx2 client stops receiving before it asks for the close, and
    ///   does the same when it is dropped: its stream yields what it had
    ///   already received and ends, usually without `SessionClosing`.
    fn close(self) -> impl Future<Output = Result<(), ClientError<Self::Error>>> + Send;

    /// A bounded historical event stream. Yields the query's events in source
    /// order, then ends after a terminal
    /// [`SessionClosing`](datamancer_core::ControlKind::SessionClosing), which
    /// means the whole range was delivered. A stream that does not get that
    /// far yields the error that ended it as its last item:
    /// [`ClientError::QueryDropped`], which lists why a daemon stops a query
    /// early, or [`ClientError::Transport`]. A stream that ends without an
    /// error delivered everything the daemon published.
    ///
    /// A failed fetch's error is not on the stream: it is among the provider's
    /// `notices` in the health view, and in the daemon log.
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
    /// **Closing or dropping the client ends its running queries**: a stream
    /// still held then yields [`ClientError::QueryDropped`].
    ///
    /// # Errors
    ///
    /// - `unknown_provider` / `unsupported_event_kind` — no provider serves the
    ///   pair on its history surface.
    /// - `bad_request` — the range is inverted (`from > to`).
    /// - `service_cap_exceeded` — the daemon's `max_queries` cap is reached.
    /// - `unsupported_transport` — this transport cannot serve queries (WS).
    /// - [`ClientError::QueryDropped`] — the daemon gave up on the query
    ///   before this call attached to it.
    fn query(
        &mut self,
        spec: &QuerySpec,
    ) -> impl Future<Output = Result<(QueryId, Self::Query), ClientError<Self::Error>>> + Send;

    /// Abort an in-flight query.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, and [`ClientError::Transport`]
    /// or [`ClientError::Ended`] for a failed connection. A cancel of a query the daemon has not in
    /// flight (it had already finished or been cancelled) is a refusal too:
    /// [`Code::UnknownQuery`](crate::codes::Code::UnknownQuery) with
    /// [`Verdict::AlreadySo`](crate::codes::Verdict::AlreadySo), which a
    /// caller may treat as success.
    fn cancel_query(
        &mut self,
        query: QueryId,
    ) -> impl Future<Output = Result<(), ClientError<Self::Error>>> + Send;
}

#[cfg(test)]
mod tests {
    use super::Client;
    use crate::codes::{Code, Refusal, Verdict};
    use crate::error::ClientError;
    use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};
    use datamancer_core::{
        Instrument, InstrumentCatalog, InstrumentEntry, MarketEvent, ProviderId, Subscribed,
        SystemSnapshot,
    };
    use futures::stream::{self, Empty};

    #[derive(Debug, thiserror::Error)]
    #[error("never")]
    struct NeverError;

    struct FakeClient;

    impl Client for FakeClient {
        type Config = ();
        type Error = NeverError;
        type Events = Empty<MarketEvent>;

        async fn connect(
            (): Self::Config,
        ) -> Result<(Self, Self::Events), ClientError<Self::Error>> {
            Ok((FakeClient, stream::empty()))
        }
        async fn subscribe(
            &mut self,
            spec: &SubscriptionSpec,
        ) -> Result<Subscribed, ClientError<Self::Error>> {
            Ok(Subscribed::created(spec.scope))
        }
        async fn unsubscribe(
            &mut self,
            _spec: &UnsubscribeSpec,
        ) -> Result<(), ClientError<Self::Error>> {
            Err(ClientError::Refused(Refusal::new(
                Code::NotSubscribed,
                Verdict::AlreadySo,
                "not subscribed",
            )))
        }
        async fn snapshot(&mut self) -> Result<SystemSnapshot, ClientError<Self::Error>> {
            Err(ClientError::Transport(NeverError))
        }
        async fn instruments(
            &mut self,
            _provider: Option<&ProviderId>,
        ) -> Result<InstrumentCatalog, ClientError<Self::Error>> {
            Ok(InstrumentCatalog::default())
        }
        async fn capabilities(
            &mut self,
            _instruments: &[Instrument],
        ) -> Result<Vec<InstrumentEntry>, ClientError<Self::Error>> {
            Ok(Vec::new())
        }
        async fn close(self) -> Result<(), ClientError<Self::Error>> {
            Ok(())
        }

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
            &mut self,
            _spec: &QuerySpec,
        ) -> Result<(QueryId, Self::Query), ClientError<Self::Error>> {
            Err(ClientError::Refused(Refusal::new(
                Code::UnsupportedTransport,
                Verdict::Refused,
                "historical queries are not available on this transport",
            )))
        }

        async fn cancel_query(&mut self, _query: QueryId) -> Result<(), ClientError<Self::Error>> {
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
        let (mut client, _events) = C::connect(cfg).await?;
        client.instruments(None).await?;
        client.close().await
    }

    #[tokio::test]
    async fn trait_supports_generic_consumers() {
        generic_consumer::<FakeClient>(()).await.expect("fake ok");
    }

    #[tokio::test]
    async fn control_errors_carry_the_stable_code() {
        let (mut client, _events) = FakeClient::connect(()).await.unwrap();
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
        let mut client = FakeClient;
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
