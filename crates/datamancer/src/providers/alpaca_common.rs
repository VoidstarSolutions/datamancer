//! What the two Alpaca providers share on the streaming side: the one
//! classifier of `oxidized_alpaca` failures the hub parks or backs off on,
//! the symbol lists of an Alpaca subscription list the hub fills, and the
//! upstream that wraps either streaming client and reports each applied
//! pair's data state.

use std::future::Future;

use datamancer_core::{
    BarInterval, ControlKind, EventKind, Instrument, MarketDataState, MarketEvent, ProviderId,
    Timestamp,
};
use oxidized_alpaca::jiff;
use oxidized_alpaca::streaming::StreamErrorCode;

use super::hub::{Classify, StreamFailure, SubscriptionSet, Upstream};
use super::runtime::control_event;

/// The instrument `symbol` names under `provider`, read from an Alpaca stream
/// message, or `None`, with a warning naming the provider and the text, when
/// it is not a symbol [`Instrument::new`] accepts. The caller skips that
/// message, so one malformed symbol never spoils a whole stream.
pub(super) fn instrument_from_text(provider: &ProviderId, symbol: &str) -> Option<Instrument> {
    match Instrument::new(provider.clone(), symbol) {
        Ok(instrument) => Some(instrument),
        Err(e) => {
            tracing::warn!(%provider, symbol = ?symbol, error = %e,
                "skipping a message whose symbol is refused");
            None
        }
    }
}

/// A symbol with the shape of an Alpaca symbol: a stock symbol (`AAPL`,
/// `BRK.B`) is one segment, a crypto pair (`BTC/USD`) two segments joined by
/// one `/`, and every segment is non-empty, neither `.` nor `..`, and only
/// ASCII capital letters, digits, `.` and `-`. Each feed takes only its own
/// shape, so a pair is never sent to the stock feed nor a stock symbol to the
/// crypto feed. Alpaca names every symbol in capitals and its stream answers
/// in capitals, so a lowercase symbol would subscribe and then hear nothing;
/// it is refused instead.
///
/// Every Alpaca request takes its symbol as this type, so none reaches a
/// request unchecked. Alpaca's REST client puts some symbols into a URL path
/// unencoded, and Alpaca's servers resolve a `..` segment even when it is
/// percent-encoded, so an unchecked symbol could address another endpoint
/// with the user's keys; the stream reads `*` as every symbol. A symbol that
/// does not parse is served nothing: no live data, no history, no snapshot,
/// no asset lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AlpacaSymbol<'a>(&'a str);

impl<'a> AlpacaSymbol<'a> {
    /// `symbol` as an Alpaca stock symbol, or `None` when it is not one
    /// segment of Alpaca's shape.
    pub(super) fn stock(symbol: &'a str) -> Option<Self> {
        is_segment(symbol).then_some(Self(symbol))
    }

    /// `symbol` as an Alpaca crypto pair, or `None` when it is not two
    /// segments of Alpaca's shape joined by one `/`.
    pub(super) fn pair(symbol: &'a str) -> Option<Self> {
        // A second `/` stays in the quote, which then fails the byte check.
        let (base, quote) = symbol.split_once('/')?;
        (is_segment(base) && is_segment(quote)).then_some(Self(symbol))
    }

    /// The symbol's text, for a request.
    pub(super) const fn as_str(self) -> &'a str {
        self.0
    }
}

/// Whether `segment` is one segment of an Alpaca symbol: non-empty, neither
/// `.` nor `..`, and only ASCII capital letters, digits, `.` and `-`.
fn is_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment != "."
        && segment != ".."
        && segment
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
}

/// An Alpaca event's time as a [`Timestamp`], or `None`, logged as a dropped
/// event, when a `Timestamp` cannot hold it.
pub(super) fn alpaca_event_ts(t: jiff::Timestamp) -> Option<Timestamp> {
    let Ok(nanos) = i64::try_from(t.as_nanosecond()) else {
        tracing::warn!(time = %t, "dropping an Alpaca event whose time a Timestamp cannot hold");
        return None;
    };
    Some(Timestamp(nanos))
}

/// A [`Timestamp`] as the time an Alpaca request takes.
pub(super) fn to_alpaca_ts(ts: Timestamp) -> jiff::Timestamp {
    jiff::Timestamp::from_nanosecond(i128::from(ts.0))
        .expect("every i64 nanosecond count is within jiff's range")
}

/// The calls an [`AlpacaUpstream`] makes on an `oxidized_alpaca` streaming
/// client: the stock and crypto clients, and a test's scripted one.
pub(super) trait AlpacaStream: Send {
    /// The subscription list the client takes.
    type List: SubscriptionSet;
    /// Subscribe `list`, waiting for the server's answer.
    fn subscribe(
        &mut self,
        list: &Self::List,
    ) -> impl Future<Output = std::result::Result<(), oxidized_alpaca::Error>> + Send;
    /// Unsubscribe `list`, waiting for the server's answer.
    fn unsubscribe(
        &mut self,
        list: &Self::List,
    ) -> impl Future<Output = std::result::Result<(), oxidized_alpaca::Error>> + Send;
    /// The next message, translated into at most one event; dropping it
    /// mid-await must not lose a message.
    fn next_event(
        &mut self,
    ) -> impl Future<Output = std::result::Result<Option<MarketEvent>, oxidized_alpaca::Error>> + Send;
    /// Close the connection.
    fn close(self) -> impl Future<Output = ()> + Send;
}

/// The subscription set an [`AlpacaUpstream`] takes: the client's list, and
/// the pairs it was filled from, so a state report names the very
/// instrument the hub routes rather than one rebuilt from a symbol.
#[derive(Debug, Clone)]
pub(super) struct AlpacaSubs<L> {
    list: L,
    pairs: Vec<(Instrument, EventKind)>,
}

impl<L: SubscriptionSet> SubscriptionSet for AlpacaSubs<L> {
    fn empty() -> Self {
        Self {
            list: L::empty(),
            pairs: Vec::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// Add the pair to the list, and to the pairs when the stream carries
    /// its kind, once.
    fn insert(&mut self, instrument: &Instrument, kind: EventKind) {
        self.list.insert(instrument, kind);
        if SymbolLists::carries(kind)
            && !self
                .pairs
                .iter()
                .any(|(held, held_kind)| held == instrument && *held_kind == kind)
        {
            self.pairs.push((instrument.clone(), kind));
        }
    }
}

/// One connected Alpaca stream as the hub's [`Upstream`]. It knows its data
/// state when it connects, the same for every pair, and once the server has
/// applied a set it queues one state report per pair of that set. [`Upstream::next_events`] returns
/// the queued reports before reading any more data. The queue lives here,
/// not in a future, and is filled only after the server's answer and
/// emptied without an await, so a dropped `add` or `next_events` future
/// neither loses a report nor duplicates one.
pub(super) struct AlpacaUpstream<S> {
    stream: S,
    state: MarketDataState,
    reports: Vec<MarketEvent>,
}

impl<S: AlpacaStream> AlpacaUpstream<S> {
    /// An upstream over `stream`, whose data is `state` for every pair.
    pub(super) const fn new(stream: S, state: MarketDataState) -> Self {
        Self {
            stream,
            state,
            reports: Vec::new(),
        }
    }

    /// Queue one state report for each pair of `applied`, pairs already
    /// held included, as [`Upstream::add`] requires.
    fn report_applied(&mut self, applied: &AlpacaSubs<S::List>) {
        for (instrument, kind) in &applied.pairs {
            self.reports
                .push(control_event(ControlKind::MarketDataState {
                    instrument: instrument.clone(),
                    kind: *kind,
                    state: self.state,
                }));
        }
    }
}

impl<S: AlpacaStream> Upstream for AlpacaUpstream<S> {
    type Subs = AlpacaSubs<S::List>;
    type Failure = oxidized_alpaca::Error;

    async fn add(
        &mut self,
        subs: &AlpacaSubs<S::List>,
    ) -> std::result::Result<(), oxidized_alpaca::Error> {
        self.stream.subscribe(&subs.list).await?;
        self.report_applied(subs);
        Ok(())
    }

    async fn remove(
        &mut self,
        removal: &AlpacaSubs<S::List>,
    ) -> std::result::Result<(), oxidized_alpaca::Error> {
        self.stream.unsubscribe(&removal.list).await
    }

    async fn next_events(
        &mut self,
    ) -> std::result::Result<Vec<MarketEvent>, oxidized_alpaca::Error> {
        if !self.reports.is_empty() {
            return Ok(std::mem::take(&mut self.reports));
        }
        self.stream
            .next_event()
            .await
            .map(|event| event.into_iter().collect())
    }

    async fn shut_down(self) {
        self.stream.close().await;
    }
}

/// Classify a connect-time, subscribe or mid-stream error from
/// `oxidized_alpaca`.
///
/// `406 connection limit exceeded` is transient: another connection on the
/// same key pair holds the slot, which clears when it closes. So is
/// `407 slow client`, and a dropped socket. Only `402 auth failed` means the
/// credentials themselves are rejected, whether it arrives mid-stream
/// (`Error::StreamingError`) or as the server's refusal of a subscribe
/// (`Error::StreamingSubscribe`). Any other code on either variant,
/// `401 not authenticated` included, is transient.
///
/// Limitation to know about: at **connect** time `oxidized_alpaca` 0.0.10
/// (and 0.0.11) collapses every non-`authenticated` auth response into the
/// payload-less `Error::StreamingAuth` and only logs the envelope, so a 406
/// there is indistinguishable from a 402 and lands in the park. The hub
/// itself never opens a second connection, so a connect-time rejection is
/// treated as the credential case it is in practice; once upstream carries
/// the `StreamError` on that path, it classifies through the same arm as
/// the mid-stream case below with no further change here.
impl Classify for oxidized_alpaca::Error {
    fn classify(&self) -> StreamFailure {
        match self {
            Self::StreamingAuth => StreamFailure::Unauthenticated,
            Self::StreamingError(e) | Self::StreamingSubscribe(e) => match e.code {
                StreamErrorCode::AuthFailed => StreamFailure::Unauthenticated,
                _ => StreamFailure::Transient,
            },
            _ => StreamFailure::Transient,
        }
    }
}

/// The symbol lists of an Alpaca subscription list that the hub fills, one
/// per streamed [`EventKind`]. The stock and crypto lists both have these
/// four, as `Option<Vec<String>>` that is `None` when empty, and the hub
/// subscribes to nothing else, so one insert serves both.
pub(super) struct SymbolLists<'a> {
    pub(super) trades: &'a mut Option<Vec<String>>,
    pub(super) quotes: &'a mut Option<Vec<String>>,
    pub(super) bars: &'a mut Option<Vec<String>>,
    pub(super) daily_bars: &'a mut Option<Vec<String>>,
}

/// The list of a [`SymbolLists`] a streamed [`EventKind`] lands in: the one
/// classification of the kinds the stream carries, behind both `supports`
/// and the inserts, so a kind the providers promise is one the lists hold.
#[derive(Debug, Clone, Copy)]
enum Slot {
    Trades,
    Quotes,
    Bars,
    DailyBars,
}

impl Slot {
    /// The slot for `kind`; `None` for a bar interval the stream does not
    /// carry.
    const fn of(kind: EventKind) -> Option<Self> {
        match kind {
            EventKind::Trade => Some(Self::Trades),
            EventKind::Quote => Some(Self::Quotes),
            EventKind::Bar(BarInterval::OneMinute) => Some(Self::Bars),
            EventKind::Bar(BarInterval::OneDay) => Some(Self::DailyBars),
            EventKind::Bar(_) => None,
        }
    }
}

impl<'a> SymbolLists<'a> {
    /// Whether the stream carries `kind`: trades, quotes, and minute and
    /// daily bars. Both providers answer `supports` for the live surface
    /// from this.
    pub(super) const fn carries(kind: EventKind) -> bool {
        Slot::of(kind).is_some()
    }

    /// Add `instrument` to the list for `kind`, once.
    pub(super) fn insert(self, instrument: &Instrument, kind: EventKind) {
        if let Some(field) = self.list(kind) {
            let list = field.get_or_insert_with(Vec::new);
            if !list.iter().any(|s| s == instrument.symbol()) {
                list.push(instrument.symbol().to_string());
            }
        }
    }

    /// The list `kind` lands in.
    fn list(self, kind: EventKind) -> Option<&'a mut Option<Vec<String>>> {
        Some(match Slot::of(kind)? {
            Slot::Trades => self.trades,
            Slot::Quotes => self.quotes,
            Slot::Bars => self.bars,
            Slot::DailyBars => self.daily_bars,
        })
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::VecDeque;
    use std::marker::PhantomData;
    use std::time::Duration;

    use datamancer_core::{
        Control, ControlKind, EventKind, Instrument, MarketDataState, MarketEvent, Price, Quantity,
        Seq, Timestamp, Trade,
    };
    use oxidized_alpaca::Error;
    use oxidized_alpaca::streaming::StreamError;

    use super::{AlpacaStream, AlpacaSubs, AlpacaSymbol, AlpacaUpstream, alpaca_event_ts};
    use crate::providers::hub::{SubscriptionSet, Upstream};

    /// A scripted streaming client: it takes every subscribe unless
    /// `refuse` is set, then refuses it as over the symbol limit, and its
    /// `next_event` yields `events` in order, then pends.
    pub(in crate::providers) struct ScriptedStream<L> {
        events: VecDeque<MarketEvent>,
        refuse: bool,
        list: PhantomData<fn() -> L>,
    }

    impl<L> ScriptedStream<L> {
        /// A client that yields `events` in order, then pends.
        fn yielding(events: Vec<MarketEvent>) -> Self {
            Self {
                events: events.into(),
                refuse: false,
                list: PhantomData,
            }
        }
    }

    impl<L: SubscriptionSet> AlpacaStream for ScriptedStream<L> {
        type List = L;

        async fn subscribe(&mut self, _list: &L) -> std::result::Result<(), Error> {
            if self.refuse {
                Err(Error::StreamingSubscribe(envelope(405)))
            } else {
                Ok(())
            }
        }

        async fn unsubscribe(&mut self, _list: &L) -> std::result::Result<(), Error> {
            Ok(())
        }

        async fn next_event(&mut self) -> std::result::Result<Option<MarketEvent>, Error> {
            match self.events.pop_front() {
                Some(event) => Ok(Some(event)),
                None => std::future::pending().await,
            }
        }

        async fn close(self) {}
    }

    /// A trade of `instrument`.
    fn trade(instrument: &Instrument) -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: instrument.clone(),
            source_ts: Timestamp(1),
            rx_ts: Timestamp(1),
            seq: Seq(0),
            price: Price::from_f64_round(1.0),
            size: Quantity::from_units(1),
        })
    }

    /// The set of `pairs`.
    fn set_of<L: SubscriptionSet>(pairs: &[(Instrument, EventKind)]) -> AlpacaSubs<L> {
        let mut subs = AlpacaSubs::<L>::empty();
        for (instrument, kind) in pairs {
            subs.insert(instrument, *kind);
        }
        subs
    }

    /// Each event as the state report it is, `None` for any other event.
    fn reports(events: &[MarketEvent]) -> Vec<Option<(Instrument, EventKind, MarketDataState)>> {
        events
            .iter()
            .map(|ev| match ev {
                MarketEvent::Control(Control {
                    kind:
                        ControlKind::MarketDataState {
                            instrument,
                            kind,
                            state,
                        },
                    seq: Seq(0),
                    ..
                }) => Some((instrument.clone(), *kind, *state)),
                _ => None,
            })
            .collect()
    }

    /// The reports `upstream` returns at once, without waiting; `None` when
    /// it has nothing ready and its `next_events` future was dropped.
    async fn ready_events<S: AlpacaStream>(
        upstream: &mut AlpacaUpstream<S>,
    ) -> Option<Vec<MarketEvent>> {
        tokio::time::timeout(Duration::ZERO, upstream.next_events())
            .await
            .ok()
            .map(|events| events.expect("next_events succeeds"))
    }

    /// Alpaca's streaming wildcard `*`, or any symbol that is not
    /// Alpaca-shaped, is refused at routing as not served live, before
    /// `provider` (built with no credentials) connects: a subscribe that
    /// reached the hub would answer `Unauthenticated` instead.
    pub(in crate::providers) async fn check_unshaped_live_symbols_refused(
        provider: std::sync::Arc<dyn crate::Provider>,
        provider_id: datamancer_core::ProviderId,
    ) {
        let dm = crate::Datamancer::builder()
            .provider_arc(provider)
            .build()
            .expect("build");
        for symbol in ["*", "../v2", "A B", "aapl", "btc/usd"] {
            let err = dm
                .client_session()
                .subscribe(
                    Instrument::from_static(provider_id.clone(), symbol),
                    EventKind::Trade,
                    datamancer_core::LiveScope::default(),
                    crate::PersistenceOptions::none(),
                )
                .await
                .expect_err("refused");
            assert!(
                matches!(
                    err,
                    crate::Error::UnsupportedEventKind {
                        surface: datamancer_core::Surface::Live,
                        ..
                    }
                ),
                "{symbol}: {err:?}"
            );
        }
    }

    /// The checks both providers run on an upstream they built, whose data
    /// for every pair is `state`, over a stream that has `data` waiting: an
    /// applied set's next events are one report per applied pair, before
    /// the data; a dropped `next_events` future loses none and repeats
    /// none; the set applied again reports again; a refused subscribe
    /// reports nothing.
    pub(in crate::providers) async fn check_applied_sets_report<L: SubscriptionSet>(
        build: impl Fn(ScriptedStream<L>) -> AlpacaUpstream<ScriptedStream<L>>,
        pairs: &[(Instrument, EventKind)],
        state: MarketDataState,
    ) {
        let subs = set_of::<L>(pairs);
        let want: Vec<_> = pairs
            .iter()
            .map(|(instrument, kind)| Some((instrument.clone(), *kind, state)))
            .collect();

        let data = trade(&pairs[0].0);
        let mut upstream = build(ScriptedStream::yielding(vec![data]));
        upstream.add(&subs).await.expect("the set is applied");
        let first = upstream.next_events().await.expect("next events");
        assert_eq!(reports(&first), want, "one report per pair, first");
        let second = upstream.next_events().await.expect("next events");
        assert!(
            matches!(second.as_slice(), [MarketEvent::Trade(_)]),
            "{second:?}"
        );

        let mut upstream = build(ScriptedStream::yielding(Vec::new()));
        assert!(
            ready_events(&mut upstream).await.is_none(),
            "nothing yet: the future is dropped mid-await"
        );
        upstream.add(&subs).await.expect("the set is applied");
        let ready = ready_events(&mut upstream).await.expect("the reports");
        assert_eq!(reports(&ready), want, "the dropped future lost none");
        assert!(
            ready_events(&mut upstream).await.is_none(),
            "and repeats none"
        );
        upstream.add(&subs).await.expect("the set is applied again");
        let ready = ready_events(&mut upstream).await.expect("the reports");
        assert_eq!(reports(&ready), want, "a set applied again reports again");

        let mut refused = build(ScriptedStream {
            refuse: true,
            ..ScriptedStream::yielding(Vec::new())
        });
        assert!(refused.add(&subs).await.is_err());
        assert!(
            ready_events(&mut refused).await.is_none(),
            "a refused set reports nothing"
        );
    }

    fn envelope(code: u16) -> StreamError {
        serde_json::from_value(serde_json::json!({ "code": code, "msg": "refused" }))
            .expect("a streaming error envelope")
    }

    /// Alpaca names every symbol in capitals and its stream answers in
    /// capitals, so a lowercase symbol would subscribe and then hear nothing.
    #[test]
    fn a_symbol_with_a_lowercase_letter_is_refused() {
        for bad in ["aapl", "Aapl", "brk.b"] {
            assert_eq!(AlpacaSymbol::stock(bad), None, "{bad} passed as a stock");
        }
        for bad in ["btc/usd", "BTC/usd", "btc/USD"] {
            assert_eq!(AlpacaSymbol::pair(bad), None, "{bad} passed as a pair");
        }
    }

    #[test]
    fn only_an_alpaca_shaped_symbol_passes_the_check() {
        for ok in ["AAPL", "BRK.B", "BF-B"] {
            assert_eq!(AlpacaSymbol::stock(ok).map(AlpacaSymbol::as_str), Some(ok));
            assert_eq!(AlpacaSymbol::pair(ok), None, "{ok} passed as a pair");
        }
        for ok in ["BTC/USD", "ETH/BTC"] {
            assert_eq!(AlpacaSymbol::pair(ok).map(AlpacaSymbol::as_str), Some(ok));
            assert_eq!(AlpacaSymbol::stock(ok), None, "{ok} passed as a stock");
        }
        for bad in [
            "../account",
            "AAPL/../../account",
            ".",
            "..",
            "AAPL/",
            "/USD",
            "A/B/C",
            "AAPL?x=1",
            "AAPL#x",
            "A%2F..",
            "AAPL USD",
            "",
        ] {
            assert_eq!(AlpacaSymbol::stock(bad), None, "{bad} passed as a stock");
            assert_eq!(AlpacaSymbol::pair(bad), None, "{bad} passed as a pair");
        }
    }

    #[test]
    fn alpaca_event_ts_passes_a_time_through_and_refuses_one_it_cannot_hold() {
        let in_range: jiff::Timestamp = "2024-01-02T14:30:00Z".parse().unwrap();
        assert_eq!(
            alpaca_event_ts(in_range),
            Some(Timestamp(1_704_205_800_000_000_000))
        );
        for out_of_range in [
            "0001-01-01T00:00:00Z",
            "1677-09-21T00:12:43.145224191Z",
            "2262-04-11T23:47:16.854775808Z",
            "2300-01-01T00:00:00Z",
        ] {
            let t: jiff::Timestamp = out_of_range.parse().unwrap();
            assert_eq!(alpaca_event_ts(t), None, "{out_of_range}");
        }
    }

    #[test]
    fn alpaca_event_ts_holds_a_time_to_the_nanosecond_at_each_end_of_the_range() {
        for (held, ts) in [
            ("1677-09-21T00:12:43.145224192Z", Timestamp::MIN),
            ("2262-04-11T23:47:16.854775807Z", Timestamp::MAX),
        ] {
            let t: jiff::Timestamp = held.parse().unwrap();
            assert_eq!(alpaca_event_ts(t), Some(ts), "{held}");
        }
    }

    #[test]
    fn a_frame_with_a_time_alpacas_client_cannot_parse_is_refused() {
        let frame = r#"[{"T":"b","S":"AAPL","o":1.0,"h":1.0,"l":1.0,"c":1.0,"v":1,"vw":1.0,"n":1,"t":"9999-12-31T00:00:00Z"}]"#;
        let decoded: Result<Vec<oxidized_alpaca::streaming::StockStreamMessage>, _> =
            serde_json::from_str(frame);
        assert!(
            decoded.is_err(),
            "a time past jiff's range decoded: {decoded:?}"
        );
    }
}
