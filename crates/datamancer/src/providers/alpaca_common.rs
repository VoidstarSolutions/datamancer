//! What the two Alpaca providers share: the one mapping of a failed REST call
//! to a provider's error and, on the streaming side, the one classifier of
//! `oxidized_alpaca` failures the hub parks or backs off on, the symbol lists
//! of an Alpaca subscription list the hub fills, the upstream that wraps
//! either streaming client and reports each applied pair's data state, the
//! instruments a connection's messages name, and the live handle that refuses
//! a symbol not of its feed's shape.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datamancer_core::{
    BarInterval, CloseOutcome, EventKind, Instrument, InstrumentMetadata, LiveHandle,
    LiveSubscription, MarketDataState, ProviderEvent, ProviderId, Result, SubscribeError,
    Timestamp,
};
use oxidized_alpaca::jiff;
use oxidized_alpaca::streaming::{StreamError, StreamErrorCode};
use oxidized_alpaca::{AccountType, MarketDataClient, TradingClient};
use tokio::sync::mpsc;

use super::credentials::{AlpacaCredentials, CredentialsSource, PresentCredentials};
use super::hub::{
    Classify, HubSlot, HubSubscription, StreamFailure, SubscriptionSet, Upstream, UpstreamEvent,
};
use super::runtime::{SettingsSource, Watched, no_rest_client};

/// An Alpaca provider's REST clients, rebuilt when its key or settings are set.
pub(super) struct Rest<S> {
    provider: ProviderId,
    credentials: CredentialsSource<AlpacaCredentials>,
    settings: SettingsSource<S>,
    account_type: fn(&S) -> AccountType,
    clients: Mutex<RestClients<S>>,
}

impl<S: Clone> Rest<S> {
    pub(super) fn new(
        provider: ProviderId,
        credentials: &CredentialsSource<AlpacaCredentials>,
        settings: &SettingsSource<S>,
        account_type: fn(&S) -> AccountType,
    ) -> Self {
        Self {
            provider,
            credentials: credentials.clone(),
            settings: settings.clone(),
            account_type,
            clients: Mutex::new(RestClients::build(credentials, settings, account_type)),
        }
    }

    /// `client` for market data until the key or the settings are next set.
    pub(super) fn with_market_data(mut self, client: MarketDataClient) -> Self {
        let clients = self.clients.get_mut().expect("REST clients poisoned");
        clients.market_data = Some(client);
        self
    }

    /// The current market-data client with the call that judges its failure.
    pub(super) fn market_data(&self) -> Result<(MarketDataClient, RestCall<S>)> {
        self.hand_out(|clients| clients.market_data.clone())
    }

    /// The current trading client with the call that judges its failure.
    pub(super) fn trading(&self) -> Result<(TradingClient, RestCall<S>)> {
        self.hand_out(|clients| clients.trading.clone())
    }

    fn hand_out<C>(
        &self,
        client: impl FnOnce(&RestClients<S>) -> Option<C>,
    ) -> Result<(C, RestCall<S>)> {
        let mut clients = self.clients.lock().expect("REST clients poisoned");
        if clients.key.take_change() || clients.settings.take_change() {
            *clients = RestClients::build(&self.credentials, &self.settings, self.account_type);
        }
        let client = client(&clients)
            .ok_or_else(|| no_rest_client(self.provider.clone(), clients.enabled))?;
        let call = RestCall {
            provider: self.provider.clone(),
            key: clients.key.clone(),
            settings: clients.settings.clone(),
        };
        Ok((client, call))
    }
}

/// Both clients, `None` when the provider is disabled or has no credentials,
/// with the watches of what they were built from.
struct RestClients<S> {
    key: Watched<Option<AlpacaCredentials>>,
    settings: Watched<Option<S>>,
    /// Whether the settings they were built from enabled the provider.
    enabled: bool,
    market_data: Option<MarketDataClient>,
    trading: Option<TradingClient>,
}

impl<S: Clone> RestClients<S> {
    fn build(
        credentials: &CredentialsSource<AlpacaCredentials>,
        settings: &SettingsSource<S>,
        account_type: fn(&S) -> AccountType,
    ) -> Self {
        let (credentials, key) = credentials.read().split();
        let (current, settings) = settings.read().split();
        let account = current.as_ref().map(account_type);
        let clients = account.zip(credentials).and_then(|(account, credentials)| {
            let credentials = match credentials {
                PresentCredentials::Env => AlpacaCredentials::from_env(account).ok()?,
                PresentCredentials::Creds(c) => c,
            };
            let key = credentials.to_api_key();
            Some((
                MarketDataClient::new_with_credentials(account, key.clone()).ok()?,
                TradingClient::new_with_credentials(account, key).ok()?,
            ))
        });
        let (market_data, trading) = clients.unzip();
        Self {
            key,
            settings,
            enabled: account.is_some(),
            market_data,
            trading,
        }
    }
}

/// What a REST call's client was built from, still watched, so that a failure
/// can tell whether it has been set since. [`Rest`] hands it out with the
/// client.
pub(super) struct RestCall<S> {
    provider: ProviderId,
    key: Watched<Option<AlpacaCredentials>>,
    settings: Watched<Option<S>>,
}

impl<S: Clone> RestCall<S> {
    /// `error`, the failure of the call named `name`, as the provider's error,
    /// by the rule in [failed REST calls](super::alpaca#failed-rest-calls).
    pub(super) fn failed(
        mut self,
        name: &str,
        error: &oxidized_alpaca::Error,
    ) -> datamancer_core::Error {
        let provider = self.provider;
        let status = match error {
            oxidized_alpaca::Error::ApiError { status, .. } => Some(*status),
            _ => None,
        };
        let message = match status {
            Some(401) => format!("{name}: Alpaca rejected the key (HTTP 401)"),
            _ => format!("{name}: {error}"),
        };
        if self.key.take_change() || self.settings.take_change() {
            return datamancer_core::Error::Provider {
                provider,
                message: format!("{message}; the key or the settings have been set since"),
            };
        }
        match status {
            Some(401) => datamancer_core::Error::Unauthenticated { provider, message },
            Some(400 | 404) => datamancer_core::Error::ProviderRefused { provider, message },
            _ => datamancer_core::Error::Provider { provider, message },
        }
    }

    /// As [`failed`](Self::failed), for a call a 404 answers: Alpaca has nothing
    /// of the name asked for.
    pub(super) fn found_nothing_or_failed<T>(
        self,
        name: &str,
        error: &oxidized_alpaca::Error,
    ) -> Result<Option<T>> {
        let not_found = matches!(error, oxidized_alpaca::Error::ApiError { status: 404, .. });
        match self.failed(name, error) {
            datamancer_core::Error::ProviderRefused { .. } if not_found => Ok(None),
            error => Err(error),
        }
    }

    /// The failure of the `get_asset` of `symbol`.
    pub(super) fn lookup_failed(
        self,
        symbol: AlpacaSymbol<'_>,
        error: &oxidized_alpaca::Error,
    ) -> Result<Option<InstrumentMetadata>> {
        self.found_nothing_or_failed(&format!("get_asset({})", symbol.as_str()), error)
    }
}

/// The instrument `symbol` names under `provider`, read from an Alpaca stream
/// message, or `None`, with a warning naming the provider and the text, when
/// it is not a symbol [`Instrument::new`] accepts. The caller skips that
/// message, so one malformed symbol never spoils a whole stream.
fn instrument_from_text(provider: &ProviderId, symbol: &str) -> Option<Instrument> {
    match Instrument::new(provider.clone(), symbol) {
        Ok(instrument) => Some(instrument),
        Err(e) => {
            tracing::warn!(%provider, symbol = ?symbol, error = %e,
                "skipping a message whose symbol is refused");
            None
        }
    }
}

/// The instruments of one connection's applied subscription set, by symbol,
/// so a stream message names the very instrument its route holds rather
/// than building one per message. Each applied set replaces what it held,
/// so it never grows past the set last applied; a removal does not shrink
/// it, and a removed pair's instruments stay until the next set is
/// applied. An upstream has its own, so a reconnect starts it empty.
#[derive(Debug)]
pub(super) struct SymbolCache {
    provider: ProviderId,
    by_symbol: HashMap<Box<str>, Instrument>,
}

impl SymbolCache {
    /// An empty cache of `provider`'s instruments.
    pub(super) fn new(provider: ProviderId) -> Self {
        Self {
            provider,
            by_symbol: HashMap::new(),
        }
    }

    /// Hold `instruments`, the applied set's, in place of what was held.
    pub(super) fn hold<'a>(&mut self, instruments: impl IntoIterator<Item = &'a Instrument>) {
        self.by_symbol.clear();
        for instrument in instruments {
            self.by_symbol
                .entry(instrument.symbol().into())
                .or_insert_with(|| instrument.clone());
        }
    }

    /// The instrument a message's `symbol` names: the held one, or for a
    /// symbol the set does not hold (a message still in flight for a pair
    /// just removed) one built for that message and kept nowhere, or `None`
    /// with a warning when [`Instrument::new`] refuses the text.
    pub(super) fn instrument(&self, symbol: &str) -> Option<Instrument> {
        self.by_symbol
            .get(symbol)
            .cloned()
            .or_else(|| instrument_from_text(&self.provider, symbol))
    }
}

/// A live handle onto an Alpaca provider's hub that refuses, as
/// [`SubscribeError::ProviderRefused`], a subscribe to a symbol that is not
/// of its feed's shape, before the hub hears of it: such a symbol would
/// subscribe nothing, or everything (`*`), and Alpaca has no instrument of
/// that name.
/// It parses the symbol once, here, and the hub takes the parsed
/// [`AlpacaInstrument`], so nothing the hub subscribes upstream is unchecked.
/// It refuses a kind the stream does not carry ([`StreamedKind::of`],
/// which both providers' `supports` answer the live surface from) as
/// [`SubscribeError::UnsupportedEventKind`], the same way, and the hub takes
/// the [`StreamedKind`], so no list is asked to hold any other kind.
///
/// The handle attaches to the hub only at a subscribe it accepts, so a
/// handle that was refused has spawned no hub and opened no connection.
pub(super) struct ShapedHandle {
    hub: Arc<HubSlot>,
    sink: mpsc::Sender<ProviderEvent>,
    feed: Feed,
}

/// Which Alpaca feed a provider serves, and so which symbols it takes and
/// what it says of one it refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Feed {
    /// Stocks, by symbol such as `AAPL`.
    Stock,
    /// Crypto pairs such as `BTC/USD`.
    Crypto,
}

impl Feed {
    /// `instrument` with its symbol parsed as one of this feed's, or `None`
    /// when it is not one.
    pub(super) fn parse(self, instrument: &Instrument) -> Option<AlpacaInstrument> {
        match self {
            Self::Stock => AlpacaInstrument::stock(instrument),
            Self::Crypto => AlpacaInstrument::pair(instrument),
        }
    }

    /// What a refusal of `symbol`, not of this feed's shape, says: the
    /// symbol, what the feed expects and which provider serves the other
    /// shape.
    pub(super) fn refusal(self, symbol: &str) -> String {
        format!("{symbol:?} {}", self.shape())
    }

    /// What a refusal says of a symbol, after the symbol itself.
    const fn shape(self) -> &'static str {
        match self {
            Self::Stock => {
                "is not an Alpaca stock symbol such as \"AAPL\"; crypto pairs are served by the alpaca-crypto provider"
            }
            Self::Crypto => {
                "is not an Alpaca crypto pair such as \"BTC/USD\"; stocks are served by the alpaca provider"
            }
        }
    }
}

impl ShapedHandle {
    /// A handle onto `hub` whose events go to `sink`, refusing every
    /// instrument not of `feed`'s shape.
    pub(super) fn new(hub: Arc<HubSlot>, sink: mpsc::Sender<ProviderEvent>, feed: Feed) -> Self {
        Self { hub, sink, feed }
    }
}

#[async_trait]
impl LiveHandle for ShapedHandle {
    async fn subscribe(
        self: Box<Self>,
        instrument: Instrument,
        kind: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        let Some(symbol) = self.feed.parse(&instrument) else {
            return Err(SubscribeError::ProviderRefused {
                message: self.feed.refusal(instrument.symbol()),
            });
        };
        let Some(streamed) = StreamedKind::of(kind) else {
            return Err(SubscribeError::UnsupportedEventKind);
        };
        // An accepted subscribe attaches to the hub, which spawns it if none
        // runs.
        let subscription = self
            .hub
            .attach(self.sink)
            .subscribe(symbol, streamed)
            .await?;
        Ok(Box::new(subscription))
    }
}

#[async_trait]
impl LiveSubscription for HubSubscription {
    async fn close(self: Box<Self>) -> CloseOutcome {
        HubSubscription::close(*self).await
    }
}

/// An instrument whose symbol parsed as an [`AlpacaSymbol`] of its feed's
/// shape: what the hub of an Alpaca provider routes and subscribes, so an
/// Alpaca subscription list holds only parsed symbols.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AlpacaInstrument(Instrument);

impl AlpacaInstrument {
    /// `instrument` with its symbol parsed as a stock symbol, or `None` when
    /// it is not one.
    pub(super) fn stock(instrument: &Instrument) -> Option<Self> {
        AlpacaSymbol::stock(instrument.symbol()).map(|_| Self(instrument.clone()))
    }

    /// `instrument` with its symbol parsed as a crypto pair, or `None` when
    /// it is not one.
    pub(super) fn pair(instrument: &Instrument) -> Option<Self> {
        AlpacaSymbol::pair(instrument.symbol()).map(|_| Self(instrument.clone()))
    }

    /// The parsed symbol.
    pub(super) fn symbol(&self) -> AlpacaSymbol<'_> {
        AlpacaSymbol(self.0.symbol())
    }

    /// The instrument the symbol was parsed from.
    pub(super) fn instrument(&self) -> &Instrument {
        &self.0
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

/// A streaming error envelope as the venue error it is, for every route.
pub(super) fn venue_error(err: &StreamError) -> UpstreamEvent {
    UpstreamEvent::VenueError {
        message: format!("{:?}: {}", err.code, err.message),
    }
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
    /// The next message, translated into at most one event, its instrument
    /// taken from `symbols`; dropping it mid-await must not lose a message.
    fn next_event(
        &mut self,
        symbols: &SymbolCache,
    ) -> impl Future<Output = std::result::Result<Option<UpstreamEvent>, oxidized_alpaca::Error>> + Send;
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

    /// Add the pair to the list and to the pairs, once.
    fn insert(&mut self, symbol: &AlpacaInstrument, kind: StreamedKind) {
        self.list.insert(symbol, kind);
        let pair = (symbol.instrument().clone(), kind.event_kind());
        if !self.pairs.contains(&pair) {
            self.pairs.push(pair);
        }
    }
}

/// One connected Alpaca stream as the hub's [`Upstream`]. It knows its data
/// state when it connects, the same for every pair, and once the server has
/// applied a set it queues one state report per pair of that set.
/// [`Upstream::next_events`] returns the queued reports before reading any
/// more data. The queue lives here, not in a future, and is filled only
/// after the server's answer and emptied without an await, so a dropped
/// `add` or `next_events` future neither loses a report nor duplicates one.
/// The applied set's instruments are held in its [`SymbolCache`] at the same
/// moment, so every message read after the server's answer names them.
pub(super) struct AlpacaUpstream<S> {
    stream: S,
    state: MarketDataState,
    reports: Vec<UpstreamEvent>,
    symbols: SymbolCache,
}

impl<S: AlpacaStream> AlpacaUpstream<S> {
    /// An upstream over `stream`, a connection of `provider`'s, whose data
    /// is `state` for every pair.
    pub(super) fn new(stream: S, state: MarketDataState, provider: ProviderId) -> Self {
        Self {
            stream,
            state,
            reports: Vec::new(),
            symbols: SymbolCache::new(provider),
        }
    }

    /// Hold the instruments of `applied`, and queue one state report for
    /// each of its pairs, pairs already held included, as [`Upstream::add`]
    /// requires.
    fn report_applied(&mut self, applied: &AlpacaSubs<S::List>) {
        self.symbols
            .hold(applied.pairs.iter().map(|(instrument, _)| instrument));
        for (instrument, kind) in &applied.pairs {
            self.reports.push(UpstreamEvent::State {
                pair: (instrument.clone(), *kind),
                state: self.state,
            });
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
    ) -> std::result::Result<Vec<UpstreamEvent>, oxidized_alpaca::Error> {
        if !self.reports.is_empty() {
            return Ok(std::mem::take(&mut self.reports));
        }
        self.stream
            .next_event(&self.symbols)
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
/// At **connect** time `oxidized_alpaca` 0.0.10 (and 0.0.11) collapses
/// every non-`authenticated` auth response into the payload-less
/// `Error::StreamingAuth` and only logs the envelope, so a 406 there is
/// indistinguishable from a 402: that one case is
/// [`StreamFailure::RejectedOrBusy`], which the hub retries a few times
/// before the park, since a key another connection holds clears once that
/// closes. A 402 that does arrive as a `StreamError` is a clear
/// rejection and parks at once. Once upstream carries the `StreamError` on
/// the connect path, it classifies through the same arm as the mid-stream
/// case below with no further change here.
impl Classify for oxidized_alpaca::Error {
    fn classify(&self) -> StreamFailure {
        match self {
            Self::StreamingAuth => StreamFailure::RejectedOrBusy,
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

/// An [`EventKind`] the stream carries, as the list of a [`SymbolLists`]
/// it lands in: the one classification of the kinds the stream carries,
/// behind `supports`, the live handle's refusal and the inserts, so a kind
/// the providers promise is one the lists hold. The hub carries a pair's
/// kind as this from the live handle on, so a list takes no other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StreamedKind {
    Trades,
    Quotes,
    Bars,
    DailyBars,
}

impl StreamedKind {
    /// `kind` as one the stream carries; `None` for a bar interval it does
    /// not carry.
    pub(super) const fn of(kind: EventKind) -> Option<Self> {
        match kind {
            EventKind::Trade => Some(Self::Trades),
            EventKind::Quote => Some(Self::Quotes),
            EventKind::Bar(BarInterval::OneMinute) => Some(Self::Bars),
            EventKind::Bar(BarInterval::OneDay) => Some(Self::DailyBars),
            EventKind::Bar(_) => None,
        }
    }

    /// The [`EventKind`] this is; [`Self::of`] takes it back.
    pub(super) const fn event_kind(self) -> EventKind {
        match self {
            Self::Trades => EventKind::Trade,
            Self::Quotes => EventKind::Quote,
            Self::Bars => EventKind::Bar(BarInterval::OneMinute),
            Self::DailyBars => EventKind::Bar(BarInterval::OneDay),
        }
    }
}

impl<'a> SymbolLists<'a> {
    /// Whether the stream carries `kind`: trades, quotes, and minute and
    /// daily bars. Both providers answer `supports` for the live surface
    /// from this.
    pub(super) const fn carries(kind: EventKind) -> bool {
        StreamedKind::of(kind).is_some()
    }

    /// Add `symbol` to the list for `kind`, once.
    pub(super) fn insert(self, symbol: AlpacaSymbol<'_>, kind: StreamedKind) {
        let list = self.list(kind).get_or_insert_with(Vec::new);
        if !list.iter().any(|s| s == symbol.as_str()) {
            list.push(symbol.as_str().to_string());
        }
    }

    /// The list `kind` lands in.
    fn list(self, kind: StreamedKind) -> &'a mut Option<Vec<String>> {
        match kind {
            StreamedKind::Trades => self.trades,
            StreamedKind::Quotes => self.quotes,
            StreamedKind::Bars => self.bars,
            StreamedKind::DailyBars => self.daily_bars,
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use oxidized_alpaca::AccountType;
    use std::collections::VecDeque;
    use std::marker::PhantomData;

    use datamancer_core::{
        EventKind, Instrument, MarketDataState, Price, ProviderData, ProviderId, ProviderTrade,
        Quantity, Timestamp,
    };
    use oxidized_alpaca::Error;
    use oxidized_alpaca::streaming::StreamError;

    use super::{
        AlpacaInstrument, AlpacaStream, AlpacaSubs, AlpacaSymbol, AlpacaUpstream, Feed, Rest,
        RestCall, StreamedKind, SymbolCache, alpaca_event_ts,
    };
    use crate::providers::credentials::{AlpacaCredentials, CredentialsSource};
    use crate::providers::hub::{SubscriptionSet, Upstream, UpstreamEvent};
    use crate::providers::runtime::SettingsSource;

    /// A scripted streaming client: it takes every subscribe unless
    /// `refuse` is set, then refuses it as over the symbol limit, and its
    /// `next_event` yields `events` in order, then pends.
    pub(in crate::providers) struct ScriptedStream<L> {
        events: VecDeque<UpstreamEvent>,
        refuse: bool,
        list: PhantomData<fn() -> L>,
    }

    impl<L> ScriptedStream<L> {
        /// A client that yields `events` in order, then pends.
        fn yielding(events: Vec<UpstreamEvent>) -> Self {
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

        async fn next_event(
            &mut self,
            _symbols: &SymbolCache,
        ) -> std::result::Result<Option<UpstreamEvent>, Error> {
            match self.events.pop_front() {
                Some(event) => Ok(Some(event)),
                None => std::future::pending().await,
            }
        }

        async fn close(self) {}
    }

    /// A trade of `instrument`.
    fn trade(instrument: &Instrument) -> UpstreamEvent {
        UpstreamEvent::Data(ProviderData::Trade(ProviderTrade {
            instrument: instrument.clone(),
            source_ts: Timestamp(1),
            rx_ts: Timestamp(1),
            price: Price::from_f64_round(1.0),
            size: Quantity::from_units(1),
        }))
    }

    /// Each streamed kind is the event kind it reads back from.
    #[test]
    fn a_streamed_kind_round_trips_through_its_event_kind() {
        for streamed in [
            StreamedKind::Trades,
            StreamedKind::Quotes,
            StreamedKind::Bars,
            StreamedKind::DailyBars,
        ] {
            assert_eq!(StreamedKind::of(streamed.event_kind()), Some(streamed));
        }
    }

    /// The set of `pairs`.
    fn set_of<L: SubscriptionSet>(pairs: &[(Instrument, EventKind)]) -> AlpacaSubs<L> {
        let mut subs = AlpacaSubs::<L>::empty();
        for (instrument, kind) in pairs {
            let symbol = AlpacaInstrument::stock(instrument)
                .or_else(|| AlpacaInstrument::pair(instrument))
                .expect("an Alpaca symbol");
            let kind = StreamedKind::of(*kind).expect("a kind the stream carries");
            subs.insert(&symbol, kind);
        }
        subs
    }

    /// Each event as the state report it is, `None` for any other event.
    fn reports(events: &[UpstreamEvent]) -> Vec<Option<(Instrument, EventKind, MarketDataState)>> {
        events
            .iter()
            .map(|ev| match ev {
                UpstreamEvent::State {
                    pair: (instrument, kind),
                    state,
                } => Some((instrument.clone(), *kind, *state)),
                _ => None,
            })
            .collect()
    }

    /// The reports `upstream` returns at once, without waiting; `None` when
    /// it has nothing ready and its `next_events` future was dropped.
    fn ready_events<S: AlpacaStream>(
        upstream: &mut AlpacaUpstream<S>,
    ) -> Option<Vec<UpstreamEvent>> {
        futures::FutureExt::now_or_never(upstream.next_events())
            .map(|events| events.expect("next_events succeeds"))
    }

    /// Alpaca's streaming wildcard `*`, any symbol that is not
    /// Alpaca-shaped, and `other_shape`, a symbol of the other Alpaca feed's
    /// shape, are refused by the provider of `feed` at subscribe, as
    /// `ProviderRefused` naming the symbol, the feed's shape and
    /// `other_provider`, before `provider` (built with no credentials)
    /// connects: a subscribe that reached the hub would answer
    /// `Unauthenticated` instead. The kind is served live, so routing has no
    /// reason to refuse it.
    pub(in crate::providers) async fn check_unshaped_live_symbols_refused(
        provider: std::sync::Arc<dyn crate::Provider>,
        provider_id: datamancer_core::ProviderId,
        feed: Feed,
        other_shape: &'static str,
        other_provider: &'static str,
    ) {
        let dm = crate::Datamancer::builder()
            .provider_arc(provider)
            .build()
            .expect("build");
        for symbol in ["*", "../v2", "A B", "aapl", "btc/usd", other_shape] {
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
                    &err,
                    crate::Error::ProviderRefused { provider, message }
                        if *provider == provider_id
                            && message.contains(&format!("{symbol:?}"))
                            && message.contains(feed.shape())
                            && message.contains(other_provider)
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
            matches!(
                second.as_slice(),
                [UpstreamEvent::Data(ProviderData::Trade(_))]
            ),
            "{second:?}"
        );

        let mut upstream = build(ScriptedStream::yielding(Vec::new()));
        assert!(
            ready_events(&mut upstream).is_none(),
            "nothing yet: the future is dropped mid-await"
        );
        upstream.add(&subs).await.expect("the set is applied");
        let ready = ready_events(&mut upstream).expect("the reports");
        assert_eq!(reports(&ready), want, "the dropped future lost none");
        assert!(ready_events(&mut upstream).is_none(), "and repeats none");
        upstream.add(&subs).await.expect("the set is applied again");
        let ready = ready_events(&mut upstream).expect("the reports");
        assert_eq!(reports(&ready), want, "a set applied again reports again");

        let mut refused = build(ScriptedStream {
            refuse: true,
            ..ScriptedStream::yielding(Vec::new())
        });
        assert!(refused.add(&subs).await.is_err());
        assert!(
            ready_events(&mut refused).is_none(),
            "a refused set reports nothing"
        );
    }

    fn envelope(code: u16) -> StreamError {
        serde_json::from_value(serde_json::json!({ "code": code, "msg": "refused" }))
            .expect("a streaming error envelope")
    }

    /// The cache holds the set last applied, never more: a symbol of an
    /// earlier set is built anew for its message and kept nowhere, and a
    /// symbol `Instrument::new` refuses names nothing.
    #[test]
    fn a_symbol_cache_holds_only_the_set_last_applied() {
        let provider = datamancer_core::ProviderId::from_static("alpaca");
        let aapl = Instrument::from_static(provider.clone(), "AAPL");
        let spy = Instrument::from_static(provider.clone(), "SPY");
        let mut symbols = SymbolCache::new(provider);
        symbols.hold([&aapl]);
        let held = symbols.instrument("AAPL").expect("held");
        assert_eq!(held.symbol().as_ptr(), aapl.symbol().as_ptr());

        symbols.hold([&spy]);
        let rebuilt = symbols.instrument("AAPL").expect("built for the message");
        assert_eq!(rebuilt, aapl);
        assert_ne!(rebuilt.symbol().as_ptr(), aapl.symbol().as_ptr());
        assert_eq!(symbols.by_symbol.len(), 1, "a miss is kept nowhere");
        assert_eq!(symbols.instrument(""), None);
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

    const PROVIDER: ProviderId = ProviderId::from_static("alpaca");

    fn key(id: &str) -> AlpacaCredentials {
        AlpacaCredentials {
            key_id: id.to_owned(),
            secret: datamancer_provider::Secret::new("secret".to_owned()),
        }
    }

    fn call_from<S: Clone>(
        credentials: &CredentialsSource<AlpacaCredentials>,
        settings: &SettingsSource<S>,
    ) -> RestCall<S> {
        RestCall {
            provider: PROVIDER,
            key: credentials.read().split().1,
            settings: settings.read().split().1,
        }
    }

    fn call() -> RestCall<()> {
        call_from(
            &CredentialsSource::Static(key("only")),
            &SettingsSource::Static(()),
        )
    }

    fn api_error(status: u16, body: &str) -> Error {
        Error::ApiError {
            status,
            body: body.to_owned(),
        }
    }

    fn answered(status: u16, body: &str) -> datamancer_core::Error {
        call().failed("stock_bars", &api_error(status, body))
    }

    #[test]
    fn a_rest_client_is_judged_by_the_key_it_was_built_from() {
        let refused = api_error(401, "unauthorized.");
        let (keys, watched) = tokio::sync::watch::channel(Some(key("first")));
        let rest = Rest::new(
            PROVIDER,
            &CredentialsSource::watch(watched),
            &SettingsSource::Static(AccountType::Paper),
            |account| *account,
        );

        keys.send_replace(Some(key("second")));
        let (_, trading) = rest.trading().expect("a key is in place");
        let (_, market_data) = rest.market_data().expect("a key is in place");
        let error = trading.failed("call", &refused);
        assert!(
            matches!(error, datamancer_core::Error::Unauthenticated { .. }),
            "{error:?}"
        );

        keys.send_replace(Some(key("third")));
        rest.trading().expect("a key is in place");
        let error = market_data.failed("call", &refused);
        assert!(
            matches!(error, datamancer_core::Error::Provider { .. }),
            "{error:?}"
        );
    }

    #[test]
    fn a_rest_client_not_to_be_had_says_why() {
        let (settings, watched) = tokio::sync::watch::channel(None);
        let (keys, watched_keys) = tokio::sync::watch::channel(None);
        let rest = Rest::new(
            PROVIDER,
            &CredentialsSource::watch(watched_keys),
            &SettingsSource::Watch(watched),
            |account| *account,
        );
        let refusal = || rest.trading().err();

        let error = refusal();
        assert!(
            matches!(error, Some(datamancer_core::Error::ProviderDisabled { .. })),
            "{error:?}"
        );
        settings.send_replace(Some(AccountType::Paper));
        let error = refusal();
        assert!(
            matches!(error, Some(datamancer_core::Error::Unauthenticated { .. })),
            "{error:?}"
        );
        keys.send_replace(Some(key("first")));
        let error = refusal();
        assert!(error.is_none(), "{error:?}");
        settings.send_replace(None);
        let error = refusal();
        assert!(
            matches!(error, Some(datamancer_core::Error::ProviderDisabled { .. })),
            "{error:?}"
        );
    }

    #[test]
    fn a_rest_call_answered_401_for_a_key_since_changed_is_a_fault() {
        let (keys, watched) = tokio::sync::watch::channel(Some(key("old")));
        let credentials = CredentialsSource::watch(watched);
        let call = call_from(&credentials, &SettingsSource::Static(()));
        keys.send(Some(key("new"))).expect("the source is watching");

        let error = call.failed("stock_bars", &api_error(401, "unauthorized."));
        let datamancer_core::Error::Provider { message, .. } = error else {
            panic!("{error:?}");
        };
        assert_eq!(
            message,
            "stock_bars: Alpaca rejected the key (HTTP 401); the key or the settings have been set since"
        );

        let error = call_from(&credentials, &SettingsSource::Static(()))
            .failed("stock_bars", &api_error(401, "unauthorized."));
        assert!(
            matches!(error, datamancer_core::Error::Unauthenticated { .. }),
            "the key in place was rejected: {error:?}"
        );
    }

    /// The settings choose the host and the feed asked, so another may answer.
    #[test]
    fn a_rest_call_refused_under_settings_since_changed_is_a_fault() {
        for status in [400, 401, 404] {
            let (settings, watched) = tokio::sync::watch::channel(Some("paper"));
            let call = call_from(
                &CredentialsSource::Static(key("only")),
                &SettingsSource::Watch(watched),
            );
            settings.send(Some("live")).expect("the source is watching");

            let error = call.failed("list_assets", &api_error(status, "refused"));
            assert!(
                matches!(error, datamancer_core::Error::Provider { .. }),
                "{status}: {error:?}"
            );
        }
    }

    #[test]
    fn a_lookup_of_an_instrument_alpaca_does_not_list_resolves_nothing() {
        let found =
            call().lookup_failed(AlpacaSymbol("X"), &api_error(404, "asset not found for X"));
        assert!(matches!(found, Ok(None)), "{found:?}");
    }

    #[test]
    fn a_lookup_not_found_under_settings_since_changed_is_a_fault() {
        let (settings, watched) = tokio::sync::watch::channel(Some("paper"));
        let call = call_from(
            &CredentialsSource::Static(key("only")),
            &SettingsSource::Watch(watched),
        );
        settings.send(Some("live")).expect("the source is watching");

        let found = call.lookup_failed(AlpacaSymbol("X"), &api_error(404, "asset not found for X"));
        assert!(
            matches!(found, Err(datamancer_core::Error::Provider { .. })),
            "{found:?}"
        );
    }

    #[test]
    fn a_lookup_that_fails_otherwise_says_why() {
        let found = call().lookup_failed(AlpacaSymbol("X"), &api_error(401, "unauthorized."));
        assert!(
            matches!(found, Err(datamancer_core::Error::Unauthenticated { .. })),
            "{found:?}"
        );
    }

    #[test]
    fn a_rest_call_answered_401_is_unauthenticated_without_the_body() {
        let error = answered(401, "<html>401 Authorization Required</html>");
        let datamancer_core::Error::Unauthenticated { provider, message } = error else {
            panic!("{error:?}");
        };
        assert_eq!(provider, PROVIDER);
        assert_eq!(message, "stock_bars: Alpaca rejected the key (HTTP 401)");
    }

    #[test]
    fn a_rest_call_alpaca_will_always_refuse_is_refused_for_good() {
        for status in [400, 404] {
            let error = answered(status, "invalid symbol");
            let datamancer_core::Error::ProviderRefused { provider, message } = error else {
                panic!("{status}: {error:?}");
            };
            assert_eq!(provider, PROVIDER);
            assert_eq!(
                message,
                format!("stock_bars: API error (HTTP {status}): invalid symbol")
            );
        }
    }

    #[test]
    fn a_rest_call_that_may_succeed_later_is_a_fault() {
        for status in [403, 408, 409, 422, 429, 500, 502, 503, 504] {
            let error = answered(status, "busy");
            let datamancer_core::Error::Provider { provider, message } = error else {
                panic!("{status}: {error:?}");
            };
            assert_eq!(provider, PROVIDER);
            assert_eq!(
                message,
                format!("stock_bars: API error (HTTP {status}): busy")
            );
        }
    }

    #[tokio::test]
    async fn a_rest_call_that_got_no_answer_is_a_fault() {
        let unsent = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("a client")
            .get("http://127.0.0.1:1/")
            .send()
            .await
            .expect_err("nothing listens on port 1");
        let error = call().failed("stock_bars", &Error::ReqwestSend(unsent.into()));
        assert!(
            matches!(error, datamancer_core::Error::Provider { .. }),
            "{error:?}"
        );
    }
}
