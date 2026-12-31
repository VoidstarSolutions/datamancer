//! Alpaca-backed [`Provider`].
//!
//! Wraps [`oxidized_alpaca`]'s streaming stock client for live trades, quotes,
//! and minute/daily bars, and its REST market-data client for bounded
//! historical fetches. Decoded events are pushed verbatim into the supplied
//! sink as [`ProviderEvent`]s or [`ProviderData`], which carry no sequence
//! number; the session that asked for them (the pair's authoritative session
//! when live) stamps the per-`(instrument, kind)` sequence.
//!
//! # Stream host
//!
//! Alpaca's market-data websocket is account-type independent: paper and
//! live keys both authenticate on `stream.data.alpaca.markets`, while the
//! `stream.data.sandbox.alpaca.markets` host is the Broker-API sandbox, which
//! rejects ordinary paper keys with `402 auth failed`. `oxidized_alpaca`
//! before 0.0.12 sent [`AccountType::Paper`] there. The streaming client
//! therefore always connects to the production market-data host;
//! `account_type` selects only the trading/REST host and, for the env
//! credential source, which key pair is loaded.
//!
//! # Single shared connection
//!
//! Alpaca allows one market-data websocket per key pair; a second connect is
//! refused with `406 connection limit exceeded`. The session layer calls
//! [`Provider::start_live`] once per authoritative `(instrument, kind)`
//! session, so those calls must not each open a socket. Each `start_live`
//! returns a [`LiveHandle`] that talks to one shared hub task over a command
//! channel; the hub is spawned lazily, by the first subscribe to a symbol of
//! the stock feed's shape, so a subscribe the provider refuses opens no
//! socket. The hub owns the upstream socket, applies the aggregate
//! subscription set to it, and routes incoming events to the right
//! per-session sink by `(instrument, kind)`. The session-registry rule (at
//! most one live session per pair) keeps that routing a function. While a
//! handle is subscribed, the hub's route holds the sink handed to
//! `start_live`, so if the hub task ends the sink closes and the stream
//! ends, unless the caller kept a clone of that sender.
//!
//! # Reconnect
//!
//! On websocket failure the hub tears down the client, sleeps with
//! exponential backoff per the configured [`ReconnectPolicy`], and
//! reconnects — re-applying the aggregate subscription set. A
//! `ProviderEvent::Disconnected` / `ProviderEvent::Connected` pair is sent to
//! every active sink, and each subscription is acknowledged again after the
//! reconnect, so consumers see each subscription go down and come back up in
//! its state. A
//! re-apply the venue refuses for any reason but a rejected credential keeps
//! the link up and is tried again on the same backoff schedule until it
//! applies.
//!
//! # Rejected credentials
//!
//! - Credentials rejected at connect, on the hub's own re-subscribe after a
//!   reconnect, or mid-stream **park** the hub when they come from a watched
//!   source: it stops connecting until the credentials rotate, the
//!   provider's settings change (new settings get one more attempt; a
//!   disable parks it as disabled), or the credentials sender goes away (the
//!   park becomes a backoff). From a static source they back off instead.
//! - At connect the upstream client cannot tell a connection-limit `406`
//!   from a rejected key when the refusal carries no code, so such a
//!   refusal counts as rejected credentials, but from a watched source the
//!   hub backs off and retries it a few times before it parks, since a key
//!   another connection holds clears once that closes
//!   (<https://github.com/VoidstarSolutions/datamancer/issues/183>); a
//!   connect refused with `402 auth failed` itself parks at once. Every
//!   refusal of a watched key, a retried one included, rejects it
//!   ([`Provider::credential_standing`]) and is recorded in the source's
//!   [`Refusals`](crate::Refusals) until a connect with it succeeds or the
//!   source gives it again. A connect that succeeds, or
//!   any key the source delivers, the same one again included, starts the
//!   retries over; a key delivered during a retry's backoff ends it, and the
//!   hub connects with that key at once.
//! - A subscribe on a [`LiveHandle`] refused for its credentials on a live
//!   connection parks nothing; the refusal is returned to that call as
//!   unauthenticated. A close of its subscription the venue refuses, for
//!   any reason, parks nothing either: the close succeeds, the refusal is a
//!   health notice told ahead of the subscription's end, and the hub keeps
//!   removing the pair upstream.
//! - While parked, or backing off after rejected credentials (a static
//!   source, a watched one whose sender has gone, or a connect retried
//!   before the park), a subscribe that opens
//!   a new `(instrument, kind)` pair is refused as unauthenticated.
//! - Any other connect or stream failure is transient: back off and
//!   reconnect, refusing a subscribe meanwhile as a provider error. A
//!   transient refusal of a subscribe or re-subscribe is reported instead
//!   (one on a `LiveHandle` call is returned as a provider error, the hub's
//!   re-subscribe as each route's failed subscribe) and the stream stays
//!   up; a refused unsubscribe is the notice above.
//!
//! A parked or backing-off hub still hears a disable, and a session that
//! closes while the hub is parked or backing off takes its
//! `(instrument, kind)` pair with it rather than leaving it for the next
//! connect.

use std::sync::Arc;

use async_trait::async_trait;
use datamancer_core::{
    Adjustment, AssetClass, BarInterval, DataNote, Error, EventKind, HistoryRequest, Instrument,
    InstrumentCapabilities, InstrumentMetadata, LiveHandle, MarketDataState, OrderType, Price,
    Provider, ProviderBar, ProviderData, ProviderEvent, ProviderId, ProviderQuote, ProviderTrade,
    Quantity, Result, StartError, Surface, TimeInForce, Timestamp,
};
use oxidized_alpaca::jiff;
use oxidized_alpaca::{
    AccountType, MarketDataClient, RestFeed, StreamingFeed, TradingClient,
    restful::{
        market_data::TimeFrame,
        market_data::stock::Adjustment as AlpacaAdjustment,
        market_data::stock::Bar as RestBar,
        market_data::stock::bars::StockBarsRequest,
        market_data::stock::quotes::{StockQuote, StockQuotesRequest},
        market_data::stock::trades::{StockTrade, StockTradesRequest},
        trading::assets::{Asset, AssetClass as AlpacaAssetClass, Status as AlpacaAssetStatus},
    },
    streaming::{
        StockStreamMessage, StockSubscriptionList, StreamingStockClient,
        messages::stock::{StockBar, StockQuoteEvent, StockTradeEvent},
    },
};
use tokio::sync::mpsc;

use super::alpaca_common::{
    AlpacaInstrument, AlpacaStream, AlpacaSymbol, AlpacaUpstream, Feed, ShapedHandle, StreamedKind,
    SymbolCache, SymbolLists, alpaca_event_ts, to_alpaca_ts, venue_error,
};
use super::credentials::{
    AlpacaCredentials, CredentialsSource, KeyStanding, PresentCredentials, Resolved,
};
use super::hub::{Connector, HubSlot, HubSources, SubscriptionSet, UpstreamEvent, hub_slot};
use super::runtime::{SettingsSource, Watched, wall_clock_ts};
use crate::session::ReconnectPolicy;

/// Stable provider identifier for the Alpaca-backed provider.
pub const PROVIDER_ID: ProviderId = ProviderId::from_static("alpaca");

/// Construct an `Instrument` rooted at this provider. An instrument is the
/// provider and its symbol; the asset class is catalog metadata, set on the
/// catalog entry ([`equity_metadata`]).
#[cfg(test)]
fn provider_instrument(symbol: &'static str) -> Instrument {
    Instrument::from_static(PROVIDER_ID, symbol)
}

/// Order types Alpaca accepts for a fractional equity order (provider policy;
/// not advertised per-asset — sourced from Alpaca's fractional-trading docs).
const FRACTIONAL_ORDER_TYPES: [OrderType; 4] = [
    OrderType::Market,
    OrderType::Limit,
    OrderType::Stop,
    OrderType::StopLimit,
];
/// Times-in-force Alpaca accepts for a fractional equity order (`day` only).
const FRACTIONAL_TIF: [TimeInForce; 1] = [TimeInForce::Day];

/// Build capabilities for one Alpaca equity `Asset`. The notional flag and the
/// fractional order-type/TIF vocabulary only apply to a *fractional* order —
/// notional orders **are** fractional dollar orders, and the `allowed_*` fields
/// describe orders valid fractionally — so a non-fractionable asset reports
/// `supports_notional_orders: Some(false)` and leaves the fractional `allowed_*`
/// fields `None` (we don't model whole-share order rules, so unknown is honest).
fn equity_capabilities(asset: &Asset) -> InstrumentCapabilities {
    let mut caps = InstrumentCapabilities::default();
    caps.fractionable = Some(asset.fractionable);
    caps.supports_notional_orders = Some(asset.fractionable);
    if asset.fractionable {
        caps.allowed_order_types = Some(FRACTIONAL_ORDER_TYPES.to_vec());
        caps.allowed_tif = Some(FRACTIONAL_TIF.to_vec());
    }
    // Sizing increments (min_qty/qty_increment/price_increment/min_notional)
    // stay None: oxidized_alpaca 0.0.10 Asset carries no sizing fields.
    caps
}

/// What this provider knows about one Alpaca equity `Asset`:
/// [`AssetClass::Equity`] as its catalog metadata, plus its capabilities.
/// Shared by bulk listing and the on-demand `capabilities` lookup so both
/// carry the same class.
fn equity_metadata(asset: &Asset) -> InstrumentMetadata {
    InstrumentMetadata::default()
        .with_asset_class(AssetClass::Equity)
        .with_capabilities(equity_capabilities(asset))
}

/// What this provider knows about one Alpaca `Asset` **iff** it is eligible for this
/// equities provider: tradable and [`AlpacaAssetClass::UsEquity`]. Everything
/// else — non-tradable rows, options, crypto-perp, plain crypto (handled by the
/// dedicated crypto provider) — maps to `None`, so neither bulk listing nor the
/// on-demand `capabilities` lookup ever stamps an ineligible asset as an
/// authoritative equity.
///
/// Alpaca returns ETFs under [`AlpacaAssetClass::UsEquity`] with no explicit ETF
/// flag on the row itself, so for now they land as [`AssetClass::Equity`]; a
/// future revision can read the `attributes` vector (e.g. `"etp"`) to promote
/// them to [`AssetClass::Etf`].
fn asset_metadata(asset: &Asset) -> Option<InstrumentMetadata> {
    (asset.tradable && matches!(asset.class, AlpacaAssetClass::UsEquity))
        .then(|| equity_metadata(asset))
}

/// What the on-demand `capabilities` lookup answers for `instrument` from
/// the `asset` Alpaca returned for it: the asset's metadata when it is
/// eligible ([`asset_metadata`]) and its symbol is the asked instrument's
/// symbol exactly; otherwise `None`, not found.
///
/// Alpaca's `get_asset` resolves a symbol or an asset id, so an instrument
/// whose symbol is an asset id gets another symbol's asset back. The symbol
/// compared is Alpaca's own listed spelling (`AAPL`).
fn lookup_metadata(instrument: &Instrument, asset: &Asset) -> Option<InstrumentMetadata> {
    if asset.symbol != instrument.symbol() {
        return None;
    }
    asset_metadata(asset)
}

/// The listing row for one Alpaca `Asset`: Alpaca's symbol with its
/// metadata, when the asset is eligible ([`asset_metadata`]). The catalog
/// checks the symbol when it names the instrument.
fn asset_to_row(asset: &Asset) -> Option<(String, InstrumentMetadata)> {
    Some((asset.symbol.clone(), asset_metadata(asset)?))
}

/// Translate Alpaca's `/v2/assets` rows into listing rows.
/// Pure function — no client, no I/O — so it can be exercised against canned
/// JSON fixtures without credentials. Eligibility is per [`asset_to_row`].
fn assets_to_rows(assets: &[Asset]) -> Vec<(String, InstrumentMetadata)> {
    assets.iter().filter_map(asset_to_row).collect()
}

/// Which Alpaca streaming endpoint to use for live data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AlpacaStreamFeed {
    /// IEX feed (free tier).
    Iex,
    /// Full SIP feed (paid subscription).
    Sip,
    /// 15-minute delayed SIP feed.
    DelayedSip,
    /// Test feed — synthetic messages, available outside market hours.
    Test,
}

/// The account type handed to `oxidized_alpaca`'s streaming constructors.
/// There it is a **URL selector only**. Since 0.0.12 upstream gives the
/// production data host for both account types, but before that
/// `StreamingFeed::url(Paper)` was the Broker-API sandbox host, which rejects
/// ordinary paper keys. Pinning `Live` keeps the host our choice. The
/// configured [`AlpacaSettings::account_type`] still selects the trading/REST
/// host and the env key pair; it never reaches the stream URL choice.
const STREAM_ACCOUNT_TYPE: AccountType = AccountType::Live;

/// Map the provider's feed selector onto `oxidized_alpaca`'s.
fn streaming_feed(feed: AlpacaStreamFeed) -> StreamingFeed {
    match feed {
        AlpacaStreamFeed::Iex => StreamingFeed::IEX,
        AlpacaStreamFeed::Sip => StreamingFeed::SIP,
        AlpacaStreamFeed::DelayedSip => StreamingFeed::DelayedSip,
        AlpacaStreamFeed::Test => StreamingFeed::Test,
    }
}

/// The websocket URL the streaming task connects to for `feed`, whatever the
/// configured account type — the production market-data host, never the
/// sandbox. Pure so the host choice is testable without a socket; the connect
/// path reaches the same URL through `new_with_credentials(STREAM_ACCOUNT_TYPE, ..)`.
fn stream_url(feed: AlpacaStreamFeed) -> &'static str {
    streaming_feed(feed).url(STREAM_ACCOUNT_TYPE)
}

/// Which Alpaca REST feed historical fetches (`fetch_history`) query.
///
/// Alpaca's history endpoints default to SIP when no feed is named, and a
/// free data plan refuses SIP for the most recent fifteen minutes
/// (`403 subscription does not permit querying recent SIP data`), so a
/// backfill window ending at "now" fails outright. The provider therefore
/// always names a feed; see [`AlpacaSettings::history_feed`] for the
/// default rule.
///
/// Only the two feeds the history endpoints (bars, trades, quotes) accept
/// are offered: `delayed_sip` is a stream/snapshot feed and those endpoints
/// answer it with `400 invalid feed` (verified against the live API on
/// 2026-11-04), so it is deliberately absent here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AlpacaHistoryFeed {
    /// IEX only: served on every plan up to "now", but IEX-only volume and
    /// prices that can differ from the consolidated tape.
    Iex,
    /// Full consolidated SIP: requires the unlimited data plan for recent
    /// data.
    Sip,
}

/// Runtime settings for [`AlpacaProvider`] — the hot-reconfigurable subset
/// of its configuration, delivered through a [`SettingsSource`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlpacaSettings {
    /// Paper or live account; selects the trading/REST endpoints and, for
    /// the legacy `Env` credential source, which env key pair is loaded.
    /// The market-data stream always uses the production data host,
    /// regardless of this setting.
    pub account_type: AccountType,
    /// The REST feed historical fetches query. `None` (the default) follows
    /// the stream feed: `Sip` for a SIP stream, otherwise `Iex` — the only
    /// feed a free plan may query up to "now". Set it explicitly to override
    /// (for example `Sip` once the account has the unlimited plan).
    pub history_feed: Option<AlpacaHistoryFeed>,
}

impl Default for AlpacaSettings {
    /// Paper account, history feed following the stream feed.
    fn default() -> Self {
        Self {
            account_type: AccountType::Paper,
            history_feed: None,
        }
    }
}

/// Configuration for [`AlpacaProvider`].
#[derive(Clone, Debug)]
pub struct AlpacaProviderConfig {
    /// Runtime settings source. `Static` (the default) is always enabled;
    /// `Watch` is the daemon's enable/disable + hot-settings seam (`None` =
    /// disabled: the streaming task parks and REST calls fail unavailable).
    pub settings: SettingsSource<AlpacaSettings>,
    /// Which streaming endpoint to connect to.
    pub stream_feed: AlpacaStreamFeed,
    /// The live websocket's reconnect backoff; see [`ReconnectPolicy`].
    pub reconnect: ReconnectPolicy,
    /// Where this provider's credentials come from. This — not the
    /// `DatamancerBuilder` — is the library's credential-source API (spec
    /// decision 9); the builder consumes providers already constructed.
    ///
    /// [`CredentialsSource::Env`] reads `ALPACA_PAPER_API_KEY_ID` and
    /// `ALPACA_PAPER_API_SECRET_KEY`, or `ALPACA_LIVE_API_KEY_ID` and
    /// `ALPACA_LIVE_API_SECRET_KEY`, as the settings' `account_type` says.
    pub credentials: CredentialsSource<AlpacaCredentials>,
}

impl Default for AlpacaProviderConfig {
    fn default() -> Self {
        Self {
            settings: SettingsSource::Static(AlpacaSettings::default()),
            stream_feed: AlpacaStreamFeed::Iex,
            reconnect: ReconnectPolicy::default(),
            credentials: CredentialsSource::Env,
        }
    }
}

/// REST clients rebuilt whenever the credential source changes (watch
/// bump) — cheap relative to REST call frequency, and `has_changed` makes
/// the common path a no-op.
#[derive(Clone)]
struct RestClients {
    /// Market-data REST client. `None` when disabled or without credentials.
    market_data: Option<MarketDataClient>,
    /// Trading API client, used for the reference-data surface (asset
    /// catalog). `None` when disabled or without credentials.
    trading: Option<TradingClient>,
    /// Whether the settings read these clients were built from found the
    /// provider enabled.
    enabled: bool,
}

impl RestClients {
    /// The market-data client, or the refusal this snapshot decides.
    fn market_data(self) -> Result<MarketDataClient> {
        self.market_data
            .ok_or_else(|| super::runtime::no_rest_client(PROVIDER_ID, self.enabled))
    }

    /// The trading client, or the refusal this snapshot decides.
    fn trading(self) -> Result<TradingClient> {
        self.trading
            .ok_or_else(|| super::runtime::no_rest_client(PROVIDER_ID, self.enabled))
    }
}

fn build_rest(cfg: &AlpacaProviderConfig) -> RestClients {
    let Some(settings) = cfg.settings.current() else {
        return RestClients {
            market_data: None,
            trading: None,
            enabled: false,
        };
    };
    let (market_data, trading) = match cfg.credentials.current() {
        Resolved::Env => (
            MarketDataClient::new(settings.account_type).ok(),
            TradingClient::new(settings.account_type).ok(),
        ),
        Resolved::Creds(c) => {
            let key = c.to_api_key();
            (
                MarketDataClient::new_with_credentials(settings.account_type, key.clone()).ok(),
                TradingClient::new_with_credentials(settings.account_type, key).ok(),
            )
        }
        Resolved::Missing => (None, None),
    };
    RestClients {
        market_data,
        trading,
        enabled: true,
    }
}

/// [`RestClients`] plus the cached credential-watch receiver used to detect
/// when they need rebuilding. One `std::sync::Mutex` (never held across an
/// await) guards both so the check-and-rebuild is atomic.
struct RestState {
    clients: RestClients,
    /// The credentials watch; a change on it is a rebuild trigger.
    cred_rx: Watched<Option<AlpacaCredentials>>,
    /// The settings watch; a change on it is a rebuild trigger.
    settings_rx: Watched<Option<AlpacaSettings>>,
}

/// Alpaca-backed [`Provider`].
///
/// A time Alpaca's client cannot parse fails the whole frame or response
/// carrying it, and every event in it is lost: a history fetch returns an
/// error, a subscribe or close awaiting its answer is refused, and
/// otherwise the live connection fails and
/// [reconnects](crate::providers::alpaca#reconnect).
pub struct AlpacaProvider {
    cfg: AlpacaProviderConfig,
    rest: std::sync::Mutex<RestState>,
    /// The one hub task behind every live session (see the module docs);
    /// spawned lazily by the first well-shaped subscribe.
    hub: Arc<HubSlot>,
    /// Whether the hub's key stands rejected, as the hub judges it.
    standing: KeyStanding,
}

impl AlpacaProvider {
    /// Construct without eagerly initializing the REST clients. Use this
    /// when only live streaming is needed and credentials are loaded later,
    /// or in tests where the env vars are not set.
    #[must_use]
    pub fn new(cfg: AlpacaProviderConfig) -> Self {
        // Ordering invariant — receiver before build: a rotation after
        // capture triggers rebuild; before capture is included in the build.
        // (Capturing after building would mark an in-between rotation seen
        // while the cached clients are stale.) Applies to both the
        // credentials and the settings receiver.
        let cred_rx = cfg.credentials.read().into_watch();
        let settings_rx = cfg.settings.read().into_watch();
        let rest = std::sync::Mutex::new(RestState {
            clients: build_rest(&cfg),
            cred_rx,
            settings_rx,
        });
        Self::assemble(cfg, rest)
    }

    /// Construct with an explicit market-data REST client. Useful in tests.
    /// The trading client is still resolved from the configured credential
    /// source.
    #[must_use]
    pub fn with_rest(cfg: AlpacaProviderConfig, rest: MarketDataClient) -> Self {
        // Ordering invariant — receiver before build: a rotation after
        // capture triggers rebuild; before capture is included in the build.
        let cred_rx = cfg.credentials.read().into_watch();
        let settings_rx = cfg.settings.read().into_watch();
        let mut clients = build_rest(&cfg);
        clients.market_data = Some(rest);
        let rest = std::sync::Mutex::new(RestState {
            clients,
            cred_rx,
            settings_rx,
        });
        Self::assemble(cfg, rest)
    }

    /// `cfg` and its REST state, with the hub that records how it judges the
    /// credentials in the provider's own standing.
    fn assemble(cfg: AlpacaProviderConfig, rest: std::sync::Mutex<RestState>) -> Self {
        let standing = KeyStanding::default();
        Self {
            hub: hub_slot(
                StockConnector::new(&cfg),
                hub_sources(&cfg, standing.clone()),
            ),
            cfg,
            rest,
            standing,
        }
    }

    /// The REST feed a historical fetch queries now: the current settings'
    /// explicit history feed, else the one the stream feed implies (see
    /// [`history_feed`]).
    fn resolved_history_feed(&self) -> RestFeed {
        let explicit = self.cfg.settings.current().and_then(|s| s.history_feed);
        history_feed(explicit, self.cfg.stream_feed)
    }

    /// Current REST clients, rebuilt first if the credential or settings
    /// source changed since the last call. Cloning out of the mutex keeps
    /// the guard from crossing an await (the clients are cheaply cloneable
    /// handles).
    fn rest_clients(&self) -> RestClients {
        let mut state = self.rest.lock().expect("REST client state poisoned");
        let changed = state.cred_rx.take_change() | state.settings_rx.take_change();
        if changed {
            state.clients = build_rest(&self.cfg);
        }
        state.clients.clone()
    }
}

/// Whether Alpaca serves `kind` on `surface` for an Alpaca symbol; the answer
/// is the same for every one.
fn serves(kind: EventKind, surface: Surface) -> bool {
    match surface {
        // The equity websocket streams the kinds the subscription list has
        // a symbol list for.
        Surface::Live => SymbolLists::carries(kind),
        // The REST bar surface is wider than the streamed one: `stock_bars`
        // accepts every interval `fetch_history_via` maps except one-second,
        // which has no endpoint. Keep this in step with that match — an
        // over-promise here routes a request that then fails at network time.
        Surface::History => match kind {
            // No REST second-bar endpoint; every other interval is served.
            EventKind::Bar(BarInterval::OneSecond) => false,
            EventKind::Trade | EventKind::Quote | EventKind::Bar(_) => true,
        },
    }
}

#[async_trait]
impl Provider for AlpacaProvider {
    fn id(&self) -> ProviderId {
        PROVIDER_ID
    }

    fn enabled(&self) -> bool {
        self.cfg.settings.current().is_some()
    }

    fn credential_standing(&self) -> datamancer_core::CredentialStanding {
        self.standing.get()
    }

    fn data_notes(&self) -> Vec<DataNote> {
        let iex = "IEX feed: covers a small share of total US volume.";
        let history_iex = self.resolved_history_feed() == RestFeed::IEX;
        let mut notes = Vec::new();
        for surface in [Surface::Live, Surface::History] {
            {
                for kind in EventKind::enumerate().filter(|k| serves(*k, surface)) {
                    let volume = matches!(kind, EventKind::Trade | EventKind::Bar(_));
                    let text = match surface {
                        // History trades and bar volume come from the REST
                        // feed the fetch queries; on IEX they cover the same
                        // small share.
                        Surface::History => (volume && history_iex).then_some(iex),
                        // A delayed feed needs no note: the stream reports
                        // `MarketDataState::Delayed` in band.
                        Surface::Live => match self.cfg.stream_feed {
                            AlpacaStreamFeed::Iex => volume.then_some(iex),
                            AlpacaStreamFeed::Test => {
                                Some("Test feed: synthetic data, not market prices.")
                            }
                            AlpacaStreamFeed::DelayedSip | AlpacaStreamFeed::Sip => None,
                        },
                    };
                    if let Some(text) = text {
                        notes.push(DataNote::new(None, kind, surface, text));
                    }
                }
            }
        }
        notes
    }

    /// Whether `kind` is served on `surface`, for any instrument: a symbol
    /// that is not an Alpaca stock symbol is refused by the subscribe or
    /// fetch that names it, as `ProviderRefused`.
    fn supports(&self, _instrument: &Instrument, kind: EventKind, surface: Surface) -> bool {
        serves(kind, surface)
    }

    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        // Every `start_live` goes through the one slot, so the provider never
        // holds more than one upstream socket.
        Ok(Box::new(ShapedHandle::new(
            Arc::clone(&self.hub),
            sink,
            Feed::Stock,
        )))
    }

    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        if !self.enabled() {
            return Err(Error::ProviderDisabled {
                provider: PROVIDER_ID,
            });
        }
        let Some(symbol) = AlpacaSymbol::stock(request.instrument.symbol()) else {
            return Err(Error::ProviderRefused {
                provider: PROVIDER_ID,
                message: Feed::Stock.refusal(request.instrument.symbol()),
            });
        };
        let rest = self.rest_clients().market_data()?;
        // The REST client above is `None` whenever the settings are, so a
        // missing value here is unreachable; fall back to the default rule
        // rather than fail a fetch the client would otherwise serve.
        let feed = self.resolved_history_feed();
        fetch_history_via(&rest, symbol, &request, sink, feed).await
    }

    async fn latest(
        &self,
        instrument: &Instrument,
        kind: EventKind,
    ) -> Result<Option<ProviderData>> {
        // Seed from the same feed the live subscription streams, so the first
        // painted value comes from the feed it is seeding — not Alpaca's
        // snapshot default ("sip if unlimited, else iex"), which can diverge from
        // an IEX stream. `Test` has no snapshot equivalent (it would silently hit
        // the real production endpoint), so it no-ops like a provider with no
        // snapshot surface.
        let Some(feed) = snapshot_feed(self.cfg.stream_feed) else {
            return Ok(None);
        };
        let Some(symbol) = AlpacaSymbol::stock(instrument.symbol()) else {
            return Ok(None);
        };
        let rest = self.rest_clients().market_data()?;
        let snap = rest
            .stock_snapshot(symbol.as_str())
            .feed(feed)
            .execute()
            .await
            .map_err(|e| Error::Provider {
                provider: PROVIDER_ID,
                message: format!("stock_snapshot: {e}"),
            })?;
        Ok(snapshot_to_event(&snap, instrument, kind, wall_clock_ts()))
    }

    async fn list_instruments(&self) -> Result<Vec<(String, InstrumentMetadata)>> {
        let trading = self.rest_clients().trading()?;
        // Filter at the API edge: status=Active + class=UsEquity is what
        // Alpaca's `/v2/assets` understands; we still re-filter on
        // `tradable` because inactive-but-listed rows occasionally slip
        // through the status filter on the equity surface.
        let assets = trading
            .list_assets()
            .status(AlpacaAssetStatus::Active)
            .asset_class(AlpacaAssetClass::UsEquity)
            .execute()
            .await
            .map_err(|e| Error::Provider {
                provider: PROVIDER_ID,
                message: format!("list_assets: {e}"),
            })?;
        Ok(assets_to_rows(&assets))
    }

    async fn capabilities(&self, instrument: &Instrument) -> Result<Option<InstrumentMetadata>> {
        let Some(symbol) = AlpacaSymbol::stock(instrument.symbol()) else {
            return Ok(None);
        };
        let trading = self.rest_clients().trading()?;
        let asset = trading
            .get_asset(symbol.as_str())
            .await
            .map_err(|e| Error::Provider {
                provider: PROVIDER_ID,
                message: format!("get_asset({}): {e}", symbol.as_str()),
            })?;
        Ok(lookup_metadata(instrument, &asset))
    }
}

// ---------------------------------------------------------------------------
// Hub connector
// ---------------------------------------------------------------------------

/// What the hub reads from `cfg`, recording how it judges the credentials
/// in `standing`.
fn hub_sources(
    cfg: &AlpacaProviderConfig,
    standing: KeyStanding,
) -> HubSources<AlpacaSettings, AlpacaCredentials> {
    HubSources {
        settings: cfg.settings.clone(),
        credentials: cfg.credentials.clone(),
        standing,
        reconnect: cfg.reconnect,
    }
}

/// How the hub opens the stock market-data stream.
struct StockConnector {
    stream_feed: AlpacaStreamFeed,
}

impl StockConnector {
    fn new(cfg: &AlpacaProviderConfig) -> Self {
        Self {
            stream_feed: cfg.stream_feed,
        }
    }

    /// The hub's upstream over `stream`, a connection on this connector's
    /// feed, whose data is real-time for every pair on every feed but the
    /// delayed SIP feed, which is delayed.
    fn upstream<S: AlpacaStream>(&self, stream: S) -> AlpacaUpstream<S> {
        let state = match self.stream_feed {
            AlpacaStreamFeed::Iex | AlpacaStreamFeed::Sip | AlpacaStreamFeed::Test => {
                MarketDataState::Realtime
            }
            AlpacaStreamFeed::DelayedSip => MarketDataState::Delayed,
        };
        AlpacaUpstream::new(stream, state, PROVIDER_ID)
    }
}

impl Connector for StockConnector {
    const PROVIDER_ID: ProviderId = PROVIDER_ID;
    type Key = AlpacaCredentials;
    type Settings = AlpacaSettings;
    type Upstream = AlpacaUpstream<StreamingStockClient>;

    async fn connect(
        &self,
        settings: &AlpacaSettings,
        credentials: PresentCredentials<AlpacaCredentials>,
    ) -> std::result::Result<AlpacaUpstream<StreamingStockClient>, oxidized_alpaca::Error> {
        let feed = streaming_feed(self.stream_feed);
        // Every path connects through `new_with_credentials` so the account
        // type it sees is `STREAM_ACCOUNT_TYPE` (the production data host);
        // the configured account type only picks which env pair `Env` reads.
        tracing::info!(
            provider = %PROVIDER_ID,
            url = stream_url(self.stream_feed),
            account_type = ?settings.account_type,
            "connecting to the market-data stream"
        );
        let credentials = match credentials {
            PresentCredentials::Env => AlpacaCredentials::from_env(settings.account_type)?,
            PresentCredentials::Creds(c) => c,
        };
        let stream = StreamingStockClient::new_with_credentials(
            STREAM_ACCOUNT_TYPE,
            feed,
            credentials.to_api_key(),
        )
        .await?;
        Ok(self.upstream(stream))
    }
}

impl AlpacaStream for StreamingStockClient {
    type List = StockSubscriptionList;

    async fn subscribe(
        &mut self,
        list: &StockSubscriptionList,
    ) -> std::result::Result<(), oxidized_alpaca::Error> {
        self.add_subscriptions(list).await.map(|_| ())
    }

    async fn unsubscribe(
        &mut self,
        list: &StockSubscriptionList,
    ) -> std::result::Result<(), oxidized_alpaca::Error> {
        self.remove_subscriptions(list).await.map(|_| ())
    }

    async fn next_event(
        &mut self,
        symbols: &SymbolCache,
    ) -> std::result::Result<Option<UpstreamEvent>, oxidized_alpaca::Error> {
        self.next_message()
            .await
            .map(|msg| translate_stock_message(msg, symbols))
    }

    async fn close(self) {
        let _ = StreamingStockClient::shut_down(self).await;
    }
}

impl SubscriptionSet for StockSubscriptionList {
    fn empty() -> Self {
        Self::new()
    }

    fn is_empty(&self) -> bool {
        self.bars.as_ref().is_none_or(Vec::is_empty)
            && self.daily_bars.as_ref().is_none_or(Vec::is_empty)
            && self.quotes.as_ref().is_none_or(Vec::is_empty)
            && self.trades.as_ref().is_none_or(Vec::is_empty)
    }

    fn insert(&mut self, symbol: &AlpacaInstrument, kind: StreamedKind) {
        stock_symbol_lists(self).insert(symbol.symbol(), kind);
    }
}

/// The lists of `list` the hub fills.
fn stock_symbol_lists(list: &mut StockSubscriptionList) -> SymbolLists<'_> {
    SymbolLists {
        trades: &mut list.trades,
        quotes: &mut list.quotes,
        bars: &mut list.bars,
        daily_bars: &mut list.daily_bars,
    }
}

// ---------------------------------------------------------------------------
// Translation: oxidized_alpaca -> ProviderData
// ---------------------------------------------------------------------------

/// Translate one stock streaming message into at most one upstream event:
/// data naming the instrument `symbols` holds for its symbol, or a venue
/// error for every route.
fn translate_stock_message(
    msg: StockStreamMessage,
    symbols: &SymbolCache,
) -> Option<UpstreamEvent> {
    let rx = wall_clock_ts();
    let data = match msg {
        StockStreamMessage::Trade(t) => translate_trade(&t, symbols, rx).map(ProviderData::Trade),
        StockStreamMessage::Quote(q) => translate_quote(&q, symbols, rx).map(ProviderData::Quote),
        StockStreamMessage::Bar(b) | StockStreamMessage::UpdatedBar(b) => {
            translate_bar(&b, BarInterval::OneMinute, symbols, rx).map(ProviderData::Bar)
        }
        StockStreamMessage::DailyBar(b) => {
            translate_bar(&b, BarInterval::OneDay, symbols, rx).map(ProviderData::Bar)
        }
        StockStreamMessage::Error(err) => return Some(venue_error(&err)),
        // Control envelopes, subscription confirmations, and the auxiliary
        // stock variants are not part of the canonical event surface.
        _ => None,
    };
    data.map(UpstreamEvent::Data)
}

fn translate_trade(
    t: &StockTradeEvent,
    symbols: &SymbolCache,
    rx: Timestamp,
) -> Option<ProviderTrade> {
    Some(ProviderTrade {
        instrument: symbols.instrument(&t.symbol)?,
        source_ts: alpaca_event_ts(t.timestamp)?,
        rx_ts: rx,
        price: Price::from_f64_round(t.price),
        size: Quantity::from_f64_round(t.size),
    })
}

fn translate_quote(
    q: &StockQuoteEvent,
    symbols: &SymbolCache,
    rx: Timestamp,
) -> Option<ProviderQuote> {
    Some(ProviderQuote {
        instrument: symbols.instrument(&q.symbol)?,
        source_ts: alpaca_event_ts(q.timestamp)?,
        rx_ts: rx,
        bid: Price::from_f64_round(q.bid_price),
        bid_size: Quantity::from_f64_round(q.bid_size),
        ask: Price::from_f64_round(q.ask_price),
        ask_size: Quantity::from_f64_round(q.ask_size),
    })
}

/// Map a historical REST quote onto a [`ProviderQuote`], mirroring
/// [`translate_quote`]'s live mapping field for field so a backfilled quote is
/// indistinguishable from a streamed one. The REST payload is keyed by the
/// request path and carries no symbol, so `instrument` is supplied by the
/// caller.
fn rest_quote_to_quote(
    q: &StockQuote,
    instrument: &Instrument,
    rx: Timestamp,
) -> Option<ProviderQuote> {
    Some(ProviderQuote {
        instrument: instrument.clone(),
        source_ts: alpaca_event_ts(q.timestamp)?,
        rx_ts: rx,
        bid: Price::from_f64_round(q.bid_price),
        bid_size: Quantity::from_units(u64::from(q.bid_size)),
        ask: Price::from_f64_round(q.ask_price),
        ask_size: Quantity::from_units(u64::from(q.ask_size)),
    })
}

/// Map a historical REST trade onto a [`ProviderTrade`].
fn rest_trade_to_trade(
    t: &StockTrade,
    instrument: &Instrument,
    rx: Timestamp,
) -> Option<ProviderTrade> {
    Some(ProviderTrade {
        instrument: instrument.clone(),
        source_ts: alpaca_event_ts(t.timestamp)?,
        rx_ts: rx,
        price: Price::from_f64_round(t.price),
        size: Quantity::from_units(u64::from(t.size)),
    })
}

/// Map a historical REST bar onto a [`ProviderBar`].
fn rest_bar_to_bar(
    b: &RestBar,
    instrument: &Instrument,
    interval: BarInterval,
    rx: Timestamp,
) -> Option<ProviderBar> {
    Some(ProviderBar {
        instrument: instrument.clone(),
        interval,
        source_ts: alpaca_event_ts(b.time)?,
        rx_ts: rx,
        open: Price::from_f64_round(b.open),
        high: Price::from_f64_round(b.high),
        low: Price::from_f64_round(b.low),
        close: Price::from_f64_round(b.close),
        volume: Quantity::from_units(b.volume),
    })
}

fn translate_bar(
    b: &StockBar,
    interval: BarInterval,
    symbols: &SymbolCache,
    rx: Timestamp,
) -> Option<ProviderBar> {
    Some(ProviderBar {
        instrument: symbols.instrument(&b.symbol)?,
        interval,
        source_ts: alpaca_event_ts(b.timestamp)?,
        rx_ts: rx,
        open: Price::from_f64_round(b.open),
        high: Price::from_f64_round(b.high),
        low: Price::from_f64_round(b.low),
        close: Price::from_f64_round(b.close),
        volume: Quantity::from_units(b.volume.max(0).cast_unsigned()),
    })
}

/// The REST snapshot feed matching a live stream feed, so a live-seed snapshot
/// is sourced from the same feed it seeds. `Test` has no snapshot equivalent
/// (there is no synthetic snapshot endpoint), so it maps to `None` and the seed
/// gracefully no-ops rather than silently querying the real production feed.
fn snapshot_feed(stream_feed: AlpacaStreamFeed) -> Option<RestFeed> {
    match stream_feed {
        AlpacaStreamFeed::Iex => Some(RestFeed::IEX),
        AlpacaStreamFeed::Sip => Some(RestFeed::SIP),
        AlpacaStreamFeed::DelayedSip => Some(RestFeed::DelayedSip),
        AlpacaStreamFeed::Test => None,
    }
}

/// The REST feed a historical fetch queries: the explicit setting when one is
/// given, otherwise derived from the stream feed — `SIP` for a SIP stream
/// (the account can query it), `IEX` for everything else (the only feed a
/// free plan may query up to "now"; the history endpoints reject
/// `delayed_sip`). Never unset: Alpaca's own default is SIP, which a free
/// plan refuses for the most recent fifteen minutes.
fn history_feed(explicit: Option<AlpacaHistoryFeed>, stream_feed: AlpacaStreamFeed) -> RestFeed {
    match explicit {
        Some(AlpacaHistoryFeed::Iex) => RestFeed::IEX,
        Some(AlpacaHistoryFeed::Sip) => RestFeed::SIP,
        None => match stream_feed {
            AlpacaStreamFeed::Sip => RestFeed::SIP,
            AlpacaStreamFeed::Iex | AlpacaStreamFeed::DelayedSip | AlpacaStreamFeed::Test => {
                RestFeed::IEX
            }
        },
    }
}

/// Map a stock snapshot onto the data for `kind`, or `None` when the snapshot
/// lacks that datum (or the bar interval has no snapshot field).
fn snapshot_to_event(
    snap: &oxidized_alpaca::restful::market_data::stock::snapshots::StockSnapshot,
    instrument: &Instrument,
    kind: EventKind,
    rx: Timestamp,
) -> Option<ProviderData> {
    match kind {
        EventKind::Trade => snap
            .latest_trade
            .as_ref()
            .and_then(|t| rest_trade_to_trade(t, instrument, rx))
            .map(ProviderData::Trade),
        EventKind::Quote => snap
            .latest_quote
            .as_ref()
            .and_then(|q| rest_quote_to_quote(q, instrument, rx))
            .map(ProviderData::Quote),
        EventKind::Bar(interval) => {
            let bar = match interval {
                BarInterval::OneMinute => snap.minute_bar.as_ref(),
                BarInterval::OneDay => snap.daily_bar.as_ref(),
                _ => None,
            }?;
            rest_bar_to_bar(bar, instrument, interval, rx).map(ProviderData::Bar)
        }
    }
}

// ---------------------------------------------------------------------------
// Historical fetch
// ---------------------------------------------------------------------------

/// Map datamancer's adjustment mode onto oxidized-alpaca's. The two enums are
/// 1:1; this keeps the provider boundary the only place that knows the Alpaca
/// type. Applied only to the historical `stock_bars` REST path — live ticks and
/// trades are always raw.
fn map_adjustment(adjustment: Adjustment) -> AlpacaAdjustment {
    match adjustment {
        Adjustment::Raw => AlpacaAdjustment::Raw,
        Adjustment::Split => AlpacaAdjustment::Split,
        Adjustment::Dividend => AlpacaAdjustment::Dividend,
        Adjustment::SpinOff => AlpacaAdjustment::SpinOff,
        Adjustment::All => AlpacaAdjustment::All,
    }
}

/// The historical-trades request for one window. Always names `feed`: left
/// unset, Alpaca defaults to SIP, which a free plan refuses for a window
/// reaching into the last fifteen minutes.
fn trades_request<'a>(
    rest: &'a MarketDataClient,
    symbol: AlpacaSymbol<'_>,
    from: jiff::Timestamp,
    to: jiff::Timestamp,
    feed: RestFeed,
) -> StockTradesRequest<'a> {
    rest.stock_trades(symbol.as_str())
        .start(from)
        .end(to)
        .feed(feed)
}

/// The historical-quotes request for one window; see [`trades_request`].
fn quotes_request<'a>(
    rest: &'a MarketDataClient,
    symbol: AlpacaSymbol<'_>,
    from: jiff::Timestamp,
    to: jiff::Timestamp,
    feed: RestFeed,
) -> StockQuotesRequest<'a> {
    rest.stock_quotes(symbol.as_str())
        .start(from)
        .end(to)
        .feed(feed)
}

/// The historical-bars request for one window; see [`trades_request`].
fn bars_request<'a>(
    rest: &'a MarketDataClient,
    symbol: AlpacaSymbol<'_>,
    timeframe: TimeFrame,
    from: jiff::Timestamp,
    to: jiff::Timestamp,
    adjustment: AlpacaAdjustment,
    feed: RestFeed,
) -> StockBarsRequest<'a> {
    rest.stock_bars(symbol.as_str(), timeframe)
        .start(from)
        .end(to)
        .adjustment(adjustment)
        .feed(feed)
}

async fn fetch_history_via(
    rest: &MarketDataClient,
    symbol: AlpacaSymbol<'_>,
    request: &HistoryRequest,
    sink: mpsc::Sender<ProviderData>,
    feed: RestFeed,
) -> Result<()> {
    let from = to_alpaca_ts(request.from);
    let to = to_alpaca_ts(request.to);
    let rx = wall_clock_ts();
    match request.kind {
        EventKind::Trade => {
            let trades = trades_request(rest, symbol, from, to, feed)
                .execute()
                .await
                .map_err(|e| Error::Provider {
                    provider: PROVIDER_ID,
                    message: format!("stock_trades: {e}"),
                })?;
            for trade in trades
                .iter()
                .filter_map(|t| rest_trade_to_trade(t, &request.instrument, rx))
            {
                if sink.send(ProviderData::Trade(trade)).await.is_err() {
                    return Ok(());
                }
            }
        }
        EventKind::Quote => {
            let quotes = quotes_request(rest, symbol, from, to, feed)
                .execute()
                .await
                .map_err(|e| Error::Provider {
                    provider: PROVIDER_ID,
                    message: format!("stock_quotes: {e}"),
                })?;
            for quote in quotes
                .iter()
                .filter_map(|q| rest_quote_to_quote(q, &request.instrument, rx))
            {
                if sink.send(ProviderData::Quote(quote)).await.is_err() {
                    return Ok(());
                }
            }
        }
        EventKind::Bar(interval) => {
            let timeframe = match interval {
                BarInterval::OneSecond => {
                    return Err(Error::UnsupportedEventKind {
                        kind: EventKind::Bar(interval),
                        instrument: request.instrument.clone(),
                        surface: Surface::History,
                    });
                }
                BarInterval::OneMinute => TimeFrame::ONE_MINUTE,
                BarInterval::FiveMinute => TimeFrame::FIVE_MINUTES,
                BarInterval::FifteenMinute => TimeFrame::FIFTEEN_MINUTES,
                BarInterval::OneHour => TimeFrame::ONE_HOUR,
                BarInterval::OneDay => TimeFrame::ONE_DAY,
            };
            let bars = bars_request(
                rest,
                symbol,
                timeframe,
                from,
                to,
                map_adjustment(request.adjustment),
                feed,
            )
            .execute()
            .await
            .map_err(|e| Error::Provider {
                provider: PROVIDER_ID,
                message: format!("stock_bars: {e}"),
            })?;
            for bar in bars
                .iter()
                .filter_map(|b| rest_bar_to_bar(b, &request.instrument, interval, rx))
            {
                if sink.send(ProviderData::Bar(bar)).await.is_err() {
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::providers::alpaca_common::AlpacaSubs;
    use crate::providers::alpaca_common::tests::{
        check_applied_sets_report, check_unshaped_live_symbols_refused,
    };
    use crate::providers::hub::tests::{error_messages, two_routes};
    use crate::providers::hub::{
        Classify, StreamFailure, Upstream, recorded_hub_slot, route_event,
    };
    use datamancer_core::SubscribeError;
    use oxidized_alpaca::streaming::StreamErrorCode;
    use std::time::Duration;

    /// `msg` translated on a connection that holds no subscription.
    fn translate(msg: StockStreamMessage) -> Option<UpstreamEvent> {
        translate_stock_message(msg, &SymbolCache::new(PROVIDER_ID))
    }

    /// A stock stream that takes every subscribe and yields `frames`, each
    /// translated as the client's next message is, then pends.
    struct FramedStream {
        frames: std::collections::VecDeque<&'static str>,
    }

    impl FramedStream {
        fn new(frames: Vec<&'static str>) -> Self {
            Self {
                frames: frames.into(),
            }
        }
    }

    impl AlpacaStream for FramedStream {
        type List = StockSubscriptionList;

        async fn subscribe(
            &mut self,
            _list: &StockSubscriptionList,
        ) -> std::result::Result<(), oxidized_alpaca::Error> {
            Ok(())
        }

        async fn unsubscribe(
            &mut self,
            _list: &StockSubscriptionList,
        ) -> std::result::Result<(), oxidized_alpaca::Error> {
            Ok(())
        }

        async fn next_event(
            &mut self,
            symbols: &SymbolCache,
        ) -> std::result::Result<Option<UpstreamEvent>, oxidized_alpaca::Error> {
            match self.frames.pop_front() {
                Some(frame) => {
                    let msg = serde_json::from_str(frame).expect("a stock stream frame");
                    Ok(translate_stock_message(msg, symbols))
                }
                None => std::future::pending().await,
            }
        }

        async fn close(self) {}
    }

    const ALL_STREAM_FEEDS: [AlpacaStreamFeed; 4] = [
        AlpacaStreamFeed::Iex,
        AlpacaStreamFeed::Sip,
        AlpacaStreamFeed::DelayedSip,
        AlpacaStreamFeed::Test,
    ];

    /// The equities stream must connect to the production market-data host
    /// for every feed, whatever the account type: the sandbox host only
    /// accepts Broker-API sandbox keys and answers ordinary paper keys with
    /// `402 auth failed`.
    #[test]
    fn stream_url_never_targets_the_sandbox_host() {
        for feed in ALL_STREAM_FEEDS {
            let url = stream_url(feed);
            assert!(
                url.starts_with("wss://stream.data.alpaca.markets/"),
                "{feed:?} -> {url}"
            );
            assert!(!url.contains("sandbox"), "{feed:?} -> {url}");
        }
    }

    /// Since `oxidized_alpaca` 0.0.12 upstream's `Paper` URL is the
    /// production host too, so `STREAM_ACCOUNT_TYPE` and upstream agree. If
    /// this fails, upstream changed its host choice again; the override still
    /// holds the stream on production, but find out why.
    #[test]
    fn upstream_paper_url_is_the_production_host() {
        for feed in ALL_STREAM_FEEDS {
            let paper = streaming_feed(feed).url(AccountType::Paper);
            assert_eq!(paper, stream_url(feed), "{feed:?}");
        }
        assert_eq!(STREAM_ACCOUNT_TYPE, AccountType::Live);
    }

    #[test]
    fn stream_url_keeps_the_feed_path() {
        assert_eq!(
            stream_url(AlpacaStreamFeed::Iex),
            "wss://stream.data.alpaca.markets/v2/iex"
        );
        assert_eq!(
            stream_url(AlpacaStreamFeed::Sip),
            "wss://stream.data.alpaca.markets/v2/sip"
        );
        assert_eq!(
            stream_url(AlpacaStreamFeed::DelayedSip),
            "wss://stream.data.alpaca.markets/v2/delayed_sip"
        );
        assert_eq!(
            stream_url(AlpacaStreamFeed::Test),
            "wss://stream.data.alpaca.markets/v2/test"
        );
    }

    #[test]
    fn snapshot_feed_mirrors_stream_feed() {
        assert_eq!(snapshot_feed(AlpacaStreamFeed::Iex), Some(RestFeed::IEX));
        assert_eq!(snapshot_feed(AlpacaStreamFeed::Sip), Some(RestFeed::SIP));
        assert_eq!(
            snapshot_feed(AlpacaStreamFeed::DelayedSip),
            Some(RestFeed::DelayedSip)
        );
        // Test has no snapshot equivalent -> seed no-ops instead of hitting prod.
        assert_eq!(snapshot_feed(AlpacaStreamFeed::Test), None);
    }

    #[test]
    fn snapshot_maps_kind_to_event() {
        use oxidized_alpaca::restful::market_data::stock::snapshots::StockSnapshot;

        // Deserialize a snapshot fixture (Alpaca's wire field names).
        let json = r#"{
            "latestTrade": {"t":"2024-01-02T15:00:00Z","x":"V","p":187.5,"s":10,"c":[],"z":"C"},
            "latestQuote": {"t":"2024-01-02T15:00:00Z","bx":"V","bp":187.4,"bs":3,"ax":"V","ap":187.6,"as":4,"c":[],"z":"C"},
            "minuteBar": {"t":"2024-01-02T15:00:00Z","o":187.0,"c":187.5,"h":188.0,"l":186.5,"v":1000,"n":50,"vw":187.3},
            "dailyBar": {"t":"2024-01-02T00:00:00Z","o":185.0,"c":187.5,"h":189.0,"l":184.0,"v":900000,"n":5000,"vw":186.9},
            "prevDailyBar": null
        }"#;
        let snap: StockSnapshot = serde_json::from_str(json).unwrap();
        let inst = provider_instrument("AAPL");
        let rx = Timestamp(42);

        assert!(matches!(
            snapshot_to_event(&snap, &inst, EventKind::Trade, rx),
            Some(ProviderData::Trade(_))
        ));
        assert!(matches!(
            snapshot_to_event(&snap, &inst, EventKind::Quote, rx),
            Some(ProviderData::Quote(_))
        ));
        assert!(matches!(
            snapshot_to_event(&snap, &inst, EventKind::Bar(BarInterval::OneMinute), rx),
            Some(ProviderData::Bar(_))
        ));
        assert!(matches!(
            snapshot_to_event(&snap, &inst, EventKind::Bar(BarInterval::OneDay), rx),
            Some(ProviderData::Bar(_))
        ));
        // Unsupported interval -> None.
        assert!(
            snapshot_to_event(&snap, &inst, EventKind::Bar(BarInterval::FiveMinute), rx).is_none()
        );
    }

    #[test]
    fn translates_trade_message() {
        let json = r#"{"T":"t","S":"AAPL","i":12345,"x":"V","p":150.10,"s":100,"c":["@"],"t":"2024-01-02T15:30:00.123456789Z","z":"C"}"#;
        let msg: StockStreamMessage = serde_json::from_str(json).unwrap();
        match translate(msg).expect("one event") {
            UpstreamEvent::Data(ProviderData::Trade(t)) => {
                assert_eq!(t.instrument.symbol(), "AAPL");
                assert_eq!(t.size, Quantity::from_units(100));
                assert_eq!(t.price, Price::from_f64_round(150.10));
                assert_eq!(t.source_ts.0, 1_704_209_400_123_456_789);
            }
            other => panic!("expected Trade, got {other:?}"),
        }
    }

    /// A stream of 1000 trades for one subscribed symbol builds one
    /// instrument, the subscription's own: every trade names it, and none
    /// builds a copy of its own.
    #[tokio::test]
    async fn a_stream_of_trades_for_one_symbol_builds_one_instrument() {
        let aapl = provider_instrument("AAPL");
        let frame = r#"{"T":"t","S":"AAPL","i":1,"x":"V","p":150.10,"s":100,"c":["@"],"t":"2024-01-02T15:30:00Z","z":"C"}"#;
        let mut upstream = StockConnector {
            stream_feed: AlpacaStreamFeed::Iex,
        }
        .upstream(FramedStream::new(vec![frame; 1000]));
        let mut subs = AlpacaSubs::<StockSubscriptionList>::empty();
        subs.insert(
            &AlpacaInstrument::stock(&aapl).expect("a stock symbol"),
            StreamedKind::Trades,
        );
        upstream.add(&subs).await.expect("the set is applied");
        let reports = upstream.next_events().await.expect("the state report");
        assert!(
            matches!(reports.as_slice(), [UpstreamEvent::State { .. }]),
            "{reports:?}"
        );

        let mut allocations = std::collections::HashSet::new();
        for _ in 0..1000 {
            match upstream.next_events().await.expect("a trade").as_slice() {
                [UpstreamEvent::Data(ProviderData::Trade(t))] => {
                    assert_eq!(t.instrument, aapl);
                    allocations.insert(t.instrument.symbol().as_ptr());
                }
                other => panic!("expected one trade, got {other:?}"),
            }
        }
        assert_eq!(
            allocations,
            std::collections::HashSet::from([aapl.symbol().as_ptr()]),
            "every trade shares the subscription's instrument"
        );
    }

    #[test]
    fn translates_quote_message() {
        let json = r#"{"T":"q","S":"MSFT","ax":"V","ap":420.10,"as":3,"bx":"V","bp":420.05,"bs":2,"c":["R"],"t":"2024-01-02T15:30:00Z","z":"C"}"#;
        let msg: StockStreamMessage = serde_json::from_str(json).unwrap();
        match translate(msg).expect("one event") {
            UpstreamEvent::Data(ProviderData::Quote(q)) => {
                assert_eq!(q.instrument.symbol(), "MSFT");
                assert_eq!(q.bid, Price::from_f64_round(420.05));
                assert_eq!(q.ask, Price::from_f64_round(420.10));
                assert_eq!(q.bid_size, Quantity::from_units(2));
                assert_eq!(q.ask_size, Quantity::from_units(3));
            }
            other => panic!("expected Quote, got {other:?}"),
        }
    }

    /// The REST quote payload carries no symbol (it is keyed by the request
    /// path), so the instrument must come from the `HistoryRequest` rather than
    /// the wire — unlike the streaming quote, which is self-describing.
    #[test]
    fn translates_rest_quote() {
        let json = r#"{"t":"2024-01-02T15:30:00Z","bx":"V","bp":420.05,"bs":2,"ax":"V","ap":420.10,"as":3,"c":["R"],"z":"C"}"#;
        let rest: StockQuote = serde_json::from_str(json).unwrap();
        let instrument = provider_instrument("MSFT");
        let rx = Timestamp(1_700_000_000_000_000_000);

        let q = rest_quote_to_quote(&rest, &instrument, rx).expect("an in-range quote time");

        assert_eq!(q.instrument, instrument);
        assert_eq!(q.bid, Price::from_f64_round(420.05));
        assert_eq!(q.ask, Price::from_f64_round(420.10));
        assert_eq!(q.bid_size, Quantity::from_units(2));
        assert_eq!(q.ask_size, Quantity::from_units(3));
        assert_eq!(q.rx_ts, rx);
    }

    /// The historical and live paths must agree on the mapped result, so a
    /// consumer cannot tell a backfilled quote from a streamed one.
    #[test]
    fn rest_and_streaming_quotes_agree() {
        let rest: StockQuote = serde_json::from_str(
            r#"{"t":"2024-01-02T15:30:00Z","bx":"V","bp":420.05,"bs":2,"ax":"V","ap":420.10,"as":3,"c":["R"],"z":"C"}"#,
        )
        .unwrap();
        let live: StockQuoteEvent = serde_json::from_str(
            r#"{"T":"q","S":"MSFT","ax":"V","ap":420.10,"as":3,"bx":"V","bp":420.05,"bs":2,"c":["R"],"t":"2024-01-02T15:30:00Z","z":"C"}"#,
        )
        .unwrap();
        let rx = Timestamp(1_700_000_000_000_000_000);

        let from_rest = rest_quote_to_quote(&rest, &provider_instrument("MSFT"), rx)
            .expect("an in-range quote time");
        let mut symbols = SymbolCache::new(PROVIDER_ID);
        symbols.hold([&provider_instrument("MSFT")]);
        let from_live = translate_quote(&live, &symbols, rx);

        assert_eq!(Some(from_rest), from_live);
    }

    /// Every stock path drops an event whose time a `Timestamp` cannot hold:
    /// the stream, the snapshot and the history mappings alike.
    #[test]
    fn every_stock_path_drops_an_event_whose_time_cannot_be_held() {
        use oxidized_alpaca::restful::market_data::stock::snapshots::StockSnapshot;

        let stream = [
            r#"{"T":"t","S":"AAPL","i":1,"x":"V","p":150.0,"s":10,"c":[],"z":"C","t":"2300-01-02T15:30:00Z"}"#,
            r#"{"T":"q","S":"AAPL","ax":"V","ap":150.1,"as":3,"bx":"V","bp":150.0,"bs":2,"c":["R"],"z":"C","t":"2300-01-02T15:30:00Z"}"#,
            r#"{"T":"b","S":"AAPL","o":150.0,"h":151.0,"l":149.5,"c":150.5,"v":12345,"vw":150.25,"n":42,"t":"2300-01-02T15:30:00Z"}"#,
            r#"{"T":"d","S":"AAPL","o":150.0,"h":151.0,"l":149.5,"c":150.5,"v":12345,"vw":150.25,"n":42,"t":"2300-01-02T05:00:00Z"}"#,
            r#"{"T":"u","S":"AAPL","o":150.0,"h":151.0,"l":149.5,"c":150.5,"v":12345,"vw":150.25,"n":42,"t":"2300-01-02T15:30:00Z"}"#,
        ];
        for json in stream {
            let msg: StockStreamMessage = serde_json::from_str(json).unwrap();
            assert!(translate(msg).is_none(), "{json}");
        }

        let trade = r#"{"t":"2300-01-02T15:30:00Z","x":"V","p":150.0,"s":10,"c":[],"z":"C"}"#;
        let quote = r#"{"t":"2300-01-02T15:30:00Z","bx":"V","bp":150.0,"bs":2,"ax":"V","ap":150.1,"as":3,"c":[],"z":"C"}"#;
        let bar = r#"{"t":"2300-01-02T15:30:00Z","o":150.0,"c":150.5,"h":151.0,"l":149.5,"v":1000,"n":50,"vw":150.3}"#;
        let inst = provider_instrument("AAPL");
        let rx = Timestamp(42);
        let rest_trade: StockTrade = serde_json::from_str(trade).unwrap();
        let rest_quote: StockQuote = serde_json::from_str(quote).unwrap();
        let rest_bar: RestBar = serde_json::from_str(bar).unwrap();
        assert!(rest_trade_to_trade(&rest_trade, &inst, rx).is_none());
        assert!(rest_quote_to_quote(&rest_quote, &inst, rx).is_none());
        assert!(rest_bar_to_bar(&rest_bar, &inst, BarInterval::OneMinute, rx).is_none());

        let snap: StockSnapshot = serde_json::from_str(&format!(
            r#"{{"latestTrade":{trade},"latestQuote":{quote},"minuteBar":{bar},"dailyBar":{bar},"prevDailyBar":null}}"#
        ))
        .unwrap();
        for kind in [
            EventKind::Trade,
            EventKind::Quote,
            EventKind::Bar(BarInterval::OneMinute),
            EventKind::Bar(BarInterval::OneDay),
        ] {
            assert!(
                snapshot_to_event(&snap, &inst, kind, rx).is_none(),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn translates_minute_bar() {
        let json = r#"{"T":"b","S":"AAPL","o":150.0,"h":151.0,"l":149.5,"c":150.5,"v":12345,"vw":150.25,"n":42,"t":"2024-01-02T15:30:00Z"}"#;
        let msg: StockStreamMessage = serde_json::from_str(json).unwrap();
        match translate(msg).expect("one event") {
            UpstreamEvent::Data(ProviderData::Bar(b)) => {
                assert_eq!(b.instrument.symbol(), "AAPL");
                assert_eq!(b.interval, BarInterval::OneMinute);
                assert_eq!(b.volume, Quantity::from_units(12345));
            }
            other => panic!("expected Bar, got {other:?}"),
        }
    }

    #[test]
    fn translates_daily_bar() {
        let json = r#"{"T":"d","S":"AAPL","o":150.0,"h":151.0,"l":149.5,"c":150.5,"v":12345,"t":"2024-01-02T00:00:00Z"}"#;
        let msg: StockStreamMessage = serde_json::from_str(json).unwrap();
        match translate(msg).expect("one event") {
            UpstreamEvent::Data(ProviderData::Bar(b)) => {
                assert_eq!(b.interval, BarInterval::OneDay);
            }
            other => panic!("expected Bar, got {other:?}"),
        }
    }

    #[test]
    fn translates_an_error_frame_to_an_error_for_every_route() {
        let json = r#"{"T":"error","code":400,"msg":"invalid"}"#;
        let msg: StockStreamMessage = serde_json::from_str(json).unwrap();
        match translate(msg).expect("one event") {
            UpstreamEvent::VenueError { message } => {
                assert!(message.contains("invalid"), "msg={message:?}");
            }
            other => panic!("expected an Error for every route, got {other:?}"),
        }
    }

    /// A pair inserted lands in the list for its kind, once however often it
    /// is inserted.
    #[test]
    fn subscription_list_insert() {
        let mut list = StockSubscriptionList::new();
        let aapl = AlpacaInstrument::stock(&provider_instrument("AAPL")).expect("a stock symbol");
        SubscriptionSet::insert(&mut list, &aapl, StreamedKind::Trades);
        SubscriptionSet::insert(&mut list, &aapl, StreamedKind::Trades);
        SubscriptionSet::insert(&mut list, &aapl, StreamedKind::Bars);
        assert_eq!(list.trades.as_deref(), Some(&["AAPL".to_string()][..]));
        assert_eq!(list.bars.as_deref(), Some(&["AAPL".to_string()][..]));
        assert!(list.quotes.is_none());
    }

    #[test]
    fn stock_set_is_empty_until_a_pair_is_inserted() {
        let mut set = <StockSubscriptionList as SubscriptionSet>::empty();
        assert!(SubscriptionSet::is_empty(&set));
        let aapl = AlpacaInstrument::stock(&provider_instrument("AAPL")).expect("a stock symbol");
        set.insert(&aapl, StreamedKind::Trades);
        assert!(!SubscriptionSet::is_empty(&set));
    }

    #[test]
    fn maps_core_adjustment_to_alpaca_adjustment() {
        use datamancer_core::Adjustment as Core;
        use oxidized_alpaca::restful::market_data::stock::Adjustment as Alpaca;
        assert_eq!(map_adjustment(Core::Raw), Alpaca::Raw);
        assert_eq!(map_adjustment(Core::Split), Alpaca::Split);
        assert_eq!(map_adjustment(Core::Dividend), Alpaca::Dividend);
        assert_eq!(map_adjustment(Core::SpinOff), Alpaca::SpinOff);
        assert_eq!(map_adjustment(Core::All), Alpaca::All);
    }

    #[test]
    fn provider_supports_live_kinds() {
        let p = AlpacaProvider::new(AlpacaProviderConfig::default());
        let inst = provider_instrument("AAPL");
        assert!(p.supports(&inst, EventKind::Trade, Surface::Live));
        assert!(p.supports(&inst, EventKind::Quote, Surface::Live));
        assert!(p.supports(&inst, EventKind::Bar(BarInterval::OneMinute), Surface::Live));
        assert!(p.supports(&inst, EventKind::Bar(BarInterval::OneDay), Surface::Live));
        // The websocket streams only minute and daily bars.
        assert!(!p.supports(
            &inst,
            EventKind::Bar(BarInterval::FiveMinute),
            Surface::Live
        ));
        assert!(!p.supports(&inst, EventKind::Bar(BarInterval::OneSecond), Surface::Live));
    }

    /// The REST bar surface is strictly wider than the streamed one: `stock_bars`
    /// serves five intervals where the websocket streams two. Under the old flat
    /// predicate this asymmetry was unrepresentable, and historical 5m/15m/1h
    /// requests were rejected for a provider that could serve them.
    #[test]
    fn provider_supports_history_kinds() {
        let p = AlpacaProvider::new(AlpacaProviderConfig::default());
        let inst = provider_instrument("AAPL");
        assert!(p.supports(&inst, EventKind::Trade, Surface::History));
        assert!(p.supports(&inst, EventKind::Quote, Surface::History));
        for interval in [
            BarInterval::OneMinute,
            BarInterval::FiveMinute,
            BarInterval::FifteenMinute,
            BarInterval::OneHour,
            BarInterval::OneDay,
        ] {
            assert!(
                p.supports(&inst, EventKind::Bar(interval), Surface::History),
                "history should serve {interval:?}"
            );
        }
        // No REST second-bar endpoint.
        assert!(!p.supports(
            &inst,
            EventKind::Bar(BarInterval::OneSecond),
            Surface::History
        ));
    }

    #[test]
    fn support_depends_on_kind_and_surface_never_on_an_alpaca_symbol() {
        let p = AlpacaProvider::new(AlpacaProviderConfig::default());
        let one = provider_instrument("AAPL");
        let other = provider_instrument("SPY");
        for surface in [Surface::Live, Surface::History] {
            for kind in EventKind::enumerate() {
                assert_eq!(
                    p.supports(&one, kind, surface),
                    p.supports(&other, kind, surface)
                );
                assert_eq!(p.supports(&one, kind, surface), serves(kind, surface));
            }
        }
    }

    /// The note `p` states for `kind` and `surface`, if any.
    fn note(p: &AlpacaProvider, kind: EventKind, surface: Surface) -> Option<String> {
        let notes: Vec<_> = p
            .data_notes()
            .into_iter()
            .filter(|n| n.kind == kind && n.surface == surface)
            .collect();
        assert!(notes.len() <= 1, "one note per kind and surface");
        notes.into_iter().next().map(|n| n.text)
    }

    fn on_feed(stream_feed: AlpacaStreamFeed) -> AlpacaProvider {
        AlpacaProvider::new(AlpacaProviderConfig {
            stream_feed,
            ..Default::default()
        })
    }

    #[test]
    fn data_notes_disclose_the_live_feed() {
        let iex = "IEX feed: covers a small share of total US volume.";
        let live_kinds = [
            EventKind::Trade,
            EventKind::Quote,
            EventKind::Bar(BarInterval::OneMinute),
            EventKind::Bar(BarInterval::OneDay),
        ];
        for kind in live_kinds {
            let want =
                matches!(kind, EventKind::Trade | EventKind::Bar(_)).then(|| iex.to_string());
            let live = |feed| note(&on_feed(feed), kind, Surface::Live);
            assert_eq!(live(AlpacaStreamFeed::Iex), want);
            assert_eq!(live(AlpacaStreamFeed::Sip), None);
            // The stream reports `Delayed` in band; no note repeats it.
            assert_eq!(live(AlpacaStreamFeed::DelayedSip), None);
            assert_eq!(
                live(AlpacaStreamFeed::Test).as_deref(),
                Some("Test feed: synthetic data, not market prices.")
            );
        }
    }

    /// The default IEX feed's whole table: the live trade and streamed bars,
    /// and history trades and every served bar interval, each for every
    /// Alpaca instrument. A SIP feed discloses nothing.
    #[test]
    fn data_notes_hold_one_note_per_kind_and_surface_disclosed() {
        let notes = on_feed(AlpacaStreamFeed::Iex).data_notes();
        assert!(notes.iter().all(|n| n.asset_class.is_none()));
        let live: Vec<_> = notes
            .iter()
            .filter(|n| n.surface == Surface::Live)
            .collect();
        assert_eq!(
            live.iter().map(|n| n.kind).collect::<Vec<_>>(),
            EventKind::enumerate()
                .filter(|k| SymbolLists::carries(*k) && *k != EventKind::Quote)
                .collect::<Vec<_>>()
        );
        let history: Vec<_> = notes
            .iter()
            .filter(|n| n.surface == Surface::History)
            .map(|n| n.kind)
            .collect();
        assert_eq!(
            history,
            EventKind::enumerate()
                .filter(|k| !matches!(k, EventKind::Quote | EventKind::Bar(BarInterval::OneSecond)))
                .collect::<Vec<_>>()
        );
        assert!(on_feed(AlpacaStreamFeed::Sip).data_notes().is_empty());
    }

    /// No note lands on a kind and surface Alpaca does not serve.
    #[test]
    fn data_notes_are_silent_on_what_alpaca_does_not_serve() {
        for feed in [
            AlpacaStreamFeed::Iex,
            AlpacaStreamFeed::Sip,
            AlpacaStreamFeed::DelayedSip,
            AlpacaStreamFeed::Test,
        ] {
            for n in on_feed(feed).data_notes() {
                assert!(serves(n.kind, n.surface), "{feed:?} {n:?}");
            }
        }
    }

    /// History carries the IEX note on trades and every bar kind it serves
    /// exactly when the history feed the provider resolves is IEX, and never
    /// on quotes.
    #[test]
    fn data_notes_disclose_an_iex_history_feed() {
        let history_note = |stream_feed, history_feed, kind| {
            let p = AlpacaProvider::new(AlpacaProviderConfig {
                settings: SettingsSource::Static(AlpacaSettings {
                    history_feed,
                    ..AlpacaSettings::default()
                }),
                stream_feed,
                ..Default::default()
            });
            note(&p, kind, Surface::History)
        };
        let iex = "IEX feed: covers a small share of total US volume.";
        // (stream feed, explicit history feed, resolves to IEX)
        let configs = [
            (AlpacaStreamFeed::Iex, None, true),
            (AlpacaStreamFeed::DelayedSip, None, true),
            (AlpacaStreamFeed::Test, None, true),
            (AlpacaStreamFeed::Sip, None, false),
            (AlpacaStreamFeed::Sip, Some(AlpacaHistoryFeed::Iex), true),
            (AlpacaStreamFeed::Iex, Some(AlpacaHistoryFeed::Sip), false),
        ];
        for (stream_feed, history_feed, on_iex) in configs {
            for kind in EventKind::enumerate() {
                // One-second bars have no history endpoint, so no note.
                let want = (on_iex
                    && !matches!(
                        kind,
                        EventKind::Quote | EventKind::Bar(BarInterval::OneSecond)
                    ))
                .then(|| iex.to_string());
                assert_eq!(
                    history_note(stream_feed, history_feed, kind),
                    want,
                    "{stream_feed:?} {history_feed:?} {kind:?}"
                );
            }
        }
    }

    /// Disabled is the answer even for a symbol an enabled provider refuses.
    #[tokio::test]
    async fn a_disabled_provider_refuses_an_unshaped_symbols_fetch_as_disabled() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            settings: SettingsSource::Watch(rx),
            ..Default::default()
        });
        let (sink, _events) = tokio::sync::mpsc::channel(8);
        let request = HistoryRequest {
            instrument: provider_instrument("BTC/USD"),
            kind: EventKind::Trade,
            from: Timestamp(0),
            to: Timestamp(1),
            adjustment: datamancer_core::Adjustment::default(),
        };
        let err = p
            .fetch_history(request, sink)
            .await
            .expect_err("a disabled provider fetches nothing");
        assert!(matches!(err, Error::ProviderDisabled { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn disabled_provider_parks_and_fails_subscribes_fast() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            settings: SettingsSource::Watch(rx),
            ..Default::default()
        });
        let (sink, _events) = tokio::sync::mpsc::channel(8);
        let handle = p.start_live(sink).await.expect("start_live");
        let err = handle
            .subscribe(provider_instrument("AAPL"), EventKind::Trade)
            .await
            .expect_err("disabled provider must fail subscribes fast");
        assert!(matches!(err, SubscribeError::ProviderDisabled), "{err:?}");
        let err = p
            .list_instruments()
            .await
            .expect_err("a disabled provider has no REST client");
        assert!(matches!(err, Error::ProviderDisabled { .. }), "{err:?}");
    }

    /// See [`check_unshaped_live_symbols_refused`].
    #[tokio::test]
    async fn a_live_subscription_to_a_symbol_that_is_not_alpaca_shaped_is_refused() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            credentials: CredentialsSource::watch(rx),
            ..Default::default()
        });
        check_unshaped_live_symbols_refused(
            std::sync::Arc::new(p),
            PROVIDER_ID,
            Feed::Stock,
            "BTC/USD",
            "alpaca-crypto",
        )
        .await;
    }

    #[tokio::test]
    async fn missing_rest_credentials_are_unauthenticated() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            credentials: CredentialsSource::watch(rx),
            ..Default::default()
        });
        let err = p
            .list_instruments()
            .await
            .expect_err("no credentials, no trading client");
        assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
        let (sink, _events) = tokio::sync::mpsc::channel(8);
        let request = HistoryRequest {
            instrument: provider_instrument("AAPL"),
            kind: EventKind::Trade,
            from: Timestamp(0),
            to: Timestamp(1),
            adjustment: datamancer_core::Adjustment::default(),
        };
        let err = p
            .fetch_history(request, sink)
            .await
            .expect_err("no credentials, no market-data client");
        assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
    }

    /// A symbol that is not Alpaca-shaped never reaches a request: these
    /// would put a path traversal into `v2/assets/{symbol}` or
    /// `v2/stocks/{symbol}/...`. With no credentials an asked REST call
    /// answers `Unauthenticated`, so another answer shows none was made.
    #[tokio::test]
    async fn a_symbol_that_is_not_alpaca_shaped_makes_no_request() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            credentials: CredentialsSource::watch(rx),
            ..Default::default()
        });
        for symbol in ["../account", "AAPL/../../account", "."] {
            let instrument = provider_instrument(symbol);
            let found = p.capabilities(&instrument).await;
            assert!(
                matches!(found, Ok(None)),
                "capabilities({symbol}): {found:?}"
            );
            let latest = p.latest(&instrument, EventKind::Trade).await;
            assert!(matches!(latest, Ok(None)), "latest({symbol}): {latest:?}");
            let (sink, _events) = tokio::sync::mpsc::channel(8);
            let request = HistoryRequest {
                instrument,
                kind: EventKind::Trade,
                from: Timestamp(0),
                to: Timestamp(1),
                adjustment: datamancer_core::Adjustment::default(),
            };
            let err = p
                .fetch_history(request, sink)
                .await
                .expect_err("a refused symbol is no history");
            assert!(
                matches!(&err, Error::ProviderRefused { message, .. } if *message == Feed::Stock.refusal(symbol)),
                "fetch_history({symbol}): {err:?}"
            );
        }
    }

    #[test]
    fn a_rest_refusal_is_decided_from_one_snapshot() {
        let (settings_tx, settings_rx) = tokio::sync::watch::channel(None);
        let (_creds_tx, creds_rx) = tokio::sync::watch::channel(None);
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            settings: SettingsSource::Watch(settings_rx),
            credentials: CredentialsSource::watch(creds_rx),
            ..Default::default()
        });

        let disabled = p.rest_clients();
        settings_tx.send(Some(AlpacaSettings::default())).unwrap();
        let err = disabled.trading().expect_err("taken while disabled");
        assert!(matches!(err, Error::ProviderDisabled { .. }), "{err:?}");

        let enabled = p.rest_clients();
        settings_tx.send(None).unwrap();
        let err = enabled
            .market_data()
            .expect_err("taken without credentials");
        assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn settings_source_default_is_enabled_paper() {
        let cfg = AlpacaProviderConfig::default();
        assert_eq!(
            cfg.settings.current(),
            Some(AlpacaSettings {
                account_type: AccountType::Paper,
                history_feed: None,
            })
        );
        assert_eq!(cfg.settings.current(), Some(AlpacaSettings::default()));
    }

    /// With no explicit setting the history feed follows the stream feed:
    /// SIP history for a SIP stream, IEX for everything else — the only feed
    /// a free plan may query up to "now" (the history endpoints reject
    /// `delayed_sip`, so a delayed-SIP stream also backfills from IEX).
    #[test]
    fn history_feed_follows_the_stream_feed_by_default() {
        assert_eq!(history_feed(None, AlpacaStreamFeed::Sip), RestFeed::SIP);
        for stream in [
            AlpacaStreamFeed::Iex,
            AlpacaStreamFeed::DelayedSip,
            AlpacaStreamFeed::Test,
        ] {
            assert_eq!(history_feed(None, stream), RestFeed::IEX, "{stream:?}");
        }
    }

    /// The derived feed is never one the history endpoints refuse outright:
    /// `delayed_sip` is a stream/snapshot feed only (`400 invalid feed` on
    /// bars, trades and quotes).
    #[test]
    fn history_feed_never_derives_delayed_sip() {
        for stream in ALL_STREAM_FEEDS {
            assert_ne!(
                history_feed(None, stream),
                RestFeed::DelayedSip,
                "{stream:?}"
            );
        }
    }

    #[test]
    fn explicit_history_feed_overrides_the_stream_feed() {
        for stream in ALL_STREAM_FEEDS {
            assert_eq!(
                history_feed(Some(AlpacaHistoryFeed::Iex), stream),
                RestFeed::IEX
            );
            assert_eq!(
                history_feed(Some(AlpacaHistoryFeed::Sip), stream),
                RestFeed::SIP
            );
        }
    }

    /// A REST client that never talks to the network: enough to build and
    /// serialize request builders.
    fn offline_rest_client() -> MarketDataClient {
        MarketDataClient::new_with_credentials(
            AccountType::Paper,
            oxidized_alpaca::ApiKey::new("key-id", "secret"),
        )
        .expect("an offline REST client builds without network access")
    }

    /// Every historical request names its feed on the wire. The builders
    /// serialize to the query string (`serde_urlencoded` upstream), so the
    /// JSON view is the same field set; an absent `feed` key here would mean
    /// Alpaca falls back to SIP and a free plan 403s a window ending at now.
    #[test]
    fn history_requests_always_name_a_feed() {
        let rest = offline_rest_client();
        let from = jiff::Timestamp::from_second(1_704_200_000).unwrap();
        let to = jiff::Timestamp::from_second(1_704_300_000).unwrap();

        let aapl = AlpacaSymbol::stock("AAPL").expect("an Alpaca symbol");
        let bars = serde_json::to_value(bars_request(
            &rest,
            aapl,
            TimeFrame::ONE_DAY,
            from,
            to,
            AlpacaAdjustment::All,
            RestFeed::IEX,
        ))
        .unwrap();
        assert_eq!(bars["feed"], "iex", "{bars}");
        assert_eq!(bars["adjustment"], "all", "{bars}");

        let trades =
            serde_json::to_value(trades_request(&rest, aapl, from, to, RestFeed::SIP)).unwrap();
        assert_eq!(trades["feed"], "sip", "{trades}");

        let quotes =
            serde_json::to_value(quotes_request(&rest, aapl, from, to, RestFeed::IEX)).unwrap();
        assert_eq!(quotes["feed"], "iex", "{quotes}");
    }

    /// An Alpaca asset row whose symbol is `symbol`, with the asset id
    /// `b0b6dd9d-8b9b-48a9-ba46-b9d54906e415`.
    fn asset_with_symbol(symbol: &str) -> Asset {
        serde_json::from_str(&format!(
            r#"{{
                "id":"b0b6dd9d-8b9b-48a9-ba46-b9d54906e415","class":"us_equity","exchange":"NASDAQ",
                "symbol":"{symbol}","name":"n","status":"active","tradable":true,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":true,"attributes":[]
            }}"#
        ))
        .expect("parse fixture")
    }

    /// Alpaca's `get_asset` resolves a symbol or an asset id, so a lookup by
    /// an asset id returns the asset of another symbol; the lookup answers
    /// only for the asset whose symbol, as listed, is the asked one.
    #[test]
    fn a_capabilities_lookup_answers_only_for_the_asked_symbol() {
        let asset = asset_with_symbol("AAPL");
        assert!(lookup_metadata(&provider_instrument("AAPL"), &asset).is_some());
        for asked in ["b0b6dd9d-8b9b-48a9-ba46-b9d54906e415", "MSFT"] {
            assert_eq!(
                lookup_metadata(&provider_instrument(asked), &asset),
                None,
                "{asked} answered with the metadata of AAPL"
            );
        }
    }

    #[test]
    fn a_feed_message_with_a_malformed_symbol_is_skipped() {
        for json in [
            r#"{"T":"t","S":"MSFT ","i":1,"x":"V","p":1.0,"s":1,"c":["@"],"t":"2024-01-02T15:30:00Z","z":"C"}"#,
            r#"{"T":"q","S":"MSFT ","ax":"V","ap":1.0,"as":1,"bx":"V","bp":1.0,"bs":1,"c":["R"],"t":"2024-01-02T15:30:00Z","z":"C"}"#,
            r#"{"T":"b","S":"MSFT ","o":1.0,"h":1.0,"l":1.0,"c":1.0,"v":1,"t":"2024-01-02T15:30:00Z","n":1,"vw":1.0}"#,
        ] {
            let msg: StockStreamMessage = serde_json::from_str(json).expect(json);
            assert!(translate(msg).is_none(), "{json}");
        }
    }

    #[test]
    fn assets_to_rows_filters_and_maps() {
        // Fixture mirrors Alpaca's `/v2/assets` JSON, including a row that
        // must be filtered (non-tradable) and an asset class outside v0.
        let json = r#"[
            {
                "id":"1","class":"us_equity","exchange":"NASDAQ","symbol":"AAPL",
                "name":"Apple Inc.","status":"active","tradable":true,
                "marginable":true,"shortable":true,"easy_to_borrow":true,
                "fractionable":true,"attributes":[]
            },
            {
                "id":"2","class":"us_equity","exchange":"NYSE","symbol":"GE",
                "name":"General Electric","status":"active","tradable":false,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":false,"attributes":[]
            },
            {
                "id":"3","class":"us_option","exchange":"AMEX","symbol":"AAPL250117C00150000",
                "name":"AAPL 2025 Call","status":"active","tradable":true,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":false,"attributes":[]
            },
            {
                "id":"4","class":"us_equity","exchange":"NYSEARCA","symbol":"SPY",
                "name":"SPDR S&P 500 ETF","status":"active","tradable":true,
                "marginable":true,"shortable":true,"easy_to_borrow":true,
                "fractionable":true,"attributes":["etp"]
            }
        ]"#;
        let assets: Vec<Asset> = serde_json::from_str(json).expect("parse fixture");
        let entries = assets_to_rows(&assets);
        // AAPL and SPY pass; GE filtered (not tradable); option skipped.
        let symbols: Vec<&str> = entries.iter().map(|(symbol, _)| symbol.as_str()).collect();
        assert_eq!(symbols, vec!["AAPL", "SPY"]);
        for (_, metadata) in &entries {
            assert_eq!(metadata.asset_class, Some(AssetClass::Equity));
        }
    }

    #[test]
    fn assets_to_rows_maps_fractional_flag_and_policy() {
        let json = r#"[
            {
                "id":"1","class":"us_equity","exchange":"NASDAQ","symbol":"AAPL",
                "name":"Apple Inc.","status":"active","tradable":true,
                "marginable":true,"shortable":true,"easy_to_borrow":true,
                "fractionable":true,"attributes":[]
            },
            {
                "id":"2","class":"us_equity","exchange":"NYSE","symbol":"GE",
                "name":"General Electric","status":"active","tradable":true,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":false,"attributes":[]
            }
        ]"#;
        let assets: Vec<Asset> = serde_json::from_str(json).expect("parse fixture");
        let entries = assets_to_rows(&assets);
        let frac = entries.iter().find(|(symbol, _)| symbol == "AAPL").unwrap();
        let caps = frac.1.capabilities.as_ref().unwrap();
        assert_eq!(caps.fractionable, Some(true));
        assert_eq!(caps.supports_notional_orders, Some(true));
        assert_eq!(
            caps.allowed_order_types.as_deref(),
            Some(&FRACTIONAL_ORDER_TYPES[..])
        );
        assert_eq!(caps.allowed_tif.as_deref(), Some(&[TimeInForce::Day][..]));
        assert!(caps.min_qty.is_none()); // not advertised

        let non_frac = entries.iter().find(|(symbol, _)| symbol == "GE").unwrap();
        let non_frac_caps = non_frac.1.capabilities.as_ref().unwrap();
        assert_eq!(non_frac_caps.fractionable, Some(false));
        // Non-fractionable: no notional support, and the fractional-only
        // order-type/TIF vocabulary is left unset (unknown, not asserted).
        assert_eq!(non_frac_caps.supports_notional_orders, Some(false));
        assert!(non_frac_caps.allowed_order_types.is_none());
        assert!(non_frac_caps.allowed_tif.is_none());
    }

    #[test]
    fn asset_to_row_rejects_ineligible_assets() {
        // A crypto, option, or non-tradable asset resolved through the equities
        // provider must NOT become an authoritative equity entry — the on-demand
        // `capabilities` lookup relies on this gate to avoid mislabeling.
        let json = r#"[
            {
                "id":"1","class":"crypto","exchange":"CRYPTO","symbol":"BTC/USD",
                "name":"Bitcoin","status":"active","tradable":true,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":true,"attributes":[]
            },
            {
                "id":"2","class":"us_option","exchange":"AMEX","symbol":"AAPL250117C00150000",
                "name":"AAPL 2025 Call","status":"active","tradable":true,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":false,"attributes":[]
            },
            {
                "id":"3","class":"us_equity","exchange":"NYSE","symbol":"GE",
                "name":"General Electric","status":"active","tradable":false,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":false,"attributes":[]
            },
            {
                "id":"4","class":"us_equity","exchange":"NASDAQ","symbol":"AAPL",
                "name":"Apple Inc.","status":"active","tradable":true,
                "marginable":true,"shortable":true,"easy_to_borrow":true,
                "fractionable":true,"attributes":[]
            }
        ]"#;
        let assets: Vec<Asset> = serde_json::from_str(json).expect("parse fixture");
        assert!(asset_to_row(&assets[0]).is_none(), "crypto rejected");
        assert!(asset_to_row(&assets[1]).is_none(), "option rejected");
        assert!(asset_to_row(&assets[2]).is_none(), "non-tradable rejected");
        let ok = asset_to_row(&assets[3]).expect("eligible equity");
        assert_eq!(ok.0, "AAPL");
        assert_eq!(ok.1.asset_class, Some(AssetClass::Equity));
    }

    /// A provider whose open was refused for a rejected key reads
    /// unauthenticated until a later connect with that key succeeds, then
    /// no longer, with no session open to hear the connect.
    #[tokio::test(start_paused = true)]
    async fn a_connect_after_a_refused_open_clears_the_rejection_with_no_session_open() {
        use crate::providers::hub::HubSources;
        use crate::providers::hub::tests::{
            FakeConnector, FakeUpstream, Refused, test_credentials,
        };
        use crate::{Datamancer, LiveScope, PersistenceOptions};
        use std::sync::atomic::Ordering;

        let (_creds_tx, keys) = tokio::sync::watch::channel(Some(test_credentials()));
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            credentials: CredentialsSource::watch(keys),
            // No snapshot surface, so an open seeds nothing over the network.
            stream_feed: AlpacaStreamFeed::Test,
            ..Default::default()
        });
        let connector = FakeConnector::scripted(vec![
            Err(Refused(StreamFailure::RejectedOrBusy)),
            Ok(FakeUpstream::idle()),
        ]);
        let connects = connector.connect_count();
        let (hub, _spawned) = recorded_hub_slot(
            connector,
            HubSources {
                settings: SettingsSource::Static(()),
                credentials: p.cfg.credentials.clone(),
                standing: p.standing.clone(),
                reconnect: crate::ReconnectPolicy::default()
                    .with_initial(Duration::from_secs(1))
                    .with_max(Duration::from_secs(30))
                    .with_jitter(false),
            },
        );
        let dm = Datamancer::builder()
            .provider_arc(Arc::new(AlpacaProvider { hub, ..p }))
            .build()
            .unwrap();
        let state = |snap: &crate::SystemSnapshot| {
            let provider = snap
                .providers
                .iter()
                .find(|provider| provider.provider == PROVIDER_ID)
                .expect("the provider's snapshot");
            let view =
                crate::HealthView::from_snapshot(snap, crate::HealthView::DEFAULT_QUIET_AFTER_NS);
            (provider.connection_state, view.providers[0].state)
        };

        let opened = dm
            .session(
                provider_instrument("AAPL"),
                EventKind::Trade,
                LiveScope::live(),
                PersistenceOptions::none(),
            )
            .await;
        assert!(opened.is_err(), "the open is refused");
        assert_eq!(
            state(&dm.snapshot().await.unwrap()),
            (
                crate::ConnectionState::Unauthenticated,
                crate::ProviderState::Unauthenticated
            ),
            "the refusal stands"
        );

        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the retry connected");
        let (connection, health) = state(&dm.snapshot().await.unwrap());
        assert_ne!(connection, crate::ConnectionState::Unauthenticated);
        assert_ne!(health, crate::ProviderState::Unauthenticated);
    }

    /// A connect refused as a rejected or busy key rejects the key from its
    /// first refusal: through each retry before the park, the provider
    /// reports its key rejected, health reads it unauthenticated with no
    /// session open, and the source's owner finds the refusal recorded.
    #[tokio::test(start_paused = true)]
    async fn the_retries_before_the_park_read_unauthenticated() {
        use crate::providers::credentials::{KeyIdentity, Refusals};
        use crate::providers::hub::HubSources;
        use crate::providers::hub::tests::{FakeConnector, Refused, test_credentials};
        use crate::{CredentialStanding, Datamancer, LiveScope, PersistenceOptions};
        use std::sync::atomic::Ordering;

        let refusals = Refusals::new();
        let (_creds_tx, keys) = tokio::sync::watch::channel(Some(test_credentials()));
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            credentials: CredentialsSource::Watch {
                keys,
                refusals: refusals.clone(),
            },
            stream_feed: AlpacaStreamFeed::Test,
            ..Default::default()
        });
        let connector = FakeConnector::scripted(vec![
            Err(Refused(StreamFailure::RejectedOrBusy)),
            Err(Refused(StreamFailure::RejectedOrBusy)),
            Err(Refused(StreamFailure::RejectedOrBusy)),
        ]);
        let connects = connector.connect_count();
        let (hub, _spawned) = recorded_hub_slot(
            connector,
            HubSources {
                settings: SettingsSource::Static(()),
                credentials: p.cfg.credentials.clone(),
                standing: p.standing.clone(),
                reconnect: crate::ReconnectPolicy::default()
                    .with_initial(Duration::from_secs(1))
                    .with_max(Duration::from_secs(30))
                    .with_jitter(false),
            },
        );
        let provider = Arc::new(AlpacaProvider { hub, ..p });
        let dm = Datamancer::builder()
            .provider_arc(provider.clone())
            .build()
            .unwrap();
        let health = |snap: &crate::SystemSnapshot| {
            crate::HealthView::from_snapshot(snap, crate::HealthView::DEFAULT_QUIET_AFTER_NS)
                .providers[0]
                .state
        };
        let key = KeyIdentity::of(&test_credentials());

        let opened = dm
            .session(
                provider_instrument("AAPL"),
                EventKind::Trade,
                LiveScope::live(),
                PersistenceOptions::none(),
            )
            .await;
        assert!(opened.is_err(), "the open is refused");
        assert_eq!(connects.load(Ordering::SeqCst), 1);
        assert!(
            refusals.refused_at(&key).is_some(),
            "the first refusal is recorded"
        );

        for retry in 1..=2 {
            assert_eq!(
                provider.credential_standing(),
                CredentialStanding::Rejected,
                "before retry {retry}"
            );
            assert_eq!(
                health(&dm.snapshot().await.unwrap()),
                crate::ProviderState::Unauthenticated,
                "before retry {retry}"
            );
            tokio::time::sleep(Duration::from_millis(1_000 * (1 << (retry - 1)) + 100)).await;
            assert_eq!(
                connects.load(Ordering::SeqCst),
                retry + 1,
                "retry {retry} was refused"
            );
        }
        assert_eq!(
            health(&dm.snapshot().await.unwrap()),
            crate::ProviderState::Unauthenticated,
            "parked"
        );
    }

    /// A connected hub whose venue refuses a session's own
    /// subscribe as a rejected credential answers the open
    /// `Unauthenticated`. No connect succeeds after it and no new key is
    /// provisioned, so the provider reports its key rejected and health
    /// reads it so, though the key connected before.
    #[tokio::test(start_paused = true)]
    async fn a_subscribe_refused_as_unauthenticated_after_a_connect_stands() {
        use crate::providers::hub::HubSources;
        use crate::providers::hub::tests::{
            FakeConnector, FakeUpstream, Refused, test_credentials,
        };
        use crate::{Datamancer, LiveScope, PersistenceOptions};

        let (_creds_tx, keys) = tokio::sync::watch::channel(Some(test_credentials()));
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            credentials: CredentialsSource::watch(keys),
            stream_feed: AlpacaStreamFeed::Test,
            ..Default::default()
        });
        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream::refusing_adds(Refused(
            StreamFailure::Unauthenticated,
        )))]);
        let (hub, _spawned) = recorded_hub_slot(
            connector,
            HubSources {
                settings: SettingsSource::Static(()),
                credentials: p.cfg.credentials.clone(),
                standing: p.standing.clone(),
                reconnect: crate::ReconnectPolicy::default()
                    .with_initial(Duration::from_secs(1))
                    .with_max(Duration::from_secs(30))
                    .with_jitter(false),
            },
        );
        let dm = Datamancer::builder()
            .provider_arc(Arc::new(AlpacaProvider { hub, ..p }))
            .build()
            .unwrap();
        let opened = dm
            .session(
                provider_instrument("AAPL"),
                EventKind::Trade,
                LiveScope::live(),
                PersistenceOptions::none(),
            )
            .await;
        let err = opened.err().expect("the open is refused");
        assert!(
            matches!(err, crate::Error::Unauthenticated { .. }),
            "refused as a rejected credential: {err:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
        let snap = dm.snapshot().await.unwrap();
        let provider = snap
            .providers
            .iter()
            .find(|provider| provider.provider == PROVIDER_ID)
            .expect("the provider's snapshot");
        let view =
            crate::HealthView::from_snapshot(&snap, crate::HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(
            (provider.connection_state, view.providers[0].state),
            (
                crate::ConnectionState::Unauthenticated,
                crate::ProviderState::Unauthenticated
            ),
            "a rejection after the last connect, with no key provisioned since, stands"
        );
    }

    /// Two live sessions on one provider share one hub (and so one socket):
    /// `start_live` spawns nothing, the first subscribe spawns the hub, the
    /// second session's subscribe is served by the same task, and the task
    /// exits once the provider's sender and every handle are gone. Parked
    /// (disabled) so no socket is opened.
    #[tokio::test]
    async fn two_start_live_calls_share_one_hub() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            settings: SettingsSource::Watch(rx),
            ..Default::default()
        });
        let (hub, spawned) = recorded_hub_slot(
            StockConnector::new(&p.cfg),
            hub_sources(&p.cfg, p.standing.clone()),
        );
        let p = AlpacaProvider { hub, ..p };
        let (sink_a, _events_a) = mpsc::channel(8);
        let (sink_b, _events_b) = mpsc::channel(8);
        let a = p.start_live(sink_a).await.expect("start_live a");
        let b = p.start_live(sink_b).await.expect("start_live b");
        assert_eq!(spawned.count(), 0, "no hub before a subscribe");

        for (handle, symbol) in [(a, "AAPL"), (b, "SPY")] {
            let err = handle
                .subscribe(provider_instrument(symbol), EventKind::Trade)
                .await
                .expect_err("parked hub fails subscribes fast");
            assert!(matches!(err, SubscribeError::ProviderDisabled), "{err:?}");
        }
        assert_eq!(spawned.count(), 1, "one hub for two sessions");

        let task = spawned.take_last().expect("the hub was spawned");
        drop(p);
        // Provider sender and both handles gone: the command channel closes
        // and the parked hub exits.
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("hub exits once nothing can command it")
            .expect("hub task did not panic");
    }

    #[tokio::test]
    async fn a_stream_error_reaches_every_route() {
        let (mut routes, mut a_rx, mut b_rx) = two_routes();
        for _ in 0..2 {
            let msg: StockStreamMessage =
                serde_json::from_str(r#"{"T":"error","code":400,"msg":"invalid"}"#).unwrap();
            if let Some(ev) = translate(msg) {
                route_event(&mut routes, ev);
            }
        }
        let expected = ["InvalidSyntax: invalid", "InvalidSyntax: invalid"];
        assert_eq!(error_messages(&mut a_rx), expected);
        assert_eq!(error_messages(&mut b_rx), expected);
    }

    /// A server error envelope carrying `code`, wrapped the way the library
    /// reports it: `oxidized_alpaca::Error::StreamingError` mid-stream, or
    /// `oxidized_alpaca::Error::StreamingSubscribe` when a subscribe is
    /// refused.
    pub(in crate::providers) fn server_error(
        wrap: fn(oxidized_alpaca::streaming::StreamError) -> oxidized_alpaca::Error,
        code: StreamErrorCode,
    ) -> oxidized_alpaca::Error {
        let e: oxidized_alpaca::streaming::StreamError =
            serde_json::from_value(serde_json::json!({ "code": code, "msg": "server says" }))
                .expect("documented code");
        wrap(e)
    }

    /// `402 auth failed` is the only server error read as a rejected
    /// credential; a `406 connection limit exceeded` (another connection
    /// holds the slot), `407 slow client` and the other server codes are
    /// transient. The payload-less connect-time `StreamingAuth` may be
    /// either a rejected credential or a busy one (see the classifier's
    /// docs for the upstream limitation).
    #[test]
    fn stream_failures_classify_402_as_unauthenticated_and_406_as_transient() {
        let mid_stream = oxidized_alpaca::Error::StreamingError;
        assert_eq!(
            server_error(mid_stream, StreamErrorCode::AuthFailed).classify(),
            StreamFailure::Unauthenticated
        );
        for code in [
            StreamErrorCode::ConnectionLimitExceeded,
            StreamErrorCode::SlowClient,
            StreamErrorCode::SymbolLimitExceeded,
            StreamErrorCode::InsufficientSubscription,
            StreamErrorCode::InvalidSyntax,
        ] {
            assert_eq!(
                server_error(mid_stream, code).classify(),
                StreamFailure::Transient,
                "code {code:?}"
            );
        }
        assert_eq!(
            oxidized_alpaca::Error::StreamingAuth.classify(),
            StreamFailure::RejectedOrBusy
        );
        assert_eq!(
            oxidized_alpaca::Error::UnexpectedConnectionMessage("boom".to_string()).classify(),
            StreamFailure::Transient
        );
    }

    /// A subscribe the server refuses with `402 auth failed` reports a
    /// rejected credential; any other refusal, `401 not authenticated`
    /// included, is transient.
    #[test]
    fn stock_subscribe_refused_with_402_is_unauthenticated() {
        let refused = oxidized_alpaca::Error::StreamingSubscribe;
        assert_eq!(
            server_error(refused, StreamErrorCode::AuthFailed).classify(),
            StreamFailure::Unauthenticated
        );
        for code in [
            StreamErrorCode::ConnectionLimitExceeded,
            StreamErrorCode::NotAuthenticated,
        ] {
            assert_eq!(
                server_error(refused, code).classify(),
                StreamFailure::Transient,
                "code {code:?}"
            );
        }
    }

    /// The stock connector's upstream, once a set is applied, reports each
    /// applied pair's state before any data: real-time on every feed but the
    /// delayed SIP feed, which is delayed; a dropped `next_events` future
    /// loses none of the reports.
    #[tokio::test]
    async fn the_stock_upstream_reports_its_feeds_state_for_each_applied_pair() {
        let pairs = [
            (provider_instrument("AAPL"), EventKind::Trade),
            (provider_instrument("AAPL"), EventKind::Quote),
            (
                provider_instrument("SPY"),
                EventKind::Bar(BarInterval::OneMinute),
            ),
        ];
        for (stream_feed, state) in [
            (AlpacaStreamFeed::Iex, MarketDataState::Realtime),
            (AlpacaStreamFeed::Sip, MarketDataState::Realtime),
            (AlpacaStreamFeed::DelayedSip, MarketDataState::Delayed),
            (AlpacaStreamFeed::Test, MarketDataState::Realtime),
        ] {
            let connector = StockConnector { stream_feed };
            check_applied_sets_report::<StockSubscriptionList>(
                |stream| connector.upstream(stream),
                &pairs,
                state,
            )
            .await;
        }
    }

    /// A history fetch of a symbol that is not an Alpaca stock symbol, a
    /// crypto pair among them, is refused as `ProviderRefused`, before any
    /// request: `supports` answers for the kind and surface only.
    #[tokio::test]
    async fn a_history_fetch_of_a_symbol_that_is_not_a_stock_symbol_is_refused() {
        let p = AlpacaProvider::new(AlpacaProviderConfig::default());
        for symbol in ["../account", "A B", "BTC/USD"] {
            let instrument = provider_instrument(symbol);
            let (sink, _events) = tokio::sync::mpsc::channel(8);
            let served = p
                .fetch_history(
                    HistoryRequest {
                        instrument,
                        kind: EventKind::Trade,
                        from: Timestamp(0),
                        to: Timestamp(1),
                        adjustment: datamancer_core::Adjustment::default(),
                    },
                    sink,
                )
                .await;
            assert!(
                matches!(served, Err(Error::ProviderRefused { .. })),
                "{symbol}: {served:?}"
            );
        }
    }
}

/// What one key check against Alpaca's trading host came to: one closed
/// set, so a caller maps every outcome and a new one is a compile error,
/// never a silent fallback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyCheck {
    /// The trading host accepted the key for the account type.
    Accepted,
    /// The trading host refused the key (HTTP 401 or 403).
    Rejected {
        /// Why the host refused it, made safe to show (see [`ShownReason`]).
        reason: ShownReason,
    },
    /// The key cannot work and was never sent, for the [`UnsendableCause`]
    /// it gives.
    Unsendable {
        /// Why. Names no part of the key.
        cause: UnsendableCause,
    },
    /// The host could not be reached or did not take the request: a network
    /// or TLS failure, a 429, a 5xx or another status.
    Unreachable {
        /// Why the host did not take the request.
        cause: UnreachableCause,
    },
}

/// Why a key was refused, made safe to show: the provider's response body
/// with no control or default-ignorable character and no quote of the key's
/// secret, which is masked wherever the body held it; or, for a body longer
/// than [`MAX_REFUSAL_BODY_BYTES`] or one whose cleaning failed, datamancer's
/// own sentence saying so, with nothing of the body.
/// Only the check that sent the key builds one, so the text is safe whoever
/// reads it. The body it comes from is bounded; the text is not, since
/// masking can lengthen it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShownReason(String);

impl ShownReason {
    /// `body` redacted against `secret`, as [`redact`] does.
    fn redacted(body: &str, secret: &str) -> Self {
        Self(redact(body, secret))
    }

    /// `text` taken as already safe to show. For a test that fakes a check;
    /// behind the off-by-default `test-support` feature.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    #[must_use]
    pub fn for_tests(text: impl Into<String>) -> Self {
        Self(text.into())
    }

    /// The text to show.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The text cut to at most `max_chars` characters, never inside a JSON
    /// escape (`\n`, `\u003C`, a surrogate pair), so every reading of what
    /// is left is the start of a reading of the whole text and quotes the
    /// secret no more than the whole does. A cut inside an escape would
    /// leave its backslash bare, reading as text the whole never held.
    ///
    /// # Arguments
    ///
    /// - `max_chars`: the most characters to keep.
    #[must_use]
    pub fn cut(&self, max_chars: usize) -> &str {
        let limit = self
            .0
            .char_indices()
            .nth(max_chars)
            .map_or(self.0.len(), |(at, _)| at);
        let end = decoded_spans(&self.0)
            .map(|(_, _, end)| end)
            .take_while(|&end| end <= limit)
            .last()
            .unwrap_or(0);
        &self.0[..end]
    }
}

/// Why a key check could not reach Alpaca's trading host, or the host did
/// not take the request. Shown as one word, such as `rate_limited`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UnreachableCause {
    /// A network or TLS failure: the request was not answered.
    Network,
    /// HTTP 429.
    RateLimited,
    /// An HTTP 5xx.
    ProviderError,
    /// Another status that says nothing about the key.
    UnexpectedStatus,
    /// Any other failure of the request.
    Other,
}

impl std::fmt::Display for UnreachableCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Network => "network",
            Self::RateLimited => "rate_limited",
            Self::ProviderError => "provider_error",
            Self::UnexpectedStatus => "unexpected_status",
            Self::Other => "other",
        })
    }
}

/// Why a key cannot be a brokerage's key, so a check never sends it. Shown as
/// a sentence that names no part of the key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UnsendableCause {
    /// Its id or secret is longer than [`MAX_KEY_BYTES`].
    TooLong,
    /// Its id or secret is blank: only spaces and tabs, or nothing.
    Blank,
    /// Its id or secret starts or ends with a space or tab: a header carries
    /// the key trimmed and the stream's JSON auth does not, so a check could
    /// accept a key the stream then refuses.
    EdgeWhitespace,
    /// It holds a character no brokerage's key holds, anything but visible
    /// ASCII, a space or a tab: a pasted line break, a non-ASCII letter.
    Character,
}

impl std::fmt::Display for UnsendableCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLong => write!(
                f,
                "a key id or secret longer than {MAX_KEY_BYTES} bytes is no brokerage's key"
            ),
            Self::Blank => f.write_str("the key id or secret is blank"),
            Self::EdgeWhitespace => f.write_str(
                "the key id or secret starts or ends with a space or tab, which no brokerage's key does",
            ),
            Self::Character => f.write_str(
                "the key holds a character no brokerage's key holds, such as a line break",
            ),
        }
    }
}

/// Check `credentials` against Alpaca's trading host for `account_type` with
/// one read-only request (the account), on a client made for this check
/// alone. Never a stream connect: Alpaca takes one market-data socket per
/// key, so a second would knock a running provider off.
///
/// A key that cannot be a brokerage's key, for an [`UnsendableCause`], is
/// [`Unsendable`](KeyCheck::Unsendable) without a request.
///
/// The check sets no deadline of its own; a caller that needs one wraps it in
/// a timeout. Dropping the check's future returns at once, and the work it
/// leaves behind is bounded: it cleans no refusal body longer than
/// [`MAX_REFUSAL_BODY_BYTES`].
///
/// # Arguments
///
/// - `account_type`: the trading host to ask, paper or live.
/// - `credentials`: the key to check.
///
/// # Panics
///
/// When it sends the key outside a Tokio runtime with its IO driver enabled.
/// A key it does not send, for an [`UnsendableCause`], needs no runtime.
pub async fn check_key(account_type: AccountType, credentials: &AlpacaCredentials) -> KeyCheck {
    if let Some(cause) = unsendable(credentials) {
        return KeyCheck::Unsendable { cause };
    }
    let checked = match TradingClient::new_with_credentials(account_type, credentials.to_api_key())
    {
        Ok(client) => client.get_account().await.map(drop),
        Err(error) => Err(error),
    };
    match checked {
        Ok(()) => KeyCheck::Accepted,
        Err(error) if is_refusal(&error) => {
            let secret = credentials.secret.clone();
            judge_refusal_off_task(move || classify(&error, secret.expose())).await
        }
        Err(error) => classify(&error, credentials.secret.expose()),
    }
}

/// Whether the trading host refused the key, the one answer whose body a
/// check cleans.
fn is_refusal(error: &oxidized_alpaca::Error) -> bool {
    matches!(
        error,
        oxidized_alpaca::Error::ApiError {
            status: 401 | 403,
            ..
        }
    )
}

/// `judge` of a refusal on a blocking task, so a caller's timeout stops
/// waiting on cleaning an await cannot cut short. The host refused the key
/// whatever the task does, so a task that fails leaves it refused, its words
/// unshown.
async fn judge_refusal_off_task(judge: impl FnOnce() -> KeyCheck + Send + 'static) -> KeyCheck {
    tokio::task::spawn_blocking(judge)
        .await
        .unwrap_or_else(|_| KeyCheck::Rejected {
            reason: ShownReason("the refusal's words could not be shown".to_owned()),
        })
}

/// The longest key id or secret, in bytes, a check sends. No brokerage
/// issues one near this long.
pub const MAX_KEY_BYTES: usize = 1024;

/// The first [`UnsendableCause`], in that enum's order, that holds for
/// `credentials`, or `None` when [`check_key`] would send the key. A caller
/// that keeps a key checks it here first, so it never keeps one no check
/// would send.
///
/// # Arguments
///
/// - `credentials`: the key to judge.
#[must_use]
pub fn unsendable(credentials: &AlpacaCredentials) -> Option<UnsendableCause> {
    let parts = [credentials.key_id.as_str(), credentials.secret.expose()];
    if parts.iter().any(|part| part.len() > MAX_KEY_BYTES) {
        Some(UnsendableCause::TooLong)
    } else if parts
        .iter()
        .any(|part| part.trim_matches([' ', '\t']).is_empty())
    {
        // Also why a blank secret is never sent: `redact` leaves tabs out of
        // every reading of a reply, so it could not find one quoted there.
        Some(UnsendableCause::Blank)
    } else if parts
        .iter()
        .any(|part| part.starts_with([' ', '\t']) || part.ends_with([' ', '\t']))
    {
        Some(UnsendableCause::EdgeWhitespace)
    } else if parts.iter().any(|part| !sendable(part)) {
        Some(UnsendableCause::Character)
    } else {
        None
    }
}

/// Whether `text` is sent: visible ASCII, spaces and tabs, the characters a
/// brokerage's key is made of. Anything else is a paste gone wrong: a line
/// break fails the request before it is sent, and a non-ASCII letter, which
/// a header may still carry, is in no brokerage's key.
fn sendable(text: &str) -> bool {
    text.chars().all(|c| c == '\t' || (' '..='~').contains(&c))
}

/// The longest refusal body, in bytes, a check cleans and shows. A longer
/// one is neither cleaned nor shown: the [`Rejected`](KeyCheck::Rejected)
/// reason says it was too long.
pub const MAX_REFUSAL_BODY_BYTES: usize = 64 * 1024;

/// What a trading-host request's error says about the key, `secret`
/// redacted from a refusal's body, and a body past
/// [`MAX_REFUSAL_BODY_BYTES`] not shown at all. A decode error comes only
/// after a success status, so the key was accepted.
fn classify(error: &oxidized_alpaca::Error, secret: &str) -> KeyCheck {
    match error {
        oxidized_alpaca::Error::ApiError {
            status: 401 | 403,
            body,
        } => KeyCheck::Rejected {
            reason: if body.len() > MAX_REFUSAL_BODY_BYTES {
                ShownReason(format!(
                    "the refusal's body was longer than {MAX_REFUSAL_BODY_BYTES} bytes"
                ))
            } else {
                ShownReason::redacted(body, secret)
            },
        },
        oxidized_alpaca::Error::ApiError { status: 429, .. } => {
            unreachable(UnreachableCause::RateLimited)
        }
        oxidized_alpaca::Error::ApiError { status, .. } if *status >= 500 => {
            unreachable(UnreachableCause::ProviderError)
        }
        oxidized_alpaca::Error::ApiError { .. } => unreachable(UnreachableCause::UnexpectedStatus),
        oxidized_alpaca::Error::ReqwestSend(_) => unreachable(UnreachableCause::Network),
        oxidized_alpaca::Error::ReqwestDeserialize(_) => KeyCheck::Accepted,
        _ => unreachable(UnreachableCause::Other),
    }
}

fn unreachable(cause: UnreachableCause) -> KeyCheck {
    KeyCheck::Unreachable { cause }
}

/// `body` fit to pass on: every control and default-ignorable character
/// removed, then `secret` replaced by `********` wherever the rest quotes
/// it, quotes that overlap replaced as one. For a secret holding a `*`, as it
/// stands or read as JSON, the placeholder is eight of the first character
/// it holds in neither reading (`•`, U+2022, when it can), so it never
/// spells the secret with the text beside it. A secret that itself reads
/// as JSON (holding text such as `\u0041`) is also sought as it reads, in
/// the decoded reading, so a quote that writes some of it as it stands and
/// some as escapes is found. A quote is found in two
/// readings of that text, as it stands and decoded as JSON (`\/`, `\"`,
/// `\u003C` or `\u003c`, a surrogate pair), so a secret split by an unseen
/// character, or written as an escape that one split, is found whole: the
/// readings are of the very text the reason keeps. Each reading is
/// searched once for every quote, overlapping ones included, in time
/// linear in its length and the secret's.
///
/// Cutting a quote can leave text that reads as one where none was (a
/// quote cut from inside an escape leaves its backslash bare), so the pass
/// repeats until it finds nothing. Each pass that finds a quote turns text
/// the secret could be read from into placeholder, which no reading of the
/// secret holds, so the passes end.
fn redact(body: &str, secret: &str) -> String {
    let mut reason = body.to_owned();
    loop {
        let again = redact_once(&reason, secret);
        if again == reason {
            return reason;
        }
        reason = again;
    }
}

/// One pass of [`redact`].
fn redact_once(body: &str, secret: &str) -> String {
    let visible: String = body.chars().filter(|c| !is_unseen(*c)).collect();
    let wanted: Vec<char> = secret.chars().filter(|c| !is_unseen(*c)).collect();
    if wanted.is_empty() {
        return visible;
    }
    let wanted_as_json = Reading::decoded(secret).chars;
    // Eight of a character neither reading of the secret holds, so the
    // placeholder never joins the text beside it into a quote: `*`, else
    // `•`, else the first such character from U+25A0 on. A secret holds
    // finitely many characters, so one is always found.
    let placeholder = ['*', '\u{2022}']
        .into_iter()
        .chain('\u{25A0}'..=char::MAX)
        .find(|c| !wanted.contains(c) && !wanted_as_json.contains(c))
        .map_or_else(String::new, |c| c.to_string().repeat(8));
    let as_json = Reading::decoded(&visible);
    let mut quotes: Vec<_> = Reading::literal(&visible).quotes_of(&wanted).collect();
    quotes.extend(as_json.quotes_of(&wanted));
    if !wanted_as_json.is_empty() && wanted_as_json != wanted {
        quotes.extend(as_json.quotes_of(&wanted_as_json));
    }
    quotes.sort_unstable();
    let mut redacted = String::with_capacity(visible.len());
    let mut at = 0;
    for (start, end) in quotes {
        if start < at {
            at = at.max(end);
            continue;
        }
        redacted.push_str(&visible[at..start]);
        redacted.push_str(&placeholder);
        at = end;
    }
    redacted.push_str(&visible[at..]);
    redacted
}

/// A reading of a body: the characters it reads as, unseen ones left out,
/// and for each the span of the body it was read from.
struct Reading {
    chars: Vec<char>,
    /// Per character of `chars`: the start and end of the body it was read
    /// from.
    spans: Vec<(usize, usize)>,
}

impl Reading {
    /// The body as it stands.
    fn literal(body: &str) -> Self {
        let mut reading = Self::empty(body.len());
        for (at, c) in body.char_indices() {
            reading.push(c, at, at + c.len_utf8());
        }
        reading
    }

    /// The body with each JSON escape read as the character it stands
    /// for; a backslash that starts no escape reads as itself.
    fn decoded(body: &str) -> Self {
        let mut reading = Self::empty(body.len());
        for (read, start, end) in decoded_spans(body) {
            reading.push(read, start, end);
        }
        reading
    }

    fn empty(capacity: usize) -> Self {
        Self {
            chars: Vec::with_capacity(capacity),
            spans: Vec::with_capacity(capacity),
        }
    }

    fn push(&mut self, c: char, start: usize, end: usize) {
        if !is_unseen(c) {
            self.spans.push((start, end));
            self.chars.push(c);
        }
    }

    /// The span of the body each quote of `wanted` was read from, left to
    /// right, overlapping ones included.
    fn quotes_of<'a>(&'a self, wanted: &'a [char]) -> impl Iterator<Item = (usize, usize)> + 'a {
        occurrences(&self.chars, wanted)
            .into_iter()
            .map(move |first| (self.spans[first].0, self.spans[first + wanted.len() - 1].1))
    }
}

/// Where `pattern` (not empty) starts in `text`, every occurrence,
/// overlapping ones included: Knuth, Morris and Pratt's search, linear in
/// the two lengths.
fn occurrences(text: &[char], pattern: &[char]) -> Vec<usize> {
    let mut border = vec![0; pattern.len()];
    let mut matched = 0;
    for (at, c) in pattern.iter().enumerate().skip(1) {
        while matched > 0 && *c != pattern[matched] {
            matched = border[matched - 1];
        }
        if *c == pattern[matched] {
            matched += 1;
        }
        border[at] = matched;
    }
    let mut found = Vec::new();
    matched = 0;
    for (at, c) in text.iter().enumerate() {
        while matched > 0 && *c != pattern[matched] {
            matched = border[matched - 1];
        }
        if *c == pattern[matched] {
            matched += 1;
        }
        if matched == pattern.len() {
            found.push(at + 1 - matched);
            matched = border[matched - 1];
        }
    }
    found
}

/// Each character `body` reads as with every JSON escape read as the
/// character it stands for, and the start and end of the span it was read
/// from; a backslash that starts no escape reads as itself.
fn decoded_spans(body: &str) -> impl Iterator<Item = (char, usize, usize)> + '_ {
    let mut at = 0;
    std::iter::from_fn(move || {
        let c = body[at..].chars().next()?;
        let (read, len) = escape_at(&body[at..]).unwrap_or((c, c.len_utf8()));
        let start = at;
        at += len;
        Some((read, start, at))
    })
}

/// The character a JSON escape at the start of `text` stands for, and the
/// escape's length: a short one (`\/`, `\n`) or `\u` with four hex digits
/// of either case, a pair of them for a character beyond the basic plane.
fn escape_at(text: &str) -> Option<(char, usize)> {
    let escape = text.strip_prefix('\\')?;
    let short = match escape.chars().next()? {
        '"' => Some('"'),
        '\\' => Some('\\'),
        '/' => Some('/'),
        'b' => Some('\u{8}'),
        'f' => Some('\u{c}'),
        'n' => Some('\n'),
        'r' => Some('\r'),
        't' => Some('\t'),
        _ => None,
    };
    if let Some(c) = short {
        return Some((c, 2));
    }
    let unit = |at: usize| -> Option<u16> {
        let hex = text.get(at..)?.strip_prefix("\\u")?.get(..4)?;
        if hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            u16::from_str_radix(hex, 16).ok()
        } else {
            None
        }
    };
    let high = unit(0)?;
    if let Some(c) = char::from_u32(u32::from(high)) {
        return Some((c, 6));
    }
    let low = unit(6)?;
    let c = char::decode_utf16([high, low]).next()?.ok()?;
    Some((c, 12))
}

/// Whether `c` is left out of a reason: a control or default-ignorable
/// character, which renders as nothing or moves the text, so a reason
/// holding one can read as other text.
fn is_unseen(c: char) -> bool {
    c.is_control()
        || matches!(
            u32::from(c),
            0x00AD
                | 0x034F
                | 0x061C
                | 0x115F..=0x1160
                | 0x17B4..=0x17B5
                | 0x180B..=0x180F
                | 0x200B..=0x200F
                | 0x202A..=0x202E
                | 0x2060..=0x206F
                | 0x3164
                | 0xFE00..=0xFE0F
                | 0xFEFF
                | 0xFFA0
                | 0xFFF0..=0xFFF8
                | 0x1BCA0..=0x1BCA3
                | 0x1D173..=0x1D17A
                | 0xE0000..=0xE0FFF
        )
}

#[cfg(test)]
mod key_check_tests {
    use datamancer_provider::Secret;
    use oxidized_alpaca::AccountType;

    use super::{
        AlpacaCredentials, KeyCheck, MAX_KEY_BYTES, MAX_REFUSAL_BODY_BYTES, ShownReason,
        UnreachableCause, UnsendableCause, check_key, classify, judge_refusal_off_task, redact,
        unsendable,
    };

    #[test]
    fn a_key_it_does_not_send_needs_no_runtime() {
        let credentials = AlpacaCredentials {
            key_id: "AK".to_owned(),
            secret: Secret::new("bad\n".to_owned()),
        };
        let checked = futures::FutureExt::now_or_never(check_key(AccountType::Paper, &credentials));
        assert_eq!(
            checked,
            Some(KeyCheck::Unsendable {
                cause: UnsendableCause::Character
            })
        );
    }

    #[tokio::test]
    async fn a_refusal_whose_cleaning_fails_stays_a_refusal() {
        let judged = judge_refusal_off_task(|| panic!("cleaning failed")).await;
        assert_eq!(
            judged,
            KeyCheck::Rejected {
                reason: ShownReason("the refusal's words could not be shown".to_owned())
            }
        );
    }

    #[test]
    fn the_reason_cut_to_its_bound_still_quotes_no_secret() {
        // Visible ASCII, so `unsendable` lets it be sent.
        let secret = "Zq9/Kp2Lm7X\\";
        let quoted = r"Zq9\/Kp2Lm7X\";
        let filler = "x".repeat(200 - quoted.chars().count());
        let body = format!("{filler}{quoted}n is not valid");
        let reason = ShownReason::redacted(&body, secret);
        assert_eq!(reason.as_str(), body, "the whole body quotes no secret");
        let cut = reason.cut(200);
        assert!(cut.chars().count() <= 200);
        assert!(
            !cut.ends_with(quoted),
            "the cut stops short of the escape: {cut}"
        );
        assert_eq!(
            redact(cut, secret),
            cut,
            "the sent reason quotes the secret: {cut:?}"
        );
    }

    #[test]
    fn a_secret_quoted_with_any_json_escape_is_redacted() {
        for (secret, quoted) in [
            ("Zq9/Kp2Lm7Xw", r"Zq9\/Kp2Lm7Xw"),
            ("Zq9<Kp2Lm7Xw", r"Zq9\u003CKp2Lm7Xw"),
            ("Zq9Kp2Lm7Xw", r"\u005aq9Kp2Lm7Xw"),
        ] {
            let body = format!(r#"{{"message":"secret {quoted} is not valid"}}"#);
            let redacted = redact(&body, secret);
            assert!(!redacted.contains("Kp2Lm7Xw"), "{redacted}");
            assert!(redacted.contains("********"), "{redacted}");
        }
    }

    #[test]
    fn a_secret_of_backslashes_is_redacted_in_bounded_time() {
        let secret = "\\".repeat(48);
        let started = std::time::Instant::now();
        let redacted = redact(&"\\".repeat(4096), &secret);
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert!(!redacted.contains(&secret), "{redacted}");
    }

    #[test]
    fn a_secret_and_body_of_backslashes_are_redacted_in_bounded_time() {
        let started = std::time::Instant::now();
        let _ = redact(&"\\".repeat(20_000), &format!("{}X", "\\".repeat(1023)));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn controls_and_invisible_characters_are_removed() {
        assert_eq!(
            redact("bad\u{0} key\n\u{200B}id\u{FEFF}\u{AD}\u{E0041}", "s3"),
            "bad keyid"
        );
    }

    #[test]
    fn a_secret_split_by_an_invisible_character_is_redacted() {
        let secret = "Zq9Kp2Lm7XwAb3Cd4Ef5Gh6Ij7Kl8Mn9Op0Qr1St";
        let split = format!("{}\u{200B}{}", &secret[..1], &secret[1..]);
        let reason = redact(&format!("{}x{}", split.repeat(16), split), secret);
        assert!(!reason.contains(&secret[1..]), "{reason}");
        assert_eq!(reason, format!("{}x********", "********".repeat(16)));
        let reason = redact("bad key AK1 s3\u{200B}cr\n3t", "s3cr3t");
        assert_eq!(reason, "bad key AK1 ********");
    }

    #[test]
    fn a_secret_that_reads_as_json_is_found_however_its_quote_mixes_forms() {
        let secret = "\\u0041Kp2Lm7Xw";
        let reason = redact("bad secret \\u0041\\u004bp2Lm7Xw", secret);
        assert_eq!(reason, "bad secret ********");
    }

    #[test]
    fn the_placeholder_never_spells_a_secret_holding_a_star() {
        let secret = "Kp2Lm*";
        let reason = redact("bad secret Kp2LmKp2Lm*", secret);
        assert!(!reason.contains(secret), "{reason}");
        assert_eq!(redact(&reason, secret), reason);
    }

    #[test]
    fn the_placeholder_never_spells_a_secret_read_as_json() {
        let secret = "*\\u2022";
        let reason = redact(&format!("bad secret *{secret}"), secret);
        assert_eq!(redact(&reason, secret), reason, "{reason:?}");
    }

    #[test]
    fn a_quote_cut_from_an_escape_leaves_no_quote_in_the_reason() {
        let secret = "n/\\";
        let reason = redact("n\\u200B/\\n/\\", secret);
        assert_eq!(redact(&reason, secret), reason, "{reason:?}");
    }

    #[test]
    fn a_quote_overlapping_another_is_redacted() {
        assert_eq!(
            redact("bad secret XabcXabcX", "XabcX"),
            "bad secret ********"
        );
    }

    #[test]
    fn an_escape_split_by_an_unseen_character_is_redacted() {
        let secret = "Zq9Kp2Lm7Xw";
        for body in [
            "secret Zq9\\\u{200B}u004bp2Lm7Xw is not valid",
            "secret Zq9\\u00\u{AD}4bp2Lm7Xw is not valid",
        ] {
            assert_eq!(
                redact(body, secret),
                "secret ******** is not valid",
                "{body:?}"
            );
        }
    }

    #[test]
    fn a_secret_split_at_any_point_leaves_no_part_of_it() {
        let secret = "SECRETabcdefghijklmnopqrstuvwxyz0123456789";
        let reason = redact(
            &format!("{}SE\u{200B}{}", "x".repeat(190), &secret[2..]),
            secret,
        );
        assert_eq!(reason, format!("{}********", "x".repeat(190)));
    }

    #[test]
    fn a_secret_of_stars_is_redacted_in_linear_time() {
        let started = std::time::Instant::now();
        let redacted = redact(&format!("bad secret {}", "*".repeat(4096)), "*");
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert_eq!(redacted.chars().count(), "bad secret ".len() + 4096 * 8);
        assert!(!redacted.contains('*'), "{redacted}");
    }

    #[test]
    fn a_secret_quoted_escaped_in_a_json_body_is_redacted() {
        for (secret, quoted) in [
            (r#"Ab"Cd/Ef12"#, r#"Ab\"Cd/Ef12"#),
            (r"Ab\Cd/Ef12", r"Ab\\Cd/Ef12"),
            ("Ab\tCd/Ef12", r"Ab\tCd/Ef12"),
            ("Ab&Cd<Ef>12", r"Ab\u0026Cd\u003cEf\u003e12"),
        ] {
            let body = format!(r#"{{"message":"invalid secret {quoted}"}}"#);
            let reason = redact(&body, secret);
            assert!(!reason.contains(quoted), "{secret:?} survives: {reason}");
            assert!(reason.contains("********"), "{reason}");
        }
    }

    fn api_error(status: u16, body: &str) -> oxidized_alpaca::Error {
        oxidized_alpaca::Error::ApiError {
            status,
            body: body.to_owned(),
        }
    }

    fn shown(checked: &KeyCheck) -> &str {
        match checked {
            KeyCheck::Rejected { reason } => reason.as_str(),
            other => panic!("not rejected: {other:?}"),
        }
    }

    #[test]
    fn a_401_or_403_is_rejected_with_the_body() {
        for status in [401, 403] {
            let checked = classify(&api_error(status, r#"{"message":"forbidden."}"#), "s3cr3t");
            assert_eq!(shown(&checked), r#"{"message":"forbidden."}"#, "{status}");
        }
    }

    /// A refusal body past the bound is neither scanned nor shown, so no
    /// body, however long, holds a check past its deadline in work a timeout
    /// cannot cut short; the reason says only that it was too long.
    #[test]
    fn a_refusal_body_past_the_bound_is_not_shown() {
        let body = format!("bad key s3cr3t {}", "x".repeat(MAX_REFUSAL_BODY_BYTES));
        let checked = classify(&api_error(401, &body), "s3cr3t");
        assert_eq!(
            shown(&checked),
            format!("the refusal's body was longer than {MAX_REFUSAL_BODY_BYTES} bytes")
        );
    }

    #[test]
    fn a_refusal_is_shown_only_redacted() {
        let checked = classify(&api_error(401, "bad key s3cr3t\n"), "s3cr3t");
        assert_eq!(shown(&checked), "bad key ********");
    }

    #[test]
    fn a_429_a_5xx_or_another_status_is_unreachable() {
        for (status, cause) in [
            (429, UnreachableCause::RateLimited),
            (500, UnreachableCause::ProviderError),
            (503, UnreachableCause::ProviderError),
            (404, UnreachableCause::UnexpectedStatus),
        ] {
            assert_eq!(
                classify(&api_error(status, "busy"), "s3cr3t"),
                KeyCheck::Unreachable { cause },
                "{status}"
            );
        }
    }

    #[test]
    fn a_cause_shows_as_one_word() {
        for (cause, word) in [
            (UnreachableCause::Network, "network"),
            (UnreachableCause::RateLimited, "rate_limited"),
            (UnreachableCause::ProviderError, "provider_error"),
            (UnreachableCause::UnexpectedStatus, "unexpected_status"),
            (UnreachableCause::Other, "other"),
        ] {
            assert_eq!(cause.to_string(), word);
        }
    }

    #[tokio::test]
    async fn a_send_error_is_unreachable() {
        let refused = reqwest::Client::new()
            .get("http://127.0.0.1:1/")
            .send()
            .await
            .expect_err("nothing listens on port 1");
        let error = oxidized_alpaca::Error::ReqwestSend(refused.into());
        assert_eq!(
            classify(&error, "s3cr3t"),
            KeyCheck::Unreachable {
                cause: UnreachableCause::Network
            }
        );
    }

    #[test]
    fn a_key_longer_than_any_brokerage_issues_is_never_sent() {
        for (key_id, secret) in [
            ("a".repeat(MAX_KEY_BYTES + 1), "s".to_owned()),
            ("AK1".to_owned(), "s".repeat(MAX_KEY_BYTES + 1)),
        ] {
            let key = AlpacaCredentials {
                key_id,
                secret: Secret::new(secret),
            };
            assert_eq!(unsendable(&key), Some(UnsendableCause::TooLong));
        }
        let longest = AlpacaCredentials {
            key_id: "a".repeat(MAX_KEY_BYTES),
            secret: Secret::new("s".repeat(MAX_KEY_BYTES)),
        };
        assert_eq!(unsendable(&longest), None);
    }

    #[test]
    fn each_cause_reads_as_a_sentence_naming_no_part_of_the_key() {
        assert_eq!(
            UnsendableCause::TooLong.to_string(),
            format!("a key id or secret longer than {MAX_KEY_BYTES} bytes is no brokerage's key")
        );
        let pasted = AlpacaCredentials {
            key_id: "AK1".to_owned(),
            secret: Secret::new("s3cr3t\n".to_owned()),
        };
        assert_eq!(unsendable(&pasted), Some(UnsendableCause::Character));
        for cause in [
            UnsendableCause::TooLong,
            UnsendableCause::Blank,
            UnsendableCause::EdgeWhitespace,
            UnsendableCause::Character,
        ] {
            assert!(!cause.to_string().contains("s3cr3t"));
        }
    }

    #[tokio::test]
    async fn a_key_no_brokerage_issues_is_unsendable_not_rejected() {
        let long = "s".repeat(MAX_KEY_BYTES + 1);
        for (key_id, secret) in [
            ("AK1", "pasted-secret\n"),
            ("AK1", "s\u{e9}cret"),
            ("AK1\r", "secret"),
            ("AK1", long.as_str()),
        ] {
            let key = AlpacaCredentials {
                key_id: key_id.to_owned(),
                secret: Secret::new(secret.to_owned()),
            };
            let checked = check_key(AccountType::Paper, &key).await;
            assert!(
                matches!(checked, KeyCheck::Unsendable { .. }),
                "{key_id:?}: expected unsendable, got {checked:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_decode_error_after_a_success_status_is_accepted() {
        let response = reqwest::Response::from(http::Response::new("not an account"));
        let undecodable = response
            .json::<serde_json::Value>()
            .await
            .expect_err("not json");
        let error = oxidized_alpaca::Error::ReqwestDeserialize(undecodable.into());
        assert_eq!(classify(&error, "s3cr3t"), KeyCheck::Accepted);
    }

    #[test]
    fn a_blank_key_id_or_secret_is_never_sent() {
        // Its secret could not be found in a reply quoting it, since every
        // reading of a reply leaves unseen characters out.
        for (key_id, secret) in [("AK1", "\t\t\t\t"), ("AK1", " \t "), ("\t", "secret")] {
            let key = AlpacaCredentials {
                key_id: key_id.to_owned(),
                secret: Secret::new(secret.to_owned()),
            };
            assert_eq!(unsendable(&key), Some(UnsendableCause::Blank), "{key_id:?}");
        }
    }

    #[test]
    fn a_key_with_a_space_or_tab_at_an_end_is_never_sent() {
        // A header carries the key trimmed and the stream's JSON auth does
        // not, so a check could accept a key the stream then refuses.
        for (key_id, secret) in [
            ("AK1 ", "secret"),
            ("\tAK1", "secret"),
            ("AK1", " secret"),
            ("AK1", "secret\t"),
        ] {
            let key = AlpacaCredentials {
                key_id: key_id.to_owned(),
                secret: Secret::new(secret.to_owned()),
            };
            assert_eq!(
                unsendable(&key),
                Some(UnsendableCause::EdgeWhitespace),
                "{key_id:?}"
            );
        }
        let inner = AlpacaCredentials {
            key_id: "AK1".to_owned(),
            secret: Secret::new("sec ret".to_owned()),
        };
        assert_eq!(unsendable(&inner), None);
    }

    #[test]
    fn a_body_that_quotes_the_secret_is_redacted() {
        assert_eq!(
            redact("bad secret s3cr3t for AK1 (s3cr3t)", "s3cr3t"),
            "bad secret ******** for AK1 (********)"
        );
        assert_eq!(redact("no secret\n here", ""), "no secret here");
    }

    #[tokio::test]
    #[ignore = "hits Alpaca's paper trading host; needs ALPACA_PAPER_API_KEY_ID and ALPACA_PAPER_API_SECRET_KEY"]
    async fn the_paper_keys_are_accepted_and_a_bogus_pair_is_rejected() {
        let paper = AlpacaCredentials::from_env(AccountType::Paper).expect("paper keys set");
        assert_eq!(
            check_key(AccountType::Paper, &paper).await,
            KeyCheck::Accepted
        );
        let bogus = AlpacaCredentials {
            key_id: "PKBOGUSBOGUSBOGUS000".to_owned(),
            secret: Secret::new("bogus-secret-for-the-check".to_owned()),
        };
        match check_key(AccountType::Paper, &bogus).await {
            KeyCheck::Rejected { reason } => {
                assert!(
                    !reason.as_str().contains(bogus.secret.expose()),
                    "{reason:?}"
                );
            }
            other => panic!("expected Rejected, got {other:?}"),
        }
    }
}
