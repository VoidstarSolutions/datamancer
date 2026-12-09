//! Alpaca-backed [`Provider`].
//!
//! Wraps [`oxidized_alpaca`]'s streaming stock client for live trades, quotes,
//! and minute/daily bars, and its REST market-data client for bounded
//! historical fetches. Decoded events are pushed verbatim into the supplied
//! [`MarketEvent`] sink with a placeholder [`Seq`]; the session that asked for
//! them (the pair's authoritative session when live) stamps the final
//! per-`(instrument, kind)` sequence.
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
//! session, so those calls must not each open a socket. This provider lazily
//! spawns a single hub task on the first `start_live`; every subsequent
//! `start_live` returns a [`LiveHandle`] that talks to that hub over a
//! command channel. The hub owns the upstream socket, applies the aggregate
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
//! `ProviderDisconnected` / `ProviderConnected` control pair is broadcast to
//! every active sink so consumers see the gap window in the event stream.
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
//!   from a rejected key, so any connect-time auth refusal counts as
//!   rejected credentials, and parks from a watched source
//!   (<https://github.com/VoidstarSolutions/datamancer/issues/183>).
//! - A subscribe or unsubscribe on a [`LiveHandle`] refused for its
//!   credentials on a live connection parks nothing; the refusal is returned
//!   to that call as unauthenticated. Session teardown logs a refused
//!   unsubscribe or close as a warning.
//! - While parked, a subscribe that opens a new `(instrument, kind)` pair is
//!   refused as unauthenticated.
//! - Any other connect or stream failure is transient: back off and
//!   reconnect. A transient refusal of a subscribe, re-subscribe or
//!   unsubscribe is reported instead (one on a `LiveHandle` call is returned
//!   as a provider error, the hub's re-subscribe is broadcast as a
//!   `ProviderError`) and the stream stays up.
//!
//! A parked or backing-off hub still hears a disable, and a session that
//! closes while the hub is parked or backing off takes its
//! `(instrument, kind)` pair with it rather than leaving it for the next
//! connect.

use async_trait::async_trait;
use datamancer_core::{
    Adjustment, AssetClass, BarInterval, Control, ControlKind, DataNote, Error, EventKind,
    HistoryRequest, Instrument, InstrumentCapabilities, InstrumentEntry, InstrumentMetadata,
    LiveHandle, MarketDataState, MarketEvent, OrderType, Price, Provider, ProviderId, Quantity,
    Result, Seq, Surface, TimeInForce, Timestamp, Trade,
};
use datamancer_core::{Bar, Quote};
use oxidized_alpaca::jiff;
use oxidized_alpaca::{
    AccountType, MarketDataClient, RestFeed, StreamingFeed, TradingClient,
    restful::{
        market_data::TimeFrame,
        market_data::stock::Adjustment as AlpacaAdjustment,
        market_data::stock::bars::StockBarsRequest,
        market_data::stock::quotes::{StockQuote, StockQuotesRequest},
        market_data::stock::trades::StockTradesRequest,
        trading::assets::{Asset, AssetClass as AlpacaAssetClass, Status as AlpacaAssetStatus},
    },
    streaming::{
        StockStreamMessage, StockSubscriptionList, StreamingStockClient,
        messages::stock::{StockBar, StockQuoteEvent, StockTradeEvent},
    },
};
use tokio::sync::mpsc;

use super::alpaca_common::{
    AlpacaStream, AlpacaSymbol, AlpacaUpstream, SymbolLists, alpaca_ts, instrument_from_text,
    to_alpaca_ts,
};
use super::credentials::{AlpacaCredentials, CredentialsSource, PresentCredentials, Resolved};
use super::hub::{Connector, HubSlot, HubSources, SubscriptionSet};
use super::runtime::{SettingsSource, Watched, wall_clock_ts};
use crate::session::ReconnectPolicy;

/// Stable provider identifier for the Alpaca-backed provider.
pub const PROVIDER_ID: &str = "alpaca";

/// Construct an `Instrument` rooted at this provider. An instrument is the
/// provider and its symbol; the asset class is catalog metadata, set on the
/// catalog entry ([`equity_metadata`]).
#[cfg(test)]
fn provider_instrument(symbol: &'static str) -> Instrument {
    Instrument::from_static(ProviderId::from_static(PROVIDER_ID), symbol)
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

/// The catalog entry for one Alpaca `Asset`: the instrument Alpaca's row
/// names, with its metadata, when the asset is eligible
/// ([`asset_metadata`]) and its symbol is well formed.
fn asset_to_entry(asset: &Asset) -> Option<InstrumentEntry> {
    let metadata = asset_metadata(asset)?;
    let instrument = instrument_from_text(PROVIDER_ID, &asset.symbol)?;
    Some(InstrumentEntry::new(instrument, metadata))
}

/// Translate Alpaca's `/v2/assets` rows into the datamancer instrument catalog.
/// Pure function — no client, no I/O — so it can be exercised against canned
/// JSON fixtures without credentials. Eligibility is per [`asset_to_entry`].
fn assets_to_entries(assets: &[Asset]) -> Vec<InstrumentEntry> {
    assets.iter().filter_map(asset_to_entry).collect()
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
    /// Reconnect/retry policy for the live websocket.
    pub reconnect: ReconnectPolicy,
    /// Where this provider's credentials come from. This — not the
    /// `DatamancerBuilder` — is the library's credential-source API (spec
    /// decision 9); the builder consumes providers already constructed.
    pub credentials: CredentialsSource,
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
pub struct AlpacaProvider {
    cfg: AlpacaProviderConfig,
    rest: std::sync::Mutex<RestState>,
    /// The one hub task behind every live session (see the module docs);
    /// spawned lazily on the first `start_live`.
    hub: HubSlot<StockConnector>,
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
        Self {
            hub: HubSlot::new(StockConnector::new(&cfg), hub_sources(&cfg)),
            cfg,
            rest,
        }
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
        Self {
            hub: HubSlot::new(StockConnector::new(&cfg), hub_sources(&cfg)),
            cfg,
            rest,
        }
    }

    /// How many hub tasks this provider has spawned (test observability).
    #[cfg(test)]
    fn hub_spawns(&self) -> usize {
        self.hub.spawns()
    }

    /// Take the hub task out of the provider, dropping the provider's own
    /// command sender: once every handle is gone too, the task exits and the
    /// returned join handle resolves (test observability).
    #[cfg(test)]
    fn take_hub_task(&self) -> Option<tokio::task::JoinHandle<()>> {
        self.hub.take_task()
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
        ProviderId::from_static(PROVIDER_ID)
    }

    fn enabled(&self) -> bool {
        self.cfg.settings.current().is_some()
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

    fn supports(&self, instrument: &Instrument, kind: EventKind, surface: Surface) -> bool {
        if AlpacaSymbol::stock(instrument.symbol()).is_none() {
            return false;
        }
        serves(kind, surface)
    }

    async fn start_live(&self, sink: mpsc::Sender<MarketEvent>) -> Result<Box<dyn LiveHandle>> {
        // Every `start_live` goes through the one slot, so the provider never
        // holds more than one upstream socket.
        Ok(Box::new(self.hub.attach(sink)))
    }

    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<MarketEvent>,
    ) -> Result<()> {
        let Some(symbol) = AlpacaSymbol::stock(request.instrument.symbol()) else {
            return Err(Error::Provider {
                provider: ProviderId::from_static(PROVIDER_ID),
                message: format!("{:?} is not an Alpaca symbol", request.instrument.symbol()),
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
    ) -> Result<Option<MarketEvent>> {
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
                provider: ProviderId::from_static(PROVIDER_ID),
                message: format!("stock_snapshot: {e}"),
            })?;
        Ok(snapshot_to_event(&snap, instrument, kind, wall_clock_ts()))
    }

    async fn list_instruments(&self) -> Result<Vec<InstrumentEntry>> {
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
                provider: ProviderId::from_static(PROVIDER_ID),
                message: format!("list_assets: {e}"),
            })?;
        Ok(assets_to_entries(&assets))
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
                provider: ProviderId::from_static(PROVIDER_ID),
                message: format!("get_asset({}): {e}", symbol.as_str()),
            })?;
        Ok(lookup_metadata(instrument, &asset))
    }
}

// ---------------------------------------------------------------------------
// Hub connector
// ---------------------------------------------------------------------------

/// What the hub reads from `cfg`.
fn hub_sources(cfg: &AlpacaProviderConfig) -> HubSources<AlpacaSettings> {
    HubSources {
        settings: cfg.settings.clone(),
        credentials: cfg.credentials.clone(),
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
    const fn upstream<S: AlpacaStream>(&self, stream: S) -> AlpacaUpstream<S> {
        let state = match self.stream_feed {
            AlpacaStreamFeed::Iex | AlpacaStreamFeed::Sip | AlpacaStreamFeed::Test => {
                MarketDataState::Realtime
            }
            AlpacaStreamFeed::DelayedSip => MarketDataState::Delayed,
        };
        AlpacaUpstream::new(stream, state)
    }
}

impl Connector for StockConnector {
    const PROVIDER_ID: &'static str = PROVIDER_ID;
    type Settings = AlpacaSettings;
    type Upstream = AlpacaUpstream<StreamingStockClient>;

    async fn connect(
        &self,
        settings: &AlpacaSettings,
        credentials: PresentCredentials,
    ) -> std::result::Result<AlpacaUpstream<StreamingStockClient>, oxidized_alpaca::Error> {
        let feed = streaming_feed(self.stream_feed);
        // Every path connects through `new_with_credentials` so the account
        // type it sees is `STREAM_ACCOUNT_TYPE` (the production data host);
        // the configured account type only picks which env pair `Env` reads.
        tracing::info!(
            provider = PROVIDER_ID,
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

    async fn next_events(
        &mut self,
    ) -> std::result::Result<Vec<MarketEvent>, oxidized_alpaca::Error> {
        self.next_message().await.map(translate_stock_message)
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

    fn insert(&mut self, instrument: &Instrument, kind: EventKind) {
        stock_symbol_lists(self).insert(instrument, kind);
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
// Translation: oxidized_alpaca -> MarketEvent
// ---------------------------------------------------------------------------

/// Translate one stock streaming message into 0..N `MarketEvent`s.
///
/// Public-in-crate so the unit tests at `tests/alpaca_translation.rs` can
/// exercise the boundary directly without spinning up the streaming task.
pub(crate) fn translate_stock_message(msg: StockStreamMessage) -> Vec<MarketEvent> {
    let rx = wall_clock_ts();
    match msg {
        // A message whose symbol is refused translates to nothing.
        StockStreamMessage::Trade(t) => translate_trade(&t, rx)
            .map(MarketEvent::Trade)
            .into_iter()
            .collect(),
        StockStreamMessage::Quote(q) => translate_quote(&q, rx)
            .map(MarketEvent::Quote)
            .into_iter()
            .collect(),
        StockStreamMessage::Bar(b) | StockStreamMessage::UpdatedBar(b) => {
            translate_bar(&b, BarInterval::OneMinute, rx)
                .map(MarketEvent::Bar)
                .into_iter()
                .collect()
        }
        StockStreamMessage::DailyBar(b) => translate_bar(&b, BarInterval::OneDay, rx)
            .map(MarketEvent::Bar)
            .into_iter()
            .collect(),
        StockStreamMessage::Error(err) => vec![MarketEvent::Control(Control {
            source_ts: rx,
            rx_ts: rx,
            seq: Seq(0),
            kind: ControlKind::fanout_error(
                ProviderId::from_static(PROVIDER_ID),
                format!("{:?}: {}", err.code, err.message),
            ),
        })],
        // Control envelopes, subscription confirmations, and the auxiliary
        // stock variants are not part of the canonical event surface.
        _ => Vec::new(),
    }
}

fn translate_trade(t: &StockTradeEvent, rx: Timestamp) -> Option<Trade> {
    Some(Trade {
        instrument: instrument_from_text(PROVIDER_ID, &t.symbol)?,
        source_ts: alpaca_ts(t.timestamp),
        rx_ts: rx,
        seq: Seq(0),
        price: Price::from_f64_round(t.price),
        size: Quantity::from_f64_round(t.size),
    })
}

fn translate_quote(q: &StockQuoteEvent, rx: Timestamp) -> Option<Quote> {
    Some(Quote {
        instrument: instrument_from_text(PROVIDER_ID, &q.symbol)?,
        source_ts: alpaca_ts(q.timestamp),
        rx_ts: rx,
        seq: Seq(0),
        bid: Price::from_f64_round(q.bid_price),
        bid_size: Quantity::from_f64_round(q.bid_size),
        ask: Price::from_f64_round(q.ask_price),
        ask_size: Quantity::from_f64_round(q.ask_size),
    })
}

/// Map a historical REST quote onto the canonical [`Quote`], mirroring
/// [`translate_quote`]'s live mapping field for field so a backfilled quote is
/// indistinguishable from a streamed one. The REST payload is keyed by the
/// request path and carries no symbol, so `instrument` is supplied by the
/// caller. `seq` is a placeholder; the authoritative controller re-stamps on
/// delivery.
fn rest_quote_to_quote(q: &StockQuote, instrument: &Instrument, rx: Timestamp) -> Quote {
    Quote {
        instrument: instrument.clone(),
        source_ts: alpaca_ts(q.timestamp),
        rx_ts: rx,
        seq: Seq(0),
        bid: Price::from_f64_round(q.bid_price),
        bid_size: Quantity::from_units(u64::from(q.bid_size)),
        ask: Price::from_f64_round(q.ask_price),
        ask_size: Quantity::from_units(u64::from(q.ask_size)),
    }
}

fn translate_bar(b: &StockBar, interval: BarInterval, rx: Timestamp) -> Option<Bar> {
    Some(Bar {
        instrument: instrument_from_text(PROVIDER_ID, &b.symbol)?,
        interval,
        source_ts: alpaca_ts(b.timestamp),
        rx_ts: rx,
        seq: Seq(0),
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

/// Map a stock snapshot onto the canonical event for `kind`, or `None` when the
/// snapshot lacks that datum (or the bar interval has no snapshot field). `seq`
/// is a placeholder; the authoritative controller re-stamps on delivery.
fn snapshot_to_event(
    snap: &oxidized_alpaca::restful::market_data::stock::snapshots::StockSnapshot,
    instrument: &Instrument,
    kind: EventKind,
    rx: Timestamp,
) -> Option<MarketEvent> {
    match kind {
        EventKind::Trade => snap.latest_trade.as_ref().map(|t| {
            MarketEvent::Trade(Trade {
                instrument: instrument.clone(),
                source_ts: alpaca_ts(t.timestamp),
                rx_ts: rx,
                seq: Seq(0),
                price: Price::from_f64_round(t.price),
                size: Quantity::from_units(u64::from(t.size)),
            })
        }),
        EventKind::Quote => snap.latest_quote.as_ref().map(|q| {
            MarketEvent::Quote(Quote {
                instrument: instrument.clone(),
                source_ts: alpaca_ts(q.timestamp),
                rx_ts: rx,
                seq: Seq(0),
                bid: Price::from_f64_round(q.bid_price),
                bid_size: Quantity::from_units(u64::from(q.bid_size)),
                ask: Price::from_f64_round(q.ask_price),
                ask_size: Quantity::from_units(u64::from(q.ask_size)),
            })
        }),
        EventKind::Bar(interval) => {
            let bar = match interval {
                BarInterval::OneMinute => snap.minute_bar.as_ref(),
                BarInterval::OneDay => snap.daily_bar.as_ref(),
                _ => None,
            }?;
            Some(MarketEvent::Bar(Bar {
                instrument: instrument.clone(),
                interval,
                source_ts: alpaca_ts(bar.time),
                rx_ts: rx,
                seq: Seq(0),
                open: Price::from_f64_round(bar.open),
                high: Price::from_f64_round(bar.high),
                low: Price::from_f64_round(bar.low),
                close: Price::from_f64_round(bar.close),
                volume: Quantity::from_units(bar.volume),
            }))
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
    sink: mpsc::Sender<MarketEvent>,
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
                    provider: ProviderId::from_static(PROVIDER_ID),
                    message: format!("stock_trades: {e}"),
                })?;
            for t in trades {
                let trade = Trade {
                    instrument: request.instrument.clone(),
                    source_ts: alpaca_ts(t.timestamp),
                    rx_ts: rx,
                    seq: Seq(0),
                    price: Price::from_f64_round(t.price),
                    size: Quantity::from_units(u64::from(t.size)),
                };
                if sink.send(MarketEvent::Trade(trade)).await.is_err() {
                    return Ok(());
                }
            }
        }
        EventKind::Quote => {
            let quotes = quotes_request(rest, symbol, from, to, feed)
                .execute()
                .await
                .map_err(|e| Error::Provider {
                    provider: ProviderId::from_static(PROVIDER_ID),
                    message: format!("stock_quotes: {e}"),
                })?;
            for q in &quotes {
                let quote = rest_quote_to_quote(q, &request.instrument, rx);
                if sink.send(MarketEvent::Quote(quote)).await.is_err() {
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
                provider: ProviderId::from_static(PROVIDER_ID),
                message: format!("stock_bars: {e}"),
            })?;
            for b in bars {
                let bar = Bar {
                    instrument: request.instrument.clone(),
                    interval,
                    source_ts: alpaca_ts(b.time),
                    rx_ts: rx,
                    seq: Seq(0),
                    open: Price::from_f64_round(b.open),
                    high: Price::from_f64_round(b.high),
                    low: Price::from_f64_round(b.low),
                    close: Price::from_f64_round(b.close),
                    volume: Quantity::from_units(b.volume),
                };
                if sink.send(MarketEvent::Bar(bar)).await.is_err() {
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
    use crate::providers::alpaca_common::tests::{
        check_applied_sets_report, check_unshaped_live_symbols_refused,
    };
    use crate::providers::hub::tests::{fanout_ids, two_routes};
    use crate::providers::hub::{Classify, StreamFailure, dispatch_event};
    use datamancer_core::ErrorOrigin;
    use oxidized_alpaca::streaming::StreamErrorCode;
    use std::time::Duration;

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
            Some(MarketEvent::Trade(_))
        ));
        assert!(matches!(
            snapshot_to_event(&snap, &inst, EventKind::Quote, rx),
            Some(MarketEvent::Quote(_))
        ));
        assert!(matches!(
            snapshot_to_event(&snap, &inst, EventKind::Bar(BarInterval::OneMinute), rx),
            Some(MarketEvent::Bar(_))
        ));
        assert!(matches!(
            snapshot_to_event(&snap, &inst, EventKind::Bar(BarInterval::OneDay), rx),
            Some(MarketEvent::Bar(_))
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
        let events = translate_stock_message(msg);
        assert_eq!(events.len(), 1);
        match &events[0] {
            MarketEvent::Trade(t) => {
                assert_eq!(t.instrument.symbol(), "AAPL");
                assert_eq!(t.size, Quantity::from_units(100));
                assert_eq!(t.price, Price::from_f64_round(150.10));
                assert_eq!(t.source_ts.0, 1_704_209_400_123_456_789);
            }
            other => panic!("expected Trade, got {other:?}"),
        }
    }

    #[test]
    fn translates_quote_message() {
        let json = r#"{"T":"q","S":"MSFT","ax":"V","ap":420.10,"as":3,"bx":"V","bp":420.05,"bs":2,"c":["R"],"t":"2024-01-02T15:30:00Z","z":"C"}"#;
        let msg: StockStreamMessage = serde_json::from_str(json).unwrap();
        let events = translate_stock_message(msg);
        assert_eq!(events.len(), 1);
        match &events[0] {
            MarketEvent::Quote(q) => {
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

        let q = rest_quote_to_quote(&rest, &instrument, rx);

        assert_eq!(q.instrument, instrument);
        assert_eq!(q.bid, Price::from_f64_round(420.05));
        assert_eq!(q.ask, Price::from_f64_round(420.10));
        assert_eq!(q.bid_size, Quantity::from_units(2));
        assert_eq!(q.ask_size, Quantity::from_units(3));
        assert_eq!(q.rx_ts, rx);
        // Placeholder; the authoritative controller re-stamps on delivery.
        assert_eq!(q.seq, Seq(0));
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

        let from_rest = rest_quote_to_quote(&rest, &provider_instrument("MSFT"), rx);
        let from_live = translate_quote(&live, rx).unwrap();

        assert_eq!(from_rest, from_live);
    }

    #[test]
    fn translates_minute_bar() {
        let json = r#"{"T":"b","S":"AAPL","o":150.0,"h":151.0,"l":149.5,"c":150.5,"v":12345,"vw":150.25,"n":42,"t":"2024-01-02T15:30:00Z"}"#;
        let msg: StockStreamMessage = serde_json::from_str(json).unwrap();
        let events = translate_stock_message(msg);
        assert_eq!(events.len(), 1);
        match &events[0] {
            MarketEvent::Bar(b) => {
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
        let events = translate_stock_message(msg);
        match &events[0] {
            MarketEvent::Bar(b) => assert_eq!(b.interval, BarInterval::OneDay),
            other => panic!("expected Bar, got {other:?}"),
        }
    }

    #[test]
    fn translates_error_to_provider_error_control() {
        let json = r#"{"T":"error","code":400,"msg":"invalid"}"#;
        let msg: StockStreamMessage = serde_json::from_str(json).unwrap();
        let events = translate_stock_message(msg);
        assert_eq!(events.len(), 1);
        match &events[0] {
            MarketEvent::Control(Control {
                kind:
                    ControlKind::ProviderError {
                        provider,
                        message,
                        origin: ErrorOrigin::Fanout(_),
                        ..
                    },
                ..
            }) => {
                assert_eq!(provider.as_str(), PROVIDER_ID);
                assert!(message.contains("invalid"), "msg={message:?}");
            }
            other => panic!("expected ProviderError control, got {other:?}"),
        }
    }

    /// A pair inserted lands in the list for its kind, once however often it
    /// is inserted.
    #[test]
    fn subscription_list_insert() {
        let mut list = StockSubscriptionList::new();
        let aapl = provider_instrument("AAPL");
        SubscriptionSet::insert(&mut list, &aapl, EventKind::Trade);
        SubscriptionSet::insert(&mut list, &aapl, EventKind::Trade);
        SubscriptionSet::insert(&mut list, &aapl, EventKind::Bar(BarInterval::OneMinute));
        assert_eq!(list.trades.as_deref(), Some(&["AAPL".to_string()][..]));
        assert_eq!(list.bars.as_deref(), Some(&["AAPL".to_string()][..]));
        assert!(list.quotes.is_none());
    }

    #[test]
    fn stock_set_is_empty_until_a_pair_is_inserted() {
        let mut set = <StockSubscriptionList as SubscriptionSet>::empty();
        assert!(SubscriptionSet::is_empty(&set));
        set.insert(&provider_instrument("AAPL"), EventKind::Trade);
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
        assert!(matches!(err, Error::ProviderDisabled { .. }), "{err:?}");
        let err = p
            .list_instruments()
            .await
            .expect_err("a disabled provider has no REST client");
        assert!(matches!(err, Error::ProviderDisabled { .. }), "{err:?}");
        // `start_live` already returns `Box<dyn LiveHandle>`; `close` takes
        // `self: Box<Self>`, so call it directly on the box.
        handle.close().await.expect("close while parked");
    }

    /// See [`check_unshaped_live_symbols_refused`].
    #[tokio::test]
    async fn a_live_subscription_to_a_symbol_that_is_not_alpaca_shaped_is_refused() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            credentials: CredentialsSource::Watch(rx),
            ..Default::default()
        });
        check_unshaped_live_symbols_refused(std::sync::Arc::new(p), PROVIDER_ID).await;
    }

    #[tokio::test]
    async fn missing_rest_credentials_are_unauthenticated() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            credentials: CredentialsSource::Watch(rx),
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
            credentials: CredentialsSource::Watch(rx),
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
                matches!(&err, Error::Provider { message, .. } if message.contains("not an Alpaca symbol")),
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
            credentials: CredentialsSource::Watch(creds_rx),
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
    fn a_listing_row_with_a_malformed_symbol_is_skipped_and_the_rest_listed() {
        let json = format!(
            "[{},{},{}]",
            r#"            {
                "id":"1","class":"us_equity","exchange":"NASDAQ","symbol":"AAPL",
                "name":"n","status":"active","tradable":true,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":true,"attributes":[]
            }"#,
            r#"            {
                "id":"2","class":"us_equity","exchange":"NASDAQ","symbol":"MSFT ",
                "name":"n","status":"active","tradable":true,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":true,"attributes":[]
            }"#,
            r#"            {
                "id":"3","class":"us_equity","exchange":"NASDAQ","symbol":"SPY",
                "name":"n","status":"active","tradable":true,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":true,"attributes":[]
            }"#,
        );
        let assets: Vec<Asset> = serde_json::from_str(&json).expect("parse fixture");
        let symbols: Vec<String> = assets_to_entries(&assets)
            .iter()
            .map(|e| e.instrument.symbol().to_owned())
            .collect();
        assert_eq!(symbols, vec!["AAPL", "SPY"]);
        assert!(
            asset_metadata(&assets[1]).is_some(),
            "eligibility does not read the symbol"
        );
    }

    #[test]
    fn a_feed_message_with_a_malformed_symbol_is_skipped() {
        for json in [
            r#"{"T":"t","S":"MSFT ","i":1,"x":"V","p":1.0,"s":1,"c":["@"],"t":"2024-01-02T15:30:00Z","z":"C"}"#,
            r#"{"T":"q","S":"MSFT ","ax":"V","ap":1.0,"as":1,"bx":"V","bp":1.0,"bs":1,"c":["R"],"t":"2024-01-02T15:30:00Z","z":"C"}"#,
            r#"{"T":"b","S":"MSFT ","o":1.0,"h":1.0,"l":1.0,"c":1.0,"v":1,"t":"2024-01-02T15:30:00Z","n":1,"vw":1.0}"#,
        ] {
            let msg: StockStreamMessage = serde_json::from_str(json).expect(json);
            assert!(translate_stock_message(msg).is_empty(), "{json}");
        }
    }

    #[test]
    fn assets_to_entries_filters_and_maps() {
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
        let entries = assets_to_entries(&assets);
        // AAPL and SPY pass; GE filtered (not tradable); option skipped.
        let symbols: Vec<&str> = entries.iter().map(|e| e.instrument.symbol()).collect();
        assert_eq!(symbols, vec!["AAPL", "SPY"]);
        for e in &entries {
            assert_eq!(e.instrument.provider().as_str(), PROVIDER_ID);
            assert_eq!(e.metadata.asset_class, Some(AssetClass::Equity));
        }
    }

    #[test]
    fn assets_to_entries_maps_fractional_flag_and_policy() {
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
        let entries = assets_to_entries(&assets);
        let frac = entries
            .iter()
            .find(|e| e.instrument.symbol() == "AAPL")
            .unwrap();
        let caps = frac.metadata.capabilities.as_ref().unwrap();
        assert_eq!(caps.fractionable, Some(true));
        assert_eq!(caps.supports_notional_orders, Some(true));
        assert_eq!(
            caps.allowed_order_types.as_deref(),
            Some(&FRACTIONAL_ORDER_TYPES[..])
        );
        assert_eq!(caps.allowed_tif.as_deref(), Some(&[TimeInForce::Day][..]));
        assert!(caps.min_qty.is_none()); // not advertised

        let non_frac = entries
            .iter()
            .find(|e| e.instrument.symbol() == "GE")
            .unwrap();
        let non_frac_caps = non_frac.metadata.capabilities.as_ref().unwrap();
        assert_eq!(non_frac_caps.fractionable, Some(false));
        // Non-fractionable: no notional support, and the fractional-only
        // order-type/TIF vocabulary is left unset (unknown, not asserted).
        assert_eq!(non_frac_caps.supports_notional_orders, Some(false));
        assert!(non_frac_caps.allowed_order_types.is_none());
        assert!(non_frac_caps.allowed_tif.is_none());
    }

    #[test]
    fn asset_to_entry_rejects_ineligible_assets() {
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
        assert!(asset_to_entry(&assets[0]).is_none(), "crypto rejected");
        assert!(asset_to_entry(&assets[1]).is_none(), "option rejected");
        assert!(
            asset_to_entry(&assets[2]).is_none(),
            "non-tradable rejected"
        );
        let ok = asset_to_entry(&assets[3]).expect("eligible equity");
        assert_eq!(ok.instrument.symbol(), "AAPL");
        assert_eq!(ok.metadata.asset_class, Some(AssetClass::Equity));
    }

    /// Two live sessions on one provider share one hub (and so one socket):
    /// the second `start_live` spawns nothing, both handles are served by the
    /// same task, and the task exits once the provider's sender and every
    /// handle are gone. Parked (disabled) so no socket is opened.
    #[tokio::test]
    async fn two_start_live_calls_share_one_hub() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaProvider::new(AlpacaProviderConfig {
            settings: SettingsSource::Watch(rx),
            ..Default::default()
        });
        let (sink_a, _events_a) = mpsc::channel(8);
        let (sink_b, _events_b) = mpsc::channel(8);
        let a = p.start_live(sink_a).await.expect("start_live a");
        let b = p.start_live(sink_b).await.expect("start_live b");
        assert_eq!(p.hub_spawns(), 1, "one hub for two sessions");

        for (handle, symbol) in [(&a, "AAPL"), (&b, "SPY")] {
            let err = handle
                .subscribe(provider_instrument(symbol), EventKind::Trade)
                .await
                .expect_err("parked hub fails subscribes fast");
            assert!(matches!(err, Error::ProviderDisabled { .. }), "{err:?}");
        }

        let task = p.take_hub_task().expect("the hub was spawned");
        a.close().await.expect("close a");
        b.close().await.expect("close b");
        // Provider sender and both handles gone: the command channel closes
        // and the parked hub exits.
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("hub exits once nothing can command it")
            .expect("hub task did not panic");
    }

    #[tokio::test]
    async fn every_copy_of_a_stream_error_shares_one_distinct_id() {
        let (routes, mut a_rx, mut b_rx) = two_routes();
        for _ in 0..2 {
            let msg: StockStreamMessage =
                serde_json::from_str(r#"{"T":"error","code":400,"msg":"invalid"}"#).unwrap();
            for ev in translate_stock_message(msg) {
                dispatch_event(&routes, ev).await;
            }
        }
        let a = fanout_ids(&mut a_rx);
        assert_eq!(a, fanout_ids(&mut b_rx));
        assert_eq!(a.len(), 2);
        assert_ne!(a[0], a[1]);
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
    /// transient. The payload-less connect-time `StreamingAuth` is a
    /// rejected credential too (see the classifier's docs for the upstream
    /// limitation).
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
            StreamFailure::Unauthenticated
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

    /// `supports` promises history only for a symbol `fetch_history` serves:
    /// a symbol that is not an Alpaca stock symbol, a crypto pair among
    /// them, is refused on both surfaces.
    #[tokio::test]
    async fn history_support_matches_fetch_history_for_a_symbol_that_is_not_a_stock_symbol() {
        let p = AlpacaProvider::new(AlpacaProviderConfig::default());
        for symbol in ["../account", "A B", "BTC/USD"] {
            let instrument = provider_instrument(symbol);
            for surface in [Surface::Live, Surface::History] {
                assert!(
                    !p.supports(&instrument, EventKind::Trade, surface),
                    "{symbol}: {surface} promised"
                );
            }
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
                matches!(served, Err(Error::Provider { .. })),
                "{symbol}: {served:?}"
            );
        }
    }
}
