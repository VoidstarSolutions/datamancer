//! Alpaca-backed crypto [`Provider`].
//!
//! Wraps [`oxidized_alpaca`]'s [`StreamingCryptoClient`] for live crypto
//! trades, quotes, and minute/daily bars. Symbols use Alpaca's pair format,
//! e.g. `BTC/USD`. Historical fetch is not implemented — Alpaca exposes
//! crypto history through a separate REST surface and this provider focuses
//! on the streaming side.
//!
//! # Single shared connection
//!
//! Alpaca's crypto websocket allows only one concurrent connection per
//! key pair. Calling [`Provider::start_live`] multiple times on the
//! same provider therefore must not open multiple sockets. Each
//! `start_live` returns a [`LiveHandle`] that talks to one shared hub task
//! via a command channel; the hub is spawned lazily, by the first subscribe
//! to a crypto pair, so a subscribe the provider refuses opens no socket.
//! The hub maintains the upstream socket, applies the aggregate
//! subscription set to it, and routes incoming events to the correct
//! per-session sink based on `(instrument, kind)`.
//!
//! The session-registry rule (at most one live session per pair) makes the
//! routing unambiguous: each `(instrument, kind)` key maps to exactly one
//! sink at any time. As for [the stock provider](super::alpaca), a hub task
//! that ends closes the sinks of its subscribed sessions, unless the caller
//! kept a clone of the sender it handed to `start_live`.
//!
//! # Reconnect
//!
//! The crypto stream runs on the same hub code as the stock stream, so it
//! reconnects, parks and backs off exactly as
//! the stock provider does ([reconnect](super::alpaca#reconnect),
//! [rejected credentials](super::alpaca#rejected-credentials)), under the
//! configured [`ReconnectPolicy`]. Which of its failures are rejected
//! credentials and which are transient is the `Classify` impl's to say, in
//! `alpaca_common`.

use std::sync::Arc;

use async_trait::async_trait;
use datamancer_core::{
    AssetClass, BarInterval, Error, EventKind, HistoryRequest, Instrument, InstrumentCapabilities,
    InstrumentMetadata, LiveHandle, MarketDataState, OrderType, Price, Provider, ProviderBar,
    ProviderData, ProviderEvent, ProviderId, ProviderQuote, ProviderTrade, Quantity, Result,
    StartError, Surface, TimeInForce, Timestamp,
};
use oxidized_alpaca::{
    AccountType, CryptoFeed, MarketDataClient, TradingClient,
    restful::market_data::crypto::{CryptoBar, CryptoQuote, CryptoSnapshot, CryptoTrade},
    restful::trading::assets::{
        Asset, AssetClass as AlpacaAssetClass, Status as AlpacaAssetStatus,
    },
    streaming::{
        CryptoStreamMessage, CryptoSubscriptionList, StreamingCryptoClient,
        messages::crypto::{CryptoBarEvent, CryptoQuoteEvent, CryptoTradeEvent},
    },
};
use tokio::sync::mpsc;

use super::alpaca_common::{
    AlpacaInstrument, AlpacaStream, AlpacaSymbol, AlpacaUpstream, Feed, ShapedHandle, StreamedKind,
    SymbolCache, SymbolLists, alpaca_event_ts, venue_error,
};
use super::credentials::{
    AlpacaCredentials, CredentialsSource, KeyStanding, PresentCredentials, Resolved,
};
use super::hub::{Connector, HubSlot, HubSources, SubscriptionSet, UpstreamEvent, hub_slot};
use super::runtime::{SettingsSource, Watched, wall_clock_ts};
use crate::session::ReconnectPolicy;

/// Stable provider identifier for the Alpaca crypto provider.
pub const PROVIDER_ID: ProviderId = ProviderId::from_static("alpaca-crypto");

/// Construct an `Instrument` rooted at this provider. Every instrument of
/// this provider is a crypto pair; its catalog entry carries
/// [`AssetClass::Crypto`] ([`crypto_metadata`]).
#[cfg(test)]
fn provider_instrument(symbol: &'static str) -> Instrument {
    Instrument::from_static(PROVIDER_ID, symbol)
}

// Crypto order policy is NOT the equity fractional policy: Alpaca crypto
// accepts market/limit/stop-limit (no plain stop) with GTC/IOC time-in-force
// (no day/opg/cls). Verified against https://docs.alpaca.markets/docs/crypto-orders.
const CRYPTO_ORDER_TYPES: [OrderType; 3] =
    [OrderType::Market, OrderType::Limit, OrderType::StopLimit];
const CRYPTO_TIF: [TimeInForce; 2] = [TimeInForce::Gtc, TimeInForce::Ioc];

/// Build capabilities for one Alpaca crypto `Asset`. Order types and
/// time-in-force follow crypto's own policy (see
/// [`CRYPTO_ORDER_TYPES`]/[`CRYPTO_TIF`]), which differs from equities. As on
/// the equity side, notional and the fractional `allowed_*` vocabulary only
/// apply to fractional orders, so they are gated on `fractionable` — crypto
/// rows report it trivially true, so in practice this is always populated, but
/// the gate keeps the contract honest if Alpaca ever reports otherwise.
fn crypto_capabilities(asset: &Asset) -> InstrumentCapabilities {
    let mut caps = InstrumentCapabilities::default();
    caps.fractionable = Some(asset.fractionable);
    caps.supports_notional_orders = Some(asset.fractionable);
    if asset.fractionable {
        caps.allowed_order_types = Some(CRYPTO_ORDER_TYPES.to_vec());
        caps.allowed_tif = Some(CRYPTO_TIF.to_vec());
    }
    // Sizing increments (min_qty/qty_increment/price_increment/min_notional)
    // stay None: oxidized_alpaca 0.0.10 Asset carries no sizing fields.
    caps
}

/// What this provider knows about one Alpaca crypto `Asset`:
/// [`AssetClass::Crypto`] as its catalog metadata, plus its capabilities.
/// Shared by bulk listing and the on-demand `capabilities` lookup so both
/// carry the same class.
fn crypto_metadata(asset: &Asset) -> InstrumentMetadata {
    InstrumentMetadata::default()
        .with_asset_class(AssetClass::Crypto)
        .with_capabilities(crypto_capabilities(asset))
}

/// What this provider knows about one Alpaca `Asset` **iff** it is eligible for this
/// crypto provider: tradable and [`AlpacaAssetClass::Crypto`]. Non-tradable
/// rows and non-crypto classes map to `None`, so neither bulk listing nor the
/// on-demand `capabilities` lookup ever stamps an ineligible asset as an
/// authoritative crypto instrument. (Alpaca's `Crypto` request-side filter
/// should already exclude these, but the guard is cheap and defends against
/// API drift — and the `capabilities` path has no such request-side filter.)
fn asset_metadata(asset: &Asset) -> Option<InstrumentMetadata> {
    (asset.tradable && matches!(asset.class, AlpacaAssetClass::Crypto))
        .then(|| crypto_metadata(asset))
}

/// What the on-demand `capabilities` lookup answers for `instrument` from
/// the `asset` Alpaca returned for it: the asset's metadata when it is
/// eligible ([`asset_metadata`]) and its symbol is the asked instrument's
/// symbol exactly; otherwise `None`, not found.
///
/// Alpaca's `get_asset` resolves a symbol or an asset id, so an instrument
/// whose symbol is an asset id gets another symbol's asset back. The symbol
/// compared is Alpaca's own listed spelling (`BTC/USD`; `BTCUSD` is not it).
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

/// Translate Alpaca's `/v2/assets` crypto rows into listing rows.
/// Pure function — no client, no I/O — so it can be exercised against canned
/// JSON fixtures without credentials. Eligibility is per [`asset_to_row`].
fn assets_to_rows(assets: &[Asset]) -> Vec<(String, InstrumentMetadata)> {
    assets.iter().filter_map(asset_to_row).collect()
}

/// Which Alpaca crypto venue to stream from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AlpacaCryptoVenue {
    /// Alpaca's aggregated US crypto feed.
    Us,
    /// Kraken-backed US feed.
    UsKraken,
    /// Kraken-backed EU feed.
    EuKraken,
}

/// Map a crypto venue onto the market-data snapshot API's location
/// parameter (distinct from the streaming `CryptoFeed` enum used for the
/// live websocket).
fn venue_location(
    venue: AlpacaCryptoVenue,
) -> oxidized_alpaca::restful::market_data::crypto::CryptoLocation {
    use oxidized_alpaca::restful::market_data::crypto::CryptoLocation;
    match venue {
        AlpacaCryptoVenue::Us => CryptoLocation::Us,
        AlpacaCryptoVenue::UsKraken => CryptoLocation::Us1,
        AlpacaCryptoVenue::EuKraken => CryptoLocation::Eu1,
    }
}

/// Runtime settings for [`AlpacaCryptoProvider`] — the hot-reconfigurable
/// subset of its configuration, delivered through a [`SettingsSource`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlpacaCryptoSettings {
    /// Paper or live account; selects which key pair is loaded from
    /// the environment by `oxidized_alpaca`.
    pub account_type: AccountType,
    /// Which crypto venue to connect to.
    pub venue: AlpacaCryptoVenue,
}

/// Configuration for [`AlpacaCryptoProvider`].
#[derive(Clone, Debug)]
pub struct AlpacaCryptoProviderConfig {
    /// Runtime settings source. `Static` (the default) is always enabled;
    /// `Watch` is the daemon's enable/disable + hot-settings seam (`None` =
    /// disabled: the hub task parks and REST calls fail unavailable).
    pub settings: SettingsSource<AlpacaCryptoSettings>,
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

impl Default for AlpacaCryptoProviderConfig {
    fn default() -> Self {
        Self {
            settings: SettingsSource::Static(AlpacaCryptoSettings {
                account_type: AccountType::Paper,
                venue: AlpacaCryptoVenue::Us,
            }),
            reconnect: ReconnectPolicy::default(),
            credentials: CredentialsSource::Env,
        }
    }
}

/// The crypto provider's REST surface, rebuilt whenever the credential or
/// settings source changes (watch bump) — cheap relative to REST call
/// frequency, and `has_changed` makes the common path a no-op. One
/// `std::sync::Mutex` (never held across an await) guards the
/// check-and-rebuild.
struct RestState {
    /// Trading API client, used for the reference-data surface (crypto
    /// asset catalog). `None` when disabled or without credentials.
    trading: Option<TradingClient>,
    /// Market-data API client, used for the snapshot/latest surface. `None`
    /// when disabled or without credentials.
    market_data: Option<MarketDataClient>,
    /// Whether the settings read the clients were built from found the
    /// provider enabled.
    enabled: bool,
    /// The credentials watch; a change on it is a rebuild trigger.
    cred_rx: Watched<Option<AlpacaCredentials>>,
    /// The settings watch; a change on it is a rebuild trigger.
    settings_rx: Watched<Option<AlpacaCryptoSettings>>,
}

impl RestState {
    /// Rebuild both clients from one settings read.
    fn rebuild(&mut self, cfg: &AlpacaCryptoProviderConfig) {
        let Some(settings) = cfg.settings.current() else {
            self.trading = None;
            self.market_data = None;
            self.enabled = false;
            return;
        };
        (self.trading, self.market_data) = match cfg.credentials.current() {
            Resolved::Env => (
                TradingClient::new(settings.account_type).ok(),
                MarketDataClient::new(settings.account_type).ok(),
            ),
            Resolved::Creds(c) => {
                let key = c.to_api_key();
                (
                    TradingClient::new_with_credentials(settings.account_type, key.clone()).ok(),
                    MarketDataClient::new_with_credentials(settings.account_type, key).ok(),
                )
            }
            Resolved::Missing => (None, None),
        };
        self.enabled = true;
    }

    /// The trading client, or the refusal this state decides.
    fn trading(&self) -> Result<TradingClient> {
        self.trading
            .clone()
            .ok_or_else(|| super::runtime::no_rest_client(PROVIDER_ID, self.enabled))
    }

    /// The market-data client, or the refusal this state decides.
    fn market_data(&self) -> Result<MarketDataClient> {
        self.market_data
            .clone()
            .ok_or_else(|| super::runtime::no_rest_client(PROVIDER_ID, self.enabled))
    }
}

/// Alpaca-backed crypto [`Provider`].
///
/// A time Alpaca's client cannot parse loses events as it does for
/// [the stock provider](super::alpaca::AlpacaProvider).
pub struct AlpacaCryptoProvider {
    cfg: AlpacaCryptoProviderConfig,
    /// The one hub task behind every live session (see the module docs);
    /// spawned lazily by the first well-shaped subscribe.
    hub: Arc<HubSlot>,
    rest: std::sync::Mutex<RestState>,
    /// Whether the hub's key stands rejected, as the hub judges it.
    standing: KeyStanding,
}

impl AlpacaCryptoProvider {
    #[must_use]
    pub fn new(cfg: AlpacaCryptoProviderConfig) -> Self {
        // Ordering invariant — receiver before build: a rotation after
        // capture triggers rebuild; before capture is included in the build.
        // (Capturing after building would mark an in-between rotation seen
        // while the cached client is stale.) Applies to both the
        // credentials and the settings receiver.
        let cred_rx = cfg.credentials.read().into_watch();
        let settings_rx = cfg.settings.read().into_watch();
        let mut state = RestState {
            trading: None,
            market_data: None,
            enabled: false,
            cred_rx,
            settings_rx,
        };
        state.rebuild(&cfg);
        let rest = std::sync::Mutex::new(state);
        let standing = KeyStanding::default();
        Self {
            hub: hub_slot(
                CryptoConnector,
                HubSources {
                    settings: cfg.settings.clone(),
                    credentials: cfg.credentials.clone(),
                    standing: standing.clone(),
                    reconnect: cfg.reconnect,
                },
            ),
            cfg,
            rest,
            standing,
        }
    }

    /// Lock the REST state, rebuilding **both** clients first if the credential
    /// or settings source changed since the last check. Returns the locked guard
    /// so the caller can clone out the one field it needs; cloning out of the
    /// mutex keeps the guard from crossing an await (each client is a cheaply
    /// cloneable handle). Both clients are rebuilt together off the same `changed`
    /// detection so they stay in lockstep on a credential/settings watch bump.
    fn refresh_rest(&self) -> std::sync::MutexGuard<'_, RestState> {
        let mut state = self.rest.lock().expect("REST client state poisoned");
        let changed = state.cred_rx.take_change() | state.settings_rx.take_change();
        if changed {
            state.rebuild(&self.cfg);
        }
        state
    }
}

#[async_trait]
impl Provider for AlpacaCryptoProvider {
    fn id(&self) -> ProviderId {
        PROVIDER_ID
    }

    fn enabled(&self) -> bool {
        self.cfg.settings.current().is_some()
    }

    fn credential_standing(&self) -> datamancer_core::CredentialStanding {
        self.standing.get()
    }

    /// Whether `kind` is served on `surface`, for any instrument: a symbol
    /// that is not an Alpaca crypto pair is refused by the subscribe that
    /// names it, as `ProviderRefused`.
    fn supports(&self, _instrument: &Instrument, kind: EventKind, surface: Surface) -> bool {
        match surface {
            Surface::Live => SymbolLists::carries(kind),
            // No historical surface is wired yet: `oxidized_alpaca` exposes only
            // `crypto_latest_*`, not the historical crypto trade/quote
            // endpoints, and `fetch_history` below errors unconditionally.
            // Declaring the empty set keeps that honest — the request is refused
            // at routing rather than after a network round trip. Widen this in
            // lockstep with `fetch_history`, never ahead of it.
            Surface::History => false,
        }
    }

    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(ShapedHandle::new(
            Arc::clone(&self.hub),
            sink,
            Feed::Crypto,
        )))
    }

    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        if !self.enabled() {
            return Err(Error::ProviderDisabled {
                provider: PROVIDER_ID,
            });
        }
        Err(Error::ProviderRefused {
            provider: PROVIDER_ID,
            message: "crypto historical fetch is not wired up in this provider".to_string(),
        })
    }

    async fn latest(
        &self,
        instrument: &Instrument,
        kind: EventKind,
    ) -> Result<Option<ProviderData>> {
        let Some(symbol) = AlpacaSymbol::pair(instrument.symbol()) else {
            return Ok(None);
        };
        let rest = self.refresh_rest().market_data()?;
        let venue = self
            .cfg
            .settings
            .current()
            .map_or(AlpacaCryptoVenue::Us, |s| s.venue);
        let mut snaps = rest
            .crypto_snapshots(&[symbol.as_str()], venue_location(venue))
            .await
            .map_err(|e| Error::Provider {
                provider: PROVIDER_ID,
                message: format!("crypto_snapshots: {e}"),
            })?;
        let Some(snap) = snaps.remove(symbol.as_str()) else {
            return Ok(None);
        };
        Ok(crypto_snapshot_to_event(
            &snap,
            instrument,
            kind,
            wall_clock_ts(),
        ))
    }

    async fn list_instruments(&self) -> Result<Vec<(String, InstrumentMetadata)>> {
        let trading = self.refresh_rest().trading()?;
        let assets = trading
            .list_assets()
            .status(AlpacaAssetStatus::Active)
            .asset_class(AlpacaAssetClass::Crypto)
            .execute()
            .await
            .map_err(|e| Error::Provider {
                provider: PROVIDER_ID,
                message: format!("list_assets: {e}"),
            })?;
        Ok(assets_to_rows(&assets))
    }

    async fn capabilities(&self, instrument: &Instrument) -> Result<Option<InstrumentMetadata>> {
        let Some(symbol) = AlpacaSymbol::pair(instrument.symbol()) else {
            return Ok(None);
        };
        let trading = self.refresh_rest().trading()?;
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

/// How the hub opens the crypto market-data stream.
struct CryptoConnector;

impl CryptoConnector {
    /// The hub's upstream over `stream`, a connection on any venue, whose
    /// data is real-time for every pair.
    fn upstream<S: AlpacaStream>(stream: S) -> AlpacaUpstream<S> {
        AlpacaUpstream::new(stream, MarketDataState::Realtime, PROVIDER_ID)
    }
}

impl Connector for CryptoConnector {
    const PROVIDER_ID: ProviderId = PROVIDER_ID;
    type Key = AlpacaCredentials;
    type Settings = AlpacaCryptoSettings;
    type Upstream = AlpacaUpstream<StreamingCryptoClient>;

    async fn connect(
        &self,
        settings: &AlpacaCryptoSettings,
        credentials: PresentCredentials<AlpacaCredentials>,
    ) -> std::result::Result<AlpacaUpstream<StreamingCryptoClient>, oxidized_alpaca::Error> {
        let feed = match settings.venue {
            AlpacaCryptoVenue::Us => CryptoFeed::Us,
            AlpacaCryptoVenue::UsKraken => CryptoFeed::UsKraken,
            AlpacaCryptoVenue::EuKraken => CryptoFeed::EuKraken,
        };
        tracing::info!(
            provider = %PROVIDER_ID,
            account_type = ?settings.account_type,
            "connecting to the market-data stream"
        );
        let stream = match credentials {
            PresentCredentials::Env => {
                StreamingCryptoClient::new(settings.account_type, feed).await
            }
            PresentCredentials::Creds(c) => {
                StreamingCryptoClient::new_with_credentials(
                    settings.account_type,
                    feed,
                    c.to_api_key(),
                )
                .await
            }
        }?;
        Ok(Self::upstream(stream))
    }
}

impl AlpacaStream for StreamingCryptoClient {
    type List = CryptoSubscriptionList;

    async fn subscribe(
        &mut self,
        list: &CryptoSubscriptionList,
    ) -> std::result::Result<(), oxidized_alpaca::Error> {
        self.add_subscriptions(list).await.map(|_| ())
    }

    async fn unsubscribe(
        &mut self,
        list: &CryptoSubscriptionList,
    ) -> std::result::Result<(), oxidized_alpaca::Error> {
        self.remove_subscriptions(list).await.map(|_| ())
    }

    async fn next_event(
        &mut self,
        symbols: &SymbolCache,
    ) -> std::result::Result<Option<UpstreamEvent>, oxidized_alpaca::Error> {
        self.next_message()
            .await
            .map(|msg| translate_crypto_message(msg, symbols))
    }

    async fn close(self) {
        let _ = StreamingCryptoClient::shut_down(self).await;
    }
}

impl SubscriptionSet for CryptoSubscriptionList {
    fn empty() -> Self {
        Self::new()
    }

    fn is_empty(&self) -> bool {
        self.bars.as_ref().is_none_or(Vec::is_empty)
            && self.daily_bars.as_ref().is_none_or(Vec::is_empty)
            && self.updated_bars.as_ref().is_none_or(Vec::is_empty)
            && self.quotes.as_ref().is_none_or(Vec::is_empty)
            && self.trades.as_ref().is_none_or(Vec::is_empty)
            && self.orderbooks.as_ref().is_none_or(Vec::is_empty)
    }

    fn insert(&mut self, symbol: &AlpacaInstrument, kind: StreamedKind) {
        crypto_symbol_lists(self).insert(symbol.symbol(), kind);
    }
}

/// The lists of `list` the hub fills; `updated_bars` and `orderbooks` have
/// no [`EventKind`] and stay empty.
fn crypto_symbol_lists(list: &mut CryptoSubscriptionList) -> SymbolLists<'_> {
    SymbolLists {
        trades: &mut list.trades,
        quotes: &mut list.quotes,
        bars: &mut list.bars,
        daily_bars: &mut list.daily_bars,
    }
}

// ---------------------------------------------------------------------------
// Translation: oxidized_alpaca crypto -> ProviderData
// ---------------------------------------------------------------------------

/// Translate one crypto streaming message into at most one upstream event:
/// data naming the instrument `symbols` holds for its symbol, or a venue
/// error for every route.
fn translate_crypto_message(
    msg: CryptoStreamMessage,
    symbols: &SymbolCache,
) -> Option<UpstreamEvent> {
    let rx = wall_clock_ts();
    let data = match msg {
        CryptoStreamMessage::Trade(t) => translate_trade(&t, symbols, rx).map(ProviderData::Trade),
        CryptoStreamMessage::Quote(q) => translate_quote(&q, symbols, rx).map(ProviderData::Quote),
        CryptoStreamMessage::Bar(b) | CryptoStreamMessage::UpdatedBar(b) => {
            translate_bar(&b, BarInterval::OneMinute, symbols, rx).map(ProviderData::Bar)
        }
        CryptoStreamMessage::DailyBar(b) => {
            translate_bar(&b, BarInterval::OneDay, symbols, rx).map(ProviderData::Bar)
        }
        CryptoStreamMessage::Error(err) => return Some(venue_error(&err)),
        // Subscription confirmations and orderbook updates aren't part of the
        // canonical event surface yet; drop them here.
        _ => None,
    };
    data.map(UpstreamEvent::Data)
}

fn translate_trade(
    t: &CryptoTradeEvent,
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
    q: &CryptoQuoteEvent,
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

fn translate_bar(
    b: &CryptoBarEvent,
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
        volume: Quantity::from_f64_round(b.volume),
    })
}

/// Map a crypto snapshot onto the data for `kind`, or `None` when the
/// snapshot lacks that datum.
fn crypto_snapshot_to_event(
    snap: &CryptoSnapshot,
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

/// Map a REST crypto trade onto a [`ProviderTrade`].
fn rest_trade_to_trade(
    t: &CryptoTrade,
    instrument: &Instrument,
    rx: Timestamp,
) -> Option<ProviderTrade> {
    Some(ProviderTrade {
        instrument: instrument.clone(),
        source_ts: alpaca_event_ts(t.timestamp)?,
        rx_ts: rx,
        price: Price::from_f64_round(t.price),
        size: Quantity::from_f64_round(t.size),
    })
}

/// Map a REST crypto quote onto a [`ProviderQuote`].
fn rest_quote_to_quote(
    q: &CryptoQuote,
    instrument: &Instrument,
    rx: Timestamp,
) -> Option<ProviderQuote> {
    Some(ProviderQuote {
        instrument: instrument.clone(),
        source_ts: alpaca_event_ts(q.timestamp)?,
        rx_ts: rx,
        bid: Price::from_f64_round(q.bid_price),
        bid_size: Quantity::from_f64_round(q.bid_size),
        ask: Price::from_f64_round(q.ask_price),
        ask_size: Quantity::from_f64_round(q.ask_size),
    })
}

/// Map a REST crypto bar onto a [`ProviderBar`].
fn rest_bar_to_bar(
    b: &CryptoBar,
    instrument: &Instrument,
    interval: BarInterval,
    rx: Timestamp,
) -> Option<ProviderBar> {
    Some(ProviderBar {
        instrument: instrument.clone(),
        interval,
        source_ts: alpaca_event_ts(b.timestamp)?,
        rx_ts: rx,
        open: Price::from_f64_round(b.open),
        high: Price::from_f64_round(b.high),
        low: Price::from_f64_round(b.low),
        close: Price::from_f64_round(b.close),
        volume: Quantity::from_f64_round(b.volume),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::alpaca::tests::server_error;
    use crate::providers::alpaca_common::tests::{
        check_applied_sets_report, check_unshaped_live_symbols_refused,
    };
    use crate::providers::hub::tests::{error_messages, two_routes};
    use crate::providers::hub::{Classify, StreamFailure, route_event};
    use datamancer_core::SubscribeError;
    use oxidized_alpaca::streaming::StreamErrorCode;

    /// `msg` translated on a connection that holds no subscription.
    fn translate(msg: CryptoStreamMessage) -> Option<UpstreamEvent> {
        translate_crypto_message(msg, &SymbolCache::new(PROVIDER_ID))
    }

    #[test]
    fn translates_crypto_trade() {
        // 0.004 BTC is the canonical case the fixed-point Quantity change
        // exists for: under the old `f64_to_u64_saturating(size.round())`
        // boundary it collapsed to `size: 0`; it must now survive exactly.
        let json = r#"{"T":"t","S":"BTC/USD","i":12345,"p":50050.0,"s":0.004,"tks":"B","t":"2024-01-02T15:30:00Z"}"#;
        let msg: CryptoStreamMessage = serde_json::from_str(json).unwrap();
        match translate(msg).expect("one event") {
            UpstreamEvent::Data(ProviderData::Trade(t)) => {
                assert_eq!(t.instrument.symbol(), "BTC/USD");
                assert_eq!(t.price, Price::from_f64_round(50050.0));
                assert_eq!(t.size, Quantity::from_raw(4_000_000));
                assert_ne!(t.size, Quantity::ZERO);
            }
            other => panic!("expected Trade, got {other:?}"),
        }
    }

    #[test]
    fn translates_crypto_quote() {
        let json = r#"{"T":"q","S":"BTC/USD","bp":50000.0,"bs":1.0,"ap":50100.0,"as":2.0,"t":"2024-01-02T15:30:00Z"}"#;
        let msg: CryptoStreamMessage = serde_json::from_str(json).unwrap();
        match translate(msg).expect("one event") {
            UpstreamEvent::Data(ProviderData::Quote(q)) => {
                assert_eq!(q.instrument.symbol(), "BTC/USD");
                assert_eq!(q.bid, Price::from_f64_round(50000.0));
                assert_eq!(q.ask, Price::from_f64_round(50100.0));
            }
            other => panic!("expected Quote, got {other:?}"),
        }
    }

    /// Every crypto stream message drops an event whose time a `Timestamp`
    /// cannot hold.
    #[test]
    fn every_crypto_stream_path_drops_an_event_whose_time_cannot_be_held() {
        for json in [
            r#"{"T":"t","S":"BTC/USD","i":12345,"p":50050.0,"s":0.004,"tks":"B","t":"2300-01-02T15:30:00Z"}"#,
            r#"{"T":"q","S":"BTC/USD","bp":50000.0,"bs":1.0,"ap":50100.0,"as":2.0,"t":"2300-01-02T15:30:00Z"}"#,
            r#"{"T":"b","S":"BTC/USD","o":1.0,"h":1.0,"l":1.0,"c":1.0,"v":0.5,"vw":1.0,"n":3,"t":"2300-01-02T15:30:00Z"}"#,
            r#"{"T":"d","S":"BTC/USD","o":1.0,"h":1.0,"l":1.0,"c":1.0,"v":0.5,"vw":1.0,"n":3,"t":"2300-01-02T00:00:00Z"}"#,
            r#"{"T":"u","S":"BTC/USD","o":1.0,"h":1.0,"l":1.0,"c":1.0,"v":0.5,"vw":1.0,"n":3,"t":"2300-01-02T15:30:00Z"}"#,
        ] {
            let msg: CryptoStreamMessage = serde_json::from_str(json).unwrap();
            assert!(translate(msg).is_none(), "{json}");
        }
    }

    #[tokio::test]
    async fn a_stream_error_reaches_every_route() {
        let (mut routes, mut a_rx, mut b_rx) = two_routes();
        for _ in 0..2 {
            let msg: CryptoStreamMessage =
                serde_json::from_str(r#"{"T":"error","code":400,"msg":"invalid"}"#).unwrap();
            if let Some(ev) = translate(msg) {
                route_event(&mut routes, ev);
            }
        }
        let expected = ["InvalidSyntax: invalid", "InvalidSyntax: invalid"];
        assert_eq!(error_messages(&mut a_rx), expected);
        assert_eq!(error_messages(&mut b_rx), expected);
    }

    #[test]
    fn provider_supports_live_kinds() {
        let p = AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig::default());
        let inst = provider_instrument("BTC/USD");
        assert!(p.supports(&inst, EventKind::Trade, Surface::Live));
        assert!(p.supports(&inst, EventKind::Quote, Surface::Live));
        assert!(p.supports(&inst, EventKind::Bar(BarInterval::OneMinute), Surface::Live));
        assert!(p.supports(&inst, EventKind::Bar(BarInterval::OneDay), Surface::Live));
        assert!(!p.supports(
            &inst,
            EventKind::Bar(BarInterval::FiveMinute),
            Surface::Live
        ));
    }

    /// Crypto has no historical surface at all until the upstream
    /// `oxidized_alpaca` endpoints land. Declaring the empty set honestly turns
    /// what was a string `Error::Provider` raised at network time into a typed
    /// `UnsupportedEventKind` caught at routing.
    #[test]
    fn provider_supports_no_history_kinds() {
        let p = AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig::default());
        let inst = provider_instrument("BTC/USD");
        for kind in EventKind::enumerate() {
            assert!(
                !p.supports(&inst, kind, Surface::History),
                "crypto history is not wired; {kind:?} must not be advertised"
            );
        }
    }

    /// Support depends on kind and surface, never on the symbol: a stock
    /// symbol is promised what a pair is, and refused by the subscribe that
    /// names it (see [`check_unshaped_live_symbols_refused`]).
    #[test]
    fn support_depends_on_kind_and_surface_never_on_the_symbol() {
        let p = AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig::default());
        let pair = provider_instrument("BTC/USD");
        let stock = provider_instrument("AAPL");
        for kind in EventKind::enumerate() {
            for surface in [Surface::Live, Surface::History] {
                assert_eq!(
                    p.supports(&stock, kind, surface),
                    p.supports(&pair, kind, surface),
                    "{kind:?} on {surface}"
                );
            }
        }
    }

    /// See [`check_unshaped_live_symbols_refused`].
    #[tokio::test]
    async fn a_live_subscription_to_a_symbol_that_is_not_alpaca_shaped_is_refused() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig {
            credentials: CredentialsSource::watch(rx),
            ..Default::default()
        });
        check_unshaped_live_symbols_refused(
            std::sync::Arc::new(p),
            PROVIDER_ID,
            Feed::Crypto,
            "AAPL",
            "alpaca",
        )
        .await;
    }

    #[tokio::test]
    async fn missing_rest_credentials_are_unauthenticated() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig {
            credentials: CredentialsSource::watch(rx),
            ..Default::default()
        });
        let err = p
            .list_instruments()
            .await
            .expect_err("no credentials, no trading client");
        assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
        let err = p
            .latest(&provider_instrument("BTC/USD"), EventKind::Trade)
            .await
            .expect_err("no credentials, no market-data client");
        assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
    }

    /// A symbol that is not Alpaca-shaped never reaches `v2/assets/{symbol}`.
    /// With no credentials an asked lookup answers `Unauthenticated`, so
    /// another answer shows no request was made.
    #[tokio::test]
    async fn a_symbol_that_is_not_alpaca_shaped_makes_no_asset_lookup() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig {
            credentials: CredentialsSource::watch(rx),
            ..Default::default()
        });
        for symbol in ["../account", "AAPL/../../account", "."] {
            let found = p.capabilities(&provider_instrument(symbol)).await;
            assert!(
                matches!(found, Ok(None)),
                "capabilities({symbol}): {found:?}"
            );
        }
    }

    /// A symbol that is not Alpaca-shaped (the stream's wildcard `*`, or one
    /// carrying a query separator) never reaches `crypto_snapshots`. With no
    /// credentials an asked snapshot answers `Unauthenticated`, so another
    /// answer shows none was made.
    #[tokio::test]
    async fn a_symbol_that_is_not_alpaca_shaped_makes_no_snapshot_request() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig {
            credentials: CredentialsSource::watch(rx),
            ..Default::default()
        });
        for symbol in ["*", "a&b"] {
            let latest = p
                .latest(&provider_instrument(symbol), EventKind::Trade)
                .await;
            assert!(matches!(latest, Ok(None)), "latest({symbol}): {latest:?}");
        }
    }

    #[test]
    fn a_rest_refusal_is_decided_from_one_snapshot() {
        let (settings_tx, settings_rx) = tokio::sync::watch::channel(None);
        let (_creds_tx, creds_rx) = tokio::sync::watch::channel(None);
        let p = AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig {
            settings: SettingsSource::Watch(settings_rx),
            credentials: CredentialsSource::watch(creds_rx),
            ..Default::default()
        });

        let disabled = p.refresh_rest();
        settings_tx
            .send(Some(AlpacaCryptoSettings {
                account_type: AccountType::Paper,
                venue: AlpacaCryptoVenue::Us,
            }))
            .unwrap();
        let err = disabled.trading().expect_err("taken while disabled");
        assert!(matches!(err, Error::ProviderDisabled { .. }), "{err:?}");
        drop(disabled);

        let enabled = p.refresh_rest();
        settings_tx.send(None).unwrap();
        let err = enabled
            .market_data()
            .expect_err("taken without credentials");
        assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
    }

    /// Disabled is the answer although no crypto history is wired up.
    #[tokio::test]
    async fn a_disabled_provider_refuses_a_fetch_as_disabled() {
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let p = AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig {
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
        let p = AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig {
            settings: SettingsSource::Watch(rx),
            ..Default::default()
        });
        let (sink, _events) = tokio::sync::mpsc::channel(8);
        let handle = p.start_live(sink).await.expect("start_live");
        let err = handle
            .subscribe(provider_instrument("BTC/USD"), EventKind::Trade)
            .await
            .expect_err("disabled provider must fail subscribes fast");
        assert!(matches!(err, SubscribeError::ProviderDisabled), "{err:?}");
        let err = p
            .list_instruments()
            .await
            .expect_err("a disabled provider has no REST client");
        assert!(matches!(err, Error::ProviderDisabled { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn settings_source_default_is_enabled_paper() {
        let cfg = AlpacaCryptoProviderConfig::default();
        assert_eq!(
            cfg.settings.current(),
            Some(AlpacaCryptoSettings {
                account_type: AccountType::Paper,
                venue: AlpacaCryptoVenue::Us,
            })
        );
    }

    /// An Alpaca asset row whose symbol is `symbol`, with the asset id
    /// `b0b6dd9d-8b9b-48a9-ba46-b9d54906e415`.
    fn asset_with_symbol(symbol: &str) -> Asset {
        serde_json::from_str(&format!(
            r#"{{
                "id":"b0b6dd9d-8b9b-48a9-ba46-b9d54906e415","class":"crypto","exchange":"CRYPTO",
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
        let asset = asset_with_symbol("BTC/USD");
        assert!(lookup_metadata(&provider_instrument("BTC/USD"), &asset).is_some());
        for asked in ["b0b6dd9d-8b9b-48a9-ba46-b9d54906e415", "BTCUSD"] {
            assert_eq!(
                lookup_metadata(&provider_instrument(asked), &asset),
                None,
                "{asked} answered with the metadata of BTC/USD"
            );
        }
    }

    #[test]
    fn a_feed_message_with_a_malformed_symbol_is_skipped() {
        for json in [
            r#"{"T":"t","S":"BTC/USD ","i":1,"p":1.0,"s":1.0,"tks":"B","t":"2024-01-02T15:30:00Z"}"#,
            r#"{"T":"q","S":"BTC/USD ","bp":1.0,"bs":1.0,"ap":1.0,"as":1.0,"t":"2024-01-02T15:30:00Z"}"#,
            r#"{"T":"b","S":"BTC/USD ","o":1.0,"h":1.0,"l":1.0,"c":1.0,"v":1.0,"t":"2024-01-02T15:30:00Z","n":1,"vw":1.0}"#,
        ] {
            let msg: CryptoStreamMessage = serde_json::from_str(json).expect(json);
            assert!(translate(msg).is_none(), "{json}");
        }
    }

    #[test]
    fn assets_to_rows_filters_and_maps() {
        let json = r#"[
            {
                "id":"1","class":"crypto","exchange":"CRYPTO","symbol":"BTC/USD",
                "name":"Bitcoin","status":"active","tradable":true,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":true,"attributes":[]
            },
            {
                "id":"2","class":"crypto","exchange":"CRYPTO","symbol":"DOGE/USD",
                "name":"Dogecoin","status":"active","tradable":false,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":true,"attributes":[]
            },
            {
                "id":"3","class":"us_equity","exchange":"NASDAQ","symbol":"AAPL",
                "name":"Apple Inc.","status":"active","tradable":true,
                "marginable":true,"shortable":true,"easy_to_borrow":true,
                "fractionable":true,"attributes":[]
            }
        ]"#;
        let assets: Vec<Asset> = serde_json::from_str(json).expect("parse fixture");
        let entries = assets_to_rows(&assets);
        // BTC/USD passes; DOGE/USD filtered (not tradable); AAPL filtered
        // (wrong class — guards against API drift).
        let symbols: Vec<&str> = entries.iter().map(|(symbol, _)| symbol.as_str()).collect();
        assert_eq!(symbols, vec!["BTC/USD"]);
        for (_, metadata) in &entries {
            assert_eq!(metadata.asset_class, Some(AssetClass::Crypto));
        }
    }

    #[test]
    fn assets_to_rows_maps_fractional_flag_and_policy() {
        let json = r#"[
            {
                "id":"1","class":"crypto","exchange":"CRYPTO","symbol":"BTC/USD",
                "name":"Bitcoin","status":"active","tradable":true,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":true,"attributes":[]
            }
        ]"#;
        let assets: Vec<Asset> = serde_json::from_str(json).expect("parse fixture");
        let entries = assets_to_rows(&assets);
        let frac = entries
            .iter()
            .find(|(symbol, _)| symbol == "BTC/USD")
            .unwrap();
        assert_eq!(frac.1.asset_class, Some(AssetClass::Crypto));
        let caps = frac.1.capabilities.as_ref().unwrap();
        assert_eq!(caps.fractionable, Some(true));
        assert_eq!(caps.supports_notional_orders, Some(true));
        // Crypto policy, NOT the equity fractional policy: market/limit/stop-limit
        // (no plain stop), GTC/IOC (no day).
        assert_eq!(
            caps.allowed_order_types.as_deref(),
            Some(&[OrderType::Market, OrderType::Limit, OrderType::StopLimit][..])
        );
        assert_eq!(
            caps.allowed_tif.as_deref(),
            Some(&[TimeInForce::Gtc, TimeInForce::Ioc][..])
        );
        assert!(caps.min_qty.is_none()); // not advertised
    }

    #[test]
    fn asset_to_row_rejects_ineligible_assets() {
        // An equity or non-tradable asset resolved through the crypto provider
        // must NOT become an authoritative crypto entry — the on-demand
        // `capabilities` lookup relies on this gate to avoid mislabeling.
        let json = r#"[
            {
                "id":"1","class":"us_equity","exchange":"NASDAQ","symbol":"AAPL",
                "name":"Apple Inc.","status":"active","tradable":true,
                "marginable":true,"shortable":true,"easy_to_borrow":true,
                "fractionable":true,"attributes":[]
            },
            {
                "id":"2","class":"crypto","exchange":"CRYPTO","symbol":"DEAD/USD",
                "name":"Delisted","status":"active","tradable":false,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":true,"attributes":[]
            },
            {
                "id":"3","class":"crypto","exchange":"CRYPTO","symbol":"BTC/USD",
                "name":"Bitcoin","status":"active","tradable":true,
                "marginable":false,"shortable":false,"easy_to_borrow":false,
                "fractionable":true,"attributes":[]
            }
        ]"#;
        let assets: Vec<Asset> = serde_json::from_str(json).expect("parse fixture");
        assert!(asset_to_row(&assets[0]).is_none(), "equity rejected");
        assert!(asset_to_row(&assets[1]).is_none(), "non-tradable rejected");
        let ok = asset_to_row(&assets[2]).expect("eligible crypto");
        assert_eq!(ok.0, "BTC/USD");
        assert_eq!(ok.1.asset_class, Some(AssetClass::Crypto));
    }

    #[test]
    fn crypto_set_counts_updated_bars_and_orderbooks() {
        let mut set = <CryptoSubscriptionList as SubscriptionSet>::empty();
        assert!(SubscriptionSet::is_empty(&set));
        set.updated_bars = Some(vec!["BTC/USD".to_string()]);
        assert!(!SubscriptionSet::is_empty(&set));
        set.updated_bars = None;
        set.orderbooks = Some(vec!["BTC/USD".to_string()]);
        assert!(!SubscriptionSet::is_empty(&set));
    }

    /// A subscribe the server refuses with `402 auth failed` reports a
    /// rejected credential; any other refusal, `401 not authenticated`
    /// included, is transient.
    #[test]
    fn crypto_subscribe_refused_with_402_is_unauthenticated() {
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

    #[test]
    fn crypto_stream_failures_classify_402_as_unauthenticated_and_406_as_transient() {
        assert_eq!(
            oxidized_alpaca::Error::StreamingAuth.classify(),
            StreamFailure::RejectedOrBusy
        );
        assert_eq!(
            server_error(
                oxidized_alpaca::Error::StreamingError,
                StreamErrorCode::AuthFailed
            )
            .classify(),
            StreamFailure::Unauthenticated
        );
        assert_eq!(
            server_error(
                oxidized_alpaca::Error::StreamingError,
                StreamErrorCode::ConnectionLimitExceeded
            )
            .classify(),
            StreamFailure::Transient
        );
    }

    #[test]
    fn crypto_snapshot_maps_kind_to_event() {
        let json = r#"{
            "latestTrade": {"t":"2024-01-02T15:00:00Z","p":42000.0,"s":0.5,"i":1,"tks":"B"},
            "latestQuote": {"t":"2024-01-02T15:00:00Z","bp":41999.0,"bs":1.2,"ap":42001.0,"as":0.8},
            "minuteBar": {"t":"2024-01-02T15:00:00Z","o":42000.0,"h":42100.0,"l":41900.0,"c":42050.0,"v":12.5,"n":10,"vw":42010.0},
            "dailyBar": {"t":"2024-01-02T00:00:00Z","o":41000.0,"h":42500.0,"l":40800.0,"c":42050.0,"v":900.0,"n":500,"vw":41800.0},
            "prevDailyBar": null
        }"#;
        let snap: CryptoSnapshot = serde_json::from_str(json).unwrap();
        let inst = provider_instrument("BTC/USD");
        let rx = Timestamp(42);

        assert!(matches!(
            crypto_snapshot_to_event(&snap, &inst, EventKind::Trade, rx),
            Some(ProviderData::Trade(_))
        ));
        assert!(matches!(
            crypto_snapshot_to_event(&snap, &inst, EventKind::Quote, rx),
            Some(ProviderData::Quote(_))
        ));
        assert!(matches!(
            crypto_snapshot_to_event(&snap, &inst, EventKind::Bar(BarInterval::OneMinute), rx),
            Some(ProviderData::Bar(_))
        ));
        assert!(matches!(
            crypto_snapshot_to_event(&snap, &inst, EventKind::Bar(BarInterval::OneDay), rx),
            Some(ProviderData::Bar(_))
        ));
        assert!(
            crypto_snapshot_to_event(&snap, &inst, EventKind::Bar(BarInterval::FiveMinute), rx)
                .is_none()
        );
    }

    /// A crypto snapshot drops each datum whose time a `Timestamp` cannot hold.
    #[test]
    fn a_crypto_snapshot_drops_a_time_that_cannot_be_held() {
        let json = r#"{
            "latestTrade": {"t":"2300-01-02T15:00:00Z","p":42000.0,"s":0.5,"i":1,"tks":"B"},
            "latestQuote": {"t":"2300-01-02T15:00:00Z","bp":41999.0,"bs":1.2,"ap":42001.0,"as":0.8},
            "minuteBar": {"t":"2300-01-02T15:00:00Z","o":42000.0,"h":42100.0,"l":41900.0,"c":42050.0,"v":12.5,"n":10,"vw":42010.0},
            "dailyBar": {"t":"2300-01-02T00:00:00Z","o":41000.0,"h":42500.0,"l":40800.0,"c":42050.0,"v":900.0,"n":500,"vw":41800.0},
            "prevDailyBar": null
        }"#;
        let snap: CryptoSnapshot = serde_json::from_str(json).unwrap();
        let inst = provider_instrument("BTC/USD");
        for kind in [
            EventKind::Trade,
            EventKind::Quote,
            EventKind::Bar(BarInterval::OneMinute),
            EventKind::Bar(BarInterval::OneDay),
        ] {
            assert!(
                crypto_snapshot_to_event(&snap, &inst, kind, Timestamp(42)).is_none(),
                "{kind:?}"
            );
        }
    }

    /// The crypto connector's upstream, once a set is applied, reports each
    /// applied pair real-time before any data; a dropped `next_events`
    /// future loses none of the reports.
    #[tokio::test]
    async fn the_crypto_upstream_reports_realtime_for_each_applied_pair() {
        let pairs = [
            (provider_instrument("BTC/USD"), EventKind::Trade),
            (provider_instrument("BTC/USD"), EventKind::Quote),
            (
                provider_instrument("ETH/USD"),
                EventKind::Bar(BarInterval::OneDay),
            ),
        ];
        check_applied_sets_report::<CryptoSubscriptionList>(
            CryptoConnector::upstream,
            &pairs,
            MarketDataState::Realtime,
        )
        .await;
    }
}
