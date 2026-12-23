//! A scripted, hermetic test provider: serves scripted trades on both
//! surfaces so the daemon's end-to-end suites can exercise the backfill seam,
//! the latest-value seed and the control replies without a network or
//! credentials. Feature `scripted-provider`, off by default.
//!
//! Behavior, all knobs on [`ScriptedSettings`]:
//! - `fetch_history` waits `history_delay_ms`, then serves `history_prints`
//!   trades over the requested range `[from, to)`, the first at `from`, the
//!   last at `to - 1`, the rest evenly between (a single print sits at
//!   `from`), prices `1.0, 2.0, …`, or fails if the symbol is
//!   `failing_symbol`.
//! - `LiveHandle::subscribe` returns after `connect_delay_ms`, emitting
//!   nothing before it; then it connects the pair, then emits one trade
//!   every `live_interval_ms`, stamped with the wall clock and priced
//!   `100.0, 101.0, …`, until the subscription closes, which sends
//!   `Subscription { active: false }`, or nobody reads the sink. The
//!   interval is re-read from the settings source at every tick; when the
//!   source goes to `None`, the pair gets `Disconnected` and its trades
//!   stop, and when it comes back, the pair connects again and its trades
//!   resume. A subscribe while the source is `None` is refused with
//!   `ProviderDisabled`. A subscribe for anything [`serves`] does not is
//!   refused with `UnsupportedEventKind` at once, sending nothing.
//! - Each connect of a pair sends `Connected`, then `Error` with
//!   `connect_error` if it is set, then the pair's acknowledgement
//!   (`Subscription { active: true }`). A subscribe for
//!   `failing_live_symbol` is refused with `ProviderRefused`, sending
//!   nothing; a reconnect of a subscribed pair that has since become
//!   `failing_live_symbol` sends `SubscribeFailed` in place of the
//!   acknowledgement, and the pair gets no trades. While connected it
//!   tries again on a short interval: once `failing_live_symbol` no longer
//!   names it, the pair gets its acknowledgement and its trades resume,
//!   with no new subscribe.
//! - `latest` waits `latest_delay_ms`, then returns one trade priced
//!   [`LATEST_PRICE`] at `source_ts` 1 when `latest` is set.
//!
//! Trades only, on both surfaces, for any symbol that names this provider
//! ([`serves`], which `supports` answers from, holds only for instruments
//! carrying [`PROVIDER_ID`]); `enabled` follows the settings source like
//! every other provider (a `Watch(None)` source parks it).

use std::time::Duration;

use async_trait::async_trait;
use datamancer_core::{
    CloseOutcome, DisconnectCause, Error, EventKind, HistoryRequest, Instrument, LiveHandle,
    LiveSubscription, Price, Provider, ProviderData, ProviderEvent, ProviderId, ProviderTrade,
    Quantity, Result, StartError, SubscribeError, Surface, Timestamp,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use datamancer::CredentialsSource;
use datamancer::providers::SettingsSource;

use crate::config::ProviderConfig;
use crate::error::DaemonError;
use crate::provider_entries::DaemonProvider;

/// The provider id, as `Provider::id` reports it and as `[provider.scripted]`
/// names it.
pub const PROVIDER_ID: ProviderId = ProviderId::from_static("scripted");

/// The price every `latest` trade carries.
pub const LATEST_PRICE: f64 = 999.0;

/// The `[provider.scripted]` section and the provider's runtime settings.
/// Every knob is optional and defaults as [`Default`] gives it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ScriptedSettings {
    /// Trades served per `fetch_history` call.
    pub history_prints: u32,
    /// Milliseconds a history request waits before serving.
    pub history_delay_ms: u64,
    /// Milliseconds between live trades after a subscribe; greater than 0.
    pub live_interval_ms: u64,
    /// Whether `latest` returns a value (`true`) or `None`.
    pub latest: bool,
    /// Milliseconds `latest` waits before answering.
    pub latest_delay_ms: u64,
    /// The symbol whose history requests fail.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failing_symbol: Option<String>,
    /// Milliseconds a live subscribe takes to return; nothing is emitted
    /// before then.
    pub connect_delay_ms: u64,
    /// The symbol whose live subscription fails: a subscribe for it is
    /// refused, and a subscribed pair reconnected while it is this symbol
    /// gets `SubscribeFailed` in place of its acknowledgement, and no trades
    /// while it stays this symbol.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failing_live_symbol: Option<String>,
    /// A provider error every live pair gets after every connect, before its
    /// acknowledgement.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connect_error: Option<String>,
}

impl Default for ScriptedSettings {
    fn default() -> Self {
        Self {
            history_prints: 5,
            history_delay_ms: 300,
            live_interval_ms: 50,
            latest: true,
            latest_delay_ms: 0,
            failing_symbol: None,
            connect_delay_ms: 0,
            failing_live_symbol: None,
            connect_error: None,
        }
    }
}

/// The scripted test provider, serving trades as its [`ScriptedSettings`]
/// select.
pub struct ScriptedProvider {
    settings: SettingsSource<ScriptedSettings>,
}

impl ScriptedProvider {
    /// Build a scripted provider that follows `settings`.
    #[must_use]
    pub fn new(settings: SettingsSource<ScriptedSettings>) -> Self {
        Self { settings }
    }

    fn settings(&self) -> Result<ScriptedSettings> {
        self.settings.current().ok_or(Error::ProviderDisabled {
            provider: PROVIDER_ID,
        })
    }
}

fn trade(instrument: Instrument, source_ts: Timestamp, price: f64) -> ProviderData {
    ProviderData::Trade(ProviderTrade {
        instrument,
        source_ts,
        rx_ts: source_ts,
        price: Price::from_f64_round(price),
        size: Quantity::from_units(1),
    })
}

/// Whether the provider serves `kind` for `instrument`, on either surface:
/// trades of an instrument that names this provider.
fn serves(instrument: &Instrument, kind: EventKind) -> bool {
    instrument.provider() == &PROVIDER_ID && kind == EventKind::Trade
}

fn wall_clock() -> Timestamp {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX));
    Timestamp(nanos)
}

#[async_trait]
impl Provider for ScriptedProvider {
    fn id(&self) -> ProviderId {
        PROVIDER_ID
    }

    fn enabled(&self) -> bool {
        self.settings.current().is_some()
    }

    fn supports(&self, instrument: &Instrument, kind: EventKind, _surface: Surface) -> bool {
        serves(instrument, kind)
    }

    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        if !self.enabled() {
            return Err(StartError::ProviderDisabled);
        }
        Ok(Box::new(ScriptedLiveHandle {
            sink,
            settings: self.settings.clone(),
        }))
    }

    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        let settings = self.settings()?;
        tokio::time::sleep(Duration::from_millis(settings.history_delay_ms)).await;
        let symbol = request.instrument.symbol();
        if settings.failing_symbol.as_deref() == Some(symbol) {
            return Err(Error::Provider {
                provider: PROVIDER_ID,
                message: format!("scripted history failure for {symbol}"),
            });
        }
        let last = request.to.0.saturating_sub(1).max(request.from.0);
        let span = i128::from(last) - i128::from(request.from.0);
        let n = i64::from(settings.history_prints);
        for i in 0..n {
            let offset = if n > 1 {
                span * i128::from(i) / i128::from(n - 1)
            } else {
                0
            };
            let ts = Timestamp(request.from.0 + i64::try_from(offset).unwrap_or(0));
            #[allow(
                clippy::cast_precision_loss,
                reason = "a handful of scripted prints; exact for any count a test uses"
            )]
            let price = 1.0 + i as f64;
            if sink
                .send(trade(request.instrument.clone(), ts, price))
                .await
                .is_err()
            {
                break;
            }
        }
        Ok(())
    }

    async fn latest(
        &self,
        instrument: &Instrument,
        _kind: EventKind,
    ) -> Result<Option<ProviderData>> {
        let settings = self.settings()?;
        tokio::time::sleep(Duration::from_millis(settings.latest_delay_ms)).await;
        Ok(settings
            .latest
            .then(|| trade(instrument.clone(), Timestamp(1), LATEST_PRICE)))
    }
}

struct ScriptedLiveHandle {
    sink: mpsc::Sender<ProviderEvent>,
    settings: SettingsSource<ScriptedSettings>,
}

/// How long a close's end may wait for room in a full sink.
const END_WAIT: Duration = Duration::from_secs(30);

/// The pair a [`ScriptedLiveHandle`] subscribed, and its emitter task.
struct ScriptedSubscription {
    sink: mpsc::Sender<ProviderEvent>,
    emitter: JoinHandle<()>,
}

/// Resolves when `rx` sees a change; never, with no receiver. A closed
/// channel clears `rx`, so the last value stands.
async fn settings_changed(rx: &mut Option<watch::Receiver<Option<ScriptedSettings>>>) {
    match rx.as_mut() {
        Some(r) => {
            if r.changed().await.is_err() {
                *rx = None;
            }
        }
        None => std::future::pending().await,
    }
}

/// What a [`connect`] left the pair as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Connect {
    /// The pair is live and streams.
    Live,
    /// The pair's subscription failed.
    Failed,
    /// The sink is closed.
    SinkClosed,
}

/// Connect `instrument`'s pair under `settings`: `Connected`, then
/// `connect_error` if set, then the pair's acknowledgement, or
/// `SubscribeFailed` in its place for `failing_live_symbol`.
async fn connect(
    sink: &mpsc::Sender<ProviderEvent>,
    settings: &ScriptedSettings,
    instrument: &Instrument,
) -> Connect {
    let mut events = vec![ProviderEvent::Connected];
    if let Some(message) = &settings.connect_error {
        events.push(ProviderEvent::Error {
            message: message.clone(),
        });
    }
    let outcome = if let Some(message) = refusal(settings, instrument) {
        events.push(ProviderEvent::SubscribeFailed { message });
        Connect::Failed
    } else {
        events.push(ProviderEvent::Subscription { active: true });
        Connect::Live
    };
    for event in events {
        if sink.send(event).await.is_err() {
            return Connect::SinkClosed;
        }
    }
    outcome
}

/// Why the venue refuses `instrument`'s subscription under `settings`, if it
/// does: it is `failing_live_symbol`.
fn refusal(settings: &ScriptedSettings, instrument: &Instrument) -> Option<String> {
    let symbol = instrument.symbol();
    (settings.failing_live_symbol.as_deref() == Some(symbol))
        .then(|| format!("scripted live subscription failure for {symbol}"))
}

/// How often a pair whose subscription failed tries it again while
/// connected.
const RESUBSCRIBE_INTERVAL: Duration = Duration::from_millis(100);

/// Emit one trade per `live_interval_ms`, re-read at each tick and on each
/// settings change, until the sink closes; a pair that failed its connect
/// (`live` false) emits none, and tries again every
/// [`RESUBSCRIBE_INTERVAL`] until the script stops refusing it, when it is
/// acknowledged and streams. A disabled source sends
/// `ProviderEvent::Disconnected` and parks the pair; re-enabled, it connects
/// the pair again and resumes.
async fn emit(
    sink: mpsc::Sender<ProviderEvent>,
    settings: SettingsSource<ScriptedSettings>,
    instrument: Instrument,
    mut live: bool,
) {
    let mut rx = match &settings {
        SettingsSource::Watch(rx) => {
            let mut rx = rx.clone();
            rx.mark_unchanged();
            Some(rx)
        }
        SettingsSource::Static(_) => None,
    };
    let mut emitted: u64 = 0;
    loop {
        let Some(current) = settings.current() else {
            if sink
                .send(ProviderEvent::Disconnected {
                    reason: "provider disabled".to_string(),
                    cause: DisconnectCause::Disabled,
                })
                .await
                .is_err()
            {
                return;
            }
            let current = loop {
                if let Some(current) = settings.current() {
                    break current;
                }
                settings_changed(&mut rx).await;
            };
            match connect(&sink, &current, &instrument).await {
                Connect::SinkClosed => return,
                connected => live = connected == Connect::Live,
            }
            continue;
        };
        if !live {
            // While connected, keep trying the refused subscription, and
            // acknowledge it as soon as the script stops refusing it.
            tokio::select! {
                biased;
                () = settings_changed(&mut rx) => {}
                () = tokio::time::sleep(RESUBSCRIBE_INTERVAL) => {}
            }
            if let Some(current) = settings.current()
                && refusal(&current, &instrument).is_none()
            {
                if sink
                    .send(ProviderEvent::Subscription { active: true })
                    .await
                    .is_err()
                {
                    return;
                }
                live = true;
            }
            continue;
        }
        // Settings first, so no trade goes out between a remove and its
        // `Disconnected`.
        tokio::select! {
            biased;
            () = settings_changed(&mut rx) => continue,
            () = tokio::time::sleep(Duration::from_millis(current.live_interval_ms)) => {}
        }
        #[allow(
            clippy::cast_precision_loss,
            reason = "a test fixture's print counter; exact far beyond any test's run"
        )]
        let price = 100.0 + emitted as f64;
        emitted += 1;
        if sink
            .send(ProviderEvent::Data(trade(
                instrument.clone(),
                wall_clock(),
                price,
            )))
            .await
            .is_err()
        {
            return;
        }
    }
}

#[async_trait]
impl LiveHandle for ScriptedLiveHandle {
    async fn subscribe(
        self: Box<Self>,
        instrument: Instrument,
        kind: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        if !serves(&instrument, kind) {
            return Err(SubscribeError::UnsupportedEventKind);
        }
        let Some(settings) = self.settings.current() else {
            return Err(SubscribeError::ProviderDisabled);
        };
        tokio::time::sleep(Duration::from_millis(settings.connect_delay_ms)).await;
        if let Some(message) = refusal(&settings, &instrument) {
            return Err(SubscribeError::ProviderRefused { message });
        }
        let live = connect(&self.sink, &settings, &instrument).await == Connect::Live;
        let emitter = tokio::spawn({
            let sink = self.sink.clone();
            let settings = self.settings;
            async move {
                // Stop once nobody reads the sink, rather than at the next
                // send, which a long interval or a parked pair may put off
                // for good.
                tokio::select! {
                    () = sink.closed() => {}
                    () = emit(sink.clone(), settings, instrument, live) => {}
                }
            }
        });
        Ok(Box::new(ScriptedSubscription {
            sink: self.sink,
            emitter,
        }))
    }
}

#[async_trait]
impl LiveSubscription for ScriptedSubscription {
    async fn close(self: Box<Self>) -> CloseOutcome {
        // The end is told once the emitter has stopped: an emitter still
        // running on another worker could otherwise send a trade after it.
        self.emitter.abort();
        let _ = self.emitter.await;
        let end = ProviderEvent::Subscription { active: false };
        if let Err(mpsc::error::TrySendError::Full(end)) = self.sink.try_send(end) {
            let sink = self.sink;
            tokio::spawn(async move {
                if tokio::time::timeout(END_WAIT, sink.send(end))
                    .await
                    .is_err()
                {
                    tracing::warn!(
                        "a sink stayed full past the wait for a closed subscription's end; the end is dropped"
                    );
                }
            });
        }
        CloseOutcome::Released
    }
}

/// The scripted, network-free test provider.
pub(crate) struct ScriptedEntry;

impl DaemonProvider for ScriptedEntry {
    const ID: ProviderId = PROVIDER_ID;
    type Section = ScriptedSettings;
    type Settings = ScriptedSettings;

    fn section(p: &ProviderConfig) -> Option<&ScriptedSettings> {
        p.scripted.as_ref()
    }

    fn section_mut(p: &mut ProviderConfig) -> &mut Option<ScriptedSettings> {
        &mut p.scripted
    }

    fn validate(section: &ScriptedSettings) -> crate::error::Result<()> {
        if section.live_interval_ms == 0 {
            return Err(DaemonError::ConfigInvalid(
                "[provider.scripted].live_interval_ms must be greater than 0".to_string(),
            ));
        }
        Ok(())
    }

    fn settings(section: &ScriptedSettings) -> ScriptedSettings {
        section.clone()
    }

    fn build(
        settings: SettingsSource<ScriptedSettings>,
        _credentials: CredentialsSource,
    ) -> Box<dyn Provider> {
        Box::new(ScriptedProvider::new(settings))
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use datamancer::providers::SettingsSource;
    use datamancer_core::{
        CloseOutcome, DisconnectCause, EventKind, Instrument, Provider as _, ProviderEvent,
        SubscribeError,
    };
    use tokio::sync::{mpsc, watch};

    use super::{PROVIDER_ID, ScriptedProvider, ScriptedSettings};

    fn aapl() -> Instrument {
        Instrument::from_static(PROVIDER_ID, "AAPL")
    }

    fn msft() -> Instrument {
        Instrument::from_static(PROVIDER_ID, "MSFT")
    }

    async fn next(events: &mut mpsc::Receiver<ProviderEvent>) -> ProviderEvent {
        tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .expect("an event within 2 s")
            .expect("the sink is open")
    }

    /// The events up to and including the first trade, which is shown as
    /// `"data"`.
    async fn through_first_trade(events: &mut mpsc::Receiver<ProviderEvent>) -> Vec<String> {
        let mut seen = Vec::new();
        loop {
            let ev = next(events).await;
            if matches!(ev, ProviderEvent::Data(_)) {
                seen.push("data".to_string());
                return seen;
            }
            seen.push(format!("{ev:?}"));
        }
    }

    fn ack() -> String {
        format!("{:?}", ProviderEvent::Subscription { active: true })
    }

    fn connected() -> String {
        format!("{:?}", ProviderEvent::Connected)
    }

    /// A subscribe connects the pair and acknowledges it before any trade.
    #[tokio::test]
    async fn a_subscribe_acknowledges_the_pair_after_it_connects() {
        let provider = ScriptedProvider::new(SettingsSource::Static(ScriptedSettings::default()));
        let (sink, mut events) = mpsc::channel(16);
        let live = provider.start_live(sink).await.expect("start_live");
        let live = live
            .subscribe(aapl(), EventKind::Trade)
            .await
            .expect("subscribe");
        assert_eq!(
            through_first_trade(&mut events).await,
            [connected(), ack(), "data".to_string()]
        );
        assert_eq!(live.close().await, CloseOutcome::Released);
    }

    /// Enabled again after it was disabled, the provider connects the pair
    /// again and acknowledges it before its next trade.
    #[tokio::test]
    async fn a_reconnect_acknowledges_the_pair_again() {
        let (tx, rx) = watch::channel(Some(ScriptedSettings::default()));
        let provider = ScriptedProvider::new(SettingsSource::Watch(rx));
        let (sink, mut events) = mpsc::channel(16);
        let live = provider.start_live(sink).await.expect("start_live");
        let live = live
            .subscribe(aapl(), EventKind::Trade)
            .await
            .expect("subscribe");
        through_first_trade(&mut events).await;

        tx.send_replace(None);
        loop {
            if let ProviderEvent::Disconnected { cause, .. } = next(&mut events).await {
                assert_eq!(cause, DisconnectCause::Disabled);
                break;
            }
        }
        tx.send_replace(Some(ScriptedSettings::default()));
        assert_eq!(
            through_first_trade(&mut events).await,
            [connected(), ack(), "data".to_string()]
        );
        assert_eq!(live.close().await, CloseOutcome::Released);
    }

    /// A subscribed pair that has become `failing_live_symbol` is failed
    /// after each reconnect, in place of the acknowledgement, and gets no
    /// trades while it stays refused; another pair is unaffected.
    #[tokio::test]
    async fn the_failing_live_symbol_is_failed_after_each_reconnect() {
        let settings = ScriptedSettings {
            live_interval_ms: 20,
            ..ScriptedSettings::default()
        };
        let failing = ScriptedSettings {
            failing_live_symbol: Some("AAPL".to_string()),
            ..settings.clone()
        };
        let (tx, rx) = watch::channel(Some(settings.clone()));
        let provider = ScriptedProvider::new(SettingsSource::Watch(rx));
        let (sink, mut events) = mpsc::channel(16);
        let live = provider.start_live(sink).await.expect("start_live");
        let live = live
            .subscribe(aapl(), EventKind::Trade)
            .await
            .expect("subscribe");
        assert_eq!(
            through_first_trade(&mut events).await,
            [connected(), ack(), "data".to_string()]
        );
        let failed = format!(
            "{:?}",
            ProviderEvent::SubscribeFailed {
                message: "scripted live subscription failure for AAPL".to_string()
            }
        );
        for _ in 0..2 {
            tx.send_replace(None);
            loop {
                if matches!(next(&mut events).await, ProviderEvent::Disconnected { .. }) {
                    break;
                }
            }
            tx.send_replace(Some(failing.clone()));
            assert_eq!(format!("{:?}", next(&mut events).await), connected());
            assert_eq!(format!("{:?}", next(&mut events).await), failed);
            let quiet = tokio::time::timeout(Duration::from_millis(200), events.recv()).await;
            assert!(quiet.is_err(), "a failed pair sends no trades: {quiet:?}");
        }

        tx.send_replace(None);
        assert!(matches!(
            next(&mut events).await,
            ProviderEvent::Disconnected { .. }
        ));
        tx.send_replace(Some(settings));
        assert_eq!(
            through_first_trade(&mut events).await,
            [connected(), ack(), "data".to_string()],
            "a later connect acknowledges it"
        );
        assert_eq!(live.close().await, CloseOutcome::Released);

        let provider = ScriptedProvider::new(SettingsSource::Static(failing));
        let (sink, mut events) = mpsc::channel(16);
        let live = provider.start_live(sink).await.expect("start_live");
        let live = live
            .subscribe(msft(), EventKind::Trade)
            .await
            .expect("subscribe");
        assert_eq!(
            through_first_trade(&mut events).await,
            [connected(), ack(), "data".to_string()]
        );
        assert_eq!(live.close().await, CloseOutcome::Released);
    }

    /// A failed pair keeps trying while connected: once the script stops
    /// refusing, it is acknowledged and streams with no new subscribe and
    /// no reconnect, even when no settings change is announced.
    #[tokio::test]
    async fn a_failed_pair_is_acknowledged_once_the_script_stops_refusing() {
        let settings = ScriptedSettings {
            live_interval_ms: 20,
            ..ScriptedSettings::default()
        };
        let (tx, rx) = watch::channel(Some(settings.clone()));
        let provider = ScriptedProvider::new(SettingsSource::Watch(rx));
        let (sink, mut events) = mpsc::channel(16);
        let live = provider.start_live(sink).await.expect("start_live");
        let live = live
            .subscribe(aapl(), EventKind::Trade)
            .await
            .expect("subscribe");
        through_first_trade(&mut events).await;
        tx.send_replace(None);
        loop {
            if matches!(next(&mut events).await, ProviderEvent::Disconnected { .. }) {
                break;
            }
        }
        tx.send_replace(Some(ScriptedSettings {
            failing_live_symbol: Some("AAPL".to_string()),
            ..settings.clone()
        }));
        assert_eq!(format!("{:?}", next(&mut events).await), connected());
        assert!(matches!(
            next(&mut events).await,
            ProviderEvent::SubscribeFailed { .. }
        ));

        // The script stops refusing, unannounced: only a retry can see it.
        tx.send_if_modified(|current| {
            *current = Some(settings);
            false
        });
        assert_eq!(
            through_first_trade(&mut events).await,
            [ack(), "data".to_string()]
        );
        assert_eq!(live.close().await, CloseOutcome::Released);
    }

    /// A subscribe for `failing_live_symbol` is refused: it returns the
    /// refusal, sends nothing for the pair, and the pair gets no trades.
    #[tokio::test]
    async fn a_subscribe_the_venue_refuses_returns_the_refusal() {
        let provider = ScriptedProvider::new(SettingsSource::Static(ScriptedSettings {
            failing_live_symbol: Some("AAPL".to_string()),
            live_interval_ms: 20,
            ..ScriptedSettings::default()
        }));
        let (sink, mut events) = mpsc::channel(16);
        let live = provider.start_live(sink).await.expect("start_live");
        let result = live.subscribe(aapl(), EventKind::Trade).await;
        assert!(
            matches!(
                &result,
                Err(SubscribeError::ProviderRefused { message })
                    if message == "scripted live subscription failure for AAPL"
            ),
            "expected the refusal, got {result:?}"
        );
        let quiet = tokio::time::timeout(Duration::from_millis(200), events.recv()).await;
        assert!(
            matches!(quiet, Ok(None)),
            "nothing is sent for a refused pair, and the spent handle's sink closes: {quiet:?}"
        );
    }

    /// `connect_error` reaches every pair after each connect, before its
    /// acknowledgement.
    #[tokio::test]
    async fn the_connect_error_follows_each_connect() {
        let settings = ScriptedSettings {
            connect_error: Some("scripted venue notice".to_string()),
            ..ScriptedSettings::default()
        };
        let (tx, rx) = watch::channel(Some(settings.clone()));
        let provider = ScriptedProvider::new(SettingsSource::Watch(rx));
        let (sink, mut events) = mpsc::channel(16);
        let live = provider.start_live(sink).await.expect("start_live");
        let live = live
            .subscribe(aapl(), EventKind::Trade)
            .await
            .expect("subscribe");
        let error = format!(
            "{:?}",
            ProviderEvent::Error {
                message: "scripted venue notice".to_string()
            }
        );
        let expected = [connected(), error, ack(), "data".to_string()];
        assert_eq!(through_first_trade(&mut events).await, expected);

        tx.send_replace(None);
        loop {
            if matches!(next(&mut events).await, ProviderEvent::Disconnected { .. }) {
                break;
            }
        }
        tx.send_replace(Some(settings));
        assert_eq!(through_first_trade(&mut events).await, expected);
        assert_eq!(live.close().await, CloseOutcome::Released);
    }

    /// A `connect_delay_ms` change reaches the next subscribe on a live
    /// handle that was started before it.
    #[tokio::test]
    async fn subscribe_rereads_connect_delay_ms() {
        let settings = |connect_delay_ms| ScriptedSettings {
            connect_delay_ms,
            ..ScriptedSettings::default()
        };
        let (tx, rx) = watch::channel(Some(settings(0)));
        let provider = ScriptedProvider::new(SettingsSource::Watch(rx));
        let (sink, _events) = mpsc::channel(16);
        let live = provider.start_live(sink).await.expect("start_live");

        tx.send_replace(Some(settings(300)));
        let started = Instant::now();
        let live = live
            .subscribe(aapl(), EventKind::Trade)
            .await
            .expect("subscribe");
        assert!(
            started.elapsed() >= Duration::from_millis(300),
            "subscribe returned after {:?}",
            started.elapsed()
        );
        assert_eq!(live.close().await, CloseOutcome::Released);
    }

    /// A close tells the sink the subscription ended, then drops the sink:
    /// no trade follows the end.
    #[tokio::test]
    async fn a_close_ends_the_subscription_and_the_stream() {
        let provider = ScriptedProvider::new(SettingsSource::Static(ScriptedSettings {
            live_interval_ms: 60_000,
            ..ScriptedSettings::default()
        }));
        let (sink, mut events) = mpsc::channel(16);
        let live = provider.start_live(sink).await.expect("start_live");
        let live = live
            .subscribe(aapl(), EventKind::Trade)
            .await
            .expect("subscribe");
        assert_eq!(
            [
                format!("{:?}", next(&mut events).await),
                format!("{:?}", next(&mut events).await),
            ],
            [connected(), ack()]
        );
        assert_eq!(live.close().await, CloseOutcome::Released);
        assert_eq!(
            next(&mut events).await,
            ProviderEvent::Subscription { active: false }
        );
        let end = tokio::time::timeout(Duration::from_secs(2), events.recv()).await;
        assert!(
            matches!(end, Ok(None)),
            "the stream went on after the end: {end:?}"
        );
    }

    /// A subscription dropped without a close, its sink's receiver gone,
    /// releases its pair, as `LiveSubscription` says: its emitter stops at
    /// once, not at its next trade, and lets the sink go.
    #[tokio::test]
    async fn a_subscription_dropped_without_close_stops_its_emitter() {
        let provider = ScriptedProvider::new(SettingsSource::Static(ScriptedSettings {
            live_interval_ms: 60_000,
            ..ScriptedSettings::default()
        }));
        let (sink, mut events) = mpsc::channel(16);
        let watched = sink.downgrade();
        let live = provider.start_live(sink).await.expect("start_live");
        let live = live
            .subscribe(aapl(), EventKind::Trade)
            .await
            .expect("subscribe");
        assert_eq!(format!("{:?}", next(&mut events).await), connected());
        assert_eq!(format!("{:?}", next(&mut events).await), ack());

        drop((live, events));
        let released = tokio::time::timeout(Duration::from_secs(2), async {
            while watched.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(released.is_ok(), "the emitter still holds the sink");
    }

    /// A subscribe on a live handle whose settings source has gone to `None`
    /// is refused with `ProviderDisabled`.
    #[tokio::test]
    async fn subscribe_while_disabled_is_refused() {
        let (tx, rx) = watch::channel(Some(ScriptedSettings::default()));
        let provider = ScriptedProvider::new(SettingsSource::Watch(rx));
        let (sink, _events) = mpsc::channel(16);
        let live = provider.start_live(sink).await.expect("start_live");

        tx.send_replace(None);
        let result = live.subscribe(aapl(), EventKind::Trade).await;
        assert!(
            matches!(result, Err(SubscribeError::ProviderDisabled)),
            "expected ProviderDisabled, got {result:?}"
        );
    }

    /// A close into a full sink returns at once; its end follows once the
    /// reader makes room, and nothing follows the end.
    #[tokio::test(start_paused = true)]
    async fn a_close_into_a_full_sink_returns_at_once_and_its_end_follows() {
        let provider = ScriptedProvider::new(SettingsSource::Static(ScriptedSettings {
            live_interval_ms: 60_000,
            ..ScriptedSettings::default()
        }));
        let (sink, mut events) = mpsc::channel(2);
        let filler = sink.clone();
        let live = provider.start_live(sink).await.expect("start_live");
        let live = live
            .subscribe(aapl(), EventKind::Trade)
            .await
            .expect("subscribe");
        while filler.try_send(ProviderEvent::Connected).is_ok() {}
        drop(filler);

        let closed = tokio::time::timeout(Duration::from_secs(1), live.close())
            .await
            .expect("close returns at once");
        assert_eq!(closed, CloseOutcome::Released);
        let mut seen = Vec::new();
        while let Some(event) = events.recv().await {
            seen.push(event);
        }
        assert_eq!(
            seen.last(),
            Some(&ProviderEvent::Subscription { active: false })
        );
    }

    /// A reader that never makes room loses the end after the wait, and the
    /// sink closes.
    #[tokio::test(start_paused = true)]
    async fn a_close_into_a_sink_that_stays_full_drops_its_end() {
        let provider = ScriptedProvider::new(SettingsSource::Static(ScriptedSettings {
            live_interval_ms: 60_000,
            ..ScriptedSettings::default()
        }));
        let (sink, mut events) = mpsc::channel(2);
        let filler = sink.clone();
        let live = provider.start_live(sink).await.expect("start_live");
        let live = live
            .subscribe(aapl(), EventKind::Trade)
            .await
            .expect("subscribe");
        while filler.try_send(ProviderEvent::Connected).is_ok() {}
        drop(filler);
        assert_eq!(live.close().await, CloseOutcome::Released);

        tokio::time::sleep(super::END_WAIT + Duration::from_secs(1)).await;
        let mut seen = Vec::new();
        while let Some(event) = events.recv().await {
            seen.push(event);
        }
        assert!(
            !seen.contains(&ProviderEvent::Subscription { active: false }),
            "the end arrived after the wait: {seen:?}"
        );
    }

    /// A close's end is the last event the pair's sink gets, however fast
    /// its trades come: on a multi-thread runtime the emitter, running on
    /// another worker as the close goes, sends nothing after it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nothing_follows_the_end_a_close_sends() {
        let settings = ScriptedSettings {
            live_interval_ms: 0,
            ..ScriptedSettings::default()
        };
        let provider = ScriptedProvider::new(SettingsSource::Static(settings));
        for round in 0..2000 {
            let (sink, mut events) = mpsc::channel(64);
            let live = provider.start_live(sink).await.expect("start_live");
            let live = live
                .subscribe(aapl(), EventKind::Trade)
                .await
                .expect("subscribe");
            through_first_trade(&mut events).await;
            // Read as the trades come, so the emitter never waits for room.
            let reader = tokio::spawn(async move {
                let mut seen = Vec::new();
                while let Some(ev) = events.recv().await {
                    seen.push(ev);
                }
                seen
            });
            tokio::task::yield_now().await;
            assert_eq!(live.close().await, CloseOutcome::Released);
            let seen = tokio::time::timeout(Duration::from_secs(5), reader)
                .await
                .expect("the sink closes")
                .expect("the reader ran");
            let end = seen
                .iter()
                .position(|ev| matches!(ev, ProviderEvent::Subscription { active: false }))
                .expect("the close sends the end");
            assert_eq!(
                end,
                seen.len() - 1,
                "round {round}: events followed the end: {:?}",
                &seen[end..]
            );
        }
    }

    /// A subscribe for a kind the provider does not serve live is refused
    /// as `UnsupportedEventKind`, as `LiveHandle::subscribe` says; it does
    /// not stream trades under a quote subscription.
    #[tokio::test]
    async fn a_subscribe_for_a_kind_it_does_not_serve_is_unsupported() {
        let provider = ScriptedProvider::new(SettingsSource::Static(ScriptedSettings::default()));
        assert!(!provider.supports(&aapl(), EventKind::Quote, datamancer_core::Surface::Live));
        let (sink, mut events) = mpsc::channel(16);
        let live = provider.start_live(sink).await.expect("start_live");
        match live.subscribe(aapl(), EventKind::Quote).await {
            Err(SubscribeError::UnsupportedEventKind) => {}
            Err(other) => panic!("refused as {other:?}"),
            Ok(subscription) => {
                let seen = through_first_trade(&mut events).await;
                assert_eq!(subscription.close().await, CloseOutcome::Released);
                panic!("a quote subscription was served, streaming {seen:?}");
            }
        }
    }
}
