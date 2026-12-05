//! Instruments, event builders and fakes shared by the integration tests.
// Each test binary compiles this module and uses only some of it.
#![allow(dead_code)]

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datamancer_board::{DataKind, ViewFile, WireDelta};
use datamancer_client::spec::AssetClassCfg;
use datamancer_core::{
    AssetClass, Control, ControlKind, HealthView, Instrument, MarketDataState, MarketEvent, Price,
    ProviderId, Quantity, Quote, Seq, Timestamp, Trade,
};
use datamancer_desktop_core::daemon::{Connector, Daemon, Disconnected, Link, SubscribeRefusal};
use datamancer_desktop_core::driver::{Command, DriverConfig, InstrumentArg, Paint};
use datamancer_desktop_core::machine::Failure;
use datamancer_desktop_core::session::Session;
use datamancer_desktop_core::status::{ConnectionView, StatusView};
use futures::StreamExt;
use futures::channel::mpsc::{self, UnboundedSender};
use tokio::time::Instant;

/// The version every fake daemon reports.
pub const DAEMON_VERSION: &str = "0.11.0";

/// The connection painted while a fake daemon is connected.
pub fn connected() -> ConnectionView {
    ConnectionView::Connected {
        daemon_version: DAEMON_VERSION.into(),
    }
}

/// An Alpaca equity.
pub fn equity(symbol: &str) -> Instrument {
    Instrument::new(ProviderId::new("alpaca"), AssetClass::Equity, symbol)
}

/// An Alpaca crypto pair.
pub fn crypto(symbol: &str) -> Instrument {
    Instrument::new(ProviderId::new("alpaca"), AssetClass::Crypto, symbol)
}

/// A trade of `instrument` at `raw_price` (the price's raw fixed-point
/// value), of one unit, stamped `seq` and at time `ts`.
pub fn trade(instrument: &Instrument, seq: u64, raw_price: i64, ts: i64) -> MarketEvent {
    MarketEvent::Trade(Trade {
        price: Price::from_raw(raw_price),
        size: Quantity::from_units(1),
        seq: Seq(seq),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        instrument: instrument.clone(),
    })
}

/// A quote of `instrument` with the given raw bid and ask prices, sizes of
/// ten and twenty units, stamped `seq` and at time `ts`.
pub fn quote(
    instrument: &Instrument,
    seq: u64,
    raw_bid: i64,
    raw_ask: i64,
    ts: i64,
) -> MarketEvent {
    MarketEvent::Quote(Quote {
        bid: Price::from_raw(raw_bid),
        bid_size: Quantity::from_units(10),
        ask: Price::from_raw(raw_ask),
        ask_size: Quantity::from_units(20),
        seq: Seq(seq),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        instrument: instrument.clone(),
    })
}

/// A control event of `kind` at time `ts`.
pub fn control(kind: ControlKind, ts: i64) -> MarketEvent {
    MarketEvent::Control(Control {
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        seq: Seq(1),
        kind,
    })
}

/// A market data state control for one instrument and kind at time `ts`.
pub fn data_state(
    instrument: &Instrument,
    kind: DataKind,
    state: MarketDataState,
    ts: i64,
) -> MarketEvent {
    control(
        ControlKind::MarketDataState {
            instrument: instrument.clone(),
            kind: kind.into(),
            state,
        },
        ts,
    )
}

/// A health view as a daemon pushes it, captured at `captured_at`, with the
/// given providers and streams in their JSON shape.
pub fn health_with(
    captured_at: Timestamp,
    providers: &serde_json::Value,
    streams: &serde_json::Value,
) -> HealthView {
    serde_json::from_value(serde_json::json!({
        "schema_version": 3,
        "daemon": {
            "version": "0.11.0",
            "credential_backend": "file",
            "captured_at": captured_at.0,
        },
        "providers": providers,
        "streams": streams,
    }))
    .unwrap()
}

/// A health view naming one connected provider and no streams, captured at
/// `captured_at`.
pub fn health_view(captured_at: Timestamp) -> HealthView {
    health_with(
        captured_at,
        &serde_json::json!([{
            "provider": "alpaca",
            "state": "connected",
            "detail": null,
        }]),
        &serde_json::json!([]),
    )
}

/// The time the test clock reads at the start of a test, in nanoseconds.
pub const EPOCH: i64 = 1_700_000_000_000_000_000;

/// A clock on tokio's (pausable) time: [`EPOCH`] plus the time elapsed since
/// the clock was made. The driver and the test events read the same one.
#[derive(Debug, Clone, Copy)]
pub struct TestClock {
    start: Instant,
}

impl TestClock {
    /// A clock reading [`EPOCH`] now.
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }

    /// The current reading.
    pub fn now(&self) -> Timestamp {
        let elapsed = i64::try_from(self.start.elapsed().as_nanos()).expect("a short test");
        Timestamp(EPOCH + elapsed)
    }

    /// The clock as the driver takes it.
    pub fn as_fn(&self) -> Arc<dyn Fn() -> Timestamp + Send + Sync> {
        let clock = *self;
        Arc::new(move || clock.now())
    }
}

/// How long the driver under test waits for health before it treats a link
/// as lost.
pub const SILENCE: Duration = Duration::from_secs(10);

/// How long the driver under test waits for a subscribe or unsubscribe
/// before it treats the link as lost.
pub const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(5);

/// The driver set-up the fake-daemon tests use, with its views file at
/// `views_path`.
pub fn config(views_path: Option<PathBuf>, clock: &TestClock) -> DriverConfig {
    DriverConfig::new(Duration::from_secs(30), views_path)
        .with_clock(clock.as_fn())
        .with_health_silence(SILENCE)
        .with_subscribe_timeout(SUBSCRIBE_TIMEOUT)
}

/// Writes a view file holding one view with `symbols`.
pub fn write_views(path: &Path, symbols: &[Instrument]) {
    let mut session = Session::open(ViewFile {
        active: None,
        views: vec![],
    });
    for symbol in symbols {
        session.add_symbol(symbol.clone()).unwrap();
    }
    datamancer_board::save(path, &session.file()).unwrap();
}

/// Lets the driver run until it has nothing ready to do.
pub async fn settle() {
    tokio::time::sleep(Duration::from_millis(10)).await;
}

/// The command that adds the Alpaca equity `symbol`.
pub fn add(symbol: &str) -> Command {
    Command::AddSymbol(InstrumentArg {
        provider: "alpaca".into(),
        asset_class: AssetClassCfg::Equity,
        symbol: symbol.into(),
    })
}

/// How a fake daemon answers a subscribe.
pub type Answer = Arc<dyn Fn(&Instrument, DataKind) -> Result<(), SubscribeRefusal> + Send + Sync>;

/// An answer that takes every subscription.
pub fn take_all() -> Answer {
    Arc::new(|_, _| Ok(()))
}

/// One scripted outcome of [`FakeConnector::connect`].
pub enum Script {
    /// The connect fails.
    Fail(Failure),
    /// The connect succeeds with a [`FakeDaemon`] that answers subscribes
    /// with `answer`, and, when `tell_realtime` is set, pushes a real-time
    /// data state for the subscribed pair onto the event stream before it
    /// returns.
    Link {
        /// How subscribes are answered.
        answer: Answer,
        /// Whether each subscribe tells a real-time data state.
        tell_realtime: bool,
    },
    /// The connect succeeds with a [`FakeDaemon`] that never answers a
    /// subscribe or an unsubscribe, as a daemon that is alive but stuck.
    Hung,
}

impl Script {
    /// A link whose daemon takes every subscription and tells nothing.
    pub fn link() -> Self {
        Self::Link {
            answer: take_all(),
            tell_realtime: false,
        }
    }
}

/// A call a fake daemon received.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Call {
    /// A subscribe.
    Subscribe(Instrument, DataKind),
    /// An unsubscribe.
    Unsubscribe(Instrument, DataKind),
}

/// What the test holds of one link the fake connector made.
#[derive(Clone)]
pub struct LinkEnds {
    /// The sending end of the link's event stream.
    pub events: UnboundedSender<MarketEvent>,
    /// The sending end of the link's health stream.
    pub health: UnboundedSender<HealthView>,
    /// The calls the link's daemon received, in order.
    pub calls: Arc<Mutex<Vec<Call>>>,
    /// Set once the connection is cut: every unsubscribe then fails.
    cut: Arc<AtomicBool>,
}

impl LinkEnds {
    /// The calls the link's daemon received so far.
    pub fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    /// Cuts the connection without ending its streams, as a killed daemon
    /// can: every unsubscribe from now on fails.
    pub fn cut(&self) {
        self.cut.store(true, Ordering::SeqCst);
    }

    /// Ends the event stream, as a lost connection does.
    pub fn end_events(&self) {
        self.events.close_channel();
    }
}

/// What a fake connector did, shared with the test.
#[derive(Clone, Default)]
pub struct ConnectorLog {
    serials: Arc<Mutex<Vec<u64>>>,
    links: Arc<Mutex<Vec<LinkEnds>>>,
}

impl ConnectorLog {
    /// The serial of every connect, in call order.
    pub fn serials(&self) -> Vec<u64> {
        self.serials.lock().unwrap().clone()
    }

    /// The `n`th link made, counting from 0.
    pub fn link(&self, n: usize) -> LinkEnds {
        self.links.lock().unwrap()[n].clone()
    }

    /// How many links were made.
    pub fn links(&self) -> usize {
        self.links.lock().unwrap().len()
    }
}

/// A connector that plays a script, one entry per connect. Past the end of
/// the script a connect never finishes.
pub struct FakeConnector {
    script: VecDeque<Script>,
    log: ConnectorLog,
}

impl FakeConnector {
    /// A connector playing `script`, and the log it writes.
    pub fn new(script: Vec<Script>) -> (Self, ConnectorLog) {
        let log = ConnectorLog::default();
        (
            Self {
                script: script.into(),
                log: log.clone(),
            },
            log,
        )
    }
}

impl Connector for FakeConnector {
    type Daemon = FakeDaemon;

    async fn connect(&mut self, serial: u64) -> Result<Link<FakeDaemon>, Failure> {
        self.log.serials.lock().unwrap().push(serial);
        let Some(next) = self.script.pop_front() else {
            return std::future::pending().await;
        };
        let (answer, tell_realtime, hang) = match next {
            Script::Fail(failure) => return Err(failure),
            Script::Link {
                answer,
                tell_realtime,
            } => (answer, tell_realtime, false),
            Script::Hung => (take_all(), false, true),
        };
        let (events, events_rx) = mpsc::unbounded();
        let (health, health_rx) = mpsc::unbounded();
        let ends = LinkEnds {
            events,
            health,
            calls: Arc::default(),
            cut: Arc::default(),
        };
        let daemon = FakeDaemon {
            answer,
            tell: tell_realtime.then(|| ends.events.clone()),
            calls: Arc::clone(&ends.calls),
            cut: Arc::clone(&ends.cut),
            hang,
        };
        self.log.links.lock().unwrap().push(ends);
        Ok(Link {
            daemon,
            daemon_version: DAEMON_VERSION.into(),
            events: events_rx.boxed(),
            health: health_rx.boxed(),
        })
    }
}

/// A daemon that records its calls and answers subscribes from a script.
pub struct FakeDaemon {
    answer: Answer,
    tell: Option<UnboundedSender<MarketEvent>>,
    calls: Arc<Mutex<Vec<Call>>>,
    cut: Arc<AtomicBool>,
    hang: bool,
}

impl Daemon for FakeDaemon {
    async fn subscribe(
        &mut self,
        instrument: &Instrument,
        kind: DataKind,
    ) -> Result<(), SubscribeRefusal> {
        self.calls
            .lock()
            .unwrap()
            .push(Call::Subscribe(instrument.clone(), kind));
        if self.hang {
            return std::future::pending().await;
        }
        if let Some(tell) = &self.tell {
            let _ = tell.unbounded_send(data_state(instrument, kind, MarketDataState::Realtime, 0));
        }
        (self.answer)(instrument, kind)
    }

    async fn unsubscribe(
        &mut self,
        instrument: &Instrument,
        kind: DataKind,
    ) -> Result<(), Disconnected> {
        self.calls
            .lock()
            .unwrap()
            .push(Call::Unsubscribe(instrument.clone(), kind));
        if self.hang {
            std::future::pending::<()>().await;
        }
        if self.cut.load(Ordering::SeqCst) {
            return Err(Disconnected);
        }
        Ok(())
    }
}

/// One paint, in the order the painter was called.
#[derive(Debug, Clone)]
pub enum Painted {
    /// A status.
    Status(Box<StatusView>),
    /// A delta.
    Rows(WireDelta),
}

/// A painter that keeps every status and delta it is given.
#[derive(Clone, Default)]
pub struct RecordingPaint {
    statuses: Arc<Mutex<Vec<StatusView>>>,
    deltas: Arc<Mutex<Vec<WireDelta>>>,
    log: Arc<Mutex<Vec<Painted>>>,
}

impl RecordingPaint {
    /// Every status painted, in order.
    pub fn statuses(&self) -> Vec<StatusView> {
        self.statuses.lock().unwrap().clone()
    }

    /// The last status painted.
    pub fn last_status(&self) -> StatusView {
        self.statuses
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("a status was painted")
    }

    /// Every delta painted, in order.
    pub fn deltas(&self) -> Vec<WireDelta> {
        self.deltas.lock().unwrap().clone()
    }

    /// Every status and delta painted, in the order they were painted.
    pub fn log(&self) -> Vec<Painted> {
        self.log.lock().unwrap().clone()
    }
}

impl Paint for RecordingPaint {
    fn status(&self, view: &StatusView) {
        self.statuses.lock().unwrap().push(view.clone());
        self.log
            .lock()
            .unwrap()
            .push(Painted::Status(Box::new(view.clone())));
    }

    fn rows(&self, delta: &WireDelta) {
        self.deltas.lock().unwrap().push(delta.clone());
        self.log.lock().unwrap().push(Painted::Rows(delta.clone()));
    }
}
