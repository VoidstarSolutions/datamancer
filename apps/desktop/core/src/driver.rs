//! The driver: one async loop that owns the connection machine, the saved
//! views, the board and the connected daemon, and paints the page.
//!
//! [`driver`] returns the loop as a future for the caller to spawn, and a
//! [`DriverHandle`] through which the page's commands and reads reach it.
//! Everything the loop owns is touched only by the loop, so no state is
//! shared but the last painted status.

use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use datamancer_board::{
    Board, SymbolChange, ViewFile, WireDelta, WireRow, row_key, wire_delta, wire_row,
};
use datamancer_client::spec::AssetClassCfg;
use datamancer_core::{AssetClass, HealthView, Instrument, MarketEvent, ProviderId, Timestamp};
use futures::StreamExt;
use futures::stream::BoxStream;
use serde::Deserialize;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, MissedTickBehavior, Sleep};

use crate::daemon::{Connector, Daemon, Link, SubscribeRefusal};
use crate::machine::{Connection, Effect, Event, Failure, Machine};
use crate::session::{Arrangement, Session, SessionError};
use crate::status::{KindView, StatusInputs, StatusView, Unserved, status_view};

/// The page's copy for a removal whose row key names nothing on the view.
const NOT_ON_VIEW: &str = "That row is not on this view";

/// The kinds of data subscribed for every instrument on the board.
const KINDS: [KindView; 3] = [KindView::Trade, KindView::Quote, KindView::Day];

/// The views error when there is no place to keep a views file.
const NO_VIEWS_PATH: &str = "No data directory was found for saved views";

/// How often the board's changes are painted.
const TICK: Duration = Duration::from_secs(1);

/// How long a connected daemon that has reported health may go without
/// reporting a new view before the driver treats the link as lost.
///
/// A daemon that dies without closing its streams is shown as lost within
/// this long of its last report, not counting time a command spent waiting
/// on the daemon. Only a view captured at another time than the last one
/// seen restarts the wait, so the stale view a new link receives first does
/// not arm it, and a wall clock stepped backwards does not stop it.
///
/// Limits: a live daemon is reported lost, once per link, when its
/// `[diagnostics] publish_interval_ms` is longer than this, or when its
/// health snapshot fails or stalls while it still serves events.
pub const HEALTH_SILENCE: Duration = Duration::from_secs(10);

/// How long a subscribe or unsubscribe may go unanswered before the driver
/// treats the link as lost.
///
/// A daemon that stops answering holds the driver's commands, reads and
/// ticks for at most this long before the link is reported lost.
pub const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Where the driver shows what it holds. Called from the driver's loop, so
/// an implementation hands the value on and returns.
pub trait Paint: Send + Sync + 'static {
    /// Shows a status that differs from the one shown before.
    ///
    /// # Arguments
    ///
    /// * `view` - the [`StatusView`] to show.
    fn status(&self, view: &StatusView);

    /// Shows the rows that changed since the last call.
    ///
    /// # Arguments
    ///
    /// * `delta` - the [`WireDelta`] holding the changed rows.
    fn rows(&self, delta: &WireDelta);
}

/// An instrument as the page names it (camelCase JSON).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentArg {
    /// The provider's name.
    pub provider: String,
    /// The asset class, in its `snake_case` wire name.
    pub asset_class: AssetClassCfg,
    /// The symbol, as typed.
    pub symbol: String,
}

impl InstrumentArg {
    /// The instrument named, with the provider and the symbol trimmed.
    ///
    /// # Errors
    ///
    /// [`InstrumentError::NoProvider`] when the provider is empty once
    /// trimmed, and [`InstrumentError::NoSymbol`] when the symbol is.
    pub fn instrument(&self) -> Result<Instrument, InstrumentError> {
        let provider = self.provider.trim();
        if provider.is_empty() {
            return Err(InstrumentError::NoProvider);
        }
        let symbol = self.symbol.trim();
        if symbol.is_empty() {
            return Err(InstrumentError::NoSymbol);
        }
        Ok(Instrument::new(
            ProviderId::new(provider),
            AssetClass::from(self.asset_class),
            symbol,
        ))
    }
}

/// Why an [`InstrumentArg`] names no instrument. The messages are the page's
/// copy.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InstrumentError {
    /// The provider is empty once trimmed.
    #[error("A provider is needed")]
    NoProvider,
    /// The symbol is empty once trimmed.
    #[error("A symbol is needed")]
    NoSymbol,
}

/// What the page asks the driver to do.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Command {
    /// Adds an instrument to the active view.
    AddSymbol(InstrumentArg),
    /// Removes the instrument with this row key from the active view. A key
    /// that names none is refused.
    RemoveSymbol(String),
    /// Tries to connect now instead of waiting, or after a refusal.
    RetryNow,
    /// Clears the notices of the named provider.
    ClearNotices(String),
    /// Replaces the active view's arrangement.
    SetArrangement(Arrangement),
    /// Makes the named view active.
    SwitchView(String),
    /// Copies the active view under a new name and makes it active.
    CreateView(String),
    /// Renames a view.
    RenameView {
        /// The view's current name.
        from: String,
        /// The new name.
        to: String,
    },
    /// Deletes the named view.
    DeleteView(String),
}

/// How the driver is set up.
pub struct DriverConfig {
    stale_after: Duration,
    views_path: Option<PathBuf>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    health_silence: Duration,
    subscribe_timeout: Duration,
}

impl DriverConfig {
    /// The app's setup: the system wall clock in nanoseconds since the Unix
    /// epoch, [`HEALTH_SILENCE`] and [`SUBSCRIBE_TIMEOUT`].
    ///
    /// # Arguments
    ///
    /// * `stale_after` - the age past which a live row is stale.
    /// * `views_path` - the views file, or `None` when there is no place to
    ///   keep one.
    #[must_use]
    pub fn new(stale_after: Duration, views_path: Option<PathBuf>) -> Self {
        Self {
            stale_after,
            views_path,
            clock: Arc::new(wall_clock),
            health_silence: HEALTH_SILENCE,
            subscribe_timeout: SUBSCRIBE_TIMEOUT,
        }
    }

    /// This setup with another clock in place of the system wall clock.
    ///
    /// # Arguments
    ///
    /// * `clock` - the current time, on the same clock as the events'
    ///   `source_ts`.
    #[must_use]
    pub fn with_clock(self, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        Self { clock, ..self }
    }

    /// This setup with another wait in place of [`HEALTH_SILENCE`].
    ///
    /// # Arguments
    ///
    /// * `health_silence` - how long a link that has reported health may go
    ///   without reporting again before it is treated as lost.
    #[must_use]
    pub fn with_health_silence(self, health_silence: Duration) -> Self {
        Self {
            health_silence,
            ..self
        }
    }

    /// This setup with another wait in place of [`SUBSCRIBE_TIMEOUT`].
    ///
    /// # Arguments
    ///
    /// * `subscribe_timeout` - how long a subscribe or unsubscribe may go
    ///   unanswered before the link is treated as lost.
    #[must_use]
    pub fn with_subscribe_timeout(self, subscribe_timeout: Duration) -> Self {
        Self {
            subscribe_timeout,
            ..self
        }
    }
}

fn wall_clock() -> Timestamp {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    Timestamp(i64::try_from(nanos).unwrap_or(i64::MAX))
}

impl fmt::Debug for DriverConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DriverConfig")
            .field("stale_after", &self.stale_after)
            .field("views_path", &self.views_path)
            .field("health_silence", &self.health_silence)
            .field("subscribe_timeout", &self.subscribe_timeout)
            .finish_non_exhaustive()
    }
}

/// The page's way into the driver. Cheap to clone.
#[derive(Debug, Clone)]
pub struct DriverHandle {
    commands: mpsc::UnboundedSender<Command>,
    snapshots: mpsc::UnboundedSender<oneshot::Sender<Vec<WireRow>>>,
    status: Arc<Mutex<StatusView>>,
}

impl DriverHandle {
    /// Sends a command to the driver. The command is dropped if the driver
    /// has ended.
    ///
    /// # Arguments
    ///
    /// * `command` - the [`Command`] to carry out.
    pub fn send(&self, command: Command) {
        let _ = self.commands.send(command);
    }

    /// The last status painted. Before the driver's first paint it is the
    /// status the driver starts from, which its first paint repeats.
    #[must_use]
    pub fn status(&self) -> StatusView {
        self.status
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Every row on the board as of now, in board order; empty if the
    /// driver has ended.
    pub async fn rows(&self) -> Vec<WireRow> {
        let (reply, rows) = oneshot::channel();
        if self.snapshots.send(reply).is_err() {
            return Vec::new();
        }
        rows.await.unwrap_or_default()
    }
}

/// Builds the driver: the loop to spawn and the handle to reach it.
///
/// The views file is read here. With no views path in the [`DriverConfig`], or a
/// file that cannot be read, the driver starts from an empty file in memory,
/// reports why in [`StatusView::views_error`], and never writes the file. The
/// loop ends when every [`DriverHandle`] has been dropped.
///
/// # Arguments
///
/// * `connector` - the [`Connector`] that finds or starts the daemon.
/// * `paint` - the [`Paint`] the driver shows its state through.
/// * `config` - the [`DriverConfig`] the driver runs with.
pub fn driver<C: Connector, P: Paint>(
    connector: C,
    paint: P,
    config: DriverConfig,
) -> (impl Future<Output = ()> + Send, DriverHandle) {
    let DriverConfig {
        stale_after,
        views_path,
        clock,
        health_silence,
        subscribe_timeout,
    } = config;
    let empty = || ViewFile {
        active: None,
        views: Vec::new(),
    };
    let (file, views) = match views_path {
        None => (empty(), ViewsFile::Unavailable(NO_VIEWS_PATH.to_owned())),
        Some(path) => match datamancer_board::load(&path) {
            Ok(file) => (file, ViewsFile::Writable(path)),
            Err(e) => (empty(), ViewsFile::Unavailable(e.to_string())),
        },
    };
    let (machine, start) = Machine::start();
    let session = Session::open(file);
    let unserved = Unserved::default();
    let status = Arc::new(Mutex::new(status_view(&StatusInputs {
        connection: machine.connection(),
        health: None,
        notices: &[],
        session: &session,
        unserved: &unserved,
        views_error: views.error(),
        save_error: None,
        action_error: None,
    })));
    let (commands, commands_rx) = mpsc::unbounded_channel();
    let (snapshots, snapshots_rx) = mpsc::unbounded_channel();
    let handle = DriverHandle {
        commands,
        snapshots,
        status: Arc::clone(&status),
    };
    let state = Driver {
        connector: ConnectorState::Idle(connector),
        serial: 0,
        paint,
        machine,
        session,
        board: Board::new(stale_after),
        unserved,
        link: None,
        health_silence,
        latest_health: None,
        subscribe_timeout,
        retry: None,
        views,
        action_error: None,
        save_error: None,
        clock,
        status,
        painted: None,
    };
    (state.run(start, commands_rx, snapshots_rx), handle)
}

enum ViewsFile {
    Writable(PathBuf),
    Unavailable(String),
}

impl ViewsFile {
    fn error(&self) -> Option<&str> {
        match self {
            Self::Writable(_) => None,
            Self::Unavailable(reason) => Some(reason),
        }
    }
}

/// A finished connect: the connector back, the serial it ran as, and the
/// outcome.
struct Attempt<C: Connector> {
    connector: C,
    serial: u64,
    result: Result<Link<C::Daemon>, Failure>,
}

/// A connect in flight.
type InFlight<C> = Pin<Box<dyn Future<Output = Attempt<C>> + Send>>;

enum ConnectorState<C: Connector> {
    Idle(C),
    Busy(InFlight<C>),
}

impl<C: Connector> ConnectorState<C> {
    fn busy(mut connector: C, serial: u64) -> Self {
        Self::Busy(Box::pin(async move {
            let result = connector.connect(serial).await;
            Attempt {
                connector,
                serial,
                result,
            }
        }))
    }

    /// Starts a connect as `serial` unless one is in flight.
    fn start(&mut self, serial: u64) {
        let idle = std::mem::replace(self, Self::Busy(Box::pin(std::future::pending())));
        *self = match idle {
            Self::Idle(connector) => Self::busy(connector, serial),
            busy @ Self::Busy(_) => busy,
        };
    }
}

struct LiveLink<D> {
    daemon: D,
    events: BoxStream<'static, MarketEvent>,
    health_stream: Option<BoxStream<'static, HealthView>>,
    health: Option<HealthView>,
    silence: Option<Pin<Box<Sleep>>>,
}

/// What the connected daemon said next.
enum Heard {
    Event(Option<MarketEvent>),
    Health(HealthView),
    Silent,
}

impl<D> LiveLink<D> {
    fn new(
        daemon: D,
        events: BoxStream<'static, MarketEvent>,
        health: BoxStream<'static, HealthView>,
    ) -> Self {
        Self {
            daemon,
            events,
            health_stream: Some(health),
            health: None,
            silence: None,
        }
    }

    async fn next(&mut self) -> Heard {
        loop {
            tokio::select! {
                event = self.events.next() => return Heard::Event(event),
                health = next_item(&mut self.health_stream) => match health {
                    Some(health) => return Heard::Health(health),
                    None => self.health_stream = None,
                },
                () = silence_due(&mut self.silence) => return Heard::Silent,
            }
        }
    }
}

/// Everything the loop owns.
struct Driver<C: Connector, P> {
    connector: ConnectorState<C>,
    /// The serial of the latest connect asked for.
    serial: u64,
    paint: P,
    machine: Machine,
    session: Session,
    board: Board,
    unserved: Unserved,
    link: Option<LiveLink<C::Daemon>>,
    /// How long the connected daemon may go without reporting health.
    health_silence: Duration,
    /// The capture time of the last new health view seen on any link; kept
    /// across links so a stale view repeated to a new link arms nothing.
    latest_health: Option<Timestamp>,
    /// How long a subscribe or unsubscribe may go unanswered.
    subscribe_timeout: Duration,
    /// The armed retry: the attempt it is for and its timer.
    retry: Option<(u32, Pin<Box<Sleep>>)>,
    views: ViewsFile,
    /// The words of the last refused action, until a view or symbol command
    /// succeeds.
    action_error: Option<String>,
    /// Why the last save of the views failed, until a save succeeds.
    save_error: Option<String>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    /// The last painted status, shared with the handles.
    status: Arc<Mutex<StatusView>>,
    /// The last painted status, `None` before the first paint.
    painted: Option<StatusView>,
}

/// The link to the daemon was found lost, and has been forgotten.
#[must_use]
struct LinkLost;

/// Whether work that called the daemon kept its link.
type Linked = Result<(), LinkLost>;

/// What a turn of the loop paints as it ends.
enum Show {
    Nothing,
    Rows,
    Status,
    RowsThenStatus,
}

/// What one turn of the loop woke for.
enum Wake<C: Connector> {
    Command(Option<Command>),
    Snapshot(oneshot::Sender<Vec<WireRow>>),
    Connected(Attempt<C>),
    Link(Heard),
    RetryDue(u32),
    Tick,
}

impl<C: Connector, P: Paint> Driver<C, P> {
    async fn run(
        mut self,
        start: Vec<Effect>,
        mut commands: mpsc::UnboundedReceiver<Command>,
        mut snapshots: mpsc::UnboundedReceiver<oneshot::Sender<Vec<WireRow>>>,
    ) {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let linked = self.watch_active().await.and(self.carry_out(start).await);
        self.finish(linked, Show::Status).await;
        loop {
            let wake = tokio::select! {
                command = commands.recv() => Wake::Command(command),
                Some(reply) = snapshots.recv() => Wake::Snapshot(reply),
                attempt = in_flight(&mut self.connector) => Wake::Connected(attempt),
                heard = next_heard(&mut self.link) => Wake::Link(heard),
                attempt = retry_due(&mut self.retry) => Wake::RetryDue(attempt),
                _ = tick.tick() => Wake::Tick,
            };
            let (linked, show) = match wake {
                Wake::Command(None) => break,
                Wake::Command(Some(command)) => (self.command(command).await, Show::Status),
                Wake::Snapshot(reply) => {
                    let _ = reply.send(self.rows());
                    (Ok(()), Show::Nothing)
                }
                Wake::Connected(attempt) => (self.connected(attempt).await, Show::RowsThenStatus),
                Wake::Link(Heard::Event(Some(event))) => {
                    self.board.apply(&event);
                    (Ok(()), Show::Nothing)
                }
                Wake::Link(Heard::Event(None)) => (Err(self.lose_link()), Show::Status),
                Wake::Link(Heard::Silent) => {
                    eprintln!(
                        "the daemon stopped reporting health for {} s; treating the link as lost",
                        self.health_silence.as_secs()
                    );
                    (Err(self.lose_link()), Show::Status)
                }
                Wake::Link(Heard::Health(health)) => {
                    self.heard_health(health);
                    (Ok(()), Show::Status)
                }
                Wake::RetryDue(attempt) => {
                    self.retry = None;
                    let effects = self.machine.apply(Event::RetryDue { attempt });
                    (self.carry_out(effects).await, Show::Status)
                }
                Wake::Tick => (Ok(()), Show::Rows),
            };
            self.finish(linked, show).await;
        }
    }

    /// Ends a turn of the loop: carries a lost link through the machine,
    /// then shows what `show` names.
    async fn finish(&mut self, mut linked: Linked, show: Show) {
        while let Err(LinkLost) = linked {
            let effects = self.machine.apply(Event::StreamEnded);
            linked = self.carry_out(effects).await;
        }
        if matches!(show, Show::Rows | Show::RowsThenStatus) {
            self.tick();
        }
        if matches!(show, Show::Status | Show::RowsThenStatus) {
            self.paint_status();
        }
    }

    async fn carry_out(&mut self, effects: Vec<Effect>) -> Linked {
        let mut linked = Ok(());
        for effect in effects {
            match effect {
                Effect::Ensure => self.ensure(),
                Effect::ArmRetry { attempt, after } => {
                    self.retry = Some((attempt, Box::pin(tokio::time::sleep(after))));
                }
                Effect::Rebuild => linked = linked.and(self.rebuild().await),
            }
        }
        linked
    }

    /// Starts a connect under the next serial. If one is still in flight,
    /// the new one starts when it returns, and its result is dropped.
    fn ensure(&mut self) {
        self.serial += 1;
        self.retry = None;
        self.connector.start(self.serial);
    }

    /// Takes a finished connect. A connect older than the latest asked for
    /// is stale: its result never reaches the machine, and the latest
    /// starts now.
    async fn connected(&mut self, attempt: Attempt<C>) -> Linked {
        let Attempt {
            connector,
            serial,
            result,
        } = attempt;
        if serial != self.serial {
            self.connector = ConnectorState::busy(connector, self.serial);
            return Ok(());
        }
        self.connector = ConnectorState::Idle(connector);
        let effects = match result {
            Ok(Link {
                daemon,
                daemon_version,
                events,
                health,
            }) => {
                let effects = self.machine.apply(Event::Ensured { daemon_version });
                if matches!(self.machine.connection(), Connection::Connected { .. }) {
                    self.link = Some(LiveLink::new(daemon, events, health));
                }
                effects
            }
            Err(failure) => self.machine.apply(Event::EnsureFailed(failure)),
        };
        self.carry_out(effects).await
    }

    /// Puts an armed silence wait off by `held`, the time a command kept
    /// the loop from hearing the daemon.
    fn put_off_silence(&mut self, held: Duration) {
        if let Some(sleep) = self.link.as_mut().and_then(|link| link.silence.as_mut()) {
            let deadline = later(sleep.deadline(), held);
            sleep.as_mut().reset(deadline);
        }
    }

    fn lose_link(&mut self) -> LinkLost {
        self.link = None;
        LinkLost
    }

    /// Keeps `health` as the link's latest, and moves the silence deadline
    /// to `health_silence` from now when it was captured at another time
    /// than the last new view.
    fn heard_health(&mut self, health: HealthView) {
        let Some(link) = &mut self.link else {
            return;
        };
        let captured = health.daemon.captured_at;
        if self.latest_health != Some(captured) {
            self.latest_health = Some(captured);
            let deadline = later(Instant::now(), self.health_silence);
            match &mut link.silence {
                Some(sleep) => sleep.as_mut().reset(deadline),
                None => link.silence = Some(Box::pin(tokio::time::sleep_until(deadline))),
            }
        }
        link.health = Some(health);
    }

    /// Starts the board afresh from the active view on the connected daemon.
    async fn rebuild(&mut self) -> Linked {
        let rows: Vec<Instrument> = self.board.rows().map(|r| r.instrument.clone()).collect();
        for instrument in &rows {
            self.board.remove(instrument);
        }
        while let Some(notice) = self.board.notices().first() {
            let provider = notice.provider.clone();
            self.board.clear_notices(&provider);
        }
        self.unserved.clear();
        self.watch_active().await
    }

    /// Adds the active view's rows, subscribing while connected.
    async fn watch_active(&mut self) -> Linked {
        let mut linked = Ok(());
        for instrument in self.session.active().symbols.clone() {
            linked = linked.and(self.watch(instrument).await);
        }
        linked
    }

    /// Adds `instrument`'s row, records that no change from a prior close
    /// can be shown for it, then subscribes each kind on the connected
    /// daemon. Every board add goes through here.
    ///
    /// The row comes before its subscribes: the board ignores a data state
    /// told for an instrument without a row, and the daemon may tell it
    /// while the subscribe is answered.
    async fn watch(&mut self, instrument: Instrument) -> Linked {
        self.board.add(instrument.clone());
        self.board.set_prior_close(&instrument, "", None);
        let Some(link) = &mut self.link else {
            return Ok(());
        };
        for kind in KINDS {
            let answer = tokio::time::timeout(
                self.subscribe_timeout,
                link.daemon.subscribe(&instrument, kind.into()),
            )
            .await;
            match answer {
                Ok(Ok(())) => {}
                Ok(Err(SubscribeRefusal::Unserved)) => self.unserved.mark(&instrument, kind),
                Ok(Err(SubscribeRefusal::Refused(message))) => {
                    self.board.refuse(&instrument, kind.into(), message);
                }
                Ok(Err(SubscribeRefusal::LinkLost)) | Err(_) => return Err(self.lose_link()),
            }
        }
        Ok(())
    }

    /// Unsubscribes each kind of `instrument` if connected, and drops its
    /// row and what was recorded about it.
    async fn unwatch(&mut self, instrument: &Instrument) -> Linked {
        let linked = self.unsubscribe(instrument).await;
        self.board.remove(instrument);
        self.unserved.forget(instrument);
        linked
    }

    async fn unsubscribe(&mut self, instrument: &Instrument) -> Linked {
        let Some(link) = &mut self.link else {
            return Ok(());
        };
        for kind in KINDS {
            let answered = tokio::time::timeout(
                self.subscribe_timeout,
                link.daemon.unsubscribe(instrument, kind.into()),
            )
            .await;
            if !matches!(answered, Ok(Ok(()))) {
                return Err(self.lose_link());
            }
        }
        Ok(())
    }

    /// Carries out `command`, then puts the silence wait off by the time it
    /// took.
    async fn command(&mut self, command: Command) -> Linked {
        let began = Instant::now();
        let linked = self.obey(command).await;
        self.put_off_silence(began.elapsed());
        linked
    }

    async fn obey(&mut self, command: Command) -> Linked {
        match command {
            Command::AddSymbol(arg) => self.add_symbol(&arg).await,
            Command::RemoveSymbol(key) => self.remove_symbol(&key).await,
            Command::RetryNow => {
                let effects = self.machine.apply(Event::RetryNow);
                self.carry_out(effects).await
            }
            Command::ClearNotices(provider) => {
                self.board.clear_notices(&provider);
                Ok(())
            }
            Command::SetArrangement(arrangement) => {
                self.session.set_arrangement(arrangement);
                self.views_changed();
                Ok(())
            }
            Command::SwitchView(name) => {
                let change = self.session.switch(&name);
                self.view_changed(change).await
            }
            Command::CreateView(name) => {
                let change = self.session.create(&name);
                self.view_changed(change).await
            }
            Command::RenameView { from, to } => {
                match self.session.rename(&from, &to) {
                    Ok(()) => self.views_changed(),
                    Err(e) => self.action_error = Some(e.to_string()),
                }
                Ok(())
            }
            Command::DeleteView(name) => {
                let change = self.session.delete(&name);
                self.view_changed(change).await
            }
        }
    }

    async fn add_symbol(&mut self, arg: &InstrumentArg) -> Linked {
        let instrument = match arg.instrument() {
            Ok(instrument) => instrument,
            Err(e) => {
                self.action_error = Some(e.to_string());
                return Ok(());
            }
        };
        let change = self.session.add_symbol(instrument);
        self.view_changed(change).await
    }

    /// Removes the active view's instrument with row key `key`; a key that
    /// names none is refused and changes nothing.
    async fn remove_symbol(&mut self, key: &str) -> Linked {
        let Some(instrument) = self
            .session
            .active()
            .symbols
            .iter()
            .find(|i| row_key(i) == key)
            .cloned()
        else {
            self.action_error = Some(NOT_ON_VIEW.to_owned());
            return Ok(());
        };
        let change = self.session.remove_symbol(&instrument);
        self.view_changed(Ok(change)).await
    }

    /// Saves a view change, then follows its symbol change: unsubscribes
    /// first, then adds the new rows, subscribing while connected.
    async fn view_changed(&mut self, change: Result<SymbolChange, SessionError>) -> Linked {
        let change = match change {
            Ok(change) => change,
            Err(e) => {
                self.action_error = Some(e.to_string());
                return Ok(());
            }
        };
        self.views_changed();
        let mut linked = Ok(());
        for instrument in &change.unsubscribe {
            linked = linked.and(self.unwatch(instrument).await);
        }
        for instrument in change.subscribe {
            linked = linked.and(self.watch(instrument).await);
        }
        linked
    }

    /// Records a successful change to the views and saves them.
    fn views_changed(&mut self) {
        self.action_error = None;
        self.save();
    }

    /// Writes the views file if it is writable. A failure is kept until a
    /// save succeeds, and the next change tries again.
    fn save(&mut self) {
        let ViewsFile::Writable(path) = &self.views else {
            return;
        };
        let created = match path.parent() {
            Some(dir) => {
                std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))
            }
            None => Ok(()),
        };
        let saved = created.and_then(|()| {
            datamancer_board::save(path, &self.session.file()).map_err(|e| e.to_string())
        });
        self.save_error = saved.err();
    }

    /// Paints the board's changes since the last tick, and the status when
    /// the notices changed.
    fn tick(&mut self) {
        let delta = self.board.take_delta((self.clock)());
        if delta.is_empty() {
            return;
        }
        self.paint.rows(&wire_delta(&delta));
        if delta.notices_changed {
            self.paint_status();
        }
    }

    fn rows(&mut self) -> Vec<WireRow> {
        self.board
            .snapshot((self.clock)())
            .iter()
            .map(wire_row)
            .collect()
    }

    fn status_now(&self) -> StatusView {
        status_view(&StatusInputs {
            connection: self.machine.connection(),
            health: self.link.as_ref().and_then(|link| link.health.as_ref()),
            notices: self.board.notices(),
            session: &self.session,
            unserved: &self.unserved,
            views_error: self.views.error(),
            save_error: self.save_error.as_deref(),
            action_error: self.action_error.as_deref(),
        })
    }

    /// Paints the status if it differs from the last one painted.
    fn paint_status(&mut self) {
        let view = self.status_now();
        if self.painted.as_ref() == Some(&view) {
            return;
        }
        self.paint.status(&view);
        view.clone_into(&mut self.status.lock().unwrap_or_else(PoisonError::into_inner));
        self.painted = Some(view);
    }
}

/// The result of the connect in flight; never ready when there is none.
async fn in_flight<C: Connector>(connector: &mut ConnectorState<C>) -> Attempt<C> {
    match connector {
        ConnectorState::Busy(attempt) => attempt.await,
        ConnectorState::Idle(_) => std::future::pending().await,
    }
}

/// `from` put off by `wait`; a wait too long to count is thirty years.
fn later(from: Instant, wait: Duration) -> Instant {
    const NEVER: Duration = Duration::from_hours(30 * 365 * 24);
    from.checked_add(wait)
        .or_else(|| from.checked_add(NEVER))
        .unwrap_or(from)
}

/// What the connected daemon says next; never ready while not connected.
async fn next_heard<D>(link: &mut Option<LiveLink<D>>) -> Heard {
    match link {
        Some(link) => link.next().await,
        None => std::future::pending().await,
    }
}

/// The next item of a stream; never ready when there is none.
async fn next_item<T>(stream: &mut Option<BoxStream<'static, T>>) -> Option<T> {
    match stream {
        Some(stream) => stream.next().await,
        None => std::future::pending().await,
    }
}

/// Ready once the silence deadline passes; never ready when none is armed.
async fn silence_due(silence: &mut Option<Pin<Box<Sleep>>>) {
    match silence {
        Some(sleep) => sleep.as_mut().await,
        None => std::future::pending().await,
    }
}

/// The attempt of the armed retry once its timer fires; never ready when
/// none is armed.
async fn retry_due(retry: &mut Option<(u32, Pin<Box<Sleep>>)>) -> u32 {
    match retry {
        Some((attempt, sleep)) => {
            sleep.as_mut().await;
            *attempt
        }
        None => std::future::pending().await,
    }
}
