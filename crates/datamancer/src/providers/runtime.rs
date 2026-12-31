//! Injectable runtime-settings sources for providers (spec 2026-07-05,
//! cycle-3 revision). This is the enable/disable + hot-settings seam: the
//! daemon hands a provider a `Watch` source; `None` = disabled (the provider
//! parks), `Some(settings)` = enabled with those settings. `Static` is the
//! embedder default: always enabled, settings fixed at construction.

use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(feature = "provider-alpaca")]
use datamancer_core::Error;
use datamancer_core::Timestamp;
use tokio::sync::watch;
#[cfg(test)]
use tokio::task::JoinHandle;

/// The wall clock as a [`Timestamp`]: nanoseconds since the Unix epoch,
/// 0 for a clock set before it. The clock a `Refusals` record is stamped with,
/// so an owner comparing a refusal with an event of its own stamps that event
/// here too.
#[must_use]
pub fn wall_clock_ts() -> Timestamp {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "i64 nanos since epoch representable until year 2262"
        )]
        let n = d.as_nanos() as i64;
        n
    });
    Timestamp(nanos)
}

/// The error for a REST call with no client, decided from the settings read
/// that left it unbuilt: [`Error::ProviderDisabled`] when that read found the
/// provider disabled, else [`Error::Unauthenticated`].
#[cfg(feature = "provider-alpaca")]
pub(super) fn no_rest_client(provider: datamancer_core::ProviderId, enabled: bool) -> Error {
    if enabled {
        Error::Unauthenticated {
            provider,
            message: "credentials missing".to_string(),
        }
    } else {
        Error::ProviderDisabled { provider }
    }
}

/// Where a provider gets its runtime settings, resolved fresh at every
/// (re)connect. `None` from a `Watch` source means the provider is disabled.
#[derive(Clone, Debug)]
pub enum SettingsSource<T> {
    /// Fixed settings; the provider is always enabled. The embedder default.
    Static(T),
    /// Live-updatable source (the daemon's config service). `None` =
    /// disabled: the streaming task parks and REST calls fail with
    /// [`datamancer_core::Error::ProviderDisabled`].
    Watch(watch::Receiver<Option<T>>),
}

/// A watch receiver a reader may not have: a static source has none, and a
/// source whose sender is gone can deliver nothing more. [`changed`] pends
/// in either case, so a `select!` arm on it needs no guard.
///
/// [`changed`]: Self::changed
#[derive(Clone)]
pub(crate) struct Watched<T>(pub(crate) Option<watch::Receiver<T>>);

impl<T> Watched<T> {
    /// Whether a change can still arrive, or one has arrived unseen: there is
    /// a receiver, and its sender is still there or left it a value this
    /// watch has not yet handed back.
    #[cfg(feature = "provider-alpaca")]
    pub(crate) fn may_change(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|rx| rx.has_changed().is_ok() || rx.borrow().has_changed())
    }

    /// Resolves to the new value once one has landed, marked seen. With
    /// nothing to wait on it pends, and a sender that goes away leaves
    /// nothing to wait on: the receiver is dropped and the wait goes on
    /// pending, where a closed receiver on its own would resolve at once and
    /// spin a `select!`.
    pub(crate) async fn changed(&mut self) -> T
    where
        T: Clone,
    {
        match self.changed_or_gone().await {
            Some(value) => value,
            None => std::future::pending().await,
        }
    }

    /// As [`changed`](Self::changed), but a sender that goes away is
    /// reported, once, as `None`, for a waiter whose wait it ends: the
    /// receiver is dropped with it, so a later call pends.
    pub(crate) async fn changed_or_gone(&mut self) -> Option<T>
    where
        T: Clone,
    {
        if let Some(rx) = &mut self.0 {
            if rx.changed().await.is_ok() {
                return Some(rx.borrow_and_update().clone());
            }
            self.0 = None;
            return None;
        }
        std::future::pending().await
    }

    /// Whether a change has landed since the read this watch came from, or
    /// since the last call, marking it seen. A sender that has gone is
    /// asked once more for a value it left unseen, and the receiver goes
    /// with it, so every later call is `false`.
    #[cfg(any(test, feature = "provider-alpaca"))]
    pub(crate) fn take_change(&mut self) -> bool {
        let Some(rx) = &mut self.0 else {
            return false;
        };
        match rx.has_changed() {
            Ok(true) => {
                rx.borrow_and_update();
                true
            }
            Ok(false) => false,
            Err(_) => {
                let changed = rx.borrow_and_update().has_changed();
                self.0 = None;
                changed
            }
        }
    }
}

/// One read of a source for a connect: its value with the watch on which the
/// next change arrives, or, with no value yet (a disabled provider, no
/// credentials provisioned), that watch alone. A read never leaves a caller
/// holding a value without the watch that goes with it. The watch carries
/// `W`, which is the value's own type unless a source names a value it does
/// not hold, as an environment credential source does.
pub(crate) enum WatchRead<V, W = V> {
    /// A value; the watch has a receiver while the sender can still change
    /// it, and none for a static source.
    Value { value: V, rx: Watched<Option<W>> },
    /// No value yet, and the watch that delivers one.
    Empty(Watched<Option<W>>),
}

impl<V, W> WatchRead<V, W> {
    /// The value, if there is one, and the watch.
    pub(crate) fn split(self) -> (Option<V>, Watched<Option<W>>) {
        match self {
            Self::Value { value, rx } => (Some(value), rx),
            Self::Empty(rx) => (None, rx),
        }
    }
}

/// Read `rx` for one connect. The value and the seen-marker come from one
/// `borrow_and_update` on a clone of `rx`, so the watch handed back reports
/// exactly the changes that land after this read. A sender already gone can
/// change nothing more, so the watch then has no receiver, as a static
/// source's does, and a wait on it never ends.
pub(crate) fn read_watch<T: Clone>(rx: &watch::Receiver<Option<T>>) -> WatchRead<T> {
    let mut rx = rx.clone();
    let gone = rx.has_changed().is_err();
    let value = rx.borrow_and_update().clone();
    let rx = Watched((!gone).then_some(rx));
    match value {
        Some(value) => WatchRead::Value { value, rx },
        None => WatchRead::Empty(rx),
    }
}

impl<T: Clone> SettingsSource<T> {
    /// The current settings, or `None` when a `Watch` source is disabled.
    pub fn current(&self) -> Option<T> {
        match self {
            Self::Static(s) => Some(s.clone()),
            Self::Watch(rx) => rx.borrow().clone(),
        }
    }

    /// Read the source for one connect (see [`WatchRead`]): the settings, or
    /// `Empty` while disabled. A `Watch` source is read as [`read_watch`]
    /// says.
    pub(crate) fn read(&self) -> WatchRead<T> {
        match self {
            Self::Static(s) => WatchRead::Value {
                value: s.clone(),
                rx: Watched(None),
            },
            Self::Watch(rx) => read_watch(rx),
        }
    }
}

// ---------------------------------------------------------------------------
// Task slot
// ---------------------------------------------------------------------------

/// A provider's background task as its slot reaches it: none until the
/// first live session, then one that takes commands. The slot holds no
/// handle to the task itself: the task ends when its command channel
/// closes, so how the slot holds the channel's sender, its [`Hold`] `H`,
/// decides how long the task lives. A task that has ended (a defensive
/// exit, a panic) is replaced by the next session that attaches.
///
/// The lock guards the slot's own state, so a provider holds its slot
/// plainly and every session's `start_live` shares it.
pub(crate) struct TaskSlot<Cmd, H: Hold<Cmd>> {
    spawn: Box<dyn Fn(H::Rx) + Send + Sync>,
    held: std::sync::Mutex<Option<H::Held>>,
}

/// How a [`TaskSlot`] holds its task's command sender, and so how long the
/// task lives, with the channel that hold commands it over.
pub(crate) trait Hold<Cmd> {
    /// The sender a session commands the task with.
    type Tx;
    /// The receiver the task takes its commands from.
    type Rx;
    /// What the slot keeps of the sender.
    type Held;

    /// A fresh channel, and what the slot keeps of its sender.
    fn channel() -> (Self::Tx, Self::Rx, Self::Held);

    /// The sender of a task still running, from what the slot keeps of it.
    fn live(held: &Self::Held) -> Option<Self::Tx>;
}

/// The slot holds the sender, so the task lives as long as the provider
/// does, past its last session: the Alpaca hub, which keeps its venue
/// connection up with no pair routed, so the next subscribe finds it
/// connected rather than connecting and authenticating again. Its channel
/// is bounded at 64 commands.
#[cfg(feature = "provider-alpaca")]
pub(crate) enum Strong {}

#[cfg(feature = "provider-alpaca")]
impl<Cmd> Hold<Cmd> for Strong {
    type Tx = tokio::sync::mpsc::Sender<Cmd>;
    type Rx = tokio::sync::mpsc::Receiver<Cmd>;
    type Held = tokio::sync::mpsc::Sender<Cmd>;

    fn channel() -> (Self::Tx, Self::Rx, Self::Held) {
        /// The channel's command capacity.
        const COMMANDS: usize = 64;
        let (tx, rx) = tokio::sync::mpsc::channel(COMMANDS);
        (tx.clone(), rx, tx)
    }

    fn live(held: &Self::Held) -> Option<Self::Tx> {
        (!held.is_closed()).then(|| held.clone())
    }
}

/// The slot holds the sender weakly, so the task lives while a session's
/// handle or subscription holds a sender, and ends with the last: the Yahoo
/// poller, which keeps no connection, only the routes it polls, and has
/// nothing to fetch without a subscriber. Its channel is unbounded, as a
/// handle's drop sends its detach without waiting.
#[cfg(feature = "provider-yahoo")]
pub(crate) enum Weak {}

#[cfg(feature = "provider-yahoo")]
impl<Cmd> Hold<Cmd> for Weak {
    type Tx = tokio::sync::mpsc::UnboundedSender<Cmd>;
    type Rx = tokio::sync::mpsc::UnboundedReceiver<Cmd>;
    type Held = tokio::sync::mpsc::WeakUnboundedSender<Cmd>;

    fn channel() -> (Self::Tx, Self::Rx, Self::Held) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let held = tx.downgrade();
        (tx, rx, held)
    }

    fn live(held: &Self::Held) -> Option<Self::Tx> {
        held.upgrade().filter(|tx| !tx.is_closed())
    }
}

impl<Cmd, H: Hold<Cmd>> TaskSlot<Cmd, H> {
    /// A slot with no task running; `spawn` starts one on a fresh channel's
    /// receiver.
    pub(crate) fn new(spawn: impl Fn(H::Rx) + Send + Sync + 'static) -> Self {
        Self {
            spawn: Box::new(spawn),
            held: std::sync::Mutex::new(None),
        }
    }

    /// The task's command sender, spawning the task if none runs or the
    /// last one has ended. A task that has ended has dropped its receiver,
    /// so [`Hold::live`] finds no sender and it is replaced like an idle
    /// slot, rather than handed out to answer every later command with
    /// `SessionClosed`.
    ///
    /// The lock is never held across an await, and the slot is written only
    /// after `spawn` has returned, so a lock poisoned by a spawn that
    /// panicked still guards a consistent slot, which is taken as it is.
    pub(crate) fn ensure(&self) -> H::Tx {
        let mut held = self
            .held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(tx) = held.as_ref().and_then(H::live) {
            return tx;
        }
        let (tx, rx, keep) = H::channel();
        (self.spawn)(rx);
        *held = Some(keep);
        tx
    }
}

/// The tasks a test's spawn closure started, in order, so a test counts the
/// spawns and awaits a task's end through the closure it passes a slot.
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct Spawned(std::sync::Arc<std::sync::Mutex<Vec<Option<JoinHandle<()>>>>>);

#[cfg(test)]
impl Spawned {
    /// Keep `task`, the next one started.
    pub(crate) fn record(&self, task: JoinHandle<()>) {
        self.0.lock().unwrap().push(Some(task));
    }

    /// A spawn hook for a slot's constructor that keeps each task it is
    /// handed.
    pub(crate) fn recorder(&self) -> impl Fn(JoinHandle<()>) + Send + Sync + 'static {
        let spawned = self.clone();
        move |task| spawned.record(task)
    }

    /// How many tasks were started.
    pub(crate) fn count(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    /// The last task started, if it was not already taken.
    pub(crate) fn take_last(&self) -> Option<JoinHandle<()>> {
        self.0.lock().unwrap().last_mut().and_then(Option::take)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "provider-alpaca")]
    use super::Strong;
    #[cfg(feature = "provider-yahoo")]
    use super::Weak;
    use super::{SettingsSource, Spawned, TaskSlot, WatchRead, Watched};

    /// A slot whose task has ended (a bounded channel, held strongly, as the
    /// hub's is) is respawned by the next `ensure`; a live task is reused.
    #[cfg(feature = "provider-alpaca")]
    #[tokio::test]
    async fn an_ended_bounded_task_is_respawned_by_the_next_ensure() {
        let spawned = Spawned::default();
        let slot = TaskSlot::<(), Strong>::new({
            let spawned = spawned.clone();
            move |mut rx| {
                spawned.record(tokio::spawn(async move {
                    // Ends on the first command.
                    rx.recv().await;
                }));
            }
        });
        let first = slot.ensure();
        assert!(first.same_channel(&slot.ensure()), "a live task is reused");
        assert_eq!(spawned.count(), 1);
        first.send(()).await.unwrap();
        first.closed().await;
        let second = slot.ensure();
        assert!(
            !second.same_channel(&first),
            "a fresh task, not the dead one"
        );
        assert!(!second.is_closed());
        assert_eq!(spawned.count(), 2);
    }

    /// The same for an unbounded channel held weakly, as the poller's is;
    /// and a weakly held task lives only while a sender does: with the slot
    /// still there, dropping the last handed-out sender ends it.
    #[cfg(feature = "provider-yahoo")]
    #[tokio::test]
    async fn an_ended_unbounded_task_is_respawned_by_the_next_ensure() {
        let spawned = Spawned::default();
        let slot = TaskSlot::<(), Weak>::new({
            let spawned = spawned.clone();
            move |mut rx| {
                spawned.record(tokio::spawn(async move {
                    // Ends on the first command, or once no sender is left.
                    rx.recv().await;
                }));
            }
        });
        let first = slot.ensure();
        assert!(first.same_channel(&slot.ensure()), "a live task is reused");
        let first_task = spawned.take_last().expect("the first task");
        first.send(()).unwrap();
        first.closed().await;
        first_task
            .await
            .expect("the first task ended on its command");
        let second = slot.ensure();
        assert!(
            !second.same_channel(&first),
            "a fresh task, not the dead one"
        );
        assert_eq!(spawned.count(), 2);

        let second_task = spawned.take_last().expect("the second task");
        drop(second);
        tokio::time::timeout(std::time::Duration::from_secs(5), second_task)
            .await
            .expect("the task ends once no sender is left, the slot's included")
            .expect("without a panic");
        assert_eq!(spawned.count(), 2, "the slot is still there");
        drop(slot);
    }

    /// A read of a watched source carries the receiver with its value, and
    /// that receiver reports only a change after the read; a disabled source
    /// hands over the receiver alone.
    #[test]
    fn a_read_carries_the_receiver_its_value_came_from() {
        let (tx, rx) = tokio::sync::watch::channel(None);
        let source = SettingsSource::Watch(rx);
        let WatchRead::Empty(Watched(Some(disabled_rx))) = source.read() else {
            panic!("disabled, with a receiver");
        };
        assert!(!disabled_rx.has_changed().unwrap());
        tx.send(Some(1_u32)).unwrap();
        assert!(disabled_rx.has_changed().unwrap());

        let WatchRead::Value {
            value,
            rx: Watched(Some(enabled_rx)),
        } = source.read()
        else {
            panic!("enabled, with a receiver");
        };
        assert_eq!(value, 1);
        assert!(!enabled_rx.has_changed().unwrap(), "the read value is seen");
        tx.send(Some(2)).unwrap();
        assert!(enabled_rx.has_changed().unwrap());

        assert!(matches!(
            SettingsSource::Static(7_u32).read(),
            WatchRead::Value {
                value: 7,
                rx: Watched(None)
            }
        ));

        drop(tx);
        assert!(
            matches!(
                source.read(),
                WatchRead::Value {
                    value: 2,
                    rx: Watched(None)
                }
            ),
            "with the sender gone the settings come with no receiver"
        );
    }

    #[test]
    fn static_source_is_always_enabled() {
        let src = SettingsSource::Static(7_u32);
        assert_eq!(src.current(), Some(7));
        assert!(src.read().split().1.0.is_none());
    }

    #[test]
    fn watch_source_none_is_disabled_and_tracks_updates() {
        let (tx, rx) = tokio::sync::watch::channel(None);
        let src = SettingsSource::Watch(rx);
        assert_eq!(src.current(), None);
        tx.send(Some(7_u32)).unwrap();
        assert_eq!(src.current(), Some(7));
    }

    /// A watch taken from a read reports only what lands after the read,
    /// once each.
    #[test]
    fn take_change_reports_each_change_after_the_read_once() {
        let (tx, rx) = tokio::sync::watch::channel(None);
        let src = SettingsSource::Watch(rx);
        tx.send(Some(1_u32)).unwrap();
        let mut watched = src.read().split().1;
        assert!(!watched.take_change(), "a send before the read is seen");
        tx.send(Some(2)).unwrap();
        assert!(watched.take_change());
        assert!(!watched.take_change());
    }

    /// A value the sender left before going is reported once; after that,
    /// with nothing left to change, never again.
    #[test]
    fn take_change_reports_a_last_value_once_the_sender_goes() {
        let (tx, rx) = tokio::sync::watch::channel(None);
        let src = SettingsSource::Watch(rx);
        let mut watched = src.read().split().1;
        tx.send(Some(1_u32)).unwrap();
        drop(tx);
        assert!(watched.take_change());
        assert!(watched.0.is_none(), "the receiver is dropped");
        assert!(!watched.take_change());
    }

    /// A sender that goes having left nothing unseen is no change.
    #[test]
    fn take_change_ignores_a_sender_gone_with_nothing_new() {
        let (tx, rx) = tokio::sync::watch::channel(Some(1_u32));
        let mut watched = Watched(Some(rx));
        drop(tx);
        assert!(!watched.take_change());
        assert!(watched.0.is_none(), "the receiver is dropped");
    }

    /// A send landing while `take_change` runs is never marked seen
    /// without being reported: once a send has completed, a later call
    /// reports it unless an earlier one already did.
    #[test]
    fn take_change_never_swallows_a_concurrent_send() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Barrier};
        for iteration in 0..20_000 {
            let (tx, rx) = tokio::sync::watch::channel(Some(0_u32));
            let mut watched = SettingsSource::Watch(rx).read().split().1;
            let sent = Arc::new(AtomicBool::new(false));
            let start = Arc::new(Barrier::new(2));
            let writer = {
                let sent = Arc::clone(&sent);
                let start = Arc::clone(&start);
                std::thread::spawn(move || {
                    start.wait();
                    for _ in 0..fastrand::u32(0..200) {
                        std::hint::spin_loop();
                    }
                    tx.send(Some(1)).unwrap();
                    sent.store(true, Ordering::SeqCst);
                    tx
                })
            };
            start.wait();
            let reported = loop {
                if watched.take_change() {
                    break true;
                }
                if sent.load(Ordering::SeqCst) {
                    break watched.take_change();
                }
            };
            let _tx = writer.join().unwrap();
            assert!(reported, "send swallowed on iteration {iteration}");
        }
    }

    /// A last value the sender leaves while a read runs is either the value
    /// read or a change the watch reports. Cloning the value lines the sender
    /// up with the read.
    #[test]
    fn a_read_never_loses_the_last_value_of_a_sender_that_goes() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        static READING: AtomicUsize = AtomicUsize::new(0);

        struct Sent(usize);
        impl Clone for Sent {
            fn clone(&self) -> Self {
                READING.fetch_add(1, SeqCst);
                Self(self.0)
            }
        }

        let (senders, sending) = std::sync::mpsc::sync_channel(64);
        let (mut reads, mut lost) = (0, 0);
        let until = std::time::Instant::now() + std::time::Duration::from_secs(1);
        std::thread::scope(|scope| {
            scope.spawn(move || {
                for (n, tx) in sending.into_iter().enumerate() {
                    let tx: tokio::sync::watch::Sender<Option<Sent>> = tx;
                    while READING.load(SeqCst) <= n {
                        std::hint::spin_loop();
                    }
                    tx.send_replace(Some(Sent(1)));
                }
            });
            while std::time::Instant::now() < until {
                reads += 1;
                let (tx, rx) = tokio::sync::watch::channel(Some(Sent(0)));
                let gone = rx.clone();
                senders.send(tx).unwrap();
                let (read, mut watched) = super::read_watch(&rx).split();
                while gone.has_changed().is_ok() {
                    std::hint::spin_loop();
                }
                let newest = read.is_some_and(|read| read.0 == 1);
                lost += usize::from(!newest && !watched.take_change());
            }
            drop(senders);
        });
        assert_eq!(lost, 0, "of {reads} reads");
    }

    #[test]
    fn take_change_ignores_static_sources() {
        assert!(!SettingsSource::Static(1_u32).read().split().1.take_change());
    }

    /// A value the sender left comes first, then its going, once; after that
    /// the wait pends rather than resolving again.
    #[tokio::test(start_paused = true)]
    async fn changed_or_gone_reports_a_gone_sender_once() {
        let (tx, rx) = tokio::sync::watch::channel(0_u32);
        let mut watched = Watched(Some(rx));
        tx.send(1).unwrap();
        drop(tx);
        assert_eq!(watched.changed_or_gone().await, Some(1));
        assert_eq!(watched.changed_or_gone().await, None);
        let later =
            tokio::time::timeout(std::time::Duration::from_secs(1), watched.changed_or_gone())
                .await;
        assert!(later.is_err(), "pends once the sender's going is reported");
    }
}
