//! Delivery to a live session's sink without ever waiting on it, shared by
//! the Alpaca hub and the Yahoo poller.
//!
//! A provider task serves many sinks, so a send that waits for room in one
//! would stall every other. An [`Outlet`] sends with `try_send` instead: what
//! its sink has no room for is kept in its [`Backlog`], data folded into one
//! gap and controls down to the latest of each [`Class`], and sent before its
//! next event once the sink has room, or sooner, as the task tries again
//! every [`CATCH_UP_EVERY`] while anything is owed. An outlet that ends owing
//! its sink something leaves that behind as a [`Tail`], sent the same way,
//! and still sent once the task has exited, for up to [`TAIL_AT_EXIT_WAIT`].
//!
//! # What a full sink is owed
//!
//! A sink without room is owed, for its subscription, one gap and the latest
//! control of each class, delivered once it has room:
//!
//! - the gap spans every datum and gap it lost, widened by each later loss,
//!   and stays where the loss began, so it comes before the controls that
//!   followed that loss: a sink that loses data and then hears a disconnect,
//!   or its end, hears the gap first;
//! - of the controls, a newer one of a [`Class`] replaces the older and
//!   moves to the back, so they arrive in the order of their latest. An owed
//!   disconnect, connect and disconnect arrive as connect, disconnect; an
//!   owed subscribe failure, then an acknowledgement, as the acknowledgement
//!   alone. A replaced venue error or subscribe failure is logged as a
//!   warning.
//!
//! The subscription's end is the answer that ends it, so it comes after the
//! subscription's last data, or after the gap over it.

use std::time::Duration;

use datamancer_core::{GapSpan, ProviderEvent, SubscribeError, Timestamp};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

/// How often a task tries again to send what full sinks are owed.
pub(super) const CATCH_UP_EVERY: Duration = Duration::from_millis(100);

/// How long a tail a task leaves as it exits waits for its sink to have
/// room. Past it the rest of the tail is dropped, with a warning, and its
/// sink closes without it, so a sink nobody reads holds nothing for long.
pub(super) const TAIL_AT_EXIT_WAIT: Duration = Duration::from_secs(30);

/// The pacing of a task's catch-up: every [`CATCH_UP_EVERY`], a late tick
/// delaying the next rather than bunching. Poll it only while something is
/// owed.
pub(super) fn catch_up_interval() -> tokio::time::Interval {
    let mut every = tokio::time::interval(CATCH_UP_EVERY);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    every
}

/// What a subscribe is refused with when its session's sink closed before
/// the provider's task served it: a fault of the provider, as
/// [`LiveHandle::subscribe`](datamancer_core::LiveHandle::subscribe) says.
pub(super) fn sink_closed_before_subscribe() -> SubscribeError {
    SubscribeError::Provider {
        message: "the session's stream closed before its subscribe was served".to_string(),
    }
}

/// A session's sink as a provider task sends to it: never waiting, and
/// keeping what the sink has no room for in its [`Backlog`].
#[derive(Debug)]
pub(super) struct Outlet {
    sink: mpsc::Sender<ProviderEvent>,
    /// What the sink had no room for, sent before its next event, or by the
    /// task's catch-up while nothing else reaches it.
    backlog: Backlog,
}

impl Outlet {
    /// An outlet onto `sink`, owing it nothing.
    pub(super) fn new(sink: mpsc::Sender<ProviderEvent>) -> Self {
        Self {
            sink,
            backlog: Backlog::default(),
        }
    }

    /// Send `ev` to the sink without waiting: after the backlog, once that
    /// has gone, and into the backlog while the sink has no room. A closed
    /// sink takes nothing.
    pub(super) fn deliver(&mut self, ev: ProviderEvent) {
        if !self.backlog.catch_up(&self.sink) {
            self.backlog.keep(ev);
        } else if let Err(TrySendError::Full(ev)) = self.sink.try_send(ev) {
            self.backlog.keep(ev);
        }
    }

    /// Send what the sink is owed, as far as it has room: whether all of it
    /// went.
    pub(super) fn catch_up(&mut self) -> bool {
        self.backlog.catch_up(&self.sink)
    }

    /// Whether the sink is owed anything.
    pub(super) fn owes(&self) -> bool {
        !self.backlog.is_empty()
    }

    /// Whether the sink's receiver has gone.
    pub(super) fn is_closed(&self) -> bool {
        self.sink.is_closed()
    }

    /// Resolves once the sink's receiver has gone.
    #[cfg(feature = "provider-alpaca")]
    pub(super) async fn closed(&self) {
        self.sink.closed().await;
    }

    /// The outlet's last word: what the sink is still owed, kept in `tails`
    /// until it has room, so a session that lost data before its outlet
    /// ended still hears the gap, and whatever was delivered last, its end
    /// among it. An outlet that owes nothing drops its sink here.
    pub(super) fn end(self, tails: &mut Tails) {
        if self.owes() {
            tails.push(Tail(self));
        }
    }
}

/// What a full sink is owed, in the order it goes once the sink has room:
/// the controls it had no room for, the last of each [`Class`], and a gap
/// spanning the data it lost, kept as the [module doc](self#what-a-full-sink-is-owed)
/// says.
#[derive(Debug, Default)]
pub(super) struct Backlog {
    /// The gap over what the sink lost, owed where the loss began.
    gap: Option<Stamped<GapSpan>>,
    /// The latest control of each [`Class`].
    controls: Controls,
    /// The stamp the next newly owed event takes.
    next: u64,
}

/// One owed event, stamped when it came to be owed: the backlog sends
/// lowest stamp first.
#[derive(Debug)]
struct Stamped<T> {
    stamp: u64,
    what: T,
}

/// Which of a full sink's owed controls a newer one replaces: one of the
/// same class.
#[derive(Debug, Clone, Copy)]
enum Class {
    /// The link coming up: [`ProviderEvent::Connected`]. A connect and a
    /// disconnect are classed apart, so a sink owed a reconnect hears its
    /// disconnect and its connect, and its session counts the reconnect.
    Connected,
    /// The link going down: [`ProviderEvent::Disconnected`].
    Disconnected,
    /// The subscription's answer, as the session holds it: an
    /// acknowledgement or end ([`ProviderEvent::Subscription`]) or a
    /// failure ([`ProviderEvent::SubscribeFailed`]).
    Subscription,
    /// The data's state: [`ProviderEvent::DataState`].
    DataState,
    /// A venue error that names no subscription: [`ProviderEvent::Error`].
    Error,
}

/// One owed control slot.
type Slot = Option<Stamped<ProviderEvent>>;

/// The latest owed control of each [`Class`], a slot per class. A class
/// with no arm in [`Self::slot`], or a slot not named in the destructure of
/// [`Self::slots`], does not compile; a slot named there but left out of
/// the list it returns is an unused binding, which warns, and CI's clippy
/// runs with warnings denied. The `every_class_has_its_own_slot` test
/// checks that no two classes share a slot and that [`Self::slots`] yields
/// one per class.
#[derive(Debug, Default)]
struct Controls {
    connected: Slot,
    disconnected: Slot,
    subscription: Slot,
    data_state: Slot,
    error: Slot,
}

impl Controls {
    /// The slot of `class`.
    fn slot(&mut self, class: Class) -> &mut Slot {
        match class {
            Class::Connected => &mut self.connected,
            Class::Disconnected => &mut self.disconnected,
            Class::Subscription => &mut self.subscription,
            Class::DataState => &mut self.data_state,
            Class::Error => &mut self.error,
        }
    }

    /// Every slot.
    fn slots(&self) -> impl Iterator<Item = &Slot> {
        let Self {
            connected,
            disconnected,
            subscription,
            data_state,
            error,
        } = self;
        [connected, disconnected, subscription, data_state, error].into_iter()
    }

    /// Every slot, mutably.
    fn slots_mut(&mut self) -> impl Iterator<Item = &mut Slot> {
        let Self {
            connected,
            disconnected,
            subscription,
            data_state,
            error,
        } = self;
        [connected, disconnected, subscription, data_state, error].into_iter()
    }
}

/// The gap over a datum lost at source time `at`: `[at, at + 1)`, or the
/// last span a [`Timestamp`] can hold for a datum at its last time, so it
/// is never empty.
fn datum_gap(at: Timestamp) -> GapSpan {
    let from = at.0.min(i64::MAX - 1);
    GapSpan::new(Timestamp(from), Timestamp(from + 1))
}

/// Warn that `owed`, owed to a full sink, was replaced by a newer event of
/// its [`Class`] before the sink had room for it, when it carries text the
/// newer one may not: a venue error or a subscribe failure.
fn warn_replaced(owed: &ProviderEvent) {
    match owed {
        ProviderEvent::Error { message } => {
            tracing::warn!(%message, "a venue error owed to a full sink was replaced by a newer one");
        }
        ProviderEvent::SubscribeFailed { message } => {
            tracing::warn!(%message, "a subscribe failure owed to a full sink was replaced by a newer one");
        }
        _ => {}
    }
}

impl Backlog {
    /// Whether nothing is owed.
    fn is_empty(&self) -> bool {
        self.gap.is_none() && self.controls.slots().all(Option::is_none)
    }

    /// What the sink is owed, oldest first, for a test to read.
    #[cfg(test)]
    pub(super) fn owed(&self) -> Vec<ProviderEvent> {
        let gap = self.gap.iter().map(|lost| {
            let span = lost.what.clone();
            (lost.stamp, ProviderEvent::Gap { span })
        });
        let controls = self.controls.slots().flatten();
        let mut owed: Vec<_> = gap
            .chain(controls.map(|owed| (owed.stamp, owed.what.clone())))
            .collect();
        owed.sort_by_key(|(stamp, _)| *stamp);
        owed.into_iter().map(|(_, ev)| ev).collect()
    }

    /// Keep `ev`, which the sink had no room for: data widens the owed gap,
    /// or starts one at the back, as does a gap; a control is owed at the
    /// back in place of any older one of its [`Class`]. A venue error or a
    /// subscribe failure replaced that way is logged as a warning, so its
    /// text is not lost unseen.
    pub(super) fn keep(&mut self, ev: ProviderEvent) {
        let class = match ev {
            ProviderEvent::Data(data) => return self.lose(datum_gap(data.source_ts())),
            ProviderEvent::Gap { span } => return self.lose(span),
            ProviderEvent::Connected => Class::Connected,
            ProviderEvent::Disconnected { .. } => Class::Disconnected,
            ProviderEvent::Subscription { .. } | ProviderEvent::SubscribeFailed { .. } => {
                Class::Subscription
            }
            ProviderEvent::DataState { .. } => Class::DataState,
            ProviderEvent::Error { .. } => Class::Error,
        };
        let stamp = self.stamp();
        let slot = self.controls.slot(class);
        if let Some(replaced) = slot.replace(Stamped { stamp, what: ev }) {
            warn_replaced(&replaced.what);
        }
    }

    /// Owe the loss of `span`: widen the owed gap over it, or owe it as a
    /// gap at the back.
    fn lose(&mut self, span: GapSpan) {
        if let Some(lost) = &mut self.gap {
            lost.what = GapSpan::new(
                lost.what.from_source_ts.min(span.from_source_ts),
                lost.what.to_source_ts.max(span.to_source_ts),
            );
        } else {
            let stamp = self.stamp();
            self.gap = Some(Stamped { stamp, what: span });
        }
    }

    /// The stamp of an event newly owed, after every one owed before it.
    fn stamp(&mut self) -> u64 {
        let stamp = self.next;
        self.next += 1;
        stamp
    }

    /// Take the oldest owed event, if any.
    fn pop_oldest(&mut self) -> Option<ProviderEvent> {
        let oldest_control = self
            .controls
            .slots_mut()
            .filter_map(|slot| Some((slot.as_ref()?.stamp, slot)))
            .min_by_key(|(stamp, _)| *stamp);
        match (self.gap.as_ref().map(|lost| lost.stamp), oldest_control) {
            (Some(gap), Some((control, slot))) if control < gap => {
                slot.take().map(|owed| owed.what)
            }
            (Some(_), _) => self
                .gap
                .take()
                .map(|lost| ProviderEvent::Gap { span: lost.what }),
            (None, oldest) => oldest
                .and_then(|(_, slot)| slot.take())
                .map(|owed| owed.what),
        }
    }

    /// Send what `sink` is owed, as far as it has room: whether all of it
    /// went. A closed sink is owed nothing more.
    fn catch_up(&mut self, sink: &mpsc::Sender<ProviderEvent>) -> bool {
        while !self.is_empty() {
            match sink.try_reserve() {
                Ok(room) => {
                    if let Some(ev) = self.pop_oldest() {
                        room.send(ev);
                    }
                }
                Err(TrySendError::Full(())) => return false,
                Err(TrySendError::Closed(())) => break,
            }
        }
        if sink.is_closed() {
            *self = Self::default();
        }
        true
    }
}

/// The tail of an outlet that has ended while its sink was full: what the
/// sink is still owed, its end among it. The task keeps it and sends it as
/// the sink has room; a task that exits leaves it to [`Tail::deliver`].
#[derive(Debug)]
pub(super) struct Tail(Outlet);

impl Tail {
    /// Send the sink all it is owed, waiting for room, for at most
    /// [`TAIL_AT_EXIT_WAIT`], then drop the sink. A closed sink is owed
    /// nothing more.
    async fn deliver(self) {
        let Outlet { sink, mut backlog } = self.0;
        let sent = tokio::time::timeout(TAIL_AT_EXIT_WAIT, async {
            while let Some(ev) = backlog.pop_oldest() {
                if sink.send(ev).await.is_err() {
                    return;
                }
            }
        })
        .await;
        if sent.is_err() {
            tracing::warn!(
                "a sink stayed full past its provider task's exit; what it was owed, its end among it, is dropped"
            );
        }
    }
}

/// The tails of the outlets that ended with their sinks full.
pub(super) type Tails = Vec<Tail>;

/// Send every tail what it is owed, as far as each has room, without
/// waiting on any; drop the tails that have gone.
pub(super) fn catch_up_tails(tails: &mut Tails) {
    tails.retain_mut(|tail| !tail.0.catch_up());
}

/// Leave each tail, as its task exits, to a task of its own, so the exit
/// waits on no sink and each sink still hears what it is owed, its end
/// among it.
pub(super) fn leave_tails(tails: Tails) {
    for tail in tails {
        drop(tokio::spawn(tail.deliver()));
    }
}

#[cfg(test)]
mod tests {
    use super::{Backlog, Class, Controls, Stamped};
    use datamancer_core::{
        Instrument, Price, ProviderData, ProviderEvent, ProviderId, ProviderTrade, Quantity,
        Timestamp,
    };

    fn trade_at(ts: i64) -> ProviderEvent {
        ProviderEvent::Data(ProviderData::Trade(ProviderTrade {
            instrument: Instrument::from_static(ProviderId::from_static("p"), "AAPL"),
            source_ts: Timestamp(ts),
            rx_ts: Timestamp(1),
            price: Price::from_f64_round(1.0),
            size: Quantity::from_units(1),
        }))
    }

    /// Every class indexes a slot of its own.
    #[test]
    fn every_class_has_its_own_slot() {
        let classes = [
            Class::Connected,
            Class::Disconnected,
            Class::Subscription,
            Class::DataState,
            Class::Error,
        ];
        for class in classes {
            match class {
                Class::Connected
                | Class::Disconnected
                | Class::Subscription
                | Class::DataState
                | Class::Error => {}
            }
        }
        let mut controls = Controls::default();
        for (stamp, class) in (0..).zip(classes) {
            let what = ProviderEvent::Connected;
            assert!(
                controls
                    .slot(class)
                    .replace(Stamped { stamp, what })
                    .is_none(),
                "{class:?} has a slot no other class took"
            );
        }
        assert_eq!(controls.slots().flatten().count(), classes.len());
    }

    /// A datum a full sink loses is owed a gap that is not empty, at the
    /// last time a `Timestamp` holds too, where the gap is the last span a
    /// half-open span can be.
    #[test]
    fn a_datum_lost_at_the_last_timestamp_is_owed_a_gap_that_is_not_empty() {
        for ts in [0, i64::MAX - 1, i64::MAX] {
            let mut backlog = Backlog::default();
            backlog.keep(trade_at(ts));
            let owed = backlog.owed();
            let [ProviderEvent::Gap { span }] = owed.as_slice() else {
                panic!("one gap owed: {owed:?}");
            };
            assert!(
                span.from_source_ts < span.to_source_ts,
                "empty gap {span:?}"
            );
            assert!(
                span.from_source_ts <= Timestamp(ts),
                "gap starts after the datum {span:?}"
            );
            assert!(
                Timestamp(ts) < span.to_source_ts || span.to_source_ts == Timestamp(i64::MAX),
                "gap ends before the datum {span:?}"
            );
        }
    }
}
