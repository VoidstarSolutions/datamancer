//! The event stream of a WebSocket client, and the end its reader puts into.

use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker, ready};

use datamancer_core::MarketEvent;
use futures::Stream;

use super::behind::Behind;
use crate::clock::wall_clock;

/// The event stream of a [`WsClient`](super::WsClient): what the daemon sent
/// for the session, in order.
///
/// It holds up to [`event_buffer`](super::WsConfig::event_buffer) events not
/// yet read. The connection is read on when it is full, and what does not fit
/// is dropped as that field says: each pair's loss is told in a
/// [`Gap`](datamancer_core::ControlKind::Gap) made here.
///
/// Once the connection has ended the stream yields what it holds and is owed,
/// then ends.
pub struct WsEvents(Arc<Mutex<Held>>);

/// Where the events of a [`WsEvents`] are put. Dropped, it ends the stream,
/// behind what that still holds.
pub(super) struct EventsIn(Weak<Mutex<Held>>);

struct Held {
    behind: Behind,
    /// Whether [`EventsIn`] is gone.
    ended: bool,
    /// Whether an event found no room since the reader last had none to read.
    warned: bool,
    /// The task that waits for an event.
    waiting: Option<Waker>,
}

pub(super) fn channel(buffer: usize) -> (EventsIn, WsEvents) {
    let held = Arc::new(Mutex::new(Held {
        behind: Behind::new(buffer, wall_clock),
        ended: false,
        warned: false,
        waiting: None,
    }));
    (EventsIn(Arc::downgrade(&held)), WsEvents(held))
}

impl EventsIn {
    /// Put `event`, which never waits. Nothing is kept of it once the stream
    /// was dropped.
    ///
    /// The first that finds no room is warned of, and no other until the reader
    /// has caught up.
    pub(super) fn put(&self, event: MarketEvent) {
        let overflowed = self.change(|held| {
            let owed = !held.behind.take(event);
            (owed && !std::mem::replace(&mut held.warned, true)).then(|| held.behind.capacity())
        });
        if let Some(event_buffer) = overflowed.flatten() {
            tracing::warn!(
                event_buffer,
                "the event stream is read too slowly for its buffer; what does not fit is dropped"
            );
        }
    }

    fn change<T>(&self, change: impl FnOnce(&mut Held) -> T) -> Option<T> {
        let held = self.0.upgrade()?;
        let (changed, waiting) = {
            let mut held = lock(&held);
            (change(&mut held), held.waiting.take())
        };
        if let Some(waiting) = waiting {
            waiting.wake();
        }
        Some(changed)
    }
}

impl Drop for EventsIn {
    fn drop(&mut self) {
        self.change(|held| held.ended = true);
    }
}

impl Stream for WsEvents {
    type Item = MarketEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<MarketEvent>> {
        let turn = ready!(tokio::task::coop::poll_proceed(cx));
        let mut held = lock(&self.0);
        let event = held.behind.next();
        if event.is_none() && !held.ended {
            held.warned = false;
            let stale = held.waiting.replace(cx.waker().clone());
            drop(held);
            drop(stale);
            return Poll::Pending;
        }
        turn.made_progress();
        Poll::Ready(event)
    }
}

impl fmt::Debug for WsEvents {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WsEvents").finish_non_exhaustive()
    }
}

fn lock(held: &Mutex<Held>) -> MutexGuard<'_, Held> {
    held.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use datamancer_core::{
        Control, ControlKind, EventKind, GapSpan, Instrument, MarketEvent, Price, ProviderId,
        Quantity, Seq, SubscriptionRef, Timestamp, Trade,
    };
    use futures::{FutureExt as _, StreamExt as _};

    use super::{channel, wall_clock};
    use crate::test_log::logged;

    fn trade(n: u64) -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("test"), "A"),
            source_ts: Timestamp(i64::try_from(n).unwrap()),
            rx_ts: Timestamp(0),
            seq: Seq(n),
            price: Price(1),
            size: Quantity::from_raw(1),
        })
    }

    #[tokio::test]
    async fn a_waiting_reader_is_woken_by_an_event_and_by_the_end() {
        let (events_in, mut events) = channel(4);
        let reader = tokio::spawn(async move { (events.next().await, events.next().await) });
        tokio::task::yield_now().await;
        events_in.put(trade(1));
        tokio::task::yield_now().await;
        assert!(!reader.is_finished());
        drop(events_in);
        assert_eq!(reader.await.unwrap(), (Some(trade(1)), None));
    }

    /// The gap is made here, so it carries this client's clock.
    #[tokio::test]
    async fn an_ended_stream_yields_what_it_holds_and_is_owed() {
        let (events_in, events) = channel(2);
        let before = wall_clock();
        for n in 1..=5 {
            events_in.put(trade(n));
        }
        drop(events_in);
        let given: Vec<_> = events.collect().await;
        let [first, second, MarketEvent::Control(Control { at, kind })] = given.as_slice() else {
            panic!("{given:?}")
        };
        assert_eq!([first, second], [&trade(1), &trade(2)]);
        assert!((before..=wall_clock()).contains(at), "{at:?}");
        let MarketEvent::Trade(Trade { instrument, .. }) = trade(1) else {
            unreachable!()
        };
        let subscription = SubscriptionRef {
            instrument,
            kind: EventKind::Trade,
        };
        let span = Some(GapSpan::new(Timestamp(3), Timestamp(6)));
        assert_eq!(*kind, ControlKind::Gap { subscription, span });
    }

    /// Falling behind is warned of with the bound to raise, once until the
    /// reader has caught up.
    #[test]
    fn a_reader_that_falls_behind_is_warned_of_once_each_time() {
        let (events_in, mut events) = channel(2);
        let mut read = || events.next().now_or_never().flatten();
        let fits = logged(|| (1..=2).for_each(|n| events_in.put(trade(n))));
        assert_eq!(fits, "");
        for _ in 0..2 {
            let log = logged(|| {
                for n in 3..=9 {
                    events_in.put(trade(n));
                    // Room for one, and still behind.
                    assert!(read().is_some());
                    events_in.put(trade(n));
                    events_in.put(trade(n));
                }
            });
            assert_eq!(log.lines().count(), 1, "{log}");
            assert!(log.contains("event_buffer=2"), "{log}");
            while read().is_some() {}
        }
    }

    #[test]
    fn a_dropped_stream_keeps_nothing() {
        let (events_in, events) = channel(2);
        events_in.put(trade(1));
        let held = Arc::downgrade(&events.0);
        drop(events);
        events_in.put(trade(2));
        assert!(held.upgrade().is_none());
    }

    /// The two ends run on threads of their own, and the reader often waits:
    /// were a wake-up lost, it would wait for ever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_wake_up_is_lost_between_two_threads() {
        const EVENTS: u64 = 20_000;
        let (events_in, events) = channel(usize::try_from(EVENTS).unwrap());
        let reader = tokio::spawn(events.count());
        let putter = std::thread::spawn(move || {
            for n in 0..EVENTS {
                events_in.put(trade(n));
                if n % 64 == 0 {
                    std::thread::yield_now();
                }
            }
        });
        let count = tokio::time::timeout(std::time::Duration::from_secs(30), reader)
            .await
            .expect("the stream ends");
        assert_eq!(count.unwrap() as u64, EVENTS);
        putter.join().unwrap();
    }

    /// On one thread, a reader with a full buffer before it does not keep
    /// another task waiting until it has read it all.
    #[tokio::test]
    async fn a_full_buffer_leaves_other_tasks_their_turn() {
        let (events_in, mut events) = channel(10_000);
        for n in 0..10_000 {
            events_in.put(trade(n));
        }
        drop(events_in);
        let had_a_turn = Arc::new(AtomicBool::new(false));
        let reader = tokio::spawn({
            let had_a_turn = Arc::clone(&had_a_turn);
            async move {
                while events.next().await.is_some() {
                    if had_a_turn.load(Ordering::Relaxed) {
                        return true;
                    }
                }
                false
            }
        });
        tokio::spawn(async move { had_a_turn.store(true, Ordering::Relaxed) });
        assert!(reader.await.unwrap());
    }
}
