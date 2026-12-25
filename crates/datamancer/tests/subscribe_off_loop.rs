//! A client's subscribe is checked at once and opened beside its event
//! stream: what the stream is told of a pair while its open is in flight,
//! and that the client's other pairs are not held up by it.

mod common;

use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::endable::{EndableProvider, aapl, fake_requested, msft, trade, trade_of};
use datamancer::{
    ClientSession, ControlKind, Datamancer, Error, EventKind, EventStream, Instrument, LiveScope,
    MarketDataState, MarketEvent, PersistenceOptions, ProviderEvent, ProviderId, Queued, Result,
    Subscribed, SubscriptionState,
};
use futures::StreamExt;
use tokio::sync::{Mutex, Notify, mpsc};

type Sink = Arc<Mutex<Option<mpsc::Sender<ProviderEvent>>>>;

/// The scope every subscribe here asks for.
const SCOPE: LiveScope = LiveScope::unseeded();

/// Longer than anything here takes on the paused clock, unless it waits on a
/// gate.
const SETTLE: Duration = Duration::from_millis(100);

const UP: SubscriptionState = SubscriptionState::Up {
    data: MarketDataState::Unknown,
};

fn datamancer(provider: EndableProvider) -> Datamancer {
    Datamancer::builder()
        .provider(Box::new(provider))
        .build()
        .unwrap()
}

async fn subscribe(client: &ClientSession, instrument: Instrument) -> Result<Subscribed> {
    client
        .subscribe(
            instrument,
            EventKind::Trade,
            SCOPE,
            PersistenceOptions::default(),
        )
        .await
}

fn queue_subscribe(client: &ClientSession, instrument: Instrument) -> Queued<Subscribed> {
    client
        .queue_subscribe(
            instrument,
            EventKind::Trade,
            SCOPE,
            PersistenceOptions::default(),
        )
        .expect("queue the subscribe")
}

/// The sender of the live start made last.
async fn live_sender(sink: &Sink) -> mpsc::Sender<ProviderEvent> {
    sink.lock().await.take().expect("live started")
}

/// Everything the stream yields until it is quiet for [`SETTLE`].
async fn read_quiet(events: &mut EventStream) -> Vec<MarketEvent> {
    let mut read = Vec::new();
    while let Ok(Some(event)) = tokio::time::timeout(SETTLE, events.next()).await {
        read.push(event);
    }
    read
}

fn queue_unsubscribe(client: &ClientSession, instrument: Instrument) -> Queued<()> {
    client
        .queue_unsubscribe(instrument, EventKind::Trade)
        .expect("queue the unsubscribe")
}

async fn assert_unanswered<T: Debug>(queued: &mut Queued<T>) {
    let answer = tokio::time::timeout(SETTLE, queued).await;
    assert!(
        answer.is_err(),
        "the open is still in flight, got {answer:?}"
    );
}

/// The state `event` tells, and of which instrument.
fn state_of(event: &MarketEvent) -> Option<(&Instrument, SubscriptionState)> {
    let MarketEvent::Control(control) = event else {
        return None;
    };
    let ControlKind::Stream {
        subscription,
        state,
    } = &control.kind
    else {
        return None;
    };
    Some((&subscription.instrument, *state))
}

/// The states `events` tell of `instrument`, in order.
fn states(events: &[MarketEvent], instrument: &Instrument) -> Vec<SubscriptionState> {
    events
        .iter()
        .filter_map(state_of)
        .filter(|(of, _)| *of == instrument)
        .map(|(_, state)| state)
        .collect()
}

/// A subscribe that waits on its pair's teardown does not delay another
/// pair's events.
#[tokio::test(start_paused = true)]
async fn a_subscribe_waiting_on_a_teardown_does_not_delay_another_pairs_events() {
    let sink = Sink::default();
    let gate = Arc::new(Notify::new());
    let dm = datamancer(EndableProvider {
        gate: Some(gate.clone()),
        ..EndableProvider::new(sink.clone())
    });
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    subscribe(&client, msft()).await.unwrap();
    let msft_feed = live_sender(&sink).await;
    subscribe(&client, aapl()).await.unwrap();
    client.unsubscribe(aapl(), EventKind::Trade).await.unwrap();
    read_quiet(&mut events).await;

    let mut again = queue_subscribe(&client, aapl());
    msft_feed.send(trade_of(msft(), 1)).await.unwrap();
    let until_print = async {
        let mut read = Vec::new();
        loop {
            let event = events.next().await.expect("the stream is open");
            let print = matches!(&event, MarketEvent::Trade(t) if t.instrument == msft());
            read.push(event);
            if print {
                return read;
            }
        }
    };
    let read = tokio::time::timeout(Duration::from_secs(1), until_print)
        .await
        .expect("the MSFT print waited on the AAPL subscribe");
    assert_eq!(states(&read, &aapl()), [SubscriptionState::Pending]);
    assert_unanswered(&mut again).await;
    let after = read_quiet(&mut events).await;
    assert_eq!(states(&after, &aapl()), []);

    gate.notify_one();
    assert_eq!(again.await.unwrap(), Subscribed::created(SCOPE));
}

/// An accepted subscribe opens its lifetime on the stream, and holds its
/// place in the set, while its open is in flight.
#[tokio::test(start_paused = true)]
async fn an_accepted_subscribe_is_told_pending_before_it_is_answered() {
    let gate = Arc::new(Notify::new());
    let dm = datamancer(EndableProvider {
        subscribe_gate: Some(gate.clone()),
        ..EndableProvider::new(Sink::default())
    });
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();

    let mut queued = queue_subscribe(&client, aapl());
    let first = tokio::time::timeout(Duration::from_secs(1), events.next())
        .await
        .expect("the stream was told nothing of the pair")
        .unwrap();
    assert_eq!(
        state_of(&first),
        Some((&aapl(), SubscriptionState::Pending))
    );
    let held = [(aapl(), EventKind::Trade)];
    assert_eq!(client.subscriptions().await, held);
    let listed = &dm.snapshot_live().client_sessions[0].subscriptions;
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_unanswered(&mut queued).await;

    gate.notify_one();
    assert_eq!(queued.await.unwrap(), Subscribed::created(SCOPE));
    assert_eq!(client.subscriptions().await, held);
}

/// A state equal to the one already sent is not sent again: the pair's
/// session opens `Pending` too.
#[tokio::test(start_paused = true)]
async fn the_sessions_own_pending_is_not_told_again() {
    let sink = Sink::default();
    let dm = datamancer(EndableProvider::new(sink.clone()));
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    subscribe(&client, aapl()).await.unwrap();
    let mut read = read_quiet(&mut events).await;
    let feed = live_sender(&sink).await;
    feed.send(ProviderEvent::Subscription { active: true })
        .await
        .unwrap();
    read.extend(read_quiet(&mut events).await);
    assert_eq!(
        states(&read, &aapl()),
        [SubscriptionState::Pending, UP],
        "{read:?}"
    );
}

/// A client that joins a pair already up is told `Pending`, then the state
/// the session is in.
#[tokio::test(start_paused = true)]
async fn a_joiner_is_told_pending_then_the_sessions_state() {
    let sink = Sink::default();
    let dm = datamancer(EndableProvider::new(sink.clone()));
    let creator = dm.client_session();
    subscribe(&creator, aapl()).await.unwrap();
    let feed = live_sender(&sink).await;
    feed.send(ProviderEvent::Subscription { active: true })
        .await
        .unwrap();
    tokio::time::sleep(SETTLE).await;

    let joiner = dm.client_session();
    let mut events = joiner.take_events().await.unwrap();
    subscribe(&joiner, aapl()).await.unwrap();
    let read = read_quiet(&mut events).await;
    assert_eq!(states(&read, &aapl()), [SubscriptionState::Pending, UP]);
}

/// A subscribe refused by its check never reaches the stream.
#[tokio::test(start_paused = true)]
async fn a_refused_subscribe_tells_the_stream_nothing() {
    let dm = datamancer(EndableProvider::new(Sink::default()));
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();

    let unknown = Instrument::new(ProviderId::from_static("absent"), "AAPL").unwrap();
    let refused = subscribe(&client, unknown).await;
    assert!(
        matches!(refused, Err(Error::UnknownProvider { .. })),
        "{refused:?}"
    );
    subscribe(&client, aapl()).await.unwrap();
    let repeated = subscribe(&client, aapl()).await;
    assert!(
        matches!(repeated, Err(Error::DuplicateSubscription { .. })),
        "{repeated:?}"
    );

    let read = read_quiet(&mut events).await;
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!(states(&read, &aapl()), [SubscriptionState::Pending]);
    assert_eq!(
        client.subscriptions().await,
        [(aapl(), EventKind::Trade)],
        "only the accepted pair is held"
    );
}

/// A provider that refuses every live start.
fn failing() -> EndableProvider {
    let provider = EndableProvider::new(Sink::default());
    provider.fail_start.store(true, Ordering::SeqCst);
    provider
}

/// A failed open ends the lifetime its `Pending` opened, by the time the
/// subscribe is refused.
#[tokio::test(start_paused = true)]
async fn a_failed_open_tells_ended_before_its_refusal() {
    let dm = datamancer(failing());
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();

    let refused = subscribe(&client, aapl()).await;
    assert!(
        matches!(refused, Err(Error::Provider { .. })),
        "{refused:?}"
    );
    assert!(client.subscriptions().await.is_empty());
    assert!(
        dm.snapshot_live().client_sessions[0]
            .subscriptions
            .is_empty()
    );
    let read = read_quiet(&mut events).await;
    assert_eq!(
        states(&read, &aapl()),
        [SubscriptionState::Pending, SubscriptionState::Ended]
    );
}

/// A lifetime that lost nothing and ended may arrive as its `Ended` alone; a
/// stream taken after the failure is never left at `Pending`.
#[tokio::test(start_paused = true)]
async fn a_failed_open_before_the_stream_is_taken_still_tells_its_end() {
    let dm = datamancer(failing());
    let client = dm.client_session();
    subscribe(&client, aapl()).await.unwrap_err();

    let mut events = client.take_events().await.unwrap();
    let told = states(&read_quiet(&mut events).await, &aapl());
    assert!(
        told == [SubscriptionState::Ended]
            || told == [SubscriptionState::Pending, SubscriptionState::Ended],
        "{told:?}"
    );
}

/// More prints than a client's stream buffers.
const UNREAD: i64 = 1500;

/// A client whose AAPL trades were ended by the provider behind
/// [`UNREAD`] prints its stream has not read, so the end is not routed yet.
/// `gate` holds up every open but the first.
async fn ended_unread(sink: &Sink, dm: &Datamancer, gate: &Notify) -> (ClientSession, EventStream) {
    let client = dm.client_session();
    let events = client.take_events().await.unwrap();
    gate.notify_one();
    subscribe(&client, aapl()).await.unwrap();
    let feed = live_sender(sink).await;
    for ts in 0..UNREAD {
        feed.send(trade(ts)).await.unwrap();
    }
    feed.send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    tokio::time::sleep(SETTLE).await;
    (client, events)
}

/// Assert `read` tells the old lifetime whole: every print, then its
/// `Ended`. Returns the states told after it.
fn after_the_old_lifetime(read: &[MarketEvent]) -> Vec<SubscriptionState> {
    let end = read
        .iter()
        .position(|ev| state_of(ev).is_some_and(|(_, s)| s == SubscriptionState::Ended))
        .expect("the old lifetime's end");
    let (old, new) = read.split_at(end + 1);
    assert_eq!(
        states(old, &aapl()),
        [SubscriptionState::Pending, UP, SubscriptionState::Ended]
    );
    let prints = |events: &[MarketEvent]| {
        events
            .iter()
            .filter(|ev| matches!(ev, MarketEvent::Trade(_)))
            .count()
    };
    assert_eq!(
        prints(old),
        usize::try_from(UNREAD).unwrap(),
        "every print comes before the end"
    );
    assert_eq!(prints(new), 0);
    states(new, &aapl())
}

/// An `Ended` always comes between two lifetimes of a pair: the new one's
/// `Pending` waits for what is left of the old one and its end.
#[tokio::test(start_paused = true)]
async fn a_reopened_pairs_pending_waits_for_the_old_lifetimes_end() {
    let sink = Sink::default();
    let gate = Arc::new(Notify::new());
    let dm = datamancer(EndableProvider {
        subscribe_gate: Some(gate.clone()),
        ..EndableProvider::new(sink.clone())
    });
    let (client, mut events) = ended_unread(&sink, &dm, &gate).await;

    let mut again = queue_subscribe(&client, aapl());
    assert_unanswered(&mut again).await;
    let read = read_quiet(&mut events).await;
    assert_eq!(after_the_old_lifetime(&read), [SubscriptionState::Pending]);
    assert_unanswered(&mut again).await;

    gate.notify_one();
    assert_eq!(again.await.unwrap(), Subscribed::created(SCOPE));
    assert!(read_quiet(&mut events).await.is_empty());
}

/// The new lifetime opens once, after the old one's end, when its open
/// finishes before that end is read.
#[tokio::test(start_paused = true)]
async fn a_pair_reopened_before_the_old_end_is_read_is_told_pending_once() {
    let sink = Sink::default();
    let gate = Arc::new(Notify::new());
    let dm = datamancer(EndableProvider {
        subscribe_gate: Some(gate.clone()),
        ..EndableProvider::new(sink.clone())
    });
    let (client, mut events) = ended_unread(&sink, &dm, &gate).await;

    gate.notify_one();
    subscribe(&client, aapl()).await.unwrap();
    let read = read_quiet(&mut events).await;
    assert_eq!(after_the_old_lifetime(&read), [SubscriptionState::Pending]);
}

/// A reopen that fails before the old lifetime's end is read was told
/// nothing, so it is owed nothing: the ended subscription stays as it was.
#[tokio::test(start_paused = true)]
async fn a_reopen_that_fails_before_the_old_end_is_read_tells_nothing() {
    let sink = Sink::default();
    let gate = Arc::new(Notify::new());
    let provider = EndableProvider {
        subscribe_gate: Some(gate.clone()),
        ..EndableProvider::new(sink.clone())
    };
    let fail_start = provider.fail_start.clone();
    let dm = datamancer(provider);
    let (client, mut events) = ended_unread(&sink, &dm, &gate).await;

    fail_start.store(true, Ordering::SeqCst);
    subscribe(&client, aapl()).await.unwrap_err();
    let read = read_quiet(&mut events).await;
    assert_eq!(after_the_old_lifetime(&read), []);
    assert_eq!(client.subscriptions().await, [(aapl(), EventKind::Trade)]);
}

/// A stream taken again opens like a new joiner's: the pair being opened is
/// told `Pending` again.
#[tokio::test(start_paused = true)]
async fn a_stream_retaken_during_an_open_is_told_pending() {
    let gate = Arc::new(Notify::new());
    let dm = datamancer(EndableProvider {
        subscribe_gate: Some(gate.clone()),
        ..EndableProvider::new(Sink::default())
    });
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    let mut queued = queue_subscribe(&client, aapl());
    let told = states(&read_quiet(&mut events).await, &aapl());
    assert_eq!(told, [SubscriptionState::Pending]);
    drop(events);

    let mut events = client.take_events().await.unwrap();
    let read = read_quiet(&mut events).await;
    assert_unanswered(&mut queued).await;
    let after_gap = match read.split_first() {
        Some((MarketEvent::Control(first), rest))
            if matches!(first.kind, ControlKind::Gap { span: None, .. }) =>
        {
            rest
        }
        _ => &read[..],
    };
    assert_eq!(after_gap.len(), 1, "{read:?}");
    assert_eq!(states(after_gap, &aapl()), [SubscriptionState::Pending]);

    gate.notify_one();
    queued.await.unwrap();
    assert!(
        read_quiet(&mut events).await.is_empty(),
        "the session's own Pending is not told again"
    );
}

/// A client of a provider whose every subscribe waits for the gate returned
/// with it.
fn gated() -> (Datamancer, ClientSession, Arc<Notify>) {
    let gate = Arc::new(Notify::new());
    let dm = datamancer(EndableProvider {
        subscribe_gate: Some(gate.clone()),
        ..EndableProvider::new(Sink::default())
    });
    let client = dm.client_session();
    (dm, client, gate)
}

/// An unsubscribe queued after a subscribe acts on what that subscribe
/// opened, however long the open takes.
#[tokio::test(start_paused = true)]
async fn an_unsubscribe_behind_an_open_runs_when_the_open_reports() {
    let (dm, client, gate) = gated();
    let mut events = client.take_events().await.unwrap();
    let subscribed = queue_subscribe(&client, aapl());
    let mut unsubscribed = queue_unsubscribe(&client, aapl());
    assert_unanswered(&mut unsubscribed).await;
    assert_eq!(client.subscriptions().await, [(aapl(), EventKind::Trade)]);

    gate.notify_one();
    assert_eq!(subscribed.await.unwrap(), Subscribed::created(SCOPE));
    unsubscribed.await.unwrap();
    let read = read_quiet(&mut events).await;
    assert_eq!(
        states(&read, &aapl()),
        [SubscriptionState::Pending, SubscriptionState::Ended]
    );
    assert!(client.subscriptions().await.is_empty());
    assert_eq!(fake_requested(&dm.snapshot_live()), 0);
}

/// A second subscribe of a pair is judged by what the first came to: a
/// repeat of one that opened.
#[tokio::test(start_paused = true)]
async fn a_second_subscribe_behind_an_open_is_judged_after_it() {
    let (_dm, client, gate) = gated();
    let first = queue_subscribe(&client, aapl());
    let mut second = queue_subscribe(&client, aapl());
    assert_unanswered(&mut second).await;

    gate.notify_one();
    assert_eq!(first.await.unwrap(), Subscribed::created(SCOPE));
    let repeated = second.await;
    assert!(
        matches!(repeated, Err(Error::DuplicateSubscription { .. })),
        "{repeated:?}"
    );
}

/// A second subscribe of a pair is judged by what the first came to: opened
/// itself, as a lifetime of its own, after one that failed.
#[tokio::test(start_paused = true)]
async fn a_second_subscribe_behind_a_failed_open_is_opened() {
    let gate = Arc::new(Notify::new());
    let dm = datamancer(EndableProvider {
        gate: Some(gate.clone()),
        ..EndableProvider::new(Sink::default())
    });
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    subscribe(&client, aapl()).await.unwrap();
    client.unsubscribe(aapl(), EventKind::Trade).await.unwrap();
    read_quiet(&mut events).await;

    // The first gives up on the old session's teardown; the second waits for
    // it afresh.
    let first = queue_subscribe(&client, aapl());
    let mut second = queue_subscribe(&client, aapl());
    let refused = first.await;
    assert!(
        matches!(refused, Err(Error::TeardownPending { .. })),
        "{refused:?}"
    );
    assert_unanswered(&mut second).await;

    gate.notify_one();
    assert_eq!(second.await.unwrap(), Subscribed::created(SCOPE));
    let read = read_quiet(&mut events).await;
    assert_eq!(
        states(&read, &aapl()),
        [
            SubscriptionState::Pending,
            SubscriptionState::Ended,
            SubscriptionState::Pending
        ]
    );
}

/// Commands behind a queued subscribe that starts an open of its own wait
/// for that one in turn.
#[tokio::test(start_paused = true)]
async fn commands_left_behind_a_queued_subscribe_wait_for_its_open() {
    let (dm, client, gate) = gated();
    let first = queue_subscribe(&client, aapl());
    let first_end = queue_unsubscribe(&client, aapl());
    let second = queue_subscribe(&client, aapl());
    let mut second_end = queue_unsubscribe(&client, aapl());
    let mut past_the_end = queue_unsubscribe(&client, aapl());

    gate.notify_one();
    first.await.unwrap();
    first_end.await.unwrap();
    assert_unanswered(&mut second_end).await;
    assert_unanswered(&mut past_the_end).await;

    gate.notify_one();
    second.await.unwrap();
    second_end.await.unwrap();
    let unheld = past_the_end.await;
    assert!(
        matches!(unheld, Err(Error::NotSubscribed { .. })),
        "{unheld:?}"
    );
    assert!(client.subscriptions().await.is_empty());
    assert_eq!(fake_requested(&dm.snapshot_live()), 0);
}

/// A queued subscribe whose caller has gone by its turn is not made.
#[tokio::test(start_paused = true)]
async fn a_subscribe_dropped_behind_an_open_is_never_made() {
    let (_dm, client, gate) = gated();
    let mut events = client.take_events().await.unwrap();
    let first = queue_subscribe(&client, aapl());
    let first_end = queue_unsubscribe(&client, aapl());
    let mut dropped = queue_subscribe(&client, aapl());
    assert_unanswered(&mut dropped).await;
    drop(dropped);

    gate.notify_one();
    first.await.unwrap();
    first_end.await.unwrap();
    let read = read_quiet(&mut events).await;
    assert_eq!(
        states(&read, &aapl()),
        [SubscriptionState::Pending, SubscriptionState::Ended],
        "the dropped subscribe opened a lifetime"
    );
    assert!(client.subscriptions().await.is_empty());
}

/// Only the pair being opened has its commands wait.
#[tokio::test(start_paused = true)]
async fn commands_for_other_pairs_do_not_wait_behind_an_open() {
    let gate = Arc::new(Notify::new());
    let dm = datamancer(EndableProvider {
        gate: Some(gate.clone()),
        ..EndableProvider::new(Sink::default())
    });
    let client = dm.client_session();
    subscribe(&client, aapl()).await.unwrap();
    client.unsubscribe(aapl(), EventKind::Trade).await.unwrap();
    let mut held = queue_subscribe(&client, aapl());
    let mut behind = queue_unsubscribe(&client, aapl());

    let others = async {
        subscribe(&client, msft()).await.unwrap();
        client.unsubscribe(msft(), EventKind::Trade).await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(1), others)
        .await
        .expect("MSFT's commands waited on the AAPL open");
    assert_unanswered(&mut held).await;
    assert_unanswered(&mut behind).await;
}

/// The commands a session keeps waiting behind its opens, over all its
/// pairs.
const QUEUE_CAP: usize = 1024;

/// Queue `count` unsubscribes of AAPL, each taken by the session before the
/// next.
async fn queue_unsubscribes(client: &ClientSession, count: usize) -> Vec<Queued<()>> {
    let mut queued = Vec::with_capacity(count);
    for _ in 0..count {
        queued.push(queue_unsubscribe(client, aapl()));
        tokio::task::yield_now().await;
    }
    queued
}

/// What waits behind a client's opens is bounded, over all its pairs, and
/// the room comes back once the commands have run.
#[tokio::test(start_paused = true)]
async fn a_command_past_the_queue_cap_is_refused_busy() {
    let (_dm, client, gate) = gated();
    for _ in 0..2 {
        let opens = [
            queue_subscribe(&client, aapl()),
            queue_subscribe(&client, msft()),
        ];
        let mut queued = queue_unsubscribes(&client, QUEUE_CAP).await;
        assert_unanswered(queued.last_mut().unwrap()).await;
        for instrument in [aapl(), msft()] {
            let refused = tokio::time::timeout(SETTLE, queue_unsubscribe(&client, instrument))
                .await
                .expect("a refusal does not wait for the open");
            assert!(matches!(refused, Err(Error::SessionBusy)), "{refused:?}");
        }

        gate.notify_waiters();
        for open in opens {
            open.await.unwrap();
        }
        let mut queued = queued.into_iter();
        queued.next().unwrap().await.unwrap();
        for unsubscribed in queued {
            let unheld = unsubscribed.await;
            assert!(
                matches!(unheld, Err(Error::NotSubscribed { .. })),
                "{unheld:?}"
            );
        }
        client.unsubscribe(msft(), EventKind::Trade).await.unwrap();
    }
}

/// Commands still waiting when the session closes are not run.
#[tokio::test(start_paused = true)]
async fn commands_behind_an_open_are_answered_closed_when_the_session_closes() {
    let (_dm, client, _gate) = gated();
    let _open = queue_subscribe(&client, aapl());
    let mut unsubscribed = queue_unsubscribe(&client, aapl());
    let mut again = queue_subscribe(&client, aapl());
    assert_unanswered(&mut unsubscribed).await;
    assert_unanswered(&mut again).await;

    tokio::time::timeout(Duration::from_secs(1), client.close())
        .await
        .expect("the close waited on the open")
        .unwrap();
    let unsubscribed = unsubscribed.await;
    assert!(
        matches!(unsubscribed, Err(Error::SessionClosed)),
        "{unsubscribed:?}"
    );
    let again = again.await;
    assert!(matches!(again, Err(Error::SessionClosed)), "{again:?}");
}

/// Commands still waiting when the client's handle is dropped are not run.
#[tokio::test(start_paused = true)]
async fn commands_behind_an_open_are_answered_closed_when_the_session_is_dropped() {
    let (_dm, client, _gate) = gated();
    let _open = queue_subscribe(&client, aapl());
    let mut unsubscribed = queue_unsubscribe(&client, aapl());
    assert_unanswered(&mut unsubscribed).await;

    drop(client);
    let unsubscribed = tokio::time::timeout(Duration::from_secs(1), unsubscribed)
        .await
        .expect("the shutdown waited on the open");
    assert!(
        matches!(unsubscribed, Err(Error::SessionClosed)),
        "{unsubscribed:?}"
    );
}
