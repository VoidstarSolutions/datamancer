//! A client's subscribe is checked at once and opened beside its event
//! stream: what the stream is told of a pair while its open is in flight,
//! and that the client's other pairs are not held up by it.

mod common;

use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;

use async_trait::async_trait;
use common::endable::{
    EndableProvider, aapl, aapl_sessions, fake_requested, msft, trade, trade_of,
};
use datamancer::{
    ClientSession, ControlKind, Datamancer, Error, EventKind, EventStream, Instrument, LiveHandle,
    LiveScope, MarketDataState, MarketEvent, PersistenceOptions, Provider, ProviderData,
    ProviderEvent, ProviderId, Queued, Result, StartError, Subscribed, SubscriptionState, Surface,
};
use datamancer_core::HistoryRequest;
use futures::{FutureExt, StreamExt};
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

fn datamancer(provider: impl Provider + 'static) -> Datamancer {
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

/// An orchestrator whose live senders go to `sink` and whose every subscribe
/// waits for the gate returned with it.
fn gated_on(sink: &Sink) -> (Datamancer, Arc<Notify>) {
    let gate = Arc::new(Notify::new());
    let dm = datamancer(EndableProvider {
        subscribe_gate: Some(gate.clone()),
        ..EndableProvider::new(sink.clone())
    });
    (dm, gate)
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
    let (dm, gate) = gated_on(&Sink::default());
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

/// A failed open ends the lifetime its `Pending` opened, and leaves the pair
/// out of the set.
#[tokio::test(start_paused = true)]
async fn a_failed_open_tells_pending_then_ended() {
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
    let (dm, gate) = gated_on(&sink);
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
    let (dm, gate) = gated_on(&sink);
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

/// A pair opened afresh by joining a session already up opens after the old
/// lifetime's end with that session's state, when its open finishes before
/// that end is read.
#[tokio::test(start_paused = true)]
async fn a_pair_rejoined_before_the_old_end_is_read_is_told_its_sessions_state() {
    let sink = Sink::default();
    let (dm, gate) = gated_on(&sink);
    let (client, mut events) = ended_unread(&sink, &dm, &gate).await;
    let other = dm.client_session();
    gate.notify_one();
    subscribe(&other, aapl()).await.unwrap();
    let feed = live_sender(&sink).await;
    feed.send(ProviderEvent::Subscription { active: true })
        .await
        .unwrap();
    tokio::time::sleep(SETTLE).await;

    assert_eq!(
        subscribe(&client, aapl()).await.unwrap(),
        Subscribed::joined(SCOPE)
    );
    let read = read_quiet(&mut events).await;
    assert_eq!(after_the_old_lifetime(&read), [UP]);
}

/// An unsubscribe behind a reopen whose `Pending` still waits ends the pair
/// once: the new lifetime was told nothing, so the old one's end is the only
/// one owed.
#[tokio::test(start_paused = true)]
async fn an_unsubscribe_behind_an_untold_reopen_ends_the_pair_once() {
    let sink = Sink::default();
    let (dm, gate) = gated_on(&sink);
    let (client, mut events) = ended_unread(&sink, &dm, &gate).await;
    let mut again = queue_subscribe(&client, aapl());
    let mut unsubscribed = queue_unsubscribe(&client, aapl());
    assert_unanswered(&mut again).await;
    assert_unanswered(&mut unsubscribed).await;

    gate.notify_one();
    assert_eq!(again.await.unwrap(), Subscribed::created(SCOPE));
    unsubscribed.await.unwrap();
    assert_ended_once_and_released(&dm, &client, &mut events).await;
}

/// An unsubscribe behind a reopen that fails before its `Pending` is told
/// removes the ended subscription the reopen left as it was.
#[tokio::test(start_paused = true)]
async fn an_unsubscribe_behind_an_untold_reopen_that_fails_removes_the_ended_one() {
    let sink = Sink::default();
    let gate = Arc::new(Notify::new());
    let provider = EndableProvider {
        gate: Some(gate.clone()),
        ..EndableProvider::new(sink.clone())
    };
    let dm = datamancer(provider);
    let (client, mut events) = ended_unread(&sink, &dm, &Notify::new()).await;
    // The reopen waits for the old session's release, and gives up on it.
    let mut again = queue_subscribe(&client, aapl());
    let mut unsubscribed = queue_unsubscribe(&client, aapl());
    assert_unanswered(&mut again).await;
    assert_unanswered(&mut unsubscribed).await;

    let refused = again.await;
    assert!(
        matches!(refused, Err(Error::TeardownPending { .. })),
        "{refused:?}"
    );
    unsubscribed.await.unwrap();
    gate.notify_one();
    assert_ended_once_and_released(&dm, &client, &mut events).await;
}

/// Assert the stream is told one lifetime of AAPL, ended once, and that
/// neither the client nor the provider holds the pair.
async fn assert_ended_once_and_released(
    dm: &Datamancer,
    client: &ClientSession,
    events: &mut EventStream,
) {
    let read = read_quiet(events).await;
    assert_eq!(
        states(&read, &aapl()),
        [SubscriptionState::Pending, UP, SubscriptionState::Ended]
    );
    assert!(client.subscriptions().await.is_empty());
    assert!(aapl_sessions(dm).is_empty());
    assert_eq!(fake_requested(&dm.snapshot_live()), 0);
}

/// A stream taken again opens like a new joiner's: the pair being opened is
/// told `Pending` again.
#[tokio::test(start_paused = true)]
async fn a_stream_retaken_during_an_open_is_told_pending() {
    let (dm, gate) = gated_on(&Sink::default());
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
    let (dm, gate) = gated_on(&Sink::default());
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
    let (_dm, client, mut events, gate) = tearing_down().await;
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

/// Assert the AAPL and MSFT `opens` finish and the AAPL unsubscribes `queued`
/// behind them run, the first taking the pair. Leaves the client no pair.
async fn run_queues_out(
    client: &ClientSession,
    opens: [Queued<Subscribed>; 2],
    queued: Vec<Queued<()>>,
) {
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
        run_queues_out(&client, opens, queued).await;
    }
}

/// The opens a session keeps in flight, over all its pairs.
const OPEN_CAP: usize = 1024;

/// A client's opens in flight are bounded. One past the bound is refused at
/// once, told nothing of, and accepted once an open has reported.
#[tokio::test(start_paused = true)]
async fn a_subscribe_past_the_open_cap_is_refused_busy() {
    let (_dm, client, gate) = gated();
    let mut events = client.take_events().await.unwrap();
    let mut opens = Vec::with_capacity(OPEN_CAP);
    for n in 0..OPEN_CAP {
        let nth = Instrument::new(ProviderId::from_static("fake"), format!("S{n}")).unwrap();
        opens.push(queue_subscribe(&client, nth));
        tokio::task::yield_now().await;
    }
    assert_unanswered(opens.last_mut().unwrap()).await;
    assert_eq!(read_quiet(&mut events).await.len(), OPEN_CAP);

    let refused = tokio::time::timeout(SETTLE, subscribe(&client, aapl()))
        .await
        .expect("a refusal does not wait for an open");
    assert!(matches!(refused, Err(Error::SessionBusy)), "{refused:?}");
    let told = read_quiet(&mut events).await;
    assert!(told.is_empty(), "{told:?}");
    assert_eq!(client.subscriptions().await.len(), OPEN_CAP);

    gate.notify_one();
    tokio::time::sleep(SETTLE).await;
    let mut accepted = queue_subscribe(&client, aapl());
    assert_unanswered(&mut accepted).await;
    let read = read_quiet(&mut events).await;
    assert_eq!(states(&read, &aapl()), [SubscriptionState::Pending]);
    let refused = subscribe(&client, msft()).await;
    assert!(matches!(refused, Err(Error::SessionBusy)), "{refused:?}");
}

/// Opens whose subscribes were dropped do not count toward the bound, even
/// before the session has let them go.
#[tokio::test(start_paused = true)]
async fn opens_whose_subscribes_were_dropped_leave_room_at_once() {
    // The session may take the next command before it joins a dropped open,
    // in an order that varies, so one round does not show it.
    for round in 0..40 {
        let (_dm, client, _gate) = gated();
        let mut opens = Vec::with_capacity(OPEN_CAP);
        for n in 0..OPEN_CAP {
            let nth = Instrument::new(ProviderId::from_static("fake"), format!("S{n}")).unwrap();
            opens.push(queue_subscribe(&client, nth));
            tokio::task::yield_now().await;
        }
        assert_unanswered(opens.last_mut().unwrap()).await;

        drop(opens);
        let mut accepted = queue_subscribe(&client, aapl());
        let answer = tokio::time::timeout(SETTLE, &mut accepted).await;
        assert!(answer.is_err(), "round {round}: {answer:?}");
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

/// A client whose next AAPL subscribe waits on its last AAPL session's
/// teardown, which finishes at the gate returned with it. Its stream is read
/// up to the last session's end.
async fn tearing_down() -> (Datamancer, ClientSession, EventStream, Arc<Notify>) {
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
    (dm, client, events, gate)
}

/// Dropping a subscribe that has not reached the provider cancels it: its
/// lifetime ends, and the pair is not opened once it could be.
#[tokio::test(start_paused = true)]
async fn dropping_a_subscribe_waiting_on_a_teardown_cancels_it() {
    let (dm, client, mut events, gate) = tearing_down().await;
    let mut queued = queue_subscribe(&client, aapl());
    assert_unanswered(&mut queued).await;
    drop(queued);
    let read = read_quiet(&mut events).await;
    assert_eq!(
        states(&read, &aapl()),
        [SubscriptionState::Pending, SubscriptionState::Ended]
    );
    assert!(client.subscriptions().await.is_empty());

    gate.notify_one();
    assert!(read_quiet(&mut events).await.is_empty());
    assert!(aapl_sessions(&dm).is_empty());
    assert_eq!(fake_requested(&dm.snapshot_live()), 0);
}

/// The commands behind a cancelled open run: a subscribe there opens the pair.
#[tokio::test(start_paused = true)]
async fn a_subscribe_behind_a_cancelled_open_is_opened() {
    let (_dm, client, mut events, gate) = tearing_down().await;
    let mut dropped = queue_subscribe(&client, aapl());
    let mut behind = queue_subscribe(&client, aapl());
    assert_unanswered(&mut dropped).await;
    drop(dropped);
    assert_unanswered(&mut behind).await;

    gate.notify_one();
    assert_eq!(behind.await.unwrap(), Subscribed::created(SCOPE));
    let read = read_quiet(&mut events).await;
    assert_eq!(
        states(&read, &aapl()),
        [
            SubscriptionState::Pending,
            SubscriptionState::Ended,
            SubscriptionState::Pending
        ]
    );
    assert_eq!(client.subscriptions().await, [(aapl(), EventKind::Trade)]);
}

/// An open cancelled while the provider is subscribing leaves nothing behind
/// that the pair's next open meets.
#[tokio::test(start_paused = true)]
async fn a_subscribe_dropped_during_the_providers_subscribe_leaves_the_pair_openable() {
    let (dm, client, gate) = gated();
    let mut dropped = queue_subscribe(&client, aapl());
    assert_unanswered(&mut dropped).await;
    drop(dropped);
    gate.notify_one();
    tokio::time::sleep(SETTLE).await;
    assert!(aapl_sessions(&dm).is_empty());
    assert_eq!(fake_requested(&dm.snapshot_live()), 0);

    gate.notify_one();
    assert_eq!(
        subscribe(&client, aapl()).await.unwrap(),
        Subscribed::created(SCOPE)
    );
    assert_eq!(fake_requested(&dm.snapshot_live()), 1);
}

/// Give up the task's turn to those already waiting for theirs, and no
/// others: `yield_now` waits until every task is idle.
async fn requeue() {
    let mut requeued = false;
    std::future::poll_fn(|cx| {
        if std::mem::replace(&mut requeued, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// Giving up on a subscribe says which way it went: undone if the session
/// had not answered, and held if it had.
#[tokio::test(start_paused = true)]
async fn a_withdrawn_subscribe_is_undone_unless_it_was_answered() {
    let (dm, client, gate) = gated();
    let mut queued = queue_subscribe(&client, aapl());
    assert_unanswered(&mut queued).await;
    assert_eq!(client.subscriptions().await, [(aapl(), EventKind::Trade)]);
    let withdrawal = queued.withdraw();
    assert!(withdrawal.is_none(), "{withdrawal:?}");
    assert!(client.subscriptions().await.is_empty());
    gate.notify_one();
    tokio::time::sleep(SETTLE).await;
    assert!(client.subscriptions().await.is_empty());
    assert_eq!(fake_requested(&dm.snapshot_live()), 0);

    let queued = queue_subscribe(&client, aapl());
    gate.notify_one();
    tokio::time::sleep(SETTLE).await;
    let Some(answer) = queued.withdraw() else {
        panic!("the session had answered");
    };
    assert_eq!(answer.unwrap(), Subscribed::created(SCOPE));
    tokio::time::sleep(SETTLE).await;
    assert_eq!(client.subscriptions().await, [(aapl(), EventKind::Trade)]);
    assert_eq!(fake_requested(&dm.snapshot_live()), 1);
}

/// An unsubscribe given up on before its answer still takes effect.
#[tokio::test(start_paused = true)]
async fn a_withdrawn_unsubscribe_still_takes_effect() {
    let (_dm, client, gate) = gated();
    let subscribed = queue_subscribe(&client, aapl());
    let mut unsubscribed = queue_unsubscribe(&client, aapl());
    assert_unanswered(&mut unsubscribed).await;
    let withdrawal = unsubscribed.withdraw();
    assert!(withdrawal.is_none(), "{withdrawal:?}");

    gate.notify_one();
    assert_eq!(subscribed.await.unwrap(), Subscribed::created(SCOPE));
    assert!(client.subscriptions().await.is_empty());
}

/// A subscribe already answered to its caller has nothing left to withdraw,
/// and stays.
#[tokio::test(start_paused = true)]
async fn withdrawing_a_subscribe_whose_answer_was_taken_leaves_it() {
    let dm = datamancer(EndableProvider::new(Sink::default()));
    let client = dm.client_session();
    let mut queued = queue_subscribe(&client, aapl());
    assert_eq!((&mut queued).await.unwrap(), Subscribed::created(SCOPE));

    let withdrawal = queued.withdraw();
    assert!(
        matches!(withdrawal, Some(Err(Error::SessionClosed))),
        "{withdrawal:?}"
    );
    assert_eq!(client.subscriptions().await, [(aapl(), EventKind::Trade)]);
}

/// However close to its answer a subscribe is dropped or withdrawn, it is
/// undone if the session had not answered it, and stays if it had.
#[tokio::test(start_paused = true)]
async fn a_subscribe_given_up_on_around_its_answer_is_undone_unless_answered() {
    let dropped = |queued: Queued<Subscribed>| queued.now_or_never().is_some();
    let withdrawn = |queued: Queued<Subscribed>| queued.withdraw().is_some();
    given_up_on_around_its_answer(dropped).await;
    given_up_on_around_its_answer(withdrawn).await;
}

/// Give up on a subscribe a few turns either side of its answer, through
/// `answered`, which says whether the session had answered it, and check that
/// it is held if so and undone if not.
async fn given_up_on_around_its_answer(answered: fn(Queued<Subscribed>) -> bool) {
    let mut kept = 0;
    let mut undone = 0;
    for turns in 0..16 {
        let (dm, client, gate) = gated();
        let mut events = client.take_events().await.unwrap();
        let mut queued = queue_subscribe(&client, aapl());
        assert_unanswered(&mut queued).await;
        gate.notify_one();
        let giving_up = tokio::spawn(async move {
            for _ in 0..turns {
                requeue().await;
            }
            answered(queued)
        });

        let told = states(&read_quiet(&mut events).await, &aapl());
        let requested = fake_requested(&dm.snapshot_live());
        let held = client.subscriptions().await.len();
        if giving_up.await.unwrap() {
            kept += 1;
            assert_eq!(told, [SubscriptionState::Pending]);
            assert_eq!((held, requested), (1, 1), "given up on after {turns} turns");
        } else {
            undone += 1;
            assert_eq!(told, [SubscriptionState::Pending, SubscriptionState::Ended]);
            assert_eq!((held, requested), (0, 0), "given up on after {turns} turns");
        }
    }
    assert!(kept > 0 && undone > 0, "kept {kept}, undone {undone}");
}

/// A re-open dropped before its answer leaves the ended subscription as it
/// was, even once the pair has opened: still held, its unread rest and its
/// end still told.
#[tokio::test(start_paused = true)]
async fn a_reopen_dropped_around_its_answer_keeps_the_ended_subscription() {
    let mut answered = 0;
    let mut undone = 0;
    for turns in 0..16 {
        let sink = Sink::default();
        let (dm, gate) = gated_on(&sink);
        let (client, mut events) = ended_unread(&sink, &dm, &gate).await;
        let mut again = queue_subscribe(&client, aapl());
        assert_unanswered(&mut again).await;
        gate.notify_one();
        let was_answered = tokio::spawn(async move {
            for _ in 0..turns {
                requeue().await;
            }
            again.now_or_never().is_some()
        })
        .await
        .unwrap();
        tokio::time::sleep(SETTLE).await;

        let read = read_quiet(&mut events).await;
        let after = after_the_old_lifetime(&read);
        let requested = fake_requested(&dm.snapshot_live());
        assert_eq!(client.subscriptions().await, [(aapl(), EventKind::Trade)]);
        if was_answered {
            answered += 1;
            assert_eq!(after, [SubscriptionState::Pending]);
            assert_eq!(requested, 1, "given up on after {turns} turns");
        } else {
            undone += 1;
            assert_eq!(after, []);
            assert_eq!(requested, 0, "given up on after {turns} turns");
        }
    }
    assert!(
        answered > 0 && undone > 0,
        "answered {answered}, undone {undone}"
    );
}

/// A queued subscribe whose caller has gone makes room under the cap,
/// whichever pair it waits for.
#[tokio::test(start_paused = true)]
async fn a_dropped_subscribe_gives_up_its_place_when_the_queues_are_full() {
    let (_dm, client, gate) = gated();
    // The second round finds the room of the first given back exactly.
    for _ in 0..2 {
        let opens = [
            queue_subscribe(&client, aapl()),
            queue_subscribe(&client, msft()),
        ];
        let mut dropped = queue_subscribe(&client, msft());
        assert_unanswered(&mut dropped).await;
        let mut queued = queue_unsubscribes(&client, QUEUE_CAP - 1).await;
        drop(dropped);

        let mut in_its_place = queue_unsubscribe(&client, aapl());
        assert_unanswered(&mut in_its_place).await;
        queued.push(in_its_place);
        let refused = queue_unsubscribe(&client, aapl()).await;
        assert!(matches!(refused, Err(Error::SessionBusy)), "{refused:?}");

        gate.notify_waiters();
        run_queues_out(&client, opens, queued).await;
    }
}

/// Assert `events` ends with the ends of the AAPL and MSFT opens, in the
/// order they were started, then the session's.
async fn assert_opens_ended_then_closing(events: EventStream) {
    let read: Vec<MarketEvent> = events.collect().await;
    let told: Vec<_> = read.iter().filter_map(state_of).collect();
    assert_eq!(
        told,
        [
            (&aapl(), SubscriptionState::Pending),
            (&msft(), SubscriptionState::Pending),
            (&aapl(), SubscriptionState::Ended),
            (&msft(), SubscriptionState::Ended),
        ]
    );
    assert_eq!(read.len(), told.len() + 1, "{read:?}");
    assert!(
        matches!(
            read.last(),
            Some(MarketEvent::Control(last)) if last.kind == ControlKind::SessionClosing
        ),
        "{read:?}"
    );
}

/// Assert no session is left, and nothing requested from the provider.
fn assert_nothing_held(dm: &Datamancer) {
    let snapshot = dm.snapshot_live();
    assert!(
        snapshot.authoritative_sessions.is_empty(),
        "{:?}",
        snapshot.authoritative_sessions
    );
    assert_eq!(fake_requested(&snapshot), 0);
}

/// Assert both opens were answered closed, and that releasing the provider's
/// subscribes at `gate` leaves no session.
async fn assert_opens_cancelled(dm: &Datamancer, opens: [Queued<Subscribed>; 2], gate: &Notify) {
    for open in opens {
        let answer = tokio::time::timeout(SETTLE, open)
            .await
            .expect("a cancelled open is answered");
        assert!(matches!(answer, Err(Error::SessionClosed)), "{answer:?}");
    }
    gate.notify_waiters();
    tokio::time::sleep(SETTLE).await;
    assert_nothing_held(dm);
}

/// Enough repeats that opens ended in no particular order show it.
const ORDER_ROUNDS: usize = 8;

/// Closing cancels the opens in flight, each told its end before the
/// session's.
#[tokio::test(start_paused = true)]
async fn close_ends_every_open_in_flight_before_session_closing() {
    for _ in 0..ORDER_ROUNDS {
        let (dm, client, gate) = gated();
        let events = client.take_events().await.unwrap();
        let mut opens = [
            queue_subscribe(&client, aapl()),
            queue_subscribe(&client, msft()),
        ];
        assert_unanswered(&mut opens[1]).await;

        client.close().await.unwrap();
        assert_opens_ended_then_closing(events).await;
        assert_opens_cancelled(&dm, opens, &gate).await;
    }
}

/// Dropping the client's handle ends its opens as a close does.
#[tokio::test(start_paused = true)]
async fn dropping_the_session_ends_its_opens() {
    for _ in 0..ORDER_ROUNDS {
        let (dm, client, gate) = gated();
        let events = client.take_events().await.unwrap();
        let mut opens = [
            queue_subscribe(&client, aapl()),
            queue_subscribe(&client, msft()),
        ];
        assert_unanswered(&mut opens[1]).await;

        drop(client);
        assert_opens_ended_then_closing(events).await;
        assert_opens_cancelled(&dm, opens, &gate).await;
    }
}

/// An open whose `Pending` still waits for the old lifetime's end was told
/// nothing, so a close tells no end of it.
#[tokio::test(start_paused = true)]
async fn close_tells_no_end_of_an_open_not_yet_told() {
    let sink = Sink::default();
    let (dm, gate) = gated_on(&sink);
    let (client, events) = ended_unread(&sink, &dm, &gate).await;
    let mut again = queue_subscribe(&client, aapl());
    assert_unanswered(&mut again).await;

    // The stream is full, so the session takes the close before it routes
    // any more of the old lifetime.
    let closing = tokio::spawn(client.close());
    tokio::time::sleep(SETTLE).await;
    let read: Vec<MarketEvent> = events.collect().await;
    closing.await.unwrap().unwrap();
    assert_eq!(states(&read, &aapl()), [SubscriptionState::Pending, UP]);
    assert!(
        matches!(
            read.last(),
            Some(MarketEvent::Control(last)) if last.kind == ControlKind::SessionClosing
        ),
        "{:?}",
        read.last()
    );
    let again = again.await;
    assert!(matches!(again, Err(Error::SessionClosed)), "{again:?}");
}

/// A consumer that does not read delays the close, not the end of the opens:
/// they are cancelled and answered at once.
#[tokio::test(start_paused = true)]
async fn close_cancels_the_opens_of_a_consumer_that_does_not_read() {
    let sink = Sink::default();
    let (dm, gate) = gated_on(&sink);
    let client = dm.client_session();
    let events = client.take_events().await.unwrap();
    gate.notify_one();
    subscribe(&client, msft()).await.unwrap();
    let feed = live_sender(&sink).await;
    for ts in 0..UNREAD {
        feed.send(trade_of(msft(), ts)).await.unwrap();
    }
    tokio::time::sleep(SETTLE).await;
    let mut open = queue_subscribe(&client, aapl());
    assert_unanswered(&mut open).await;

    let closing = tokio::spawn(client.close());
    let answer = tokio::time::timeout(SETTLE, open)
        .await
        .expect("the open's answer waited on the consumer");
    assert!(matches!(answer, Err(Error::SessionClosed)), "{answer:?}");
    assert!(!closing.is_finished(), "the close waits for the consumer");
    tokio::time::timeout(Duration::from_secs(3), closing)
        .await
        .expect("the close gives the consumer up")
        .unwrap()
        .unwrap();

    gate.notify_one();
    let read: Vec<MarketEvent> = events.collect().await;
    assert_eq!(states(&read, &aapl()), []);
    tokio::time::sleep(SETTLE).await;
    assert_nothing_held(&dm);
}

/// A provider that passes a subscribe's check, then panics when the open
/// asks it the same.
struct PanicsInOpen {
    checked: AtomicBool,
}

#[async_trait]
impl Provider for PanicsInOpen {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("fake")
    }
    fn supports(&self, _: &Instrument, _: EventKind, _: Surface) -> bool {
        assert!(
            !self.checked.swap(true, Ordering::SeqCst),
            "the provider panics in the open"
        );
        true
    }
    async fn start_live(
        &self,
        _: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        unreachable!("the open panics before it starts")
    }
    async fn fetch_history(&self, _: HistoryRequest, _: mpsc::Sender<ProviderData>) -> Result<()> {
        Ok(())
    }
}

/// A panic in an open ends its client rather than leave the pair opening
/// for good.
#[tokio::test(start_paused = true)]
async fn a_panic_in_an_open_ends_the_client() {
    let dm = datamancer(PanicsInOpen {
        checked: AtomicBool::new(false),
    });
    let client = dm.client_session();
    let commands = async {
        let opened = subscribe(&client, aapl()).await;
        let later = client.unsubscribe(aapl(), EventKind::Trade).await;
        (opened, later)
    };
    let (opened, later) = tokio::time::timeout(SETTLE, commands)
        .await
        .expect("the panic left the client's commands waiting");
    assert!(matches!(opened, Err(Error::SessionClosed)), "{opened:?}");
    assert!(matches!(later, Err(Error::SessionClosed)), "{later:?}");
}

/// A consumer that is behind reads a pair's `Ended` while the `Pending` of
/// the pair's next lifetime is still owed to it, and that lifetime then ends:
/// its open is cancelled, or it opens and is unsubscribed. No `Ended` was
/// still to be told when it ended, so it is told `Pending`, then `Ended`,
/// and the stream never reads two `Ended` in a row.
#[tokio::test(start_paused = true)]
async fn a_lifetime_that_ends_after_the_earlier_end_was_read_is_told_pending_first() {
    for cancelled in [true, false] {
        let sink = Sink::default();
        let (dm, gate) = gated_on(&sink);
        let client = dm.client_session();
        let mut events = client.take_events().await.unwrap();
        // Another pair's events fill the stream's channel.
        gate.notify_one();
        subscribe(&client, msft()).await.unwrap();
        let msft_feed = live_sender(&sink).await;
        for ts in 0..UNREAD {
            msft_feed.send(trade_of(msft(), ts)).await.unwrap();
        }
        tokio::time::sleep(SETTLE).await;

        // A first lifetime whose open is cancelled, then a second in flight.
        let mut first = queue_subscribe(&client, aapl());
        assert_unanswered(&mut first).await;
        drop(first);
        tokio::time::sleep(SETTLE).await;
        let mut second = queue_subscribe(&client, aapl());
        assert_unanswered(&mut second).await;

        // The consumer makes room for the first lifetime only.
        events.next().await.unwrap();
        events.next().await.unwrap();
        tokio::time::sleep(SETTLE).await;
        if cancelled {
            drop(second);
        } else {
            // One for the cancelled open's subscribe, if its provider still
            // holds it, and one for this one's.
            gate.notify_one();
            tokio::time::sleep(SETTLE).await;
            gate.notify_one();
            second.await.unwrap();
            client.unsubscribe(aapl(), EventKind::Trade).await.unwrap();
        }

        let told = states(&read_quiet(&mut events).await, &aapl());
        assert_eq!(
            told,
            [
                SubscriptionState::Pending,
                SubscriptionState::Ended,
                SubscriptionState::Pending,
                SubscriptionState::Ended,
            ],
            "cancelled={cancelled}"
        );
    }
}

/// A caller that gives up on a subscribe checks `subscriptions` to learn
/// whether it stayed. Asked right after the drop, with the open still in
/// flight, it lists the pair no more: the pair is on its way out. The
/// session takes the question and the open's report in either order, so
/// this asks many times.
#[tokio::test(start_paused = true)]
async fn subscriptions_after_a_dropped_subscribe_does_not_list_a_pair_that_leaves() {
    for round in 0..64 {
        let queued = round % 2 == 0;
        let (dm, client, _gate) = gated();
        if queued {
            let mut open = queue_subscribe(&client, aapl());
            assert_unanswered(&mut open).await;
        } else {
            let open = tokio::time::timeout(SETTLE, subscribe(&client, aapl())).await;
            assert!(open.is_err(), "the open is still in flight");
        }
        let checked = client.subscriptions().await;
        tokio::time::sleep(SETTLE).await;
        assert_eq!(checked, [], "round {round}");
        assert_eq!(client.subscriptions().await, [], "round {round}");
        assert_eq!(fake_requested(&dm.snapshot_live()), 0, "round {round}");
    }
}

/// However close to its answer a subscribe is dropped, `subscriptions`
/// asked right after the drop lists the pair exactly when it stays.
#[tokio::test(start_paused = true)]
async fn subscriptions_after_a_subscribe_dropped_around_its_answer_tells_whether_it_stayed() {
    let mut kept = 0;
    let mut undone = 0;
    for round in 0..64 {
        let turns = round % 16;
        let (dm, client, gate) = gated();
        let mut queued = queue_subscribe(&client, aapl());
        assert_unanswered(&mut queued).await;
        gate.notify_one();
        for _ in 0..turns {
            requeue().await;
        }
        let answered = queued.now_or_never().is_some();
        let checked = client.subscriptions().await.len();
        tokio::time::sleep(SETTLE).await;
        let held = client.subscriptions().await.len();
        let requested = fake_requested(&dm.snapshot_live());
        let stays = usize::from(answered);
        assert_eq!(
            (checked, held, requested),
            (stays, stays, u32::from(answered)),
            "given up on after {turns} turns"
        );
        if answered {
            kept += 1;
        } else {
            undone += 1;
        }
    }
    assert!(kept > 0 && undone > 0, "kept {kept}, undone {undone}");
}
