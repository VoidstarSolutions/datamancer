//! Live tap-log demo (no credentials, no network).
//!
//! A synthetic provider forwards a few trades from its venue into a live
//! session configured to tee to an embedded Turso tap log. We then reopen the log as a replay
//! source and confirm the captured stream comes back in the exact arrival
//! order the session emitted it.
//!
//! Run with:
//!
//! ```text
//! cargo run --example tap_replay
//! ```

use std::sync::Arc;

use async_trait::async_trait;
use datamancer::Surface;
use datamancer::storage::{TursoTapLog, TursoTapLogConfig};
use datamancer::{
    CloseOutcome, Datamancer, EventKind, HistoryRequest, Instrument, LiveHandle, LiveScope,
    LiveSubscription, MarketEvent, PersistenceOptions, Price, Provider, ProviderData,
    ProviderEvent, ProviderId, ProviderTrade, ReplayRequest, Result, StartError, SubscribeError,
    TapLog, Timestamp,
};
use futures::StreamExt;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;

const PROVIDER: &str = "synthetic";

/// The venue's feed: what the example pushes, the provider forwards to a
/// subscribed pair.
type Venue = Arc<Mutex<Option<mpsc::Receiver<ProviderData>>>>;

struct SyntheticProvider {
    venue: Venue,
}

#[async_trait]
impl Provider for SyntheticProvider {
    fn id(&self) -> ProviderId {
        ProviderId::from_static(PROVIDER)
    }

    // Live only: `fetch_history` below is a no-op that sends nothing, so
    // advertising the history surface would promise a backfill that silently
    // yields an empty range — worse than refusing, since the caller gets no
    // signal that nothing was served.
    fn supports(&self, _instrument: &Instrument, kind: EventKind, surface: Surface) -> bool {
        surface == Surface::Live && matches!(kind, EventKind::Trade)
    }

    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        // Nothing is sent until the handle is subscribed.
        Ok(Box::new(SyntheticLiveHandle {
            sink,
            venue: self.venue.clone(),
        }))
    }

    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        Ok(())
    }
}

/// A started live session, not yet subscribed.
struct SyntheticLiveHandle {
    sink: mpsc::Sender<ProviderEvent>,
    venue: Venue,
}

/// The subscribed pair: the task forwarding its trades, and the sink.
struct SyntheticSubscription {
    sink: mpsc::Sender<ProviderEvent>,
    emitter: JoinHandle<()>,
}

#[async_trait]
impl LiveHandle for SyntheticLiveHandle {
    async fn subscribe(
        self: Box<Self>,
        instrument: Instrument,
        kind: EventKind,
    ) -> std::result::Result<Box<dyn LiveSubscription>, SubscribeError> {
        let Some(mut venue) = self.venue.lock().await.take() else {
            return Err(SubscribeError::Provider {
                message: "the venue serves one subscription".to_string(),
            });
        };
        // Acknowledge the pair, then start its data: only the subscribed
        // pair's trades, and only from now on.
        let _ = self.sink.send(ProviderEvent::Connected).await;
        let _ = self
            .sink
            .send(ProviderEvent::Subscription { active: true })
            .await;
        let sink = self.sink.clone();
        // A quiet venue sends nothing to find the sink closed by, so the
        // emitter also stops once nobody reads it.
        let emitter = tokio::spawn(async move {
            let forward = async {
                while let Some(data) = venue.recv().await {
                    if data.instrument() != &instrument || data.kind() != kind {
                        continue;
                    }
                    if sink.send(ProviderEvent::Data(data)).await.is_err() {
                        break;
                    }
                }
            };
            tokio::select! {
                () = sink.closed() => {}
                () = forward => {}
            }
        });
        Ok(Box::new(SyntheticSubscription {
            sink: self.sink,
            emitter,
        }))
    }
}

#[async_trait]
impl LiveSubscription for SyntheticSubscription {
    async fn close(self: Box<Self>) -> CloseOutcome {
        // Stop forwarding before the end, so no trade follows it; the sink
        // drops on return.
        self.emitter.abort();
        let _ = self.emitter.await;
        let _ = self
            .sink
            .send(ProviderEvent::Subscription { active: false })
            .await;
        CloseOutcome::Released
    }
}

fn instrument() -> Instrument {
    Instrument::from_static(ProviderId::from_static(PROVIDER), "ACME")
}

/// A trade as the provider sends it: no seq. datamancer stamps the session's
/// at receipt, and the tap log records that canonical seq.
fn trade(source_ts: i64, price: i64) -> ProviderData {
    ProviderData::Trade(ProviderTrade {
        instrument: instrument(),
        source_ts: Timestamp(source_ts),
        // rx_ts is observability-only; the replay assertion never checks it.
        rx_ts: Timestamp(source_ts),
        price: Price::from_units(price),
        size: datamancer::Quantity::from_units(1),
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let dir = tempfile::tempdir().expect("temp dir");
    let (venue, feed) = mpsc::channel(8);
    let provider = SyntheticProvider {
        venue: Arc::new(Mutex::new(Some(feed))),
    };
    let log = Arc::new(
        TursoTapLog::open(TursoTapLogConfig::embedded(dir.path().join("taplog.db"))).await?,
    );

    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .tap_log_arc(log.clone())
        .build()?;

    let session = dm
        .session(
            instrument(),
            EventKind::Trade,
            LiveScope::live(),
            PersistenceOptions::none().with_tap_log(true),
        )
        .await?;
    let mut stream = session.take_events().await.expect("take events");

    // Push three trades through the venue to the subscribed pair, deliberately
    // NOT in source_ts order, then consume them so we know forward() (and the
    // tee) has run.
    venue.send(trade(300, 30)).await.expect("send trade 1");
    venue.send(trade(100, 10)).await.expect("send trade 2");
    venue.send(trade(200, 20)).await.expect("send trade 3");

    // Bound each poll so a missing event surfaces as a failure rather than an
    // indefinite hang.
    let mut emitted = Vec::new();
    while emitted.len() < 3 {
        let next = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
            .await
            .expect("timed out waiting for a live event");
        if let Some(MarketEvent::Trade(t)) = next {
            emitted.push(t.source_ts.0);
        }
    }
    log.flush().await?;
    println!("live session emitted (arrival order): {emitted:?}");

    // Replay the captured stream.
    let source = log.as_replay_source();
    let mut replay = source
        .open(ReplayRequest {
            instruments: vec![instrument()],
            kinds: vec![EventKind::Trade],
            from: Timestamp(i64::MIN),
            to: Timestamp(i64::MAX),
        })
        .await?;
    let mut replayed = Vec::new();
    while let Some(event) = replay.next().await {
        if let MarketEvent::Trade(t) = event? {
            replayed.push(t.source_ts.0);
        }
    }
    println!("tap log replayed (arrival order): {replayed:?}");

    assert_eq!(emitted, replayed, "replay reproduces arrival order exactly");
    assert_eq!(
        replayed,
        vec![300, 100, 200],
        "arrival order, not source_ts order"
    );
    println!("\n\u{2713} the tap log replayed the live stream in arrival order.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A subscription dropped without a close, its receiver gone, lets its
    /// sink go, as `LiveSubscription` says, while the venue stays quiet.
    #[tokio::test]
    async fn a_dropped_subscription_lets_its_sink_go_while_the_venue_is_quiet() {
        let (_venue_tx, feed) = mpsc::channel(8);
        let venue: Venue = Arc::new(Mutex::new(Some(feed)));
        let (sink, events) = mpsc::channel(8);
        let watched = sink.downgrade();
        let live = Box::new(SyntheticLiveHandle { sink, venue })
            .subscribe(instrument(), EventKind::Trade)
            .await
            .expect("subscribed");
        drop((live, events));
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while watched.upgrade().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the emitter let the sink go");
    }
}
