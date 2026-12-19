//! Resume primitive demo (no credentials, no network).
//!
//! A synthetic provider serves a fixed set of historical trades and, once
//! subscribed, emits a live trade every 50 ms. We open one stitched live session
//! (`backfill_from`), watch the backfill splice into the live tail, then
//! drop the stream, let events accumulate in the session's bounded resume
//! buffer, and re-take — the stream opens with a `Gap` of unknown span (the
//! dropped stream may have left events unread) and picks up with contiguous
//! `seq`.
//!
//! Run with:
//!
//! ```text
//! cargo run --example resume
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datamancer::Surface;
use datamancer::storage::{TursoCache, TursoCacheConfig};
use datamancer::{
    CloseError, ControlKind, Datamancer, EventKind, Instrument, LiveHandle, LiveSubscription,
    MarketEvent, PersistenceOptions, Price, Provider, ProviderData, ProviderEvent, ProviderId,
    ProviderTrade, Result, Scope, StartError, SubscribeError, Timestamp,
};
use datamancer_core::HistoryRequest;
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const PROVIDER: &str = "synthetic";

fn instrument() -> Instrument {
    Instrument::from_static(ProviderId::from_static(PROVIDER), "ACME")
}

fn trade(instrument: Instrument, ts: i64) -> ProviderData {
    ProviderData::Trade(ProviderTrade {
        instrument,
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        price: Price::from_f64_round(100.0),
        size: datamancer::Quantity::from_units(1),
    })
}

/// Historical trades at fixed timestamps; live trades on a 50 ms ticker.
struct SyntheticProvider {
    next_live_ts: Arc<AtomicI64>,
}

#[async_trait]
impl Provider for SyntheticProvider {
    fn id(&self) -> ProviderId {
        ProviderId::from_static(PROVIDER)
    }
    fn supports(&self, _instrument: &Instrument, kind: EventKind, _surface: Surface) -> bool {
        kind == EventKind::Trade
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        // Nothing is sent until the handle is subscribed.
        Ok(Box::new(SyntheticLive {
            sink,
            next_ts: self.next_live_ts.clone(),
        }))
    }
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        for ts in [100, 200, 300, 400, 500] {
            if ts >= request.from.0
                && ts < request.to.0
                && sink
                    .send(trade(request.instrument.clone(), ts))
                    .await
                    .is_err()
            {
                return Ok(());
            }
        }
        Ok(())
    }
}

/// A started live session, not yet subscribed.
struct SyntheticLive {
    sink: mpsc::Sender<ProviderEvent>,
    next_ts: Arc<AtomicI64>,
}

/// The subscribed pair: the ticker emitting its trades, and the sink.
struct SyntheticSubscription {
    sink: mpsc::Sender<ProviderEvent>,
    emitter: JoinHandle<()>,
}

#[async_trait]
impl LiveHandle for SyntheticLive {
    async fn subscribe(
        self: Box<Self>,
        instrument: Instrument,
        kind: EventKind,
    ) -> std::result::Result<Box<dyn LiveSubscription>, SubscribeError> {
        if kind != EventKind::Trade {
            return Err(SubscribeError::UnsupportedEventKind);
        }
        // Acknowledge the pair, then start its data: only the subscribed
        // instrument's trades, and only from now on.
        let _ = self.sink.send(ProviderEvent::Connected).await;
        let _ = self
            .sink
            .send(ProviderEvent::Subscription { active: true })
            .await;
        let sink = self.sink.clone();
        let next_ts = self.next_ts;
        let emitter = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let ts = next_ts.fetch_add(1_000, Ordering::SeqCst);
                let data = trade(instrument.clone(), ts);
                if sink.send(ProviderEvent::Data(data)).await.is_err() {
                    break;
                }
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
    async fn close(self: Box<Self>) -> std::result::Result<(), CloseError> {
        // Stop the ticker before the end, so no trade follows it; the sink
        // drops on return.
        self.emitter.abort();
        let _ = self.emitter.await;
        let _ = self
            .sink
            .send(ProviderEvent::Subscription { active: false })
            .await;
        Ok(())
    }
}

/// A data event's `seq`; a control takes none.
fn stream_seq(event: &MarketEvent) -> Option<u64> {
    event.seq().map(|seq| seq.0)
}

/// A short name for a control on the stream.
fn control_name(kind: &ControlKind) -> String {
    match kind {
        ControlKind::Stream { state, .. } => format!("state {state:?}"),
        other => format!("{other:?}"),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let provider = SyntheticProvider {
        next_live_ts: Arc::new(AtomicI64::new(1_000_000)),
    };
    let cache = TursoCache::open(TursoCacheConfig::Memory).await?;
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache(Box::new(cache))
        .build()?;

    let session = dm
        .session(
            instrument(),
            EventKind::Trade,
            Scope::live_backfill(Timestamp(0)),
            PersistenceOptions::cached(),
        )
        .await?;

    // Phase 1: backfill (5 historical trades) splices ahead of the live tail,
    // which the provider's acknowledgement opens.
    let mut stream = session.take_events().await?;
    let mut last_seq = 0;
    let mut trades = 0;
    println!("first take — backfill + live tail:");
    while trades < 8 {
        let Some(event) = stream.next().await else {
            break;
        };
        if let Some(seq) = stream_seq(&event) {
            last_seq = seq;
        }
        match &event {
            MarketEvent::Trade(t) => {
                println!("  trade ts={:>9} seq={}", t.source_ts.0, t.seq.0);
                trades += 1;
            }
            MarketEvent::Control(c) => println!("  {}", control_name(&c.kind)),
            _ => {}
        }
    }

    // Phase 2: drop the stream. The session keeps running (the Session
    // handle is the anchor); live events buffer in the bounded resume ring.
    drop(stream);
    println!("\nstream dropped; capturing continues detached\u{2026}");
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Phase 3: re-take. A `Gap` of unknown span says the dropped stream may
    // have left events unread; buffered events then flow with contiguous seq.
    let mut stream = session.take_events().await?;
    println!("re-taken — buffered events resume:");
    let mut trades = 0;
    while trades < 5 {
        let Some(event) = stream.next().await else {
            break;
        };
        if let Some(seq) = stream_seq(&event) {
            assert_eq!(seq, last_seq + 1, "seq contiguous across the re-take");
            last_seq = seq;
        }
        match &event {
            MarketEvent::Trade(t) => {
                println!("  trade ts={:>9} seq={}", t.source_ts.0, t.seq.0);
                trades += 1;
            }
            MarketEvent::Control(c) => println!("  {}", control_name(&c.kind)),
            _ => {}
        }
    }

    session.close().await?;
    println!("\n\u{2713} re-take resumed with contiguous seq.");
    Ok(())
}
