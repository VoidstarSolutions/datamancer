//! A live daemon whose subscribes are answered slowly (each well inside the
//! subscribe timeout) while it keeps reporting health is reported lost.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{
    DAEMON_VERSION, RecordingPaint, TestClock, add, config, connected, health_view, settle,
};
use datamancer_board::DataKind;
use datamancer_core::{HealthView, Instrument};
use datamancer_desktop_core::daemon::{Connector, Daemon, Disconnected, Link, SubscribeRefusal};
use datamancer_desktop_core::driver::driver;
use datamancer_desktop_core::machine::Failure;
use futures::StreamExt;
use futures::channel::mpsc::{self, UnboundedSender};

struct SlowDaemon;

impl Daemon for SlowDaemon {
    async fn subscribe(&mut self, _: &Instrument, _: DataKind) -> Result<(), SubscribeRefusal> {
        // Answered, and inside the 5 s subscribe timeout.
        tokio::time::sleep(Duration::from_secs(4)).await;
        Ok(())
    }
    async fn unsubscribe(&mut self, _: &Instrument, _: DataKind) -> Result<(), Disconnected> {
        Ok(())
    }
}

#[derive(Clone, Default)]
struct Log {
    serials: Arc<Mutex<Vec<u64>>>,
    health: Arc<Mutex<Vec<UnboundedSender<HealthView>>>>,
    // Kept so the event streams never end.
    events: Arc<Mutex<Vec<UnboundedSender<datamancer_core::MarketEvent>>>>,
}

struct SlowConnector(Log);

impl Connector for SlowConnector {
    type Daemon = SlowDaemon;
    async fn connect(&mut self, serial: u64) -> Result<Link<SlowDaemon>, Failure> {
        self.0.serials.lock().unwrap().push(serial);
        let (events, events_rx) = mpsc::unbounded();
        let (health, health_rx) = mpsc::unbounded();
        self.0.health.lock().unwrap().push(health);
        self.0.events.lock().unwrap().push(events);
        Ok(Link {
            daemon: SlowDaemon,
            daemon_version: DAEMON_VERSION.into(),
            events: events_rx.boxed(),
            health: health_rx.boxed(),
        })
    }
}

/// One trial; returns how many connects were made.
async fn trial() -> usize {
    let log = Log::default();
    let paint = RecordingPaint::default();
    let clock = TestClock::new();
    let (future, handle) = driver(
        SlowConnector(log.clone()),
        paint.clone(),
        config(None, &clock),
    );
    let task = tokio::spawn(future);
    settle().await;
    assert_eq!(paint.last_status().connection, connected());
    let health = log.health.lock().unwrap()[0].clone();
    // The daemon reports health every second for 20 s, throughout.
    let reporter = tokio::spawn(async move {
        for _ in 0..20 {
            let _ = health.unbounded_send(health_view(clock.now()));
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    settle().await;
    handle.send(add("AAPL"));
    reporter.await.unwrap();
    settle().await;
    let connects = log.serials.lock().unwrap().len();
    drop(handle);
    task.abort();
    connects
}

#[tokio::test(start_paused = true)]
async fn a_live_daemon_answering_slow_subscribes_is_not_reported_lost() {
    let mut lost = 0;
    for _ in 0..20 {
        if trial().await > 1 {
            lost += 1;
        }
    }
    assert_eq!(
        lost, 0,
        "a live, reporting daemon was treated as lost in {lost} of 20 trials"
    );
}
