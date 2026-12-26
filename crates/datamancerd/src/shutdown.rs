//! Graceful-shutdown drain ordering.
//!
//! On SIGTERM/SIGINT the daemon runs a **bounded** drain in a fixed order:
//!
//! 1. stop accepting control requests,
//! 2. stop the diagnostics ticker,
//! 3. **close** every client concurrently, each draining its pump, so terminal
//!    events the close emits (`SessionClosing`) actually reach the sink instead
//!    of being severed by an immediate pump abort; the closes share one time
//!    limit,
//! 4. drop the startup anchors, releasing the last authoritative refcounts; an
//!    authoritative session still taking provider events may tee more after
//!    step 5, which only step 6's second flush covers,
//! 5. **flush the shared tap log** (the durable record), *before* the
//!    best-effort per-client sink flushes — the load-bearing
//!    tap-log-before-sink-flush contract,
//! 6. stop what the time limit cut off, and flush the tap log again, for
//!    what was released between the two flushes. A client the limit cut off
//!    may release its sessions later: what they tee after this flush is not
//!    flushed,
//! 7. per client: flush the sink (deliver buffered events, incl. `SessionClosing`),
//! 8. drop the clients/sinks (service drop),
//! 9. let go of each session's control connection, last, so nothing is
//!    published for a session once its connection has closed. The caller lets
//!    go of the connection that asked for the shutdown after the drain. A
//!    drain the caller's timeout cuts off keeps no such order: the connections
//!    close as the process exits, with no promise that `SessionClosing` was
//!    sent, nor that it was not. Step 3 publishes it and the cut-off usually
//!    lands later (a stalled flush in step 5, say), so a client may already
//!    hold it: one that received it reads a graceful close, one that did not
//!    reads a lost connection.
//!
//! Steps 4 and 5 do not wait for a client with a command in flight, or for
//! one `close` was still tearing down, which is taken back from its
//! teardown first: these close alongside them, under the same time limit.
//! The whole drain is wrapped in a timeout by the caller so a disk-stalled
//! tap-log flush cannot hang shutdown forever.
//! The order is the load-bearing contract, exercised by
//! `tests::shutdown_drain_order` with recording fakes.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use datamancer::TapLog;
use futures::future::join_all;

/// An ordered record of drain phases, for observability and the order test. In
/// production this is a no-op sink; in tests the fakes push their own labels so
/// the full interleaving can be asserted.
#[derive(Clone, Default)]
pub struct DrainRecorder {
    log: Arc<Mutex<Vec<String>>>,
}

impl DrainRecorder {
    /// Append one phase label.
    pub fn record(&self, label: impl Into<String>) {
        if let Ok(mut log) = self.log.lock() {
            log.push(label.into());
        }
    }

    /// Snapshot the recorded labels.
    #[must_use]
    pub fn entries(&self) -> Vec<String> {
        self.log.lock().map(|l| l.clone()).unwrap_or_default()
    }
}

/// A per-client handle the drain can close then flush. Implemented by the real
/// `SessionEntry` (closes its client session + drains its pump, flushes its
/// iceoryx2 sink) and by the test fake.
#[async_trait]
pub trait DrainClient: Send {
    /// The client's control-protocol name (for the recorder).
    fn name(&self) -> &str;
    /// Close the client session and drain its pump, so terminal events the close
    /// emits (`SessionClosing`) reach the sink. Releases authoritative refcounts.
    async fn close(&mut self);
    /// Flush the per-client sink so buffered events (incl. the terminal ones
    /// drained above) reach subscribers. Called after the tap-log flush.
    async fn flush_sink(&self);
    /// Whether the client's [`close`](Self::close) runs beside the anchor drop
    /// and the first tap-log flush, which then do not wait for it: the client
    /// has a command in flight, or was taken back from a teardown that had
    /// not finished.
    fn closes_beside_flush(&self) -> bool;
    /// Stop whatever a close cut off by the time limit left running, and
    /// wait until it has let go of the client's sink.
    async fn abort(&mut self);
    /// Hand over what keeps open the control connection that opened this
    /// client, if anything does. The drain drops it after the client itself.
    fn take_connection(&mut self) -> Option<ConnectionHold>;
}

/// What keeps a control connection open. Dropping it lets the
/// connection close.
pub type ConnectionHold = Box<dyn Send>;

/// Run the ordered drain. `stop_accept` and `stop_diagnostics` are run first
/// (closing the listener and halting the ticker); then every client is
/// closed, all under `close_limit`; the anchors are dropped and the tap log
/// flushed once every client that does not close beside that flush
/// ([`DrainClient::closes_beside_flush`]) has closed; then each sink is
/// flushed, and last each client's service and then its connection dropped.
///
/// `anchors` is an opaque list whose `Drop` releases the last authoritative
/// refcounts — the daemon passes its held `Session` anchors here.
pub async fn drain<A: Send>(
    recorder: &DrainRecorder,
    stop_accept: impl FnOnce() + Send,
    stop_diagnostics: impl FnOnce() + Send,
    clients: Vec<Box<dyn DrainClient>>,
    close_limit: Duration,
    anchors: Vec<A>,
    tap_log: Option<Arc<dyn TapLog>>,
) {
    recorder.record("stop-accept");
    stop_accept();

    recorder.record("diagnostics-stop");
    stop_diagnostics();

    // Close each session and drain its pump first, so a `SessionClosing` (or any
    // event the close emits) is delivered into the sink rather than severed by an
    // immediate pump abort.
    let close_deadline = tokio::time::Instant::now() + close_limit;
    let (mut beside, mut ready): (Vec<_>, Vec<_>) = clients
        .into_iter()
        .partition(|client| client.closes_beside_flush());
    for client in ready.iter().chain(&beside) {
        recorder.record(format!("client-close:{}", client.name()));
    }
    let beside_closes = tokio::time::timeout_at(
        close_deadline,
        join_all(beside.iter_mut().map(|client| client.close())),
    );
    let durable = async {
        let cut_off = tokio::time::timeout_at(
            close_deadline,
            join_all(ready.iter_mut().map(|client| client.close())),
        )
        .await
        .is_err();
        if cut_off {
            recorder.record("client-close-timeout");
            tracing::warn!("client closes ran past their time limit during shutdown");
        }

        // Drop the anchors so each authoritative session's final teed events
        // land in the tap log before it is flushed.
        recorder.record("anchor-drop");
        drop(anchors);

        // Flush the durable tap log BEFORE the best-effort per-client sink
        // flushes (the load-bearing tap-log-before-sink-flush contract): if the
        // remaining best-effort steps stall, the durable record is already safe.
        flush_tap_log(recorder, tap_log.as_ref()).await;
    };
    let ((), all_closed) = tokio::join!(durable, beside_closes);
    if all_closed.is_err() {
        recorder.record("client-close-timeout");
        tracing::warn!(
            "a client with a command in flight, or already closing, did not close within the time limit during shutdown"
        );
    }
    let mut clients = ready;
    clients.append(&mut beside);
    for client in &mut clients {
        client.abort().await;
    }
    // What closed behind the first flush released its refcounts after it. A
    // client the time limit cut off may not have released its own yet.
    flush_tap_log(recorder, tap_log.as_ref()).await;

    // Now flush the per-client sinks (delivering buffered events, incl. the
    // terminal ones drained above), then drop them (service drop, last).
    for client in &mut clients {
        recorder.record(format!("client-flush:{}", client.name()));
        client.flush_sink().await;
    }
    let connections: Vec<ConnectionHold> = clients
        .iter_mut()
        .filter_map(|client| client.take_connection())
        .collect();
    recorder.record("service-drop");
    drop(clients);
    recorder.record("connection-close");
    drop(connections);
}

/// Flush `tap_log`, if there is one, logging a failure.
async fn flush_tap_log(recorder: &DrainRecorder, tap_log: Option<&Arc<dyn TapLog>>) {
    recorder.record("tap-log-flush");
    if let Some(tap_log) = tap_log
        && let Err(e) = tap_log.flush().await
    {
        tracing::warn!(error = %e, "tap-log flush failed during shutdown");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datamancer::{MarketEvent, Result as LibResult};
    use tokio::sync::Notify;

    struct FakeClient {
        name: String,
        recorder: DrainRecorder,
        /// Its close never returns.
        stuck: bool,
        /// It closes beside the first tap-log flush.
        beside_flush: bool,
        /// Its close returns once this is notified.
        returns_on: Option<Arc<Notify>>,
    }

    impl FakeClient {
        fn boxed(name: &str, recorder: &DrainRecorder, stuck: bool) -> Box<dyn DrainClient> {
            Box::new(Self {
                name: name.to_string(),
                recorder: recorder.clone(),
                stuck,
                beside_flush: stuck,
                returns_on: None,
            })
        }

        /// A client the first tap-log flush waits for, whose close never
        /// returns.
        fn stalled(name: &str, recorder: &DrainRecorder) -> Box<dyn DrainClient> {
            Box::new(Self {
                name: name.to_string(),
                recorder: recorder.clone(),
                stuck: true,
                beside_flush: false,
                returns_on: None,
            })
        }

        /// A client that closes beside the first tap-log flush, whose close
        /// returns once `returns_on` is notified.
        fn beside_flush(
            name: &str,
            recorder: &DrainRecorder,
            returns_on: Arc<Notify>,
        ) -> Box<dyn DrainClient> {
            Box::new(Self {
                name: name.to_string(),
                recorder: recorder.clone(),
                stuck: false,
                beside_flush: true,
                returns_on: Some(returns_on),
            })
        }
    }

    #[async_trait]
    impl DrainClient for FakeClient {
        fn name(&self) -> &str {
            &self.name
        }
        async fn close(&mut self) {
            if self.stuck {
                std::future::pending::<()>().await;
            }
            if let Some(returns_on) = &self.returns_on {
                returns_on.notified().await;
            }
            self.recorder
                .record(format!("session-closed:{}", self.name));
        }
        async fn flush_sink(&self) {
            self.recorder.record(format!("sink-flushed:{}", self.name));
        }
        fn closes_beside_flush(&self) -> bool {
            self.beside_flush
        }
        async fn abort(&mut self) {
            self.recorder.record(format!("aborted:{}", self.name));
        }
        fn take_connection(&mut self) -> Option<ConnectionHold> {
            Some(Box::new(Recorded {
                recorder: self.recorder.clone(),
                label: format!("connection-closed:{}", self.name),
            }))
        }
    }

    impl Drop for FakeClient {
        fn drop(&mut self) {
            self.recorder
                .record(format!("service-dropped:{}", self.name));
        }
    }

    /// Records `label` when dropped.
    struct Recorded {
        recorder: DrainRecorder,
        label: String,
    }

    impl Drop for Recorded {
        fn drop(&mut self) {
            self.recorder.record(self.label.clone());
        }
    }

    struct FakeTapLog {
        recorder: DrainRecorder,
        /// Notified by the first flush.
        on_first_flush: Option<Arc<Notify>>,
    }

    #[async_trait]
    impl TapLog for FakeTapLog {
        async fn append(&self, _ev: &MarketEvent) -> LibResult<()> {
            Ok(())
        }
        async fn flush(&self) -> LibResult<()> {
            self.recorder.record("taplog-flushed");
            if let Some(notify) = &self.on_first_flush {
                // One permit is kept, and only one close takes it.
                notify.notify_one();
            }
            Ok(())
        }
        fn as_replay_source(&self) -> Box<dyn datamancer::ReplaySource> {
            unreachable!("not used in this test")
        }
    }

    struct AnchorGuard {
        recorder: DrainRecorder,
    }
    impl Drop for AnchorGuard {
        fn drop(&mut self) {
            self.recorder.record("anchor-dropped");
        }
    }

    #[tokio::test]
    async fn shutdown_drain_order() {
        let recorder = DrainRecorder::default();
        let clients = vec![
            FakeClient::boxed("a", &recorder, false),
            FakeClient::boxed("b", &recorder, false),
        ];
        let anchors = vec![AnchorGuard {
            recorder: recorder.clone(),
        }];
        let tap_log: Arc<dyn TapLog> = Arc::new(FakeTapLog {
            recorder: recorder.clone(),
            on_first_flush: None,
        });

        let r = recorder.clone();
        drain(
            &recorder,
            move || r.record("accept-stopped"),
            {
                let r = recorder.clone();
                move || r.record("diagnostics-stopped")
            },
            clients,
            Duration::from_secs(5),
            anchors,
            Some(tap_log),
        )
        .await;

        assert_eq!(
            recorder.entries(),
            vec![
                "stop-accept",
                "accept-stopped",
                "diagnostics-stop",
                "diagnostics-stopped",
                // Close + pump-drain every client first, concurrently
                // (terminal events reach sinks).
                "client-close:a",
                "client-close:b",
                "session-closed:a",
                "session-closed:b",
                // Anchors drop, then the durable tap log flushes BEFORE sink flushes.
                "anchor-drop",
                "anchor-dropped",
                "tap-log-flush",
                "taplog-flushed",
                "aborted:a",
                "aborted:b",
                // The second flush covers what closed behind the first.
                "tap-log-flush",
                "taplog-flushed",
                // Best-effort per-client sink flushes, then service drop,
                // and only then the connections.
                "client-flush:a",
                "sink-flushed:a",
                "client-flush:b",
                "sink-flushed:b",
                "service-drop",
                "service-dropped:a",
                "service-dropped:b",
                "connection-close",
                "connection-closed:a",
                "connection-closed:b",
            ]
        );
    }

    /// A client that closes beside the flush, as one with a command in flight
    /// does, holds up neither the anchor drop nor the tap-log flush, and the
    /// drain stops it at the time limit.
    #[tokio::test]
    async fn a_client_closing_beside_the_flush_does_not_hold_it_up() {
        let recorder = DrainRecorder::default();
        let clients = vec![
            FakeClient::boxed("subscribing", &recorder, true),
            FakeClient::boxed("idle", &recorder, false),
        ];
        let tap_log: Arc<dyn TapLog> = Arc::new(FakeTapLog {
            recorder: recorder.clone(),
            on_first_flush: None,
        });

        let started = tokio::time::Instant::now();
        drain(
            &recorder,
            || {},
            || {},
            clients,
            Duration::from_millis(200),
            Vec::<AnchorGuard>::new(),
            Some(tap_log),
        )
        .await;
        assert!(started.elapsed() < Duration::from_secs(1));

        let entries = recorder.entries();
        let at = |label: &str| {
            entries
                .iter()
                .position(|entry| entry == label)
                .unwrap_or_else(|| panic!("no {label}: {entries:?}"))
        };
        assert!(
            at("taplog-flushed") < at("client-close-timeout"),
            "{entries:?}"
        );
        assert!(at("session-closed:idle") < at("anchor-drop"), "{entries:?}");
        assert!(
            at("client-close-timeout") < at("aborted:subscribing"),
            "{entries:?}"
        );
        assert!(
            !entries.contains(&"session-closed:subscribing".to_string()),
            "{entries:?}"
        );
        assert_eq!(
            entries
                .iter()
                .filter(|entry| *entry == "taplog-flushed")
                .count(),
            2,
            "the tap log is flushed again after the cut-off close: {entries:?}"
        );
    }

    /// A ready client the time limit cuts off still releases its refcounts
    /// later, so the tap log is flushed again after it.
    #[tokio::test]
    async fn a_ready_client_cut_off_by_the_limit_flushes_the_tap_log_again() {
        let recorder = DrainRecorder::default();
        let clients = vec![FakeClient::stalled("stalled", &recorder)];
        let tap_log: Arc<dyn TapLog> = Arc::new(FakeTapLog {
            recorder: recorder.clone(),
            on_first_flush: None,
        });

        drain(
            &recorder,
            || {},
            || {},
            clients,
            Duration::from_millis(100),
            Vec::<AnchorGuard>::new(),
            Some(tap_log),
        )
        .await;

        let entries = recorder.entries();
        assert!(
            entries.contains(&"client-close-timeout".to_string()),
            "{entries:?}"
        );
        assert_eq!(
            entries
                .iter()
                .filter(|entry| *entry == "taplog-flushed")
                .count(),
            2,
            "the tap log is flushed again after the cut-off close: {entries:?}"
        );
    }

    /// A close that runs beside the first tap-log flush can end after it and
    /// well inside the limit; what it released is covered by the second.
    #[tokio::test]
    async fn a_close_that_ends_after_the_flush_beside_it_is_covered_by_the_second() {
        let recorder = DrainRecorder::default();
        let flushed = Arc::new(Notify::new());
        let clients = vec![FakeClient::beside_flush(
            "subscribing",
            &recorder,
            Arc::clone(&flushed),
        )];
        let tap_log: Arc<dyn TapLog> = Arc::new(FakeTapLog {
            recorder: recorder.clone(),
            on_first_flush: Some(flushed),
        });

        drain(
            &recorder,
            || {},
            || {},
            clients,
            Duration::from_secs(5),
            Vec::<AnchorGuard>::new(),
            Some(tap_log),
        )
        .await;

        let entries = recorder.entries();
        assert!(
            !entries.contains(&"client-close-timeout".to_string()),
            "{entries:?}"
        );
        let order: Vec<&str> = entries
            .iter()
            .map(String::as_str)
            .filter(|entry| ["taplog-flushed", "session-closed:subscribing"].contains(entry))
            .collect();
        assert_eq!(
            order,
            [
                "taplog-flushed",
                "session-closed:subscribing",
                "taplog-flushed"
            ],
            "{entries:?}"
        );
    }
}
