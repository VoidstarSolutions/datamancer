//! The per-client data-plane sink (`impl EventSink`) and its announcement
//! service.
//!
//! One iceoryx2 pub-sub service per client carries the multiplexed data
//! substreams as [`DataPayload`]; a second per-client service carries
//! [`SymbolAnnouncement`]s so subscribers resolve `SymbolId -> Instrument`.
//! Interning + POD conversion live entirely here; core `MarketEvent` is
//! untouched.
//!
//! A client data service takes one subscriber; a second is refused at open
//! while the first is attached, or after it crashed until iceoryx2 cleans up
//! the dead node.
//!
//! A full subscriber queue makes `publish` wait rather than drop: the data
//! service disables safe overflow, a sample a full subscriber cannot take is
//! not delivered, and `publish` sends it again after a short sleep until the
//! subscriber has room. The wait is an async sleep, so it holds no thread and
//! dropping the future ends it. The wait keeps the bound the "Stall limit"
//! section of [`EventSink::publish`]
//! states. A subscriber that stays attached but takes nothing is given up
//! on that way, a killed reader included: it stays attached until iceoryx2
//! cleans up its dead node.
//!
//! With no subscriber attached, `publish` refuses a sample
//! ([`PublishOutcome::Rejected`]); a transport fault, or an event this build
//! cannot encode, fails it ([`PublishOutcome::Failed`]). The service keeps
//! no history: a subscriber receives only what is published after it
//! attached, so a caller that holds a refused sample and sends it again
//! leaves no `seq` hole at the refused sample. A sample reaches a subscriber at most once.
//! Samples a subscriber leaves unread when it detaches are lost with no
//! `Gap`, and a later subscriber of the same service is told nothing of
//! them. After a refusal each symbol is announced again on its next send, so
//! a subscriber that attaches later resolves it.

use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use datamancer_core::{
    EventSink, MarketEvent, PublishOutcome, Result as CoreResult, STALL_LIMIT, SinkFailure,
};
use iceoryx2::port::publisher::Publisher;
use iceoryx2::prelude::{BackpressureStrategy, Node, ipc_threadsafe};
use iceoryx2::service::port_factory::{PortFactory as _, publish_subscribe::PortFactory};

use crate::error::{Result, TransportError};
use crate::naming::DataServiceName;
use crate::payload::{DataPayload, to_pod};
use crate::symbol_table::{SymbolAnnouncement, SymbolId, SymbolTable};

/// Subscribers a client data service takes: its one consumer.
const DATA_MAX_SUBSCRIBERS: usize = 1;

/// Default subscriber count for the per-client announcement service.
const DEFAULT_MAX_SUBSCRIBERS: usize = 8;

/// Samples the data service keeps for a subscriber that attaches later:
/// none, so a sample with no subscriber is refused rather than kept, and a
/// late subscriber starts at the next sample it is sent.
const DATA_HISTORY: usize = 0;

/// Samples a data subscriber's queue holds before it refuses one.
const DATA_SUBSCRIBER_BUFFER: usize = 32;

/// Republish the full announcement table every this many data sends. With
/// single-shot announcements a subscriber that joins after a symbol's
/// announcement has aged out of the announcement-service history would hold its
/// samples forever. A periodic idempotent republish keeps the recent history
/// ring populated with the whole table, bounding the stranding window for late
/// joiners to at most this many events (independent of `flush` cadence).
const REANNOUNCE_INTERVAL: u64 = 256;

/// How often a wait for a subscriber looks for one: iceoryx2 0.10 has no
/// attach event to wait on.
const ATTACH_POLL: Duration = Duration::from_millis(5);

/// First wait before a data sample a full subscriber refused is sent again.
const RESEND_FIRST_WAIT: Duration = Duration::from_millis(1);

/// Longest wait between two sends of a refused data sample; the wait doubles
/// from [`RESEND_FIRST_WAIT`] up to this.
const RESEND_MAX_WAIT: Duration = Duration::from_millis(20);

/// How [`Iceoryx2DataSink::deliver`] left one sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Delivery {
    /// The subscriber took it.
    Delivered,
    /// No subscriber is attached: the caller keeps it, to send again.
    Refused,
    /// The attached subscriber took nothing for [`STALL_LIMIT`].
    Stalled,
}

/// Mutable interning state shared behind the sink's lock. `announced` tracks
/// which interned ids have had their announcement published, so a new symbol is
/// announced exactly once (plus a full-table republish every
/// [`REANNOUNCE_INTERVAL`] data sends, and on flush).
struct State {
    table: SymbolTable,
    announced: std::collections::HashSet<u32>,
}

/// Per-client iceoryx2 data-plane sink. Not cloneable; dropped on client-session
/// close (after [`flush`](EventSink::flush)).
pub struct Iceoryx2DataSink {
    /// The data service's name, exactly as created; what the daemon
    /// advertises in its `open-client` / `open-query` reply.
    name: DataServiceName,
    data_service: PortFactory<ipc_threadsafe::Service, DataPayload, ()>,
    ann_service: PortFactory<ipc_threadsafe::Service, SymbolAnnouncement, ()>,
    data: Publisher<ipc_threadsafe::Service, DataPayload, ()>,
    announcements: Publisher<ipc_threadsafe::Service, SymbolAnnouncement, ()>,
    state: Mutex<State>,
    /// Data-send counter driving the periodic announcement-table republish (see
    /// [`REANNOUNCE_INTERVAL`]).
    sends: std::sync::atomic::AtomicU64,
    /// Test seam: fail every announcement send while set.
    #[cfg(test)]
    fail_announcements: std::sync::atomic::AtomicBool,
}

impl Iceoryx2DataSink {
    /// Create the client's data + announcement services on `node` under
    /// `name` (`{prefix}/v{WIRE_VERSION}/data/{client_id}` and
    /// `.../symbols/{client_id}`, see [`DataServiceName`]) and their
    /// publishers. A [`DataServiceName`] only exists for a validated
    /// [`ServicePrefix`](crate::ServicePrefix), so daemons with different
    /// prefixes never share a service and no name is re-checked here. `node`
    /// is the one process-wide iceoryx2 node (Phase 5 owns its lifetime); the
    /// caller keeps it alive for the sink's lifetime.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::Service`] if a service or a publisher port
    /// cannot be created.
    pub fn new(node: &Node<ipc_threadsafe::Service>, name: DataServiceName) -> Result<Self> {
        let (data_name, ann_name) = name.service_names();

        let data_service = node
            .service_builder(&data_name)
            .publish_subscribe::<DataPayload>()
            // No silent overflow: a full subscriber refuses the sample and
            // `deliver` sends it again.
            .enable_safe_overflow(false)
            .history_size(DATA_HISTORY)
            .subscriber_max_buffer_size(DATA_SUBSCRIBER_BUFFER)
            .max_subscribers(DATA_MAX_SUBSCRIBERS)
            .open_or_create()
            .map_err(|e| crate::error::open_or_create_error(data_name.as_str(), e))?;
        let ann_history = DEFAULT_MAX_SUBSCRIBERS * 64;
        let ann_service = node
            .service_builder(&ann_name)
            .publish_subscribe::<SymbolAnnouncement>()
            // Announcements are idempotent upserts; safe overflow is fine and a
            // generous history lets late joiners drain the full table.
            .history_size(ann_history)
            .subscriber_max_buffer_size(ann_history * 2)
            .max_subscribers(DEFAULT_MAX_SUBSCRIBERS)
            .open_or_create()
            .map_err(|e| crate::error::open_or_create_error(ann_name.as_str(), e))?;

        let data = data_service
            .publisher_builder()
            .backpressure_strategy(BackpressureStrategy::DiscardData)
            .create()
            .map_err(|e| TransportError::Service(format!("{e:?}")))?;
        let announcements = ann_service
            .publisher_builder()
            .create()
            .map_err(|e| TransportError::Service(format!("{e:?}")))?;

        Ok(Self {
            name,
            data_service,
            ann_service,
            data,
            announcements,
            state: Mutex::new(State {
                table: SymbolTable::new(),
                announced: std::collections::HashSet::new(),
            }),
            sends: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            fail_announcements: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// The data service's name, exactly as created on the node. The daemon
    /// advertises its `Display` form; a consumer parses that back and opens
    /// it (see [`DataSubscriber::open`](crate::DataSubscriber::open)).
    #[must_use]
    pub fn data_service_name(&self) -> &DataServiceName {
        &self.name
    }

    /// Wait for a subscriber to attach to both the data and the announcement
    /// service. Returns `true` once one has, and it then receives everything
    /// published from here on, each symbol announced to it with that
    /// symbol's next sample when no subscriber took the last one, else once
    /// [`flush`](EventSink::flush) has republished the announcements; returns
    /// `false` if none has after `within`.
    ///
    /// # Arguments
    ///
    /// * `within` - how long to wait for the attach.
    pub async fn wait_for_subscriber(&self, within: Duration) -> bool {
        let attached = async {
            while !self.has_subscriber() {
                tokio::time::sleep(ATTACH_POLL).await;
            }
        };
        tokio::time::timeout(within, attached).await.is_ok()
    }

    fn has_subscriber(&self) -> bool {
        self.has_data_subscriber() && self.ann_service.dynamic_config().number_of_subscribers() > 0
    }

    /// Publish one announcement sample.
    fn send_announcement(&self, announcement: SymbolAnnouncement) -> Result<()> {
        #[cfg(test)]
        if self
            .fail_announcements
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(TransportError::Send("announcement failure injected".into()));
        }
        let sample = self
            .announcements
            .loan_uninit()
            .map_err(|e| TransportError::Send(format!("{e:?}")))?;
        let sample = sample.write_payload(announcement);
        sample
            .send()
            .map_err(|e| TransportError::Send(format!("{e:?}")))?;
        Ok(())
    }

    /// Send one data sample. Returns how many subscribers received it.
    fn send_data(&self, pod: DataPayload) -> Result<usize> {
        let sample = self
            .data
            .loan_uninit()
            .map_err(|e| TransportError::Send(format!("{e:?}")))?;
        sample
            .write_payload(pod)
            .send()
            .map_err(|e| TransportError::Send(format!("{e:?}")))
    }

    /// Whether a subscriber is connected to the data service.
    fn has_data_subscriber(&self) -> bool {
        self.data_service.dynamic_config().number_of_subscribers() > 0
    }

    /// Convert to POD (interning + announce-if-new), then publish on the data
    /// plane, saying how the sample was left.
    ///
    /// While a subscriber is connected and refuses the sample because its
    /// queue is full, the same sample is sent again after a sleep that starts
    /// at [`RESEND_FIRST_WAIT`] and doubles up to [`RESEND_MAX_WAIT`], for at
    /// most [`STALL_LIMIT`] after the first send; past it the subscriber is
    /// [`Delivery::Stalled`]. With no subscriber connected the sample is sent
    /// once and dropped ([`Delivery::Refused`]): the service keeps no
    /// history, so no subscriber receives it.
    async fn deliver(&self, ev: &MarketEvent) -> Result<Delivery> {
        self.deliver_observed(ev, || {}).await
    }

    /// [`Self::deliver`], calling `after_first_send` once the sample's first
    /// send has returned.
    async fn deliver_observed(
        &self,
        ev: &MarketEvent,
        after_first_send: impl FnOnce() + Send,
    ) -> Result<Delivery> {
        let (pod, pending_announcement) = {
            let mut state = self.state.lock().expect("sink state poisoned");
            let Some(pod) = to_pod(ev, &mut state.table) else {
                // Every control encodes, so `None` is an unknown future
                // `MarketEvent` data variant this transport build cannot
                // encode: surface it rather than acking it as delivered. (It
                // becomes `Failed` upstream; a build whose core outpaces its
                // transport is the signal to update this crate.)
                return Err(TransportError::Unsupported(format!(
                    "MarketEvent variant not encodable by this transport build: {ev:?}"
                )));
            };
            // Decide whether to announce by *reading* the set — do not mark it
            // announced yet. Marking before the send succeeds would, on a send
            // failure, leave the symbol permanently flagged-but-unannounced
            // (unresolvable by subscribers until the next flush).
            let announcement =
                if pod.symbol != SymbolId::CONNECTION && !state.announced.contains(&pod.symbol.0) {
                    state.table.announcement(pod.symbol)
                } else {
                    None
                };
            (pod, announcement)
        };

        if let Some(announcement) = pending_announcement {
            // Propagate a send failure (`?`) *before* marking announced, so a
            // failed announcement is retried on the next event for this symbol.
            self.send_announcement(announcement)?;
            self.state
                .lock()
                .expect("sink state poisoned")
                .announced
                .insert(pod.symbol.0);
        }

        // The service keeps no history, so a sample no subscriber received
        // reached none: sending it again cannot give one a second copy.
        let mut received = self.send_data(pod)?;
        after_first_send();
        let give_up = tokio::time::Instant::now() + STALL_LIMIT;
        let mut wait = RESEND_FIRST_WAIT;
        while received == 0 && self.has_data_subscriber() {
            let now = tokio::time::Instant::now();
            if now >= give_up {
                return Ok(Delivery::Stalled);
            }
            tokio::time::sleep(wait.min(give_up - now)).await;
            wait = (wait * 2).min(RESEND_MAX_WAIT);
            received = self.send_data(pod)?;
        }

        // Periodically refresh the announcement history ring so a subscriber that
        // joined after a symbol's one-shot announcement aged out can still
        // resolve it (single-shot announcements would otherwise strand late
        // joiners). Idempotent upserts; bounded by the symbol-table size.
        let n = self
            .sends
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // The sample is already sent: a failed refresh does not make it a
        // failed publish. It is logged, and the next refresh or flush tries
        // again.
        if (n + 1).is_multiple_of(REANNOUNCE_INTERVAL)
            && let Err(e) = self.republish_all_announcements()
        {
            tracing::warn!(
                service = %self.name,
                error = %e,
                "periodic symbol re-announce failed after a sent sample"
            );
        }
        if received == 0 {
            // No subscriber took it, so none may have taken an announcement
            // either: announce each symbol again on its next send, which
            // reaches the subscriber that attaches.
            self.state
                .lock()
                .expect("sink state poisoned")
                .announced
                .clear();
        }
        Ok(if received > 0 {
            Delivery::Delivered
        } else {
            Delivery::Refused
        })
    }

    /// Republish the entire symbol table (idempotent upserts) — used on flush so
    /// a late joiner that aged announcements out of history can recover.
    fn republish_all_announcements(&self) -> Result<()> {
        let announcements: Vec<SymbolAnnouncement> = {
            let state = self.state.lock().expect("sink state poisoned");
            state.table.announcements().collect()
        };
        for announcement in announcements {
            self.send_announcement(announcement)?;
        }
        Ok(())
    }
}

/// The [`SinkFailure`] a transport error amounts to.
fn sink_failure(e: &TransportError) -> SinkFailure {
    match e {
        TransportError::Unsupported(detail) => SinkFailure::Unsupported {
            detail: detail.clone(),
        },
        other => SinkFailure::Send {
            detail: other.to_string(),
        },
    }
}

/// The [`PublishOutcome`] of `event`, which `deliver` left as `delivery`.
fn outcome(delivery: Result<Delivery>, event: impl FnOnce() -> MarketEvent) -> PublishOutcome {
    match delivery {
        Ok(Delivery::Delivered) => PublishOutcome::Delivered,
        Ok(Delivery::Refused) => PublishOutcome::Rejected(event()),
        Ok(Delivery::Stalled) => PublishOutcome::Failed {
            event: event(),
            cause: SinkFailure::Stalled,
        },
        Err(e) => PublishOutcome::Failed {
            event: event(),
            cause: sink_failure(&e),
        },
    }
}

/// `publish` waits for an attached subscriber's room within the bound the
/// "Stall limit" section of [`EventSink::publish`] states.
#[async_trait]
impl EventSink for Iceoryx2DataSink {
    async fn publish(&self, ev: MarketEvent) -> PublishOutcome {
        let delivery = self.deliver(&ev).await;
        outcome(delivery, || ev)
    }

    async fn publish_borrowed(&self, ev: &MarketEvent) -> PublishOutcome {
        outcome(self.deliver(ev).await, || ev.clone())
    }

    async fn flush(&self) -> CoreResult<()> {
        // iceoryx2 `send` copies into shared memory synchronously, so there is
        // no application-side data buffer to drain. `flush` is a final
        // full-table announcement republish so a late joiner can resolve every
        // symbol referenced by samples still in the data history.
        self.republish_all_announcements()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use datamancer_core::{
        EventSink, Instrument, MarketEvent, ParseInstrumentError, Price, ProviderId,
        PublishOutcome, Quantity, Seq, SinkFailure, Timestamp, Trade,
    };
    use iceoryx2::prelude::{Node, NodeBuilder, ipc_threadsafe};

    use super::{Iceoryx2DataSink, sink_failure};
    use crate::payload::to_pod;
    use crate::symbol_table::{SymbolAnnouncement, SymbolDecodeError, SymbolId, SymbolTable};
    use crate::{DataServiceName, DataSubscriber, Polled, ServicePrefix, TransportError};

    #[test]
    fn a_transport_error_maps_to_its_sink_failure() {
        assert_eq!(
            sink_failure(&TransportError::Unsupported("new variant".into())),
            SinkFailure::Unsupported {
                detail: "new variant".into()
            }
        );
        assert!(matches!(
            sink_failure(&TransportError::Send("boom".into())),
            SinkFailure::Send { .. }
        ));
    }

    /// The `seq` of each trade one poll of an open service returned.
    fn trade_seqs(subscriber: &mut DataSubscriber) -> Vec<u64> {
        let Polled::Events(events) = subscriber.poll().expect("poll") else {
            panic!("the service closed");
        };
        events
            .into_iter()
            .filter_map(|ev| match ev {
                MarketEvent::Trade(t) => Some(t.seq.0),
                _ => None,
            })
            .collect()
    }

    fn trade(seq: u64) -> MarketEvent {
        let ts = i64::try_from(seq).expect("small");
        MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("p"), "AAPL"),
            source_ts: Timestamp(ts),
            rx_ts: Timestamp(ts),
            seq: Seq(seq),
            price: Price(100),
            size: Quantity::from_raw(1),
        })
    }

    /// A sink on a service of its own, named after `test`, and a subscriber
    /// to it.
    fn sink_and_subscriber(
        node: &Node<ipc_threadsafe::Service>,
        test: &str,
    ) -> (Iceoryx2DataSink, DataSubscriber) {
        let prefix = ServicePrefix::new(test)
            .expect("prefix")
            .boot_scoped(std::time::SystemTime::UNIX_EPOCH, std::process::id())
            .expect("fits");
        let sink = Iceoryx2DataSink::new(node, DataServiceName::new(&prefix, 1)).expect("sink");
        let subscriber = DataSubscriber::open(node, sink.data_service_name()).expect("open");
        (sink, subscriber)
    }

    /// A poll that meets a malformed announcement hands out the data it
    /// drained, and the failure arrives on the next call; the call after
    /// that carries on past it. No sink sends such an announcement, so the
    /// test sends one on the sink's service directly.
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_failed_poll_hands_out_its_events_and_fails_on_the_next_call() {
        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("node");
        let (sink, mut subscriber) = sink_and_subscriber(&node, "sink-malformed-test");
        sink.publish(trade(0)).await;
        // Text with no `:` is not an instrument key.
        sink.send_announcement(SymbolAnnouncement::from_raw(SymbolId(1), b"p-BAD"))
            .expect("send");

        assert_eq!(
            trade_seqs(&mut subscriber),
            vec![0],
            "the events come first"
        );
        let failed = subscriber.poll();
        assert!(
            matches!(
                failed,
                Err(TransportError::Announcement(SymbolDecodeError::InvalidKey(
                    ParseInstrumentError::MissingSeparator
                )))
            ),
            "{failed:?}"
        );
        assert_eq!(
            subscriber.poll().expect("a later poll carries on"),
            Polled::Events(Vec::new())
        );
    }

    /// A poll that meets a failure and resolves nothing returns the failure
    /// at once.
    #[test]
    #[ignore = "needs the iceoryx2 runtime"]
    fn a_failed_poll_with_nothing_to_hand_out_fails_at_once() {
        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("node");
        let (sink, mut subscriber) = sink_and_subscriber(&node, "sink-failed-empty-test");
        sink.send_announcement(SymbolAnnouncement::from_raw(SymbolId(1), b"p-BAD"))
            .expect("send");
        assert!(matches!(
            subscriber.poll(),
            Err(TransportError::Announcement(_))
        ));
        assert_eq!(
            subscriber.poll().expect("a later poll carries on"),
            Polled::Events(Vec::new())
        );
    }

    /// A failed poll can have taken in samples of an instrument already
    /// announced, whose state was already sent. The poll hands those out, so
    /// what stays held, the count a stream ending at the failure loses, is
    /// only what awaits an announcement: nothing held resolves on a later
    /// poll.
    #[test]
    #[ignore = "needs the iceoryx2 runtime"]
    fn every_sample_held_at_a_failed_poll_awaits_an_announcement() {
        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("node");
        let (sink, mut subscriber) = sink_and_subscriber(&node, "sink-held-unannounced-test");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("rt");
        assert!(matches!(
            rt.block_on(sink.publish(trade(0))),
            PublishOutcome::Delivered
        ));
        // AAPL is announced and its first trade delivered.
        assert_eq!(trade_seqs(&mut subscriber), vec![0]);
        let unannounced = SymbolId(99);
        sink.send_announcement(SymbolAnnouncement::from_raw(unannounced, b"no-separator"))
            .expect("send");
        assert!(matches!(
            rt.block_on(sink.publish(trade(1))),
            PublishOutcome::Delivered
        ));
        // A sample of the symbol whose announcement is malformed: it never
        // resolves.
        let mut pod = to_pod(&trade(2), &mut SymbolTable::new()).expect("encodes");
        pod.symbol = unannounced;
        assert_eq!(sink.send_data(pod).expect("send"), 1);

        assert_eq!(
            subscriber
                .poll()
                .expect("the failure waits for the next call"),
            Polled::Events(vec![trade(1)]),
            "the announced instrument's sample is handed out"
        );
        assert_eq!(subscriber.held_len(), 1, "the unannounced one stays held");
        assert!(subscriber.poll().is_err(), "the stream ends here");
        let Ok(Polled::Events(resolvable)) = subscriber.poll() else {
            panic!("a later poll carries on");
        };
        assert!(
            resolvable.is_empty(),
            "a sample counted as held resolves with no announcement: {resolvable:?}"
        );
    }

    /// The failed poll reads past a malformed announcement, so a good one
    /// queued behind it still resolves the sample it names: the poll hands
    /// that sample out, counts nothing as held, and the failure follows on
    /// the next call.
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_sample_whose_announcement_queued_behind_a_malformed_one_is_handed_out() {
        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("node");
        let (sink, mut subscriber) = sink_and_subscriber(&node, "sink-ann-behind-bad-test");
        sink.send_announcement(SymbolAnnouncement::from_raw(SymbolId(99), b"no-separator"))
            .expect("send");
        // AAPL's first publish sends its announcement, behind the bad one,
        // then its data.
        assert!(matches!(
            sink.publish(trade(0)).await,
            PublishOutcome::Delivered
        ));
        assert_eq!(
            subscriber
                .poll()
                .expect("the failure waits for the next call"),
            Polled::Events(vec![trade(0)])
        );
        assert_eq!(subscriber.held_len(), 0, "nothing is counted as lost");
        assert!(
            matches!(subscriber.poll(), Err(TransportError::Announcement(_))),
            "the failure follows"
        );
    }

    /// A close counts the samples still waiting for an announcement: the
    /// data is sent on the sink's service directly, so none is announced.
    #[test]
    #[ignore = "needs the iceoryx2 runtime"]
    fn a_close_with_held_samples_says_how_many() {
        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("node");
        let (sink, mut subscriber) = sink_and_subscriber(&node, "sink-stranded-test");
        let mut table = SymbolTable::new();
        for seq in 0..2 {
            let pod = to_pod(&trade(seq), &mut table).expect("encodes");
            assert_eq!(sink.send_data(pod).expect("send"), 1);
        }
        assert_eq!(subscriber.poll().expect("poll"), Polled::Events(Vec::new()));
        let held = subscriber.held_len();
        assert_eq!(held, 2);
        drop(sink);

        assert_eq!(
            subscriber.poll().expect("poll"),
            Polled::Closed { stranded: held }
        );
    }

    /// A subscriber that stays attached but takes nothing (a killed reader
    /// stays attached until iceoryx2 cleans up its dead node) fills its
    /// queue; the next publish gives it up after `STALL_LIMIT` with
    /// `SinkFailure::Stalled`, not before, and does not wait on past it.
    #[tokio::test(start_paused = true)]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_publish_to_a_reader_that_takes_nothing_fails_stalled_at_the_limit() {
        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("node");
        let (sink, _subscriber) = sink_and_subscriber(&node, "sink-stall-test");
        let buffer = u64::try_from(super::DATA_SUBSCRIBER_BUFFER).expect("small");
        for seq in 0..buffer {
            assert!(matches!(
                sink.publish(trade(seq)).await,
                PublishOutcome::Delivered
            ));
        }
        let limit = datamancer_core::STALL_LIMIT;
        let started = tokio::time::Instant::now();
        let outcome =
            tokio::time::timeout(limit + Duration::from_secs(5), sink.publish(trade(buffer))).await;
        assert!(
            matches!(
                outcome,
                Ok(PublishOutcome::Failed {
                    cause: SinkFailure::Stalled,
                    ..
                })
            ),
            "publish still waiting past STALL_LIMIT: {outcome:?}"
        );
        assert!(started.elapsed() >= limit, "gave up before the limit");
    }

    /// A sample a subscriber received is delivered even when the periodic
    /// re-announce that follows it fails: the failure is logged, not
    /// reported as a failure of a sample that was not lost.
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_failed_reannounce_after_a_received_sample_is_still_delivered() {
        use datamancer_core::PublishOutcome;

        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("node");
        let (sink, mut subscriber) = sink_and_subscriber(&node, "sink-reannounce-test");
        assert!(matches!(
            sink.publish(trade(0)).await,
            PublishOutcome::Delivered
        ));
        sink.fail_announcements
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut seqs = trade_seqs(&mut subscriber);
        for seq in 1..super::REANNOUNCE_INTERVAL {
            let outcome = sink.publish(trade(seq)).await;
            assert!(
                matches!(outcome, PublishOutcome::Delivered),
                "sample {seq}: {outcome:?}"
            );
            seqs.extend(trade_seqs(&mut subscriber));
        }
        seqs.extend(trade_seqs(&mut subscriber));
        assert_eq!(
            seqs.last().copied(),
            Some(super::REANNOUNCE_INTERVAL - 1),
            "the sample that triggered the re-announce was received"
        );
    }

    /// A sample published with no subscriber attached is refused, not
    /// reported delivered, and is not kept: a subscriber that attaches
    /// afterwards receives only what is published from then on, so the
    /// caller that holds a refused sample can send it again with no `seq`
    /// jump.
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_sample_with_no_subscriber_is_refused_and_not_kept() {
        use datamancer_core::PublishOutcome;

        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("node");
        let prefix = ServicePrefix::new("sink-refuse-test")
            .expect("prefix")
            .boot_scoped(std::time::SystemTime::UNIX_EPOCH, std::process::id())
            .expect("fits");
        let sink = Iceoryx2DataSink::new(&node, DataServiceName::new(&prefix, 1)).expect("sink");
        for seq in 0..3 {
            assert!(
                matches!(sink.publish(trade(seq)).await, PublishOutcome::Rejected(_)),
                "sample {seq} was reported delivered with no subscriber"
            );
        }
        let mut subscriber = DataSubscriber::open(&node, sink.data_service_name()).expect("open");
        // The caller still holds sample 0, and sends it again.
        for seq in 0..2 {
            assert!(matches!(
                sink.publish(trade(seq)).await,
                PublishOutcome::Delivered
            ));
        }

        let mut seqs = Vec::new();
        for _ in 0..200 {
            seqs.extend(trade_seqs(&mut subscriber));
            if seqs.len() >= 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        seqs.extend(trade_seqs(&mut subscriber));
        assert_eq!(seqs, vec![0, 1], "nothing kept from before the attach");
    }

    /// A subscriber that attaches just after a sample's first send, which
    /// reached nobody, receives that sample once, from the resend, and the
    /// sample is reported delivered.
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_subscriber_attaching_during_a_send_receives_the_sample_once() {
        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("node");
        let prefix = ServicePrefix::new("sink-attach-test")
            .expect("prefix")
            .boot_scoped(std::time::SystemTime::UNIX_EPOCH, std::process::id())
            .expect("fits");
        let sink = Iceoryx2DataSink::new(&node, DataServiceName::new(&prefix, 1)).expect("sink");
        let attached = Mutex::new(None);
        let delivered = sink
            .deliver_observed(&trade(0), || {
                *attached.lock().expect("lock") =
                    Some(DataSubscriber::open(&node, sink.data_service_name()).expect("open"));
            })
            .await
            .expect("deliver");
        assert_eq!(delivered, super::Delivery::Delivered);
        sink.publish(trade(1)).await;
        // Republish the announcement the subscriber attached after.
        sink.flush().await.expect("flush");
        let mut subscriber = attached.lock().expect("lock").take().expect("attached");

        let mut seqs = Vec::new();
        for _ in 0..200 {
            seqs.extend(trade_seqs(&mut subscriber));
            if seqs.len() >= 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        seqs.extend(trade_seqs(&mut subscriber));
        assert_eq!(seqs, vec![0, 1]);
    }
}
