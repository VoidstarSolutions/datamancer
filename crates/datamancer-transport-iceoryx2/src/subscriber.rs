//! Subscriber-side helper: resolve `SymbolId -> Instrument` and reconstruct
//! logical events, holding data samples that outrun their announcement.
//!
//! The data service and the announcement service are two independent iceoryx2
//! services with **no mutual delivery-order guarantee**: a data sample
//! referencing `SymbolId(k)` can arrive before the `SymbolAnnouncement` for
//! `k`. [`HoldBuffer`] therefore queues an unresolved sample and replays it once
//! the announcement resolves it, rather than dropping or erroring. This logic is
//! pure (no iceoryx2) so it is unit-tested without the runtime; [`DataSubscriber`]
//! wraps it around the live services.

use datamancer_core::MarketEvent;

use crate::payload::{DataPayload, FromPodError, from_pod};
use crate::symbol_table::{SymbolAnnouncement, SymbolDecodeError, SymbolId, SymbolResolver};

/// Reorders data samples against announcements: holds any sample whose
/// `SymbolId` is not yet announced and replays it once it resolves. A
/// connection-scoped control ([`SymbolId::CONNECTION`], a `SessionClosing`)
/// waits until nothing offered before it is still held; a symbol's samples do
/// not wait for another symbol's announcement.
#[derive(Debug, Default)]
pub struct HoldBuffer {
    resolver: SymbolResolver,
    held: Vec<DataPayload>,
}

impl HoldBuffer {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply an announcement (idempotent upsert) and return any previously held
    /// samples that this announcement (or earlier ones) now resolves, in held
    /// order.
    ///
    /// # Errors
    ///
    /// Returns [`SymbolDecodeError`] if the announcement is not an instrument
    /// key; the
    /// held buffer is left unchanged in that case.
    pub fn apply_announcement(
        &mut self,
        announcement: &SymbolAnnouncement,
    ) -> Result<Vec<MarketEvent>, SymbolDecodeError> {
        self.resolver.apply(announcement)?;
        Ok(self.drain_resolved())
    }

    /// Offer a freshly received data sample. Returns the events that are now
    /// reconstructable (this sample if resolvable, plus any held ones that a
    /// prior announcement already covers but were queued behind it). An
    /// unresolved sample is held, as is a connection-scoped control behind one.
    pub fn offer(&mut self, payload: DataPayload) -> Vec<MarketEvent> {
        self.held.push(payload);
        self.drain_resolved()
    }

    /// Number of samples currently held: those awaiting their announcement,
    /// and any connection-scoped control behind them.
    #[must_use]
    pub fn held_len(&self) -> usize {
        self.held.len()
    }

    /// Reconstruct every held sample that now resolves, except a
    /// connection-scoped control still behind a held sample, removing each
    /// from the hold queue and preserving held order. A sample whose
    /// discriminant is malformed is dropped (it can never resolve).
    fn drain_resolved(&mut self) -> Vec<MarketEvent> {
        let mut out = Vec::new();
        let mut still_held = Vec::new();
        for payload in std::mem::take(&mut self.held) {
            if payload.symbol == SymbolId::CONNECTION && !still_held.is_empty() {
                still_held.push(payload);
                continue;
            }
            match from_pod(&payload, &self.resolver) {
                Ok(ev) => out.push(ev),
                Err(FromPodError::Unresolved(_)) => still_held.push(payload),
                Err(FromPodError::BadDiscriminant) => {} // unrecoverable: drop
            }
        }
        self.held = still_held;
        out
    }
}

pub use runtime::DataSubscriber;

/// What one [`DataSubscriber::poll`] found.
#[derive(Debug, Clone, PartialEq)]
#[must_use]
pub enum Polled {
    /// The events that became reconstructable since the last poll, in arrival
    /// order; empty when none did. A poll that met a failure returns what it
    /// resolved here and the failure on the next call, as
    /// [`DataSubscriber::poll`]'s `# Errors` says.
    Events(Vec<MarketEvent>),
    /// The service has no publisher and everything sent has been received:
    /// nothing further can arrive. This reads the service's publisher count,
    /// so it holds only if the publisher existed when the subscriber attached,
    /// and a killed publisher, which stays counted, never reports it.
    Closed {
        /// How many samples are still held, 0 when nothing was lost: the
        /// same count [`DataSubscriber::held_len`] gives. A sample whose
        /// announcement never arrived can no longer be returned, nor can a
        /// `SessionClosing` held behind it. That is a loss no `Gap` reports.
        stranded: usize,
    },
}

mod runtime {
    use super::{HoldBuffer, Polled};
    use crate::error::{Result, TransportError};
    use crate::naming::DataServiceName;
    use crate::payload::DataPayload;
    use crate::symbol_table::SymbolAnnouncement;
    use iceoryx2::port::subscriber::Subscriber;
    use iceoryx2::prelude::{Node, ipc_threadsafe};
    use iceoryx2::service::port_factory::{PortFactory as _, publish_subscribe::PortFactory};

    /// Live subscriber over a client's data + announcement services. Public so
    /// the Phase-5 fan-out node can reuse it.
    pub struct DataSubscriber {
        data_service: PortFactory<ipc_threadsafe::Service, DataPayload, ()>,
        data: Subscriber<ipc_threadsafe::Service, DataPayload, ()>,
        announcements: Subscriber<ipc_threadsafe::Service, SymbolAnnouncement, ()>,
        buffer: HoldBuffer,
        /// The data samples of the poll under way, empty between calls: kept
        /// for its capacity.
        received: Vec<DataPayload>,
        /// The failure a poll met after it had events to hand out: the next
        /// poll returns it.
        failed: Option<TransportError>,
    }

    impl DataSubscriber {
        /// Open the data service `name` on `node` plus its companion
        /// announcement service. `name` is the [`DataServiceName`] parsed from
        /// the daemon's `open-client` / `open-query` reply
        /// (`{prefix}/v{WIRE_VERSION}/data/{id}`): parsing is the wire-version
        /// check, and the announcement name is derived from the same parts,
        /// never rebuilt from a guessed prefix.
        ///
        /// # Errors
        ///
        /// Returns [`TransportError::ServiceNotFound`] if either service does
        /// not exist, [`TransportError::StaleService`] if one is marked for
        /// destruction, and [`TransportError::Service`] if a service or
        /// subscriber port cannot be opened for another reason.
        pub fn open(node: &Node<ipc_threadsafe::Service>, name: &DataServiceName) -> Result<Self> {
            let (data_name, ann_name) = name.service_names();

            let data_service = node
                .service_builder(&data_name)
                .publish_subscribe::<DataPayload>()
                .open()
                .map_err(|e| crate::error::open_error(data_name.as_str(), e))?;
            let ann_service = node
                .service_builder(&ann_name)
                .publish_subscribe::<SymbolAnnouncement>()
                .open()
                .map_err(|e| crate::error::open_error(ann_name.as_str(), e))?;

            let data = data_service
                .subscriber_builder()
                .create()
                .map_err(|e| TransportError::Service(format!("{e:?}")))?;
            let announcements = ann_service
                .subscriber_builder()
                .create()
                .map_err(|e| TransportError::Service(format!("{e:?}")))?;

            Ok(Self {
                data_service,
                data,
                announcements,
                buffer: HoldBuffer::new(),
                received: Vec::new(),
                failed: None,
            })
        }

        /// Drain everything currently available: [`Polled::Events`] holds the
        /// reconstructable logical events, and unresolved samples are held for
        /// a later call. [`Polled::Closed`] is the end of the stream, and says
        /// how many held samples are lost with it.
        ///
        /// # Errors
        ///
        /// A call that meets a failure first resolves everything it can: it
        /// reads the announcement service past a malformed announcement, and
        /// still reads it when receiving from the data service failed. If
        /// that resolves any events, the call returns them as
        /// [`Polled::Events`] and the next call returns the failure without
        /// reading either service; otherwise this call returns it. Either
        /// way, every sample still held afterwards awaits an announcement not
        /// yet received (or is queued behind one), and
        /// [`held_len`](Self::held_len) counts it.
        ///
        /// The failure is [`TransportError::Announcement`] for a malformed
        /// announcement, which is consumed: a later call carries on past it.
        /// When one call meets several, the others are consumed too and only
        /// the first is returned. It is [`TransportError::Receive`] on an
        /// iceoryx2 receive failure, which nothing here clears, so a later
        /// call may fail the same way; one on the announcement service stops
        /// the read there, so announcements queued behind it wait for a later
        /// call.
        pub fn poll(&mut self) -> Result<Polled> {
            if let Some(failure) = self.failed.take() {
                return Err(failure);
            }
            let closed = self.data_service.dynamic_config().number_of_publishers() == 0;
            let mut failure = None;
            loop {
                match self.data.receive() {
                    Ok(Some(sample)) => self.received.push(*sample),
                    Ok(None) => break,
                    Err(e) => {
                        failure = Some(TransportError::Receive(format!("{e:?}")));
                        break;
                    }
                }
            }
            let mut events = Vec::new();
            loop {
                match self.announcements.receive() {
                    Ok(Some(sample)) => match self.buffer.apply_announcement(&sample) {
                        Ok(resolved) => events.extend(resolved),
                        // Surface a malformed announcement instead of
                        // silently dropping it: discarding leaves every data
                        // sample for that symbol held in the buffer forever
                        // with no signal.
                        Err(e) => {
                            failure.get_or_insert(TransportError::Announcement(e));
                        }
                    },
                    Ok(None) => break,
                    Err(e) => {
                        failure.get_or_insert(TransportError::Receive(format!("{e:?}")));
                        break;
                    }
                }
            }
            for sample in self.received.drain(..) {
                events.extend(self.buffer.offer(sample));
            }
            match failure {
                Some(failure) if events.is_empty() => Err(failure),
                Some(failure) => {
                    self.failed = Some(failure);
                    Ok(Polled::Events(events))
                }
                None if closed && events.is_empty() => Ok(Polled::Closed {
                    stranded: self.held_len(),
                }),
                None => Ok(Polled::Events(events)),
            }
        }

        /// Number of samples held, each awaiting an announcement not yet
        /// received or queued behind one: what is lost if the caller stops
        /// polling now. It is [`HoldBuffer::held_len`] of the buffer this
        /// subscriber keeps, and [`Polled::Closed`]'s `stranded` is this same
        /// count.
        #[must_use]
        pub fn held_len(&self) -> usize {
            self.buffer.held_len()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::HoldBuffer;
    use crate::payload::{PayloadKind, to_pod};
    use crate::symbol_table::SymbolTable;
    use datamancer_core::{
        Control, ControlKind, ControlTag, EventKind, GapSpan, Instrument, MarketEvent, Price,
        ProviderId, Quantity, Seq, SubscriptionRef, Timestamp, Trade,
    };

    fn trade(symbol: &str, seq: u64) -> MarketEvent {
        let ts = i64::try_from(seq).unwrap();
        MarketEvent::Trade(Trade {
            instrument: Instrument::new(ProviderId::from_static("alpaca"), symbol).unwrap(),
            source_ts: Timestamp(ts),
            rx_ts: Timestamp(ts + 1),
            seq: Seq(seq),
            price: Price(100),
            size: Quantity::from_raw(1),
        })
    }

    /// A control sample from a newer peer, its tag one past the last this
    /// build knows, is dropped and the stream goes on: the next sample
    /// still decodes.
    #[test]
    fn an_unknown_control_tag_is_skipped_not_fatal() {
        let mut table = SymbolTable::new();
        let mut buffer = HoldBuffer::new();
        let mut unknown = to_pod(&trade("BTC/USD", 1), &mut table).unwrap();
        unknown.kind = PayloadKind::Control as u8;
        unknown.control_tag = ControlTag::SessionClosing.to_wire() + 1;
        let announcement = table.announcement(unknown.symbol).unwrap();
        assert!(buffer.apply_announcement(&announcement).unwrap().is_empty());

        assert!(
            buffer.offer(unknown).is_empty(),
            "no event for the unknown tag"
        );
        assert_eq!(buffer.held_len(), 0, "nor is it held");
        let next = trade("BTC/USD", 2);
        let pod = to_pod(&next, &mut table).unwrap();
        assert_eq!(buffer.offer(pod), vec![next], "the stream goes on");
    }

    #[test]
    fn data_before_announcement_resolves() {
        let mut table = SymbolTable::new();
        let ev = trade("BTC/USD", 5);
        let pod = to_pod(&ev, &mut table).unwrap();
        let announcement = table.announcement(pod.symbol).unwrap();

        let mut buffer = HoldBuffer::new();
        // Data arrives first: it has no announcement yet, so it is held.
        let early = buffer.offer(pod);
        assert!(early.is_empty());
        assert_eq!(buffer.held_len(), 1);

        // Announcement arrives: the held sample now resolves.
        let resolved = buffer.apply_announcement(&announcement).unwrap();
        assert_eq!(resolved, vec![ev]);
        assert_eq!(buffer.held_len(), 0);
    }

    #[test]
    fn announcement_first_resolves_immediately() {
        let mut table = SymbolTable::new();
        let ev = trade("ETH/USD", 1);
        let pod = to_pod(&ev, &mut table).unwrap();
        let announcement = table.announcement(pod.symbol).unwrap();

        let mut buffer = HoldBuffer::new();
        assert!(buffer.apply_announcement(&announcement).unwrap().is_empty());
        let out = buffer.offer(pod);
        assert_eq!(out, vec![ev]);
    }

    #[test]
    fn multiple_held_samples_release_in_order() {
        let mut table = SymbolTable::new();
        let e0 = trade("BTC/USD", 0);
        let e1 = trade("BTC/USD", 1);
        let p0 = to_pod(&e0, &mut table).unwrap();
        let p1 = to_pod(&e1, &mut table).unwrap();
        let announcement = table.announcement(p0.symbol).unwrap();

        let mut buffer = HoldBuffer::new();
        buffer.offer(p0);
        buffer.offer(p1);
        assert_eq!(buffer.held_len(), 2);
        let resolved = buffer.apply_announcement(&announcement).unwrap();
        assert_eq!(resolved, vec![e0, e1]);
    }

    #[test]
    fn session_closing_does_not_overtake_a_held_gap() {
        let mut table = SymbolTable::new();
        let gap = MarketEvent::Control(Control {
            at: Timestamp(10),
            kind: ControlKind::Gap {
                subscription: SubscriptionRef {
                    instrument: Instrument::new(ProviderId::from_static("alpaca"), "BTC/USD")
                        .unwrap(),
                    kind: EventKind::Trade,
                },
                span: Some(GapSpan::new(Timestamp(1), Timestamp(2))),
            },
        });
        let closing = MarketEvent::Control(Control {
            at: Timestamp(11),
            kind: ControlKind::SessionClosing,
        });
        let gap_pod = to_pod(&gap, &mut table).unwrap();
        let closing_pod = to_pod(&closing, &mut table).unwrap();
        let announcement = table.announcement(gap_pod.symbol).unwrap();

        let mut buffer = HoldBuffer::new();
        let mut out = buffer.offer(gap_pod);
        out.extend(buffer.offer(closing_pod));
        out.extend(buffer.apply_announcement(&announcement).unwrap());
        assert_eq!(out, vec![gap, closing]);
        assert_eq!(buffer.held_len(), 0);
    }

    /// A `SessionClosing` with nothing held before it comes out at once.
    #[test]
    fn a_session_closing_with_nothing_held_passes_at_once() {
        let mut table = SymbolTable::new();
        let closing = MarketEvent::Control(Control {
            at: Timestamp(11),
            kind: ControlKind::SessionClosing,
        });
        let closing_pod = to_pod(&closing, &mut table).unwrap();
        let mut buffer = HoldBuffer::new();
        assert_eq!(buffer.offer(closing_pod), vec![closing]);
        assert_eq!(buffer.held_len(), 0);
    }

    #[test]
    fn another_symbols_data_is_not_held_behind_an_unannounced_one() {
        let mut table = SymbolTable::new();
        let unannounced = to_pod(&trade("BTC/USD", 1), &mut table).unwrap();
        let other = trade("ETH/USD", 1);
        let other_pod = to_pod(&other, &mut table).unwrap();
        let announcement = table.announcement(other_pod.symbol).unwrap();

        let mut buffer = HoldBuffer::new();
        assert!(buffer.apply_announcement(&announcement).unwrap().is_empty());
        assert!(buffer.offer(unannounced).is_empty());
        assert_eq!(buffer.offer(other_pod), vec![other]);
        assert_eq!(buffer.held_len(), 1);
    }
}
