//! Persistence trait surface.
//!
//! Three concerns, three traits:
//!
//! - [`TapLog`] — append-only record of the data a live session tees, so that
//!   data can be replayed.
//! - [`HistoricalCache`] — keyed read/write store of historical fetches, so
//!   re-running a research job does not re-hit the upstream provider.
//! - [`ReplaySource`] — anything that can be opened as an ordered event
//!   stream. Both a tap log and a historical cache implement this; so does a
//!   future direct-from-provider replay.
//!
//! All three are `dyn`-friendly.

use async_trait::async_trait;
use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};

use crate::{
    adjustment::Adjustment,
    error::Result,
    event::{EventKind, GapSpan, MarketEvent, Seq, Timestamp},
    instrument::Instrument,
};

/// Append-only log of the data a live session receives.
///
/// The log stores the data the session tees, each event's `rx_ts` and source
/// `seq` verbatim, and no controls. A replay reproduces the logged data's `seq`
/// and shows a hole, with no `Gap`, wherever data was not logged: a backfill's
/// data, data evicted at the seam, a stretch with `write_tap_log` off, and a
/// backfill its provider ended.
#[async_trait]
pub trait TapLog: Send + Sync {
    /// Append one event. Implementations may buffer; durability is bounded by
    /// the next `flush` call.
    async fn append(&self, ev: &MarketEvent) -> Result<()>;

    /// Flush any buffered events to durable storage.
    async fn flush(&self) -> Result<()>;

    /// Open this log as a replay source. Returns a [`ReplaySource`] sharing
    /// the same underlying storage handle.
    fn as_replay_source(&self) -> Box<dyn ReplaySource>;
}

/// Canonical store of historical fetches keyed by `(provider, instrument,
/// kind, range)`.
#[async_trait]
pub trait HistoricalCache: Send + Sync {
    /// Look up a cached range. Returns the cached coverage description (which
    /// may be a subset of `key`'s range) or `None` if nothing for this key
    /// exists.
    async fn lookup(&self, key: &CacheKey) -> Result<Option<CacheCoverage>>;

    /// Store a batch of events under `key`. The batch replaces what the cache
    /// holds in the range `key` names, so a range stored again is held once,
    /// not twice: two readers of one range may each fetch and store it.
    /// Implementations may merge the range with the coverage beside it.
    async fn store(&self, key: &CacheKey, events: &[MarketEvent]) -> Result<()>;

    /// Enumerate the source-timestamp gaps within `key`'s requested range
    /// that the cache does not yet cover. Returned spans are non-overlapping
    /// and ordered by `from_source_ts`. Empty result means the requested
    /// range is fully covered.
    ///
    /// Default implementation derives a coarse answer from
    /// [`HistoricalCache::lookup`]: it reports the leading and trailing
    /// uncovered fringes of the requested range. Backends that track
    /// internal gaps (multi-segment coverage) should override this to
    /// surface mid-range holes that `lookup` cannot.
    ///
    /// The future may be dropped before it completes.
    async fn gaps(&self, key: &CacheKey) -> Result<Vec<GapSpan>> {
        let coverage = self.lookup(key).await?;
        let mut spans = Vec::new();
        match coverage {
            None => spans.push(GapSpan {
                from_source_ts: key.from,
                to_source_ts: key.to,
            }),
            Some(c) => {
                if key.from < c.from {
                    spans.push(GapSpan {
                        from_source_ts: key.from,
                        to_source_ts: c.from,
                    });
                }
                if c.to < key.to {
                    spans.push(GapSpan {
                        from_source_ts: c.to,
                        to_source_ts: key.to,
                    });
                }
            }
        }
        Ok(spans)
    }

    /// Enumerate everything this cache currently holds. Each entry describes one
    /// stored `(provider, symbol, kind, adjustment)` key, the source-time
    /// segments actually covered, the event count, and a best-effort logical
    /// volume estimate.
    ///
    /// Distinct from [`gaps`](HistoricalCache::gaps) / [`lookup`](HistoricalCache::lookup),
    /// which answer coverage for *one* key: `catalog` is a whole-cache
    /// enumeration with each key's real covered segments. It carries **no
    /// `seq`** — `seq` is a live, per-pair property, never a cache property.
    ///
    /// Default returns an empty catalog; backends that cannot enumerate opt out.
    async fn catalog(&self) -> Result<Vec<CacheCatalogEntry>> {
        Ok(Vec::new())
    }

    /// Open the cached range for `key` as a replay source.
    fn as_replay_source(&self, key: CacheKey) -> Box<dyn ReplaySource>;
}

/// One enumerated cache key, as reported by [`HistoricalCache::catalog`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CacheCatalogEntry {
    /// The cached instrument; serialized nested, as
    /// `"instrument": {"provider": ..., "symbol": ...}`, like every other
    /// snapshot type that names one.
    pub instrument: Instrument,
    pub kind: EventKind,
    /// The adjustment the rows are *stored* under. Trades/quotes always store
    /// under [`Adjustment::Raw`] regardless of the requested mode; only bars
    /// segregate by mode.
    pub adjustment: Adjustment,
    /// Covered source-time segments `[from, to)`. Reuses the span type.
    pub segments: Vec<GapSpan>,
    pub event_count: u64,
    /// Best-effort *logical* volume estimate in bytes (`event_count ×
    /// bytes_per_row`); ignores index / coverage-doc / MVCC overhead. `None`
    /// when unknown.
    pub est_bytes: Option<u64>,
}

impl CacheCatalogEntry {
    /// Construct an entry from its required identity + coverage components.
    /// `est_bytes` defaults to `None`; set it with
    /// [`with_est_bytes`](Self::with_est_bytes). This constructor (rather than a
    /// struct literal) lets backend crates build entries while the type stays
    /// `#[non_exhaustive]` for forward-compatible field additions.
    #[must_use]
    pub fn new(
        instrument: Instrument,
        kind: EventKind,
        adjustment: Adjustment,
        segments: Vec<GapSpan>,
        event_count: u64,
    ) -> Self {
        Self {
            instrument,
            kind,
            adjustment,
            segments,
            event_count,
            est_bytes: None,
        }
    }

    /// Set the best-effort logical volume estimate.
    #[must_use]
    pub fn with_est_bytes(mut self, est_bytes: Option<u64>) -> Self {
        self.est_bytes = est_bytes;
        self
    }
}

/// Anything that can be opened as an ordered event stream.
#[async_trait]
pub trait ReplaySource: Send + Sync {
    /// Open the stream over `request`. Implementations yield events in
    /// `seq` order. The future may be dropped before it completes.
    ///
    /// The source should yield the events whose source time is inside the
    /// request's range, `from` included and `to` excluded. Datamancer drops any
    /// data outside it, for a query and for a live backfill alike: it is not
    /// delivered and takes no `seq`.
    ///
    /// The stream yields each stored event of the request as `Ok`. A read that
    /// fails part-way yields its error as the last item: the events before the
    /// `Err` are the first of the request's, with none left out between them.
    /// A stream that ends with no `Err` yielded every stored event of the
    /// request, so a source never ends its stream early without one.
    ///
    /// # Errors
    ///
    /// The source's own error, [`Error::Storage`](crate::Error::Storage) for a
    /// store, when the read fails before its first event.
    async fn open(&self, request: ReplayRequest)
    -> Result<BoxStream<'static, Result<MarketEvent>>>;
}

/// Identifies one cached range. The provider is carried inside
/// [`Instrument`] (see [`Instrument::provider`]) so a `CacheKey` is fully
/// self-describing — backends derive their row keys from the qualifying
/// tuple inside `instrument` without an external lookup.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CacheKey {
    pub instrument: Instrument,
    pub kind: EventKind,
    pub from: Timestamp,
    pub to: Timestamp,
    /// Corporate-action adjustment mode this range is stored/served under.
    /// Backends segregate rows by this so adjusted and raw bars for the same
    /// `(symbol, range)` never collide. Descends from the same session source
    /// of truth as [`HistoryRequest::adjustment`](crate::HistoryRequest).
    pub adjustment: Adjustment,
}

/// What a `HistoricalCache` reports about a cached range.
#[derive(Debug, Clone, PartialEq)]
pub struct CacheCoverage {
    /// The actual range covered (may be a subset of the requested `CacheKey`).
    pub from: Timestamp,
    pub to: Timestamp,
    pub event_count: u64,
    pub first_seq: Option<Seq>,
    pub last_seq: Option<Seq>,
}

/// Parameters passed to [`ReplaySource::open`].
#[derive(Debug, Clone, PartialEq)]
pub struct ReplayRequest {
    pub instruments: Vec<Instrument>,
    pub kinds: Vec<EventKind>,
    pub from: Timestamp,
    pub to: Timestamp,
}

#[cfg(test)]
mod tests {
    use super::{
        CacheCatalogEntry, CacheKey, EventKind, GapSpan, HistoricalCache, Instrument, ReplaySource,
        Result, Timestamp,
    };
    use crate::{Adjustment, BarInterval, MarketEvent, ProviderId};
    use async_trait::async_trait;

    struct BareCache;

    #[async_trait]
    impl HistoricalCache for BareCache {
        async fn lookup(&self, _key: &CacheKey) -> Result<Option<super::CacheCoverage>> {
            Ok(None)
        }
        async fn store(&self, _key: &CacheKey, _events: &[MarketEvent]) -> Result<()> {
            Ok(())
        }
        fn as_replay_source(&self, _key: CacheKey) -> Box<dyn ReplaySource> {
            unreachable!("not used in this test")
        }
    }

    #[tokio::test]
    async fn default_catalog_is_empty() {
        let cache = BareCache;
        assert!(cache.catalog().await.unwrap().is_empty());
    }

    #[test]
    fn cache_catalog_entry_serde_round_trips() {
        let entry = CacheCatalogEntry::new(
            Instrument::from_static(ProviderId::from_static("p"), "AAPL"),
            EventKind::Bar(BarInterval::OneMinute),
            Adjustment::All,
            vec![GapSpan {
                from_source_ts: Timestamp(0),
                to_source_ts: Timestamp(100),
            }],
            42,
        )
        .with_est_bytes(Some(1024));
        let json = serde_json::to_value(&entry).unwrap();
        assert_eq!(
            json["instrument"],
            serde_json::json!({"provider": "p", "symbol": "AAPL"})
        );
        assert!(json.get("provider").is_none(), "{json}");
        assert!(json.get("symbol").is_none(), "{json}");
        let back: CacheCatalogEntry = serde_json::from_value(json).unwrap();
        assert_eq!(entry, back);
    }
}
