//! Process-local single-flight registry for historical fetches.
//!
//! At most one task may hold the fetch slot for a given [`CacheKey`] at a
//! time. Concurrent acquirers for the *same* key queue; acquirers for
//! *distinct* keys never contend. The returned guard releases the slot on
//! drop — including task cancellation — so a winner that is dropped mid-fetch
//! never strands its waiters.
//!
//! The holder also drops its guard once its consumer has left it waiting for
//! room for [`STALL_LIMIT`](datamancer_core::STALL_LIMIT), and runs on without
//! it. The slot saves fetches and guards no data: two holders' work may
//! overlap then, at the cost of a repeated fetch.
//!
//! This is the read-through coalescer: it usually bounds a cold-cache
//! parameter sweep to one provider fetch per key instead of one per query.
//! Until the end of a range has settled, each query fetches that end again.
//! Only a query that reads the cache takes a slot: `refresh()` queries and
//! backfills fetch without one. It is in-process only (one `Datamancer` instance);
//! cross-process coalescing is the parked consumer-transport design,
//! explicitly out of scope.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, Weak};

use datamancer_core::CacheKey;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

/// Hands out a per-key async guard with mutual exclusion. Cheap to clone (an
/// `Arc` around the shared map); every clone shares one registry. The module
/// docs describe its first use, [`FetchLocks`]; a live pair's turn at its
/// provider is another.
pub(crate) struct KeyedLocks<K> {
    map: Arc<Mutex<HashMap<K, Weak<AsyncMutex<()>>>>>,
}

/// The single-flight registry for historical fetches.
pub(crate) type FetchLocks = KeyedLocks<CacheKey>;

impl<K> Clone for KeyedLocks<K> {
    fn clone(&self) -> Self {
        Self {
            map: Arc::clone(&self.map),
        }
    }
}

impl<K> Default for KeyedLocks<K> {
    fn default() -> Self {
        Self {
            map: Arc::default(),
        }
    }
}

impl<K: Clone + Eq + Hash> KeyedLocks<K> {
    /// Acquire the slot for `key`, waiting if another task holds it.
    ///
    /// The map holds a `Weak` to each key's lock so an entry whose holders
    /// have all gone away is replaced on the next request for that same key.
    /// Unlike the `live_sessions` registry (which reaps via a drop guard),
    /// dead entries here are *not* reaped — a key acquired once and never again
    /// leaves a tombstone `Weak` for the lifetime of this `Datamancer`. Growth
    /// is therefore bounded by distinct-key cardinality, not by concurrency;
    /// reaping is deferred alongside the parked cache-eviction work. Distinct
    /// keys never block one another.
    pub(crate) async fn acquire(&self, key: &K) -> OwnedMutexGuard<()> {
        let lock = {
            let mut map = self.map.lock().expect("fetch-locks mutex poisoned");
            if let Some(existing) = map.get(key).and_then(Weak::upgrade) {
                existing
            } else {
                let fresh = Arc::new(AsyncMutex::new(()));
                map.insert(key.clone(), Arc::downgrade(&fresh));
                fresh
            }
        };
        lock.lock_owned().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datamancer_core::{Adjustment, BarInterval, EventKind, Instrument, ProviderId, Timestamp};
    use futures::FutureExt;

    fn key(from: i64, to: i64) -> CacheKey {
        CacheKey {
            instrument: Instrument::from_static(ProviderId::from_static("rec"), "AAPL"),
            kind: EventKind::Bar(BarInterval::OneMinute),
            from: Timestamp(from),
            to: Timestamp(to),
            adjustment: Adjustment::default(),
        }
    }

    #[tokio::test]
    async fn same_key_serializes() {
        let locks = FetchLocks::default();
        let k = key(0, 1000);

        let first = locks.acquire(&k).await;
        assert!(
            locks.acquire(&k).now_or_never().is_none(),
            "same-key acquire must wait while the slot is held"
        );

        drop(first);
        assert!(
            locks.acquire(&k).now_or_never().is_some(),
            "slot must be acquirable after the holder drops"
        );
    }

    #[tokio::test]
    async fn distinct_keys_do_not_contend() {
        let locks = FetchLocks::default();
        let a = locks.acquire(&key(0, 1000)).await;
        assert!(
            locks.acquire(&key(1000, 2000)).now_or_never().is_some(),
            "distinct keys must not block each other"
        );
        drop(a);
    }
}
