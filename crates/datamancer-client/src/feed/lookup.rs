//! What a feed hands out for asking its link things that change no
//! subscription.

use std::fmt;

use datamancer_core::{Instrument, InstrumentCatalog, InstrumentEntry, ProviderId, SystemSnapshot};

use crate::Client;
use crate::error::ClientError;
use crate::spec::{QueryId, QuerySpec};

/// The calls of one link's [`Client`] that leave its subscriptions alone:
/// queries, the catalog, capabilities and the snapshot.
///
/// [`Feed::lookup`](super::Feed::lookup) gives one for the link that is up at
/// that moment. It has no `subscribe`, `unsubscribe` or `close`: only the
/// feed changes what its link's session holds.
///
/// ```compile_fail,E0599
/// use datamancer_client::spec::SubscriptionSpec;
/// use datamancer_client::Client;
/// use datamancer_client::feed::Lookup;
///
/// async fn subscribe<C: Client>(lookup: Lookup<C>, spec: SubscriptionSpec) {
///     let _ = lookup.subscribe(&spec).await;
/// }
/// ```
///
/// # Take one per use
///
/// A `Lookup` belongs to the link it was taken from, not to the feed. Once
/// that link has ended its calls fail with [`ClientError::Ended`], and the
/// feed's next link is reached only through a `Lookup` taken after it came
/// up. One that is held also holds a clone of its link's client, which on a
/// transport that ends a session with its last clone keeps that session open
/// after the feed has let the link go. So take one where it is used and drop
/// it after.
///
/// A clone is another handle on the same link.
pub struct Lookup<C: Client> {
    client: C,
}

impl<C: Client> Lookup<C> {
    /// A lookup on `client`'s link.
    pub(super) fn new(client: C) -> Self {
        Self { client }
    }

    /// Open a bounded historical query on the link, as [`Client::query`]
    /// does: the query has a stream and a `seq` space of its own, and
    /// dropping the stream cancels it. The link's end ends its queries.
    ///
    /// # Arguments
    ///
    /// * `spec` - the pair and the source-time range to read.
    ///
    /// # Errors
    ///
    /// As [`Client::query`]: [`ClientError::Refused`] when the daemon or the
    /// transport cannot serve the query, [`ClientError::QueryDropped`] when
    /// the daemon gave it up before the call attached to it,
    /// [`ClientError::Ended`] once the link has ended, and the failures
    /// [common to every call](Client#failures-common-to-every-call).
    pub async fn query(
        &self,
        spec: &QuerySpec,
    ) -> Result<(QueryId, C::Query), ClientError<C::Error>> {
        self.client.query(spec).await
    }

    /// Abort a query in flight on the link, as [`Client::cancel_query`]
    /// does.
    ///
    /// # Arguments
    ///
    /// * `query` - the query's id, as [`query`](Self::query) returned it.
    ///
    /// # Errors
    ///
    /// As [`Client::cancel_query`]: [`ClientError::Refused`] for a refusal,
    /// one whose verdict is [`AlreadySo`](crate::codes::Verdict::AlreadySo)
    /// for a query the daemon has not in flight; [`ClientError::Ended`] once
    /// the link has ended; and the failures
    /// [common to every call](Client#failures-common-to-every-call).
    pub async fn cancel_query(&self, query: QueryId) -> Result<(), ClientError<C::Error>> {
        self.client.cancel_query(query).await
    }

    /// The instrument catalog, as [`Client::instruments`] gives it.
    ///
    /// # Arguments
    ///
    /// * `provider` - the one provider to list, or `None` for every provider.
    ///
    /// # Errors
    ///
    /// As [`Client::instruments`]: [`ClientError::Refused`] for a provider
    /// that is unknown or disabled or could not list its instruments,
    /// [`ClientError::Ended`] once the link has ended, and the failures
    /// [common to every call](Client#failures-common-to-every-call).
    pub async fn instruments(
        &self,
        provider: Option<&ProviderId>,
    ) -> Result<InstrumentCatalog, ClientError<C::Error>> {
        self.client.instruments(provider).await
    }

    /// Each instrument's capabilities, asked of its own provider, as
    /// [`Client::capabilities`] gives them: one entry per instrument, in
    /// input order.
    ///
    /// # Arguments
    ///
    /// * `instruments` - the instruments to look up.
    ///
    /// # Errors
    ///
    /// As [`Client::capabilities`]: [`ClientError::Refused`] for a provider
    /// that is unknown or disabled or whose lookup fails,
    /// [`ClientError::Ended`] once the link has ended, and the failures
    /// [common to every call](Client#failures-common-to-every-call).
    pub async fn capabilities(
        &self,
        instruments: &[Instrument],
    ) -> Result<Vec<InstrumentEntry>, ClientError<C::Error>> {
        self.client.capabilities(instruments).await
    }

    /// The daemon's diagnostics snapshot, as [`Client::snapshot`] gives it.
    ///
    /// # Errors
    ///
    /// As [`Client::snapshot`]: [`ClientError::Refused`] when the daemon
    /// could not assemble it, [`ClientError::Ended`] once the link has ended,
    /// and the failures
    /// [common to every call](Client#failures-common-to-every-call).
    pub async fn snapshot(&self) -> Result<SystemSnapshot, ClientError<C::Error>> {
        self.client.snapshot().await
    }
}

impl<C: Client> Clone for Lookup<C> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
        }
    }
}

impl<C: Client> fmt::Debug for Lookup<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lookup")
            .field("daemon_version", &self.client.daemon_version())
            .finish_non_exhaustive()
    }
}
