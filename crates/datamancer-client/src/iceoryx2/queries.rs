//! What this client was told of the end of each query it opened.

use std::collections::HashMap;

use tokio::sync::oneshot;

use crate::codes::Refusal;
use crate::spec::QueryId;

/// How a query's fetch ended, as the daemon tells it.
pub(super) type FetchEnd = Result<(), Refusal>;

/// What is known of the queries this client was told it opened: for each, the
/// end the daemon told, kept until its stream asks, or the stream that waits.
#[derive(Debug, Default)]
pub(super) struct Queries(HashMap<QueryId, Told>);

#[derive(Debug)]
enum Told {
    /// Neither told nor asked for.
    Open,
    /// Told, and not asked for.
    Ended(FetchEnd),
    /// Asked for, and not told.
    Watched(oneshot::Sender<FetchEnd>),
}

impl Queries {
    /// The daemon answered that it opened `query`.
    pub(super) fn opened(&mut self, query: QueryId) {
        self.0.insert(query, Told::Open);
    }

    /// The daemon told `query`'s end: to its watcher, or kept for one. An end
    /// of a query not opened here, or forgotten, is dropped.
    pub(super) fn ended(&mut self, query: QueryId, outcome: FetchEnd) {
        match self.0.remove(&query) {
            Some(Told::Watched(told)) => {
                // Its stream may have gone.
                let _ = told.send(outcome);
            }
            Some(Told::Open | Told::Ended(_)) => {
                self.0.insert(query, Told::Ended(outcome));
            }
            None => {}
        }
    }

    /// Tell `told` the end of `query`: at once if it is known. For a query
    /// forgotten, `told` is dropped.
    pub(super) fn watch(&mut self, query: QueryId, told: oneshot::Sender<FetchEnd>) {
        match self.0.remove(&query) {
            Some(Told::Ended(outcome)) => {
                // Its stream may have gone.
                let _ = told.send(outcome);
            }
            Some(Told::Open | Told::Watched(_)) => {
                self.0.insert(query, Told::Watched(told));
            }
            None => {}
        }
    }

    /// `query` is being cancelled. The daemon still tells its end, so a watcher
    /// stays to have it; without one the query is forgotten.
    pub(super) fn cancelled(&mut self, query: QueryId) {
        if !matches!(self.0.get(&query), Some(Told::Watched(_))) {
            self.forget(query);
        }
    }

    /// Nobody will ask for `query`'s end.
    pub(super) fn forget(&mut self, query: QueryId) {
        self.0.remove(&query);
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::oneshot;
    use tokio::sync::oneshot::error::TryRecvError;

    use super::{FetchEnd, Queries};
    use crate::codes::{Code, Refusal, Verdict};

    fn failed() -> FetchEnd {
        Err(Refusal::new(Code::Provider, Verdict::Later, "no history"))
    }

    fn watch(queries: &mut Queries, query: u64) -> oneshot::Receiver<FetchEnd> {
        let (told, end) = oneshot::channel();
        queries.watch(query, told);
        end
    }

    #[test]
    fn an_end_told_before_its_watcher_is_kept_for_it() {
        for end in [Ok(()), failed()] {
            let mut queries = Queries::default();
            queries.opened(42);
            queries.ended(42, end.clone());
            assert_eq!(watch(&mut queries, 42).try_recv(), Ok(end));
        }
    }

    #[test]
    fn an_end_reaches_a_watcher_already_there() {
        let mut queries = Queries::default();
        queries.opened(41);
        queries.opened(42);
        let mut other = watch(&mut queries, 41);
        let mut told = watch(&mut queries, 42);
        assert_eq!(told.try_recv(), Err(TryRecvError::Empty));

        queries.ended(42, failed());

        assert_eq!(told.try_recv(), Ok(failed()));
        assert_eq!(other.try_recv(), Err(TryRecvError::Empty));
    }

    #[test]
    fn an_end_of_a_query_not_opened_here_is_dropped() {
        let mut queries = Queries::default();
        queries.ended(42, failed());
        assert!(queries.0.is_empty());
    }

    #[test]
    fn a_forgotten_query_keeps_nothing() {
        let mut queries = Queries::default();
        queries.opened(42);
        let mut told = watch(&mut queries, 42);

        queries.forget(42);
        assert_eq!(told.try_recv(), Err(TryRecvError::Closed));

        queries.ended(42, failed());
        let mut late = watch(&mut queries, 42);
        assert_eq!(late.try_recv(), Err(TryRecvError::Closed));
        assert!(queries.0.is_empty());
    }

    #[test]
    fn a_cancelled_query_still_watched_gets_its_end() {
        let mut queries = Queries::default();
        queries.opened(42);
        let mut told = watch(&mut queries, 42);

        queries.cancelled(42);
        assert_eq!(told.try_recv(), Err(TryRecvError::Empty));

        queries.ended(42, failed());
        assert_eq!(told.try_recv(), Ok(failed()));
        assert!(queries.0.is_empty());
    }

    #[test]
    fn a_cancelled_query_nobody_watches_is_forgotten() {
        let mut queries = Queries::default();
        queries.opened(41);
        queries.opened(42);
        queries.ended(42, failed());

        for query in [41, 42] {
            queries.cancelled(query);
        }

        assert!(queries.0.is_empty());
        queries.ended(41, failed());
        assert!(queries.0.is_empty(), "an end told after the cancel");
    }

    #[test]
    fn a_query_told_and_watched_is_not_kept() {
        let mut queries = Queries::default();
        queries.opened(42);
        queries.ended(42, Ok(()));
        watch(&mut queries, 42);
        assert!(queries.0.is_empty(), "told, then watched");

        queries.opened(43);
        let _told = watch(&mut queries, 43);
        queries.ended(43, Ok(()));
        assert!(queries.0.is_empty(), "watched, then told");
    }
}
