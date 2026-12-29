//! The limit of a wait whose reader may be polled by any executor.

use std::sync::Arc;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures::task::AtomicWaker;

/// A point in time to wait for, which comes whether or not a runtime is driven,
/// or is still there: a thread of its own wakes the reader.
pub(super) struct Limit {
    at: Instant,
    /// Started by the first poll that has to wait.
    alarm: Option<Alarm>,
}

impl Limit {
    /// The limit `after` this call.
    pub(super) fn new(after: Duration) -> Self {
        Self {
            at: Instant::now() + after,
            alarm: None,
        }
    }

    /// Ready once the limit has come, or at once if the thread to wait for it
    /// cannot be started. The latest `cx` is the one woken.
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.poll_started_by(Alarm::start, cx)
    }

    fn poll_started_by(
        &mut self,
        start: impl FnOnce(Instant) -> std::io::Result<Alarm>,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        if Instant::now() >= self.at {
            return Poll::Ready(());
        }
        let alarm = match self.alarm.take() {
            Some(alarm) => alarm,
            None => match start(self.at) {
                Ok(alarm) => alarm,
                Err(e) => {
                    // Nothing else would wake the reader, so a wait could last
                    // for ever. Ending it costs what has not been told yet.
                    tracing::warn!(error = %e, "no thread to time a wait, which ends now");
                    return Poll::Ready(());
                }
            },
        };
        self.alarm.insert(alarm).reader.register(cx.waker());
        // Looked at again: the thread may have woken before that registration.
        if Instant::now() >= self.at {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// A thread that sleeps until a point in time and then wakes the latest reader.
/// Dropping the alarm ends the thread.
struct Alarm {
    reader: Arc<AtomicWaker>,
    /// Never sent on: the drop disconnects the channel the thread sleeps on.
    _cancel: mpsc::Sender<()>,
}

impl Alarm {
    fn start(at: Instant) -> std::io::Result<Self> {
        let reader = Arc::new(AtomicWaker::new());
        let woken = Arc::clone(&reader);
        let (cancel, cancelled) = mpsc::channel();
        std::thread::Builder::new()
            .name("datamancer-query-limit".to_string())
            .spawn(move || {
                let left = at.saturating_duration_since(Instant::now());
                if cancelled.recv_timeout(left) == Err(RecvTimeoutError::Timeout) {
                    woken.wake();
                }
            })?;
        Ok(Self {
            reader,
            _cancel: cancel,
        })
    }
}

// Its callers drive a socket pair, which only Unix has.
#[cfg(all(test, unix))]
impl Limit {
    /// Tells whether the alarm is still held, by this limit or by its thread:
    /// once the limit has been dropped, whether the thread still runs.
    pub(super) fn thread_probe(&self) -> impl Fn() -> bool + use<> {
        let reader = self
            .alarm
            .as_ref()
            .map(|alarm| Arc::downgrade(&alarm.reader));
        move || reader.as_ref().is_some_and(|r| r.strong_count() > 0)
    }
}

#[cfg(test)]
mod tests {
    use std::task::Waker;

    use super::{Context, Duration, Limit};

    /// Nothing would wake the reader at the limit.
    #[test]
    fn a_limit_with_no_thread_to_time_it_ends_the_wait_at_once() {
        let mut limit = Limit::new(Duration::from_hours(1));
        let no_thread = |_| Err(std::io::ErrorKind::WouldBlock.into());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(limit.poll_started_by(no_thread, &mut cx).is_ready());
    }
}
