//! Log capture for tests that read what was logged, shared with the tests of
//! crates that turn on the `test-support` feature. No release build has it.

use std::sync::OnceLock;

use tracing::Dispatch;
use tracing::subscriber::{DefaultGuard, NoSubscriber, Subscriber};

/// Make `subscriber` this thread's default until the guard drops, so a test
/// reads its own log lines whatever other tests log meanwhile.
///
/// With one dispatcher alive, tracing judges a callsite by the dispatcher of
/// the thread that first reaches it, so a test on another thread could
/// silence a line this one waits for; a second, process-long dispatcher
/// makes every callsite ask each.
pub fn capture<S>(subscriber: S) -> DefaultGuard
where
    S: Subscriber + Send + Sync + 'static,
{
    static SECOND: OnceLock<Dispatch> = OnceLock::new();
    SECOND.get_or_init(|| Dispatch::new(NoSubscriber::default()));
    tracing::subscriber::set_default(subscriber)
}

/// Run `f` with `subscriber` [captured](capture).
pub fn with_captured<S, T>(subscriber: S, f: impl FnOnce() -> T) -> T
where
    S: Subscriber + Send + Sync + 'static,
{
    let _default = capture(subscriber);
    f()
}
