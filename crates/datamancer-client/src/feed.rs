//! A feed: what a consumer wants subscribed, kept so on one link to the
//! daemon and the next.

#[cfg(test)]
mod fake;
mod fold;
mod policy;
mod wanted;

use datamancer_core::Subscribed;

use crate::codes::Refusal;

pub use policy::FeedPolicy;

/// How the daemon's session holds a pair after a subscribe of it.
///
/// Either way the pair is subscribed: an `Ok` answer to a subscribe is always
/// one of these, and an `Err` always says the pair is not subscribed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Held {
    /// The subscribe opened the pair, and this is what the daemon opened.
    Opened(Subscribed),
    /// The daemon's session held the pair when it was asked, so the subscribe
    /// opened nothing and there is no [`Subscribed`] to give. The daemon
    /// answers so with verdict
    /// [`AlreadySo`](crate::codes::Verdict::AlreadySo): a subscribe that
    /// timed out and took effect all the same is one way to it.
    Already,
}

/// Why a subscribe left its pair not subscribed.
///
/// A request that timed out and a link that was lost are neither: the feed
/// asks again, and the answer is the daemon's first.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NoAnswer {
    /// The daemon refused the spec and does not hold the pair. Its
    /// [verdict](crate::codes::Refusal::verdict) says what the feed does
    /// next: [`Later`](crate::codes::Verdict::Later) is asked again while
    /// the pair is wanted, and [`Refused`](crate::codes::Verdict::Refused) is
    /// asked again on the next link and, no sooner than the pair's backoff
    /// after the refusal, when the pair's provider changes state. A refusal
    /// with any other verdict is never carried here:
    /// [`AlreadySo`](crate::codes::Verdict::AlreadySo) is the answer
    /// `Ok(`[`Held::Already`]`)`, and
    /// [`Relink`](crate::codes::Verdict::Relink) is no answer.
    #[error("{0}")]
    Refused(Refusal),
    /// The spec stopped being wanted before the daemon answered it: another
    /// spec took its place, its pair was unsubscribed, or the feed closed.
    #[error("the subscribe was withdrawn before the daemon answered it")]
    Withdrawn,
}
