//! What a live subscription is owed on the provider's current connection.

use datamancer_core::ProviderEvent;

/// What a live subscription has been told on the provider's current
/// connection, and so what it is still owed: after every connect a
/// provider acknowledges, fails or ends each live subscription it carries
/// (see [`LiveHandle::subscribe`](datamancer_core::LiveHandle::subscribe)).
///
/// The subscription's own outcome on this connection is
/// [`accepted`](Self::accepted) or [`refused`](Self::refused); each returns
/// what must be sent now, if anything. Its end is told by whoever ends it,
/// and leaves nothing owed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum Answer {
    /// Told nothing yet on this connection.
    #[default]
    Untold,
    /// Told it is active on this connection.
    Acknowledged,
    /// Told on this connection that it is failing.
    Failed,
}

impl Answer {
    /// The subscription was accepted on this connection: acknowledged,
    /// unless it already was.
    pub(crate) fn accepted(&mut self) -> Option<ProviderEvent> {
        if *self == Self::Acknowledged {
            return None;
        }
        *self = Self::Acknowledged;
        Some(ProviderEvent::Subscription { active: true })
    }

    /// The subscription was refused on this connection, for `message`: told
    /// so, unless it already was.
    pub(crate) fn refused(&mut self, message: &str) -> Option<ProviderEvent> {
        if *self == Self::Failed {
            return None;
        }
        *self = Self::Failed;
        Some(ProviderEvent::SubscribeFailed {
            message: message.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use datamancer_core::ProviderEvent;

    use super::Answer;

    const ACTIVE: ProviderEvent = ProviderEvent::Subscription { active: true };

    fn failed(message: &str) -> ProviderEvent {
        ProviderEvent::SubscribeFailed {
            message: message.to_string(),
        }
    }

    #[test]
    fn an_accepted_subscription_is_acknowledged_once() {
        for mut answer in [Answer::Untold, Answer::Failed] {
            assert_eq!(answer.accepted(), Some(ACTIVE));
            assert_eq!(answer, Answer::Acknowledged);
            assert_eq!(answer.accepted(), None);
        }
    }

    #[test]
    fn a_refusal_is_told_once_per_connection() {
        let mut answer = Answer::Acknowledged;
        assert_eq!(answer.refused("first"), Some(failed("first")));
        assert_eq!(answer, Answer::Failed);
        assert_eq!(answer.refused("again"), None, "a refusal is told once");
        assert_eq!(answer.accepted(), Some(ACTIVE));
        assert_eq!(answer.refused("after"), Some(failed("after")));
    }
}
