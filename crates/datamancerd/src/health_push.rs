//! What a session watching health was last given, and whether a later view is
//! worth sending it.

use datamancer_core::{HealthView, ProviderHealth, Switch};

/// What a session watching health was last given: the view's providers, and the
/// live/paper switch.
///
/// Providers are compared by [`ProviderHealth::same_but_for_times`].
pub(crate) struct HealthWatch {
    providers: Vec<ProviderHealth>,
    switch: Option<Switch>,
}

impl HealthWatch {
    /// The watch of a session that has been given `view`.
    pub(crate) fn given(view: &HealthView) -> Self {
        Self {
            providers: view.providers.clone(),
            switch: view.daemon.switch.clone(),
        }
    }

    /// Whether a provider, the number or order of the providers, or the switch
    /// in `view` has changed from the last view given. If so, `view` is the
    /// last given from here on.
    ///
    /// The rest of a view, `captured_at` and `streams` among it, moves with the
    /// clock and the data, so it is not compared.
    pub(crate) fn due(&mut self, view: &HealthView) -> bool {
        let same = self.switch == view.daemon.switch
            && self.providers.len() == view.providers.len()
            && self
                .providers
                .iter()
                .zip(&view.providers)
                .all(|(given, provider)| given.same_but_for_times(provider));
        if !same {
            *self = Self::given(view);
        }
        !same
    }
}

#[cfg(test)]
mod tests {
    use datamancer_core::{
        AuthoritativeSessionSnapshot, CacheSnapshot, ConnectionState, EventKind, Instrument,
        LatencySummary, Liveness, ModeFrom, ProviderId, ProviderNotice, ProviderSnapshot,
        ProviderState, SubscriptionState, SystemSnapshot, Timestamp,
    };

    use super::*;

    const PROVIDER: ProviderId = ProviderId::from_static("scripted");

    /// A view of one provider with one notice, one stream, and the switch at
    /// paper.
    fn view() -> HealthView {
        let mut provider = ProviderSnapshot::new(
            PROVIDER,
            ConnectionState::Connected,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            None,
        );
        provider.notices = vec![ProviderNotice::new(Timestamp(1), "HTTP 403")];
        let stream = AuthoritativeSessionSnapshot::new(
            Instrument::from_static(PROVIDER, "AAPL"),
            EventKind::Trade,
            1,
            0,
            SubscriptionState::Pending,
            Timestamp(1),
        );
        let snapshot = SystemSnapshot::new(
            Timestamp(1),
            vec![provider],
            CacheSnapshot::new(vec![], None),
            vec![stream],
            vec![],
        );
        let mut view = HealthView::from_snapshot(&snapshot, HealthView::DEFAULT_QUIET_AFTER_NS);
        view.daemon.switch = Some(Switch::standalone("paper", ModeFrom::Default));
        view
    }

    /// What moves with the clock and the data, and no provider, is not due.
    #[test]
    fn a_view_that_differs_only_by_the_clock_is_not_due() {
        let mut watch = HealthWatch::given(&view());
        let mut later = view();
        later.daemon.captured_at = Timestamp(9);
        let stream = &mut later.streams[0];
        stream.liveness = Liveness::Live;
        stream.last_event_source_ts = Some(Timestamp(8));
        let latency: LatencySummary = serde_json::from_str(r#"{"last_ns":5}"#).expect("a latency");
        stream.latency = Some(latency);
        assert_ne!(later, view());

        assert!(!watch.due(&later));
    }

    #[test]
    fn a_changed_provider_state_is_due_once() {
        let mut watch = HealthWatch::given(&view());
        let mut changed = view();
        changed.providers[0].state = ProviderState::Disabled;

        assert!(watch.due(&changed));
        assert!(!watch.due(&changed), "due again though it was given");
        assert!(watch.due(&view()), "the change back is one too");
    }

    /// A repeated error moves its notice's time and nothing else.
    #[test]
    fn a_provider_that_differs_only_by_times_is_not_due() {
        let mut watch = HealthWatch::given(&view());
        let mut repeated = view();
        repeated.providers[0].notices[0].at = Timestamp(2);
        assert_ne!(repeated, view());

        assert!(!watch.due(&repeated));
    }

    #[test]
    fn a_provider_added_or_removed_is_due() {
        let mut watch = HealthWatch::given(&view());
        let mut without = view();
        without.providers.clear();

        assert!(watch.due(&without), "removed");
        assert!(watch.due(&view()), "added");
    }

    #[test]
    fn providers_in_another_order_are_due() {
        let mut two = view();
        let mut second = two.providers[0].clone();
        second.provider = ProviderId::from_static("other");
        two.providers.push(second);
        let mut watch = HealthWatch::given(&two);
        two.providers.swap(0, 1);

        assert!(watch.due(&two));
        assert!(!watch.due(&two), "due again though it was given");
    }

    #[test]
    fn a_changed_switch_is_due() {
        let mut watch = HealthWatch::given(&view());
        let mut live = view();
        live.daemon.switch = Some(Switch::standalone("live", ModeFrom::Chosen));

        assert!(watch.due(&live));
        assert!(!watch.due(&live));
    }
}
