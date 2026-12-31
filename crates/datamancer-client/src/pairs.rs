//! Which pairs a client holds, and which to give back when nobody holds them.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use datamancer_core::{EventKind, Instrument};

use crate::codes::{Code, Verdict};
#[cfg(any(feature = "iceoryx2", test))]
use crate::protocol::control::Reply;
use crate::protocol::control::RequestId;

/// An instrument and the kind of its events: what a subscribe holds.
pub(crate) type Pair = (Instrument, EventKind);

/// How many of the callers told that a pair is held are kept one by one.
const TOLD_LIMIT: usize = 64;

/// How many of the answers that bear on an unsubscribe in doubt are kept.
const SEEN_LIMIT: usize = 64;

/// How one answer was met.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Met {
    Claimed,
    Unclaimed,
}

/// What the answer to a subscribe says of its pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Says {
    /// The subscribe opened the pair.
    Opened,
    /// The client held the pair already, as asked.
    AlreadySo,
    /// The client holds the pair, though not as asked: the subscribe opened
    /// nothing, and its caller holds nothing by it.
    Differs,
    /// The subscribe opened nothing, and the pair may be held or not.
    Refused,
    /// The answer cannot be read. The subscribe may have opened the pair, and
    /// nobody can be told so.
    Unreadable,
}

impl Says {
    /// What `reply` says, being the answer to a subscribe.
    #[cfg(any(feature = "iceoryx2", test))]
    pub(crate) fn of(reply: &Reply) -> Self {
        if reply.is_ok() {
            Self::Opened
        } else {
            Self::refused(reply.code(), reply.verdict())
        }
    }

    /// What a refusal of a subscribe says, with these for its code and verdict.
    pub(crate) fn refused(code: Option<Code>, verdict: Option<Verdict>) -> Self {
        if verdict == Some(Verdict::AlreadySo) {
            Self::AlreadySo
        } else if code == Some(Code::SubscriptionDiffers) {
            Self::Differs
        } else {
            Self::Refused
        }
    }
}

/// What the answer to a request sent since the pair was last known to be opened
/// or let go of says of the pair as that request found it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seen {
    /// An unsubscribe that may have been carried out.
    InDoubt,
    /// A subscribe that found the pair held.
    Held,
    /// A subscribe that may have opened the pair, with nobody told so.
    MayHaveOpened,
}

/// The state of the pairs this client has asked for.
///
/// A pair is given back once an answer that opened it went unclaimed or
/// unread, no subscribe or unsubscribe of it is still waiting, and nobody holds
/// it by an answer of their own. So an undo never takes a pair from a caller
/// that was told they hold it, but for one case: behind an unsubscribe that may
/// have been carried out, an unreadable answer gives the pair back over whoever
/// held it before that unsubscribe, unless an answer since shows that it was
/// still held.
///
/// Ids are in the order the requests were sent, which is the order the daemon
/// carries out the requests of one pair. Its answers may come in another.
#[derive(Debug, Default)]
pub(crate) struct Pairs(HashMap<Pair, Asked>);

#[derive(Debug, Default)]
struct Asked {
    /// Subscribes and unsubscribes sent and not answered.
    waiting: usize,
    /// The latest request known to have opened or let go of the pair. An
    /// answer to an earlier one says nothing of the pair as it stands.
    since: Option<RequestId>,
    /// The latest subscribe for whose answer, which nobody has, the daemon
    /// holds the pair, or may.
    unclaimed: Option<RequestId>,
    /// What the answers to later requests than `since` say, in the order of the
    /// requests, whichever order the answers come in. Only the latest
    /// [`SEEN_LIMIT`] are kept: without an earlier one a pair is kept rather
    /// than taken from a caller that holds it.
    seen: BTreeMap<RequestId, Seen>,
    /// The subscribes whose callers were told the pair is held, less those
    /// known to have dropped that answer unread. Whether the others read
    /// theirs is not known, so none stands for another. Only the latest
    /// [`TOLD_LIMIT`] are kept.
    told: BTreeSet<RequestId>,
    /// The latest subscribe that `told` had no room for. Its caller counts as
    /// holding the pair until the pair is let go or opened afresh, so one that
    /// does not is kept rather than taken from one that does.
    told_before: Option<RequestId>,
}

impl Asked {
    /// Request `id` opened the pair or let go of it: what came before is over.
    fn start_over(&mut self, id: RequestId) {
        self.since = self.since.max(Some(id));
        self.unclaimed = self.unclaimed.filter(|unclaimed| *unclaimed >= id);
        self.seen = self.seen.split_off(&id);
        self.told = self.told.split_off(&id);
        self.told_before = self.told_before.filter(|before| *before >= id);
    }

    /// The caller of subscribe `id` was told that the pair is held.
    fn tell(&mut self, id: RequestId) {
        self.told.insert(id);
        if self.told.len() > TOLD_LIMIT {
            self.told_before = self.told_before.max(self.told.pop_first());
        }
    }

    /// The answer to request `id` says `seen` of the pair.
    fn see(&mut self, id: RequestId, seen: Seen) {
        self.seen.insert(id, seen);
        if self.seen.len() > SEEN_LIMIT {
            self.seen.pop_first();
        }
    }

    /// The latest unsubscribe in doubt behind which the pair may have been
    /// opened for nobody. One followed by a subscribe that found the pair held
    /// was not carried out, unless an unreadable subscribe between the two may
    /// have opened the pair again.
    fn may_have_let_go(&self) -> Option<RequestId> {
        self.seen
            .iter()
            .zip(self.seen.values().skip(1))
            .filter(|((_, seen), next)| (**seen, **next) == (Seen::InDoubt, Seen::MayHaveOpened))
            .map(|((id, _), _)| *id)
            .max()
    }

    /// Whether a caller holds the pair by an answer of their own. Those told
    /// before an unsubscribe in doubt do not count once a later subscribe may
    /// have opened the pair for nobody.
    fn is_held(&self) -> bool {
        self.told.last().copied().max(self.told_before) > self.may_have_let_go()
    }
}

impl Pairs {
    /// A subscribe or an unsubscribe of `pair` is sent.
    pub(crate) fn asked(&mut self, pair: Pair) {
        self.0.entry(pair).or_default().waiting += 1;
    }

    /// Unsubscribe `id` of `pair` was carried out: nobody holds it by the
    /// answer to a subscribe sent earlier, one still to come included. Whether
    /// to unsubscribe the pair, for a subscribe sent later.
    pub(crate) fn let_go(&mut self, pair: &Pair, id: RequestId) -> bool {
        if let Some(asked) = self.0.get_mut(pair) {
            asked.waiting = asked.waiting.saturating_sub(1);
            asked.start_over(id);
        }
        self.settle(pair)
    }

    /// Unsubscribe `id` of `pair` was answered, and is not known to have been
    /// carried out, though it may have been if `in_doubt`: the pair counts as
    /// it stood. Whether to unsubscribe the pair.
    pub(crate) fn not_let_go(&mut self, pair: &Pair, id: RequestId, in_doubt: bool) -> bool {
        if let Some(asked) = self.0.get_mut(pair) {
            asked.waiting = asked.waiting.saturating_sub(1);
            if in_doubt && asked.since < Some(id) {
                asked.see(id, Seen::InDoubt);
            }
        }
        self.settle(pair)
    }

    /// Subscribe `id` of `pair` was answered. Whether to unsubscribe the pair.
    pub(crate) fn answered(&mut self, pair: &Pair, id: RequestId, says: Says, met: Met) -> bool {
        let Some(asked) = self.0.get_mut(pair) else {
            return false;
        };
        asked.waiting = asked.waiting.saturating_sub(1);
        if asked.since < Some(id) {
            match says {
                // The daemon opens a pair only if the client holds none, so
                // whoever was told of an earlier one holds nothing.
                Says::Opened => asked.start_over(id),
                Says::AlreadySo | Says::Differs => asked.see(id, Seen::Held),
                Says::Unreadable => asked.see(id, Seen::MayHaveOpened),
                Says::Refused => {}
            }
            match (says, met) {
                (Says::Opened | Says::AlreadySo, Met::Claimed) => {
                    asked.tell(id);
                }
                (Says::Opened, Met::Unclaimed) | (Says::Unreadable, _) => {
                    asked.unclaimed = asked.unclaimed.max(Some(id));
                }
                (Says::AlreadySo, Met::Unclaimed) | (Says::Differs | Says::Refused, _) => {}
            }
        }
        self.settle(pair)
    }

    /// The answer to subscribe `id` of `pair`, which was delivered, was dropped
    /// unread, or is not what its caller asked for. Whether to unsubscribe the pair.
    pub(crate) fn unread(&mut self, pair: &Pair, id: RequestId) -> bool {
        let Some(asked) = self.0.get_mut(pair) else {
            return false;
        };
        if asked.told.remove(&id) && asked.since == Some(id) {
            asked.unclaimed = asked.unclaimed.max(Some(id));
        }
        self.settle(pair)
    }

    #[cfg(all(feature = "ws", test))]
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether `pair` is to be given back; forgets it when nothing is left.
    fn settle(&mut self, pair: &Pair) -> bool {
        let Some(asked) = self.0.get(pair) else {
            return false;
        };
        if asked.waiting > 0 || asked.is_held() {
            return false;
        }
        let give_back = asked.unclaimed.is_some();
        self.0.remove(pair);
        give_back
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use datamancer_core::{EventKind, Instrument, ProviderId};

    use super::{Met, Pair, Pairs, SEEN_LIMIT, Says, TOLD_LIMIT};
    use crate::codes::{Code, Refusal, Verdict};
    use crate::protocol::control::{Reply, RequestId};

    const FIRST: RequestId = RequestId::new(1);
    const SECOND: RequestId = RequestId::new(2);
    const THIRD: RequestId = RequestId::new(3);
    const FOURTH: RequestId = RequestId::new(4);

    fn pair() -> Pair {
        let provider = ProviderId::from_static("fake");
        (Instrument::from_static(provider, "AAPL"), EventKind::Trade)
    }

    /// What a subscribe refused with `code` and `verdict` says of its pair.
    fn refused(code: Code, verdict: Verdict) -> Says {
        Says::of(&Reply::refused(Refusal::new(code, verdict, "refused")))
    }

    /// The pairs after `count` subscribes of [`pair`] are sent.
    fn asked(count: usize) -> Pairs {
        let mut pairs = Pairs::default();
        for _ in 0..count {
            pairs.asked(pair());
        }
        pairs
    }

    /// The pairs after the caller of subscribe [`FIRST`] was told that [`pair`]
    /// is held, and unsubscribe [`SECOND`] was answered as not known to have been
    /// carried out, though it may have been if `in_doubt`.
    fn held_past_an_unsubscribe(in_doubt: bool) -> Pairs {
        let mut pairs = asked(2);
        assert!(!pairs.answered(&pair(), FIRST, Says::Opened, Met::Claimed));
        assert!(!pairs.not_let_go(&pair(), SECOND, in_doubt));
        pairs
    }

    #[test]
    fn an_answer_dropped_unread_is_given_back() {
        let mut pairs = asked(1);
        assert!(!pairs.answered(&pair(), FIRST, Says::Opened, Met::Claimed));
        assert!(pairs.unread(&pair(), FIRST));
        assert!(pairs.0.is_empty(), "{pairs:?}");
    }

    /// Whichever of the two answers comes first.
    #[test]
    fn an_answer_dropped_unread_after_another_was_told_is_kept() {
        let opened = (FIRST, Says::Opened);
        let already_so = (SECOND, Says::AlreadySo);
        for order in [[opened, already_so], [already_so, opened]] {
            let mut pairs = asked(2);
            for (id, says) in order {
                assert!(!pairs.answered(&pair(), id, says, Met::Claimed));
            }
            assert!(!pairs.unread(&pair(), FIRST), "{order:?}");
        }
    }

    /// Neither the caller whose subscribe opened the pair nor the one told it
    /// was open already read its answer, so nobody holds it. The two answers
    /// come in either order, and go unread in either.
    #[test]
    fn a_pair_whose_every_answer_went_unread_is_given_back() {
        let opened = (FIRST, Says::Opened);
        let already_so = (SECOND, Says::AlreadySo);
        for order in [[opened, already_so], [already_so, opened]] {
            for unread in [[FIRST, SECOND], [SECOND, FIRST]] {
                let mut pairs = asked(2);
                for (id, says) in order {
                    assert!(!pairs.answered(&pair(), id, says, Met::Claimed));
                }
                assert!(!pairs.unread(&pair(), unread[0]), "{order:?} {unread:?}");
                assert!(pairs.unread(&pair(), unread[1]), "{order:?} {unread:?}");
                assert!(pairs.0.is_empty(), "{pairs:?}");
            }

            // The first caller had gone before its answer came.
            let mut pairs = asked(2);
            for (id, says) in order {
                let met = if id == FIRST {
                    Met::Unclaimed
                } else {
                    Met::Claimed
                };
                assert!(!pairs.answered(&pair(), id, says, met));
            }
            assert!(pairs.unread(&pair(), SECOND), "{order:?}");
        }
    }

    /// A caller that read its answer keeps the pair, however many later ones
    /// drop theirs unread.
    #[test]
    fn a_held_pair_is_kept_when_later_answers_go_unread() {
        for says in [Says::Opened, Says::AlreadySo] {
            let mut pairs = asked(1);
            assert!(!pairs.answered(&pair(), FIRST, says, Met::Claimed));
            for id in [SECOND, THIRD] {
                pairs.asked(pair());
                assert!(!pairs.answered(&pair(), id, Says::AlreadySo, Met::Claimed));
                assert!(!pairs.unread(&pair(), id), "{says:?} {id:?}");
            }
        }
    }

    /// A held pair asked for again and again keeps count of a bounded number
    /// of the callers told so. The ones let go of count as holding it, until
    /// the pair is let go or opened afresh.
    #[test]
    fn a_pair_told_of_many_times_stays_held_and_small() {
        let last = RequestId::new(2 + 3 * TOLD_LIMIT as u64);
        for fresh_open in [false, true] {
            let mut pairs = asked(1);
            assert!(!pairs.answered(&pair(), FIRST, Says::Opened, Met::Claimed));
            for id in (2..last.get()).map(RequestId::new) {
                pairs.asked(pair());
                assert!(!pairs.answered(&pair(), id, Says::AlreadySo, Met::Claimed));
            }
            assert!(pairs.0[&pair()].told.len() <= TOLD_LIMIT);
            assert!(pairs.0[&pair()].seen.len() <= SEEN_LIMIT);
            // Every answer still counted goes unread.
            for id in (1..last.get()).rev().take(TOLD_LIMIT) {
                assert!(!pairs.unread(&pair(), RequestId::new(id)), "{id}");
            }

            pairs.asked(pair());
            if fresh_open {
                assert!(pairs.answered(&pair(), last, Says::Opened, Met::Unclaimed));
            } else {
                assert!(!pairs.answered(&pair(), last, Says::AlreadySo, Met::Unclaimed));
                pairs.asked(pair());
                assert!(!pairs.let_go(&pair(), RequestId::new(last.get() + 1)));
            }
            assert!(pairs.0.is_empty(), "{pairs:?}");
        }
    }

    /// An answer to a subscribe sent before an unsubscribe says nothing of the
    /// pair after it: nobody holds it by that answer, and it is not given back
    /// again.
    #[test]
    fn an_answer_that_an_unsubscribe_overtook_marks_nothing_held() {
        for (says, met) in [
            (Says::Opened, Met::Claimed),
            (Says::Opened, Met::Unclaimed),
            (Says::AlreadySo, Met::Claimed),
            (Says::Unreadable, Met::Claimed),
        ] {
            let mut pairs = asked(2);
            assert!(!pairs.let_go(&pair(), SECOND));
            assert!(
                !pairs.answered(&pair(), FIRST, says, met),
                "{says:?} {met:?}"
            );
            assert!(!pairs.unread(&pair(), FIRST), "{says:?} {met:?}");
            assert!(pairs.0.is_empty(), "{says:?} {met:?}: {pairs:?}");
        }
    }

    /// The late answer leaves a subscribe sent after the unsubscribe as it is.
    #[test]
    fn an_overtaken_answer_does_not_stand_for_a_later_subscribe() {
        for met in [Met::Claimed, Met::Unclaimed] {
            let mut pairs = asked(2);
            assert!(!pairs.let_go(&pair(), SECOND));
            pairs.asked(pair());
            assert!(!pairs.answered(&pair(), THIRD, Says::Opened, met));
            let given_back = pairs.answered(&pair(), FIRST, Says::Opened, Met::Claimed);
            assert_eq!(given_back, met == Met::Unclaimed);
        }
    }

    #[test]
    fn an_unsubscribe_forgets_the_pair() {
        let mut pairs = asked(1);
        assert!(!pairs.answered(&pair(), FIRST, Says::Opened, Met::Claimed));
        pairs.asked(pair());
        assert!(!pairs.let_go(&pair(), SECOND));
        assert!(pairs.0.is_empty(), "{pairs:?}");
        assert!(!pairs.unread(&pair(), FIRST));
    }

    /// An unsubscribe not carried out leaves the pair to whoever holds it, and
    /// to be given back if nobody does.
    #[test]
    fn an_unsubscribe_not_carried_out_changes_nothing() {
        for met in [Met::Claimed, Met::Unclaimed] {
            for in_doubt in [false, true] {
                let mut pairs = asked(2);
                assert!(!pairs.answered(&pair(), FIRST, Says::Opened, met));
                let gives_back = pairs.not_let_go(&pair(), SECOND, in_doubt);
                assert_eq!(gives_back, met == Met::Unclaimed, "{met:?} {in_doubt}");
            }
        }
    }

    /// A held pair is given back over an unreadable answer only if an
    /// unsubscribe sent before that may have been carried out.
    #[test]
    fn an_unreadable_answer_behind_an_unsubscribe_in_doubt_is_given_back() {
        for in_doubt in [false, true] {
            let mut pairs = held_past_an_unsubscribe(in_doubt);
            pairs.asked(pair());
            let gives_back = pairs.answered(&pair(), THIRD, Says::Unreadable, Met::Claimed);
            assert_eq!(gives_back, in_doubt);
        }
    }

    /// A subscribe told that the pair is held already shows that the
    /// unsubscribe before it was not carried out, so whoever held it still does.
    #[test]
    fn a_pair_found_held_after_an_unsubscribe_in_doubt_is_kept() {
        for met in [Met::Claimed, Met::Unclaimed] {
            let mut pairs = held_past_an_unsubscribe(true);
            pairs.asked(pair());
            assert!(!pairs.answered(&pair(), THIRD, Says::AlreadySo, met));
            pairs.asked(pair());
            assert!(
                !pairs.answered(&pair(), FOURTH, Says::Unreadable, Met::Claimed),
                "{met:?}"
            );
        }
    }

    /// A subscribe refused because the pair is held with another scope or
    /// persistence shows it still held, as one told that it is held already
    /// does.
    #[test]
    fn a_pair_found_held_with_another_scope_is_kept() {
        for (code, verdict) in [
            (Code::DuplicateSubscription, Verdict::AlreadySo),
            (Code::SubscriptionDiffers, Verdict::Refused),
        ] {
            let mut pairs = held_past_an_unsubscribe(true);
            pairs.asked(pair());
            assert!(!pairs.answered(&pair(), THIRD, refused(code, verdict), Met::Unclaimed));
            pairs.asked(pair());
            assert!(
                !pairs.answered(&pair(), FOURTH, Says::Unreadable, Met::Claimed),
                "{code:?}: taken from the caller of the first subscribe"
            );
        }
    }

    /// The answer that shows the pair still held may come ahead of the one that
    /// leaves the unsubscribe before it in doubt.
    #[test]
    fn a_pair_found_held_is_kept_whichever_answer_comes_first() {
        for order in [[SECOND, THIRD], [THIRD, SECOND]] {
            let mut pairs = asked(3);
            assert!(!pairs.answered(&pair(), FIRST, Says::Opened, Met::Claimed));
            for id in order {
                if id == SECOND {
                    assert!(!pairs.not_let_go(&pair(), SECOND, true));
                } else {
                    assert!(!pairs.answered(&pair(), THIRD, Says::AlreadySo, Met::Unclaimed));
                }
            }
            pairs.asked(pair());
            assert!(
                !pairs.answered(&pair(), FOURTH, Says::Unreadable, Met::Claimed),
                "{order:?}: taken from the caller of the first subscribe"
            );
        }
    }

    /// Behind an unsubscribe in doubt and an unreadable answer, a subscribe told
    /// that the pair is held may have found the one the unreadable answer
    /// opened: it keeps the pair if its caller has it, and earlier ones do not.
    /// The two answers come in either order.
    #[test]
    fn a_pair_an_unreadable_answer_may_have_opened_is_kept_only_for_later_callers() {
        for met in [Met::Claimed, Met::Unclaimed] {
            let unreadable = (THIRD, Says::Unreadable, Met::Claimed);
            let already_so = (FOURTH, Says::AlreadySo, met);
            for order in [[unreadable, already_so], [already_so, unreadable]] {
                let mut pairs = held_past_an_unsubscribe(true);
                pairs.asked(pair());
                pairs.asked(pair());
                let [first, last] =
                    order.map(|(id, says, met)| pairs.answered(&pair(), id, says, met));
                assert!(!first, "{order:?}");
                assert_eq!(last, met == Met::Unclaimed, "{order:?}");
            }
        }
    }

    /// A pair opened behind an unsubscribe is judged once that is answered.
    #[test]
    fn a_pair_opened_behind_an_unsubscribe_outlives_its_answer() {
        for met in [Met::Claimed, Met::Unclaimed] {
            let mut pairs = asked(2);
            assert!(!pairs.answered(&pair(), SECOND, Says::Opened, met));
            assert_eq!(pairs.let_go(&pair(), FIRST), met == Met::Unclaimed);
            assert_eq!(pairs.unread(&pair(), SECOND), met == Met::Claimed);
        }
    }

    /// An unclaimed pair waits for the answer to a later subscribe of it: that
    /// one keeps it if granted, and it is given back if not.
    #[test]
    fn an_unclaimed_pair_waits_for_the_subscribe_behind_it() {
        for (says, met, given_back) in [
            (Says::AlreadySo, Met::Claimed, false),
            (Says::AlreadySo, Met::Unclaimed, true),
            (Says::Refused, Met::Claimed, true),
        ] {
            let mut pairs = asked(2);
            assert!(!pairs.answered(&pair(), FIRST, Says::Opened, Met::Unclaimed));
            let gives_back = pairs.answered(&pair(), SECOND, says, met);
            assert_eq!(gives_back, given_back, "{says:?} {met:?}");
        }
    }

    /// A subscribe that opens the pair shows that whoever held it before does
    /// not, so its own unclaimed answer is given back.
    #[test]
    fn an_earlier_holder_whose_pair_ended_keeps_nothing() {
        let mut pairs = asked(1);
        assert!(!pairs.answered(&pair(), FIRST, Says::Opened, Met::Claimed));
        pairs.asked(pair());
        assert!(pairs.answered(&pair(), SECOND, Says::Opened, Met::Unclaimed));
    }

    /// An answer that cannot be read is given back though its caller waited,
    /// unless someone was told they hold the pair.
    #[test]
    fn an_unreadable_answer_is_given_back_unless_the_pair_is_held() {
        let mut pairs = asked(1);
        assert!(pairs.answered(&pair(), FIRST, Says::Unreadable, Met::Claimed));

        let mut pairs = asked(1);
        assert!(!pairs.answered(&pair(), FIRST, Says::Opened, Met::Claimed));
        pairs.asked(pair());
        assert!(!pairs.answered(&pair(), SECOND, Says::Unreadable, Met::Claimed));
    }

    /// What becomes of the answer that tells a caller the pair is held.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Caller {
        Keeps,
        /// Gone before the answer came.
        Gone,
        /// Handed the answer, and dropped it unread.
        DropsIt,
    }

    /// How a request is answered.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Answered {
        LetGo,
        NotHeld,
        UnsubscribeTimedOut,
        UnsubscribeRefused,
        UnsubscribeUnreadable,
        Opened(Caller),
        AlreadySo(Caller),
        Differs,
        SubscribeRefused,
        SubscribeUnreadable,
    }

    const ANSWERS: [Answered; 14] = [
        Answered::LetGo,
        Answered::NotHeld,
        Answered::UnsubscribeTimedOut,
        Answered::UnsubscribeRefused,
        Answered::UnsubscribeUnreadable,
        Answered::Opened(Caller::Keeps),
        Answered::Opened(Caller::Gone),
        Answered::Opened(Caller::DropsIt),
        Answered::AlreadySo(Caller::Keeps),
        Answered::AlreadySo(Caller::Gone),
        Answered::AlreadySo(Caller::DropsIt),
        Answered::Differs,
        Answered::SubscribeRefused,
        Answered::SubscribeUnreadable,
    ];

    impl Answered {
        /// What becomes of the answer, if it tells a caller the pair is held.
        fn told(self) -> Option<Caller> {
            match self {
                Self::Opened(caller) | Self::AlreadySo(caller) => Some(caller),
                _ => None,
            }
        }

        /// The pair as request `id`, answered so, may leave it in the daemon,
        /// having found it as `held`: by which subscribe it is open, if it is.
        /// Empty if a pair found so gets no such answer.
        fn may_leave(self, id: RequestId, held: Option<RequestId>) -> Vec<Option<RequestId>> {
            match (self, held) {
                (Self::Opened(_), None) => vec![Some(id)],
                (Self::SubscribeUnreadable, None) => vec![None, Some(id)],
                (Self::LetGo, Some(_)) | (Self::NotHeld, None) => vec![None],
                (Self::UnsubscribeTimedOut | Self::UnsubscribeUnreadable, _) => vec![None, held],
                (Self::AlreadySo(_) | Self::Differs | Self::SubscribeUnreadable, Some(_))
                | (Self::UnsubscribeRefused | Self::SubscribeRefused, _) => vec![held],
                (Self::Opened(_) | Self::NotHeld, Some(_))
                | (Self::AlreadySo(_) | Self::Differs | Self::LetGo, None) => vec![],
            }
        }

        /// Tell `pairs` that request `id` of `pair` was answered so. Whether to
        /// unsubscribe the pair.
        fn tell(self, pairs: &mut Pairs, pair: &Pair, id: RequestId) -> bool {
            let says = match self {
                Self::LetGo | Self::NotHeld => return pairs.let_go(pair, id),
                Self::UnsubscribeTimedOut | Self::UnsubscribeUnreadable => {
                    return pairs.not_let_go(pair, id, true);
                }
                Self::UnsubscribeRefused => return pairs.not_let_go(pair, id, false),
                Self::Opened(_) => Says::of(&Reply::ok()),
                Self::AlreadySo(_) => refused(Code::DuplicateSubscription, Verdict::AlreadySo),
                Self::Differs => refused(Code::SubscriptionDiffers, Verdict::Refused),
                Self::SubscribeRefused => refused(Code::Provider, Verdict::Later),
                Self::SubscribeUnreadable => Says::Unreadable,
            };
            let met = if self.told() == Some(Caller::Gone) {
                Met::Unclaimed
            } else {
                Met::Claimed
            };
            pairs.answered(pair, id, says, met)
        }
    }

    /// By which subscribe the pair may be open in the daemon, `None` if it may
    /// not be.
    type MayBe = BTreeSet<Option<RequestId>>;

    /// Whether the daemon may hold the pair with none of the callers of the
    /// subscribes `told` holding it. One told of an earlier opening holds
    /// nothing of a later one.
    fn may_be_held_for_nobody(may_be: &MayBe, told: &BTreeSet<RequestId>) -> bool {
        may_be.iter().flatten().any(|open| told.last() < Some(open))
    }

    /// Every order of `0..count`.
    fn orders(count: usize) -> Vec<Vec<usize>> {
        let Some(last) = count.checked_sub(1) else {
            return vec![vec![]];
        };
        let within = |order: Vec<usize>| {
            (0..count).map(move |at| {
                let mut order = order.clone();
                order.insert(at, last);
                order
            })
        };
        orders(last).into_iter().flat_map(within).collect()
    }

    /// Have `requests` answered in `order`, each sent just before the first
    /// answer to it or to a later one, or all of them `at_once`, and check what
    /// each answer has the client do. The first `n` of them leave the pair as
    /// `may_be[n]`.
    fn check(requests: &[Answered], may_be: &[MayBe], order: &[usize], at_once: bool) {
        let pair = pair();
        let mut pairs = Pairs::default();
        let mut told = BTreeSet::new();
        let mut sent = 0;
        for (answers, &next) in (1..).zip(order) {
            let wanted = if at_once { requests.len() } else { next + 1 };
            for _ in sent..wanted {
                pairs.asked(pair.clone());
            }
            sent = sent.max(wanted);
            let id = RequestId::new(next as u64 + 1);
            let gives_back = requests[next].tell(&mut pairs, &pair, id);
            if matches!(requests[next].told(), Some(Caller::Keeps | Caller::DropsIt)) {
                told.insert(id);
            }
            let all_answered = answers == sent;
            assert_eq!(
                gives_back,
                all_answered && may_be_held_for_nobody(&may_be[sent], &told),
                "{requests:?} answered in {order:?}, sent at once: {at_once}, at {id:?}"
            );
            if gives_back {
                return; // the pair is let go, and what follows starts afresh
            }
        }
        for (id, answered) in (1..).map(RequestId::new).zip(requests) {
            if answered.told() == Some(Caller::DropsIt) {
                told.remove(&id);
                let gives_back = pairs.unread(&pair, id);
                assert_eq!(
                    gives_back,
                    may_be_held_for_nobody(&may_be[sent], &told),
                    "{requests:?} answered in {order:?}, {id:?} dropped unread"
                );
                if gives_back {
                    return;
                }
            }
        }
    }

    /// Check every sequence that starts with `requests` and goes on to as many
    /// as `orders` has orders for. Yields how many that is.
    fn check_from(
        requests: &mut Vec<Answered>,
        may_be: &mut Vec<MayBe>,
        orders: &[Vec<Vec<usize>>],
    ) -> usize {
        let count = requests.len();
        for order in &orders[count] {
            for at_once in [false, true] {
                check(requests, may_be, order, at_once);
            }
        }
        let mut checked = 1;
        if count + 1 < orders.len() {
            let id = RequestId::new(count as u64 + 1);
            for next in ANSWERS {
                let found = may_be[count].iter();
                let left: MayBe = found.flat_map(|open| next.may_leave(id, *open)).collect();
                // Empty if no daemon answers so.
                if !left.is_empty() {
                    requests.push(next);
                    may_be.push(left);
                    checked += check_from(requests, may_be, orders);
                    requests.pop();
                    may_be.pop();
                }
            }
        }
        checked
    }

    /// Up to four requests of one pair, each subscribe another caller's,
    /// answered in every way a daemon may and in every order: the pair is given
    /// back exactly when the daemon may hold it for none of the callers told
    /// that they hold it.
    #[test]
    fn a_pair_is_given_back_exactly_when_it_may_be_held_for_nobody() {
        let orders: Vec<_> = (0..=4).map(orders).collect();
        let mut may_be = vec![BTreeSet::from([None])];
        let checked = check_from(&mut Vec::new(), &mut may_be, &orders);
        assert!(checked > 10_000, "{checked} sequences");
    }
}
