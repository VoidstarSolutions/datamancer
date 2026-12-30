//! A feed's wanted set: which pair is sent which request next.
//!
//! [`Wanted`] holds the spec wanted for each pair and what stands between it
//! and the daemon holding that spec on the current link. Each thing that
//! happens (a consumer's call, the answer to a request, an `Ended` from the
//! daemon, a provider's change of state, a link's start and end, the passing
//! of time) is one call, and what the call returns is what the feed's task
//! then does, as [`Effect`]s.
//!
//! The rules it keeps:
//!
//! - A pair leaves the set only when it is unsubscribed.
//! - At most one request per pair is in flight. A spec that takes the place
//!   of one the daemon holds, or may hold, is an unsubscribe and then a
//!   subscribe.
//! - What an answer to a subscribe does is set by its [`Verdict`]:
//!   `AlreadySo` is success, told apart as [`Effect::AlreadyHeld`]: no new
//!   subscription was opened; `Relink` asks for a new link; `Later` is asked
//!   again on the backoff while the spec is wanted; `Refused` is asked again
//!   on the next link, when the spec is subscribed again, and after the
//!   pair's provider changes state.
//! - A `Refused` pair takes a step of its backoff like any retry, and the
//!   ask its provider's change of state brings is sent no sooner than that
//!   step after the refusal. A change seen during the wait is kept, and
//!   brings one ask when the wait is over; with no change seen, no time
//!   brings one. The provider of a pair with nothing else asked of it
//!   changes state as the pair's own open starts and is refused, so a pair
//!   refused for good is asked at most once per step.
//! - The answer told for a spec is `Ok` exactly when the daemon holds the
//!   pair: [`Held::Opened`] for an accepted subscribe, [`Held::Already`] for
//!   `AlreadySo`, and `Err` for `Later` and `Refused` alone. `AlreadySo` for
//!   a spec whose told answer is `Ok` answers an ask the set made again of
//!   its own accord, and leaves that answer as it is.
//! - A subscribe left without an answer (timed out, or failed in transport)
//!   is asked again as `Later` is, and is taken to be one the daemon may have
//!   carried out. The daemon may hold the pair from then until an answer
//!   says what it holds: a refusal other than `AlreadySo` does not.
//! - While the daemon may hold a pair, a `Later` refusal of its wanted spec
//!   is no answer either: nothing is told, and the spec is asked again on
//!   the backoff. `Err` is told for `Later` only when the daemon is known
//!   not to hold the pair.
//! - While the daemon may hold a pair, a `Refused` refusal of its wanted
//!   spec is not told at once either: the set first unsubscribes the pair,
//!   whose answer says the daemon held it and let it go, or did not hold it.
//!   Then the refusal is told, and the pair waits as any `Refused` pair
//!   does. A spec that takes the wanted one's place meanwhile, or an
//!   unsubscribe, leaves the refusal told to nobody.
//! - An `Ended` read for a pair the daemon holds is subscribed again on the
//!   backoff, whichever subscription of the pair it closed: the stream does
//!   not say, so the `Ended` of one the set unsubscribed is asked about too.
//!   The daemon may then still hold the pair, and answers `AlreadySo`. One
//!   read while a request of the pair is in flight or waited for does
//!   nothing here: that request is the ask.
//!
//! The set is pure: it holds no channel and waits for nothing, and its only
//! clock is the `now` it is given.

use std::collections::BTreeMap;
use std::mem;
use std::time::Instant;

use datamancer_core::{ProviderId, Subscribed, SubscriptionRef};

use super::policy::{Backoff, FeedPolicy, after};
use super::{Held, NoAnswer};
use crate::codes::{Refusal, Verdict};
use crate::spec::{SubscriptionSpec, UnsubscribeSpec};

/// A request to send on the current link.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Request {
    /// Subscribe the spec.
    Subscribe(SubscriptionSpec),
    /// Unsubscribe the pair.
    Unsubscribe(UnsubscribeSpec),
}

impl Request {
    /// The pair the request is for.
    pub(super) fn pair(&self) -> SubscriptionRef {
        match self {
            Self::Subscribe(spec) => pair_of(spec),
            Self::Unsubscribe(spec) => SubscriptionRef {
                instrument: spec.instrument.clone(),
                kind: spec.kind,
            },
        }
    }
}

/// The pair `spec` is for.
pub(super) fn pair_of(spec: &SubscriptionSpec) -> SubscriptionRef {
    SubscriptionRef {
        instrument: spec.instrument.clone(),
        kind: spec.kind,
    }
}

/// How a pair's request in flight came out.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Outcome {
    /// The subscribe was accepted.
    Accepted(Subscribed),
    /// The unsubscribe was carried out.
    Unsubscribed,
    /// The daemon refused the request.
    Refused(Refusal),
    /// The request's own time limit passed with no answer.
    TimedOut,
    /// The request failed in transport.
    Failed,
}

/// What the feed's task does after a call on the [`Wanted`] set.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Effect {
    /// Send the request on the current link, and report its outcome with
    /// [`Wanted::answered`].
    Send(Request),
    /// Tell the consumer the daemon's answer for the pair's current spec: it
    /// differs from the last told for that spec.
    Answer {
        /// The pair answered for.
        pair: SubscriptionRef,
        /// The daemon's answer: `Ok` when the daemon holds the pair, and a
        /// refusal whose verdict is `Later` or `Refused` when it does not.
        answer: Result<Held, Refusal>,
    },
    /// The pair's current spec has no answer: an answer told for the spec it
    /// took the place of, and not yet read by the consumer, is not for it.
    Unanswer(SubscriptionRef),
    /// Resolve one subscribe call.
    Resolve {
        /// The call, as [`Wanted::subscribe`] was given it.
        waiter: u64,
        /// What it resolves with.
        with: Result<Held, NoAnswer>,
    },
    /// A subscribe of the pair's spec is sent on the current link, by the
    /// [`Send`](Self::Send) that follows, and has no answer yet.
    Unanswered(SubscriptionRef),
    /// The pair's subscribe is accepted on the current link.
    Accepted(SubscriptionRef),
    /// The pair's subscribe was answered `AlreadySo` on the current link:
    /// the session holds the pair as it did before the ask.
    AlreadyHeld(SubscriptionRef),
    /// The pair's subscribe was refused on the current link.
    NotAccepted(SubscriptionRef),
    /// The set holds nothing more of the pair on the current link: it is not
    /// wanted, no request of it is in flight or waited for, and the daemon
    /// does not hold it.
    LetGo(SubscriptionRef),
    /// End the current link and connect again. The set already holds the
    /// link to be down.
    ///
    /// A daemon that answers every link so must not be connected to in a
    /// loop with no wait: before it connects after a link it ended for this,
    /// the task waits the next step of the link's backoff, and that schedule
    /// starts over only when a link that came up ends for another reason.
    Relink,
    /// Call [`Wanted::tick`] at this time, or after it.
    WakeAt(Instant),
}

/// What a pair's backoff waits to send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Retry {
    /// The wanted spec's subscribe.
    Subscribe,
    /// The pair's unsubscribe.
    Unsubscribe,
}

/// Where a pair stands on the current link.
#[derive(Debug, Clone, PartialEq)]
enum State {
    /// Nothing is held, in flight or waited for.
    Idle,
    /// A subscribe of this spec is in flight.
    Subscribing(SubscriptionSpec),
    /// The daemon holds the pair with this spec, or with one that is not
    /// known (`None`).
    Held(Option<SubscriptionSpec>),
    /// A retry waits for its time.
    BackingOff {
        /// When the retry is due.
        until: Instant,
        /// What is sent then.
        retry: Retry,
    },
    /// The wanted spec was refused in a way time alone does not change.
    Refused {
        /// The earliest time the pair's provider changing state has the
        /// spec asked again: the pair's backoff step after the refusal.
        not_before: Instant,
        /// Whether the provider changed state since the refusal, so that
        /// the spec is asked again at `not_before`.
        changed: bool,
    },
    /// An unsubscribe is in flight.
    Unsubscribing,
}

/// One pair of the set.
#[derive(Debug)]
struct Pair {
    /// The wanted spec; `None` for an unsubscribed pair the daemon may still
    /// hold.
    want: Option<SubscriptionSpec>,
    /// The subscribe calls for `want` that have no answer yet, less those
    /// [`Wanted::retain_waiters`] let go.
    waiters: Vec<u64>,
    /// The last answer told for `want`.
    told: Option<Result<Held, Refusal>>,
    state: State,
    /// Whether the daemon may hold the pair on the current link with a spec
    /// that `state` does not say: a subscribe was left without an answer, or
    /// an `Ended` was read that may have closed an earlier subscription. It
    /// stands until an answer says what the daemon holds.
    may_hold: bool,
    /// A `Refused` refusal of `want` that is not told yet: the daemon may
    /// hold the pair, and the unsubscribe that settles whether it does is
    /// in flight or waited for.
    settling: Option<Refusal>,
    backoff: Backoff,
}

impl Pair {
    /// Whether `spec` is the wanted spec.
    fn wants(&self, spec: &SubscriptionSpec) -> bool {
        self.want.as_ref() == Some(spec)
    }

    /// Resolve every waiting call as withdrawn.
    fn withdraw(&mut self, effects: &mut Vec<Effect>) {
        effects.extend(self.waiters.drain(..).map(|waiter| Effect::Resolve {
            waiter,
            with: Err(NoAnswer::Withdrawn),
        }));
    }

    /// The daemon's answer for the wanted spec: told when it differs from
    /// the last, and what every waiting call resolves with.
    ///
    /// A spec told an `Ok` answer keeps it when the daemon then answers that
    /// its session held the pair: that answers an ask the set made again of
    /// its own accord, and what the consumer was told the subscribe opened
    /// stands.
    fn tell(
        &mut self,
        pair: &SubscriptionRef,
        answer: Result<Held, Refusal>,
        effects: &mut Vec<Effect>,
    ) {
        let answer = &match (&self.told, answer) {
            (Some(told @ Ok(_)), Ok(Held::Already)) => told.clone(),
            (_, answer) => answer,
        };
        if self.told.as_ref() != Some(answer) {
            self.told = Some(answer.clone());
            effects.push(Effect::Answer {
                pair: pair.clone(),
                answer: answer.clone(),
            });
        }
        effects.extend(self.waiters.drain(..).map(|waiter| Effect::Resolve {
            waiter,
            with: answer.clone().map_err(NoAnswer::Refused),
        }));
    }

    /// Wait the next step of the pair's backoff, then `retry`.
    fn back_off(&mut self, now: Instant, retry: Retry, effects: &mut Vec<Effect>) {
        let until = after(now, self.backoff.next());
        self.state = State::BackingOff { until, retry };
        effects.push(Effect::WakeAt(until));
    }

    /// When the pair's wait is over and what is sent then, for a pair that
    /// waits for a time: a retry on its backoff, or the ask of a refused
    /// pair whose provider changed state during its wait.
    fn waits_until(&self) -> Option<(Instant, Retry)> {
        match self.state {
            State::BackingOff { until, retry } => Some((until, retry)),
            State::Refused {
                not_before,
                changed: true,
            } => Some((not_before, Retry::Subscribe)),
            _ => None,
        }
    }

    /// A consumer's call changed, or asked again for, what is wanted: leave
    /// a state that only waits. `same` says the wanted spec is the one the
    /// wait was for.
    fn stop_waiting(&mut self, same: bool) {
        let waits = matches!(
            self.state,
            State::Refused { .. }
                | State::BackingOff {
                    retry: Retry::Subscribe,
                    ..
                }
        );
        if waits {
            self.state = self.let_go_first(same);
        }
    }

    /// Where a pair with nothing in flight stands before its next request:
    /// held with a spec not known when the daemon may hold it and the next
    /// request is not a subscribe of the `same` spec, so that an unsubscribe
    /// goes first.
    fn let_go_first(&self, same: bool) -> State {
        if self.may_hold && !same {
            State::Held(None)
        } else {
            State::Idle
        }
    }

    /// The subscribe of `sent` came out as `outcome`. The pair is left
    /// [`State::Idle`] where nothing else is set.
    fn subscribe_answered(
        &mut self,
        pair: &SubscriptionRef,
        sent: SubscriptionSpec,
        outcome: Outcome,
        now: Instant,
        effects: &mut Vec<Effect>,
    ) {
        let wanted = self.wants(&sent);
        let answer = match outcome {
            Outcome::Accepted(subscribed) => Ok(Held::Opened(subscribed)),
            Outcome::Refused(refusal) if refusal.verdict == Verdict::AlreadySo => Ok(Held::Already),
            Outcome::Refused(refusal) => Err(refusal),
            Outcome::TimedOut | Outcome::Failed | Outcome::Unsubscribed => {
                self.may_hold = true;
                if wanted {
                    self.back_off(now, Retry::Subscribe, effects);
                } else {
                    self.state = State::Held(None);
                }
                return;
            }
        };
        let verdict = answer.as_ref().err().map(|refusal| refusal.verdict);
        if verdict == Some(Verdict::Relink) {
            effects.push(Effect::Relink);
            return;
        }
        if wanted && self.may_hold && verdict == Some(Verdict::Later) {
            // No answer: `Later` says nothing of what the daemon holds, and
            // it may hold the pair with this spec.
            self.back_off(now, Retry::Subscribe, effects);
            return;
        }
        if wanted && self.may_hold && verdict == Some(Verdict::Refused) {
            // Not told yet: the daemon may hold the pair, and an unsubscribe
            // settles that first.
            self.settling = answer.err();
            self.state = State::Held(None);
            return;
        }
        let held = answer.is_ok();
        if held {
            self.may_hold = false;
            self.state = State::Held(wanted.then_some(sent));
        }
        if !wanted {
            if !held {
                self.state = self.let_go_first(false);
            }
            return;
        }
        if held {
            self.backoff.reset();
            effects.push(match answer {
                Ok(Held::Already) => Effect::AlreadyHeld(pair.clone()),
                _ => Effect::Accepted(pair.clone()),
            });
        } else {
            effects.push(Effect::NotAccepted(pair.clone()));
        }
        self.tell(pair, answer, effects);
        match verdict {
            Some(Verdict::Later) => self.back_off(now, Retry::Subscribe, effects),
            Some(Verdict::Refused) => self.wait_refused(now),
            _ => {}
        }
    }

    /// The wanted spec is refused in a way time alone does not change: take
    /// the step of the pair's backoff that its provider's changes wait out.
    fn wait_refused(&mut self, now: Instant) {
        let not_before = after(now, self.backoff.next());
        let changed = false;
        self.state = State::Refused {
            not_before,
            changed,
        };
    }

    /// The unsubscribe came out as `outcome`. The pair is left
    /// [`State::Idle`] where the daemon has let it go, and refused where the
    /// unsubscribe settled what a `Refused` refusal of the wanted spec left
    /// open: that refusal is told.
    fn unsubscribe_answered(
        &mut self,
        pair: &SubscriptionRef,
        outcome: Outcome,
        now: Instant,
        effects: &mut Vec<Effect>,
    ) {
        let verdict = match outcome {
            Outcome::Accepted(_) | Outcome::Unsubscribed => Verdict::AlreadySo,
            Outcome::Refused(refusal) => refusal.verdict,
            Outcome::TimedOut | Outcome::Failed => Verdict::Later,
        };
        match verdict {
            Verdict::AlreadySo | Verdict::Refused => self.may_hold = false,
            Verdict::Relink => effects.push(Effect::Relink),
            Verdict::Later => self.back_off(now, Retry::Unsubscribe, effects),
        }
        if self.may_hold {
            return;
        }
        if let Some(refusal) = self.settling.take() {
            effects.push(Effect::NotAccepted(pair.clone()));
            self.tell(pair, Err(refusal), effects);
            self.wait_refused(now);
        }
    }
}

/// The wanted set: each wanted pair's spec, and the request each pair is
/// sent next.
#[derive(Debug)]
pub(super) struct Wanted {
    /// The schedule a pair starts with.
    backoff: Backoff,
    link_up: bool,
    closed: bool,
    pairs: BTreeMap<SubscriptionRef, Pair>,
}

impl Wanted {
    /// An empty set with no link.
    ///
    /// # Arguments
    ///
    /// * `policy` - where each pair's backoff is read from.
    pub(super) fn new(policy: &FeedPolicy) -> Self {
        Self {
            backoff: Backoff::new(policy),
            link_up: false,
            closed: false,
            pairs: BTreeMap::new(),
        }
    }

    /// Want `spec` for its pair, in place of any other, whose answer stops
    /// being the pair's.
    ///
    /// `waiter` names the call: it is resolved once, with the daemon's first
    /// answer for the spec, at once when the daemon holds the spec, or as
    /// withdrawn when the spec stops being wanted first or the set is
    /// closed. A spec that was refused, or waits on its backoff, is asked
    /// again at once.
    pub(super) fn subscribe(&mut self, spec: SubscriptionSpec, waiter: u64) -> Vec<Effect> {
        let mut effects = Vec::new();
        if self.closed {
            effects.push(Effect::Resolve {
                waiter,
                with: Err(NoAnswer::Withdrawn),
            });
            return effects;
        }
        let pair = pair_of(&spec);
        let held = self.pairs.entry(pair.clone()).or_insert_with(|| Pair {
            want: None,
            waiters: Vec::new(),
            told: None,
            state: State::Idle,
            may_hold: false,
            settling: None,
            backoff: self.backoff.clone(),
        });
        let same = held.wants(&spec);
        if let (true, State::Held(Some(_)), Some(answer)) = (same, &held.state, &held.told) {
            effects.push(Effect::Resolve {
                waiter,
                with: answer.clone().map_err(NoAnswer::Refused),
            });
            return effects;
        }
        if !same {
            held.withdraw(&mut effects);
            if held.told.take().is_some() {
                effects.push(Effect::Unanswer(pair.clone()));
            }
            held.settling = None;
            held.want = Some(spec);
        }
        held.waiters.push(waiter);
        held.stop_waiting(same);
        self.advance(&pair, &mut effects);
        effects
    }

    /// Keep, of the calls that wait for `pair`'s answer, those `waited` says
    /// somebody still waits for. A call nobody waits for is let go and never
    /// resolved. What is wanted, and what is sent for it, is left as it is.
    pub(super) fn retain_waiters(
        &mut self,
        pair: &SubscriptionRef,
        mut waited: impl FnMut(u64) -> bool,
    ) {
        if let Some(held) = self.pairs.get_mut(pair) {
            held.waiters.retain(|waiter| waited(*waiter));
        }
    }

    /// Stop wanting `pair`. Its waiting calls resolve as withdrawn, and it is
    /// unsubscribed if the daemon holds it or may: after the answer to a
    /// subscribe in flight, when there is one.
    pub(super) fn unsubscribe(&mut self, pair: &SubscriptionRef) -> Vec<Effect> {
        let mut effects = Vec::new();
        if let Some(held) = self.pairs.get_mut(pair) {
            held.withdraw(&mut effects);
            held.told = None;
            held.settling = None;
            held.want = None;
            held.stop_waiting(false);
            self.advance(pair, &mut effects);
        }
        effects
    }

    /// The request `pair` has in flight on the current link came out as
    /// `outcome`. Nothing for a pair with none in flight, which is how the
    /// outcome of a request sent on an earlier link reads.
    pub(super) fn answered(
        &mut self,
        pair: &SubscriptionRef,
        outcome: Outcome,
        now: Instant,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();
        let Some(held) = self.pairs.get_mut(pair) else {
            return effects;
        };
        match mem::replace(&mut held.state, State::Idle) {
            State::Subscribing(sent) => {
                held.subscribe_answered(pair, sent, outcome, now, &mut effects);
            }
            State::Unsubscribing => {
                held.unsubscribe_answered(pair, outcome, now, &mut effects);
            }
            other => {
                held.state = other;
                return effects;
            }
        }
        if effects.contains(&Effect::Relink) {
            self.link_down();
        } else {
            self.advance(pair, &mut effects);
        }
        effects
    }

    /// An `Ended` was read for `pair`. A pair the daemon held is subscribed
    /// again on the backoff; in any other state nothing is done.
    ///
    /// The `Ended` may have closed an earlier subscription of the pair, so
    /// the daemon may still hold it: a spec that takes the wanted one's
    /// place during the wait is an unsubscribe and then a subscribe.
    pub(super) fn ended_by_daemon(&mut self, pair: &SubscriptionRef, now: Instant) -> Vec<Effect> {
        let mut effects = Vec::new();
        if let Some(held) = self.pairs.get_mut(pair)
            && matches!(held.state, State::Held(Some(_)))
        {
            held.may_hold = true;
            held.back_off(now, Retry::Subscribe, &mut effects);
        }
        effects
    }

    /// `provider` changed state in health: each of its refused pairs is
    /// asked again, at once when the pair's backoff step since its refusal
    /// has passed at `now`, and otherwise when it has.
    pub(super) fn provider_changed(&mut self, provider: &ProviderId, now: Instant) -> Vec<Effect> {
        let mut effects = Vec::new();
        for pair in self.pairs_where(|pair, held| {
            matches!(held.state, State::Refused { .. }) && pair.instrument.provider() == provider
        }) {
            let Some(held) = self.pairs.get_mut(&pair) else {
                continue;
            };
            match &mut held.state {
                State::Refused {
                    not_before,
                    changed,
                } if *not_before > now => {
                    *changed = true;
                    effects.push(Effect::WakeAt(*not_before));
                }
                _ => {
                    held.state = State::Idle;
                    self.advance(&pair, &mut effects);
                }
            }
        }
        effects
    }

    /// A new link is up, holding nothing: every wanted pair is subscribed.
    pub(super) fn link_up(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();
        self.link_down();
        self.link_up = !self.closed;
        for pair in self.pairs_where(|_, _| true) {
            self.advance(&pair, &mut effects);
        }
        effects
    }

    /// The link has ended, and with it what the daemon held and every
    /// request in flight. Waiting calls go on waiting.
    pub(super) fn link_down(&mut self) {
        self.link_up = false;
        self.pairs.retain(|_, held| held.want.is_some());
        for held in self.pairs.values_mut() {
            held.state = State::Idle;
            held.may_hold = false;
            held.settling = None;
        }
    }

    /// Send each retry that is due at `now`, the ask of a refused pair whose
    /// provider changed state during its wait included. The last effect
    /// names the earliest retry still waited for, when there is one.
    pub(super) fn tick(&mut self, now: Instant) -> Vec<Effect> {
        let mut effects = Vec::new();
        let due = self
            .pairs
            .iter()
            .filter_map(|(pair, held)| match held.waits_until() {
                Some((until, retry)) if until <= now => Some((pair.clone(), retry)),
                _ => None,
            });
        for (pair, retry) in due.collect::<Vec<_>>() {
            let after = match retry {
                Retry::Subscribe => State::Idle,
                Retry::Unsubscribe => State::Held(None),
            };
            self.set(&pair, after);
            self.advance(&pair, &mut effects);
        }
        let waited = self.pairs.values().filter_map(Pair::waits_until);
        effects.extend(waited.map(|(until, _)| until).min().map(Effect::WakeAt));
        effects
    }

    /// Close the set for good: every waiting call resolves as withdrawn, no
    /// pair is wanted, and a later subscribe resolves as withdrawn at once.
    pub(super) fn close(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();
        for held in self.pairs.values_mut() {
            held.withdraw(&mut effects);
        }
        self.pairs.clear();
        self.link_up = false;
        self.closed = true;
        effects
    }

    /// The pairs `pick` chooses, in order.
    fn pairs_where(&self, pick: impl Fn(&SubscriptionRef, &Pair) -> bool) -> Vec<SubscriptionRef> {
        let picked = self.pairs.iter().filter(|(pair, held)| pick(pair, held));
        picked.map(|(pair, _)| pair.clone()).collect()
    }

    /// Put `pair` in `state`.
    fn set(&mut self, pair: &SubscriptionRef, state: State) {
        if let Some(held) = self.pairs.get_mut(pair) {
            held.state = state;
        }
    }

    /// Move `pair` towards the daemon holding what is wanted: send the one
    /// request that is next, if the link is up and none is in flight or
    /// waited for, and forget a pair that is neither wanted nor held.
    fn advance(&mut self, pair: &SubscriptionRef, effects: &mut Vec<Effect>) {
        let Some(held) = self.pairs.get_mut(pair) else {
            return;
        };
        let nothing_held = !self.link_up || held.state == State::Idle;
        if held.want.is_none() && nothing_held {
            self.pairs.remove(pair);
            effects.push(Effect::LetGo(pair.clone()));
            return;
        }
        if !self.link_up {
            return;
        }
        let request = match (&held.state, &held.want) {
            (State::Idle, Some(spec)) => {
                held.state = State::Subscribing(spec.clone());
                effects.push(Effect::Unanswered(pair.clone()));
                Request::Subscribe(spec.clone())
            }
            (State::Held(spec), want) if spec.is_none() || spec != want => {
                held.state = State::Unsubscribing;
                Request::Unsubscribe(UnsubscribeSpec::new(pair.instrument.clone(), pair.kind))
            }
            _ => return,
        };
        effects.push(Effect::Send(request));
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::time::{Duration, Instant};

    use datamancer_core::{EventKind, ProviderId, SubscriptionRef};

    use super::{Effect, Outcome, Request, Wanted, pair_of};
    use crate::codes::{Refusal, Verdict};
    use crate::feed::fake::{backfill, held_opened, instrument, opened, pair, refusal, spec};
    use crate::feed::{FeedPolicy, Held, NoAnswer};
    use crate::spec::{SubscriptionSpec, UnsubscribeSpec};

    const fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    /// How many walks [`random_walks_keep_the_sets_rules`] makes.
    const WALKS: u64 = 60_000;

    /// The provider of the tests' pairs.
    fn alpaca() -> ProviderId {
        ProviderId::from_static("alpaca")
    }

    /// What sending a subscribe of `spec` does.
    fn subscribe(spec: SubscriptionSpec) -> Vec<Effect> {
        vec![
            Effect::Unanswered(pair_of(&spec)),
            Effect::Send(Request::Subscribe(spec)),
        ]
    }

    /// What sending an unsubscribe of pair `symbol` does.
    fn unsubscribe(symbol: &'static str) -> Vec<Effect> {
        let spec = UnsubscribeSpec::new(instrument(symbol), EventKind::Trade);
        vec![Effect::Send(Request::Unsubscribe(spec))]
    }

    /// What another spec for pair `symbol` does when the daemon holds the
    /// pair's spec and has answered it.
    fn replace(symbol: &'static str) -> Vec<Effect> {
        [vec![Effect::Unanswer(pair(symbol))], unsubscribe(symbol)].concat()
    }

    /// What forgetting pair `symbol` does: it is not wanted, and the daemon
    /// does not hold it.
    fn let_go(symbol: &'static str) -> Vec<Effect> {
        vec![Effect::LetGo(pair(symbol))]
    }

    fn answer(symbol: &'static str, answer: Result<Held, Refusal>) -> Effect {
        Effect::Answer {
            pair: pair(symbol),
            answer,
        }
    }

    fn resolve(waiter: u64, with: Result<Held, NoAnswer>) -> Effect {
        Effect::Resolve { waiter, with }
    }

    fn withdrawn(waiter: u64) -> Effect {
        resolve(waiter, Err(NoAnswer::Withdrawn))
    }

    /// Everything a first refusal of pair `A`'s spec does, for waiter 1.
    fn refused(refusal: &Refusal) -> Vec<Effect> {
        vec![
            Effect::NotAccepted(pair("A")),
            answer("A", Err(refusal.clone())),
            resolve(1, Err(NoAnswer::Refused(refusal.clone()))),
        ]
    }

    /// Everything a first acceptance of pair `A`'s spec does, for `waiter`.
    fn accepted(waiter: u64) -> Vec<Effect> {
        vec![
            Effect::Accepted(pair("A")),
            answer("A", Ok(held_opened())),
            resolve(waiter, Ok(held_opened())),
        ]
    }

    /// A wanted set on an up link.
    fn linked() -> (Wanted, Instant) {
        let mut wanted = Wanted::new(&FeedPolicy::default());
        assert_eq!(wanted.link_up(), []);
        (wanted, Instant::now())
    }

    /// A wanted set on an up link whose pair `A` was asked for by waiter 1
    /// and is in flight.
    fn asked() -> (Wanted, Instant) {
        let (mut wanted, now) = linked();
        assert_eq!(wanted.subscribe(spec("A"), 1), subscribe(spec("A")));
        (wanted, now)
    }

    /// A wanted set on an up link whose pair `A` is held.
    fn held() -> (Wanted, Instant) {
        let (mut wanted, now) = asked();
        let effects = wanted.answered(&pair("A"), Outcome::Accepted(opened()), now);
        assert_eq!(effects, accepted(1));
        (wanted, now)
    }

    #[test]
    fn a_subscribe_before_any_link_is_sent_when_one_comes_up() {
        let mut wanted = Wanted::new(&FeedPolicy::default());
        assert_eq!(wanted.subscribe(spec("B"), 1), []);
        assert_eq!(wanted.subscribe(spec("A"), 2), []);
        assert_eq!(wanted.tick(Instant::now()), []);
        assert_eq!(
            wanted.link_up(),
            [subscribe(spec("A")), subscribe(spec("B"))].concat()
        );
        assert_eq!(
            wanted.link_up(),
            [subscribe(spec("A")), subscribe(spec("B"))].concat()
        );
    }

    #[test]
    fn each_subscribe_sent_is_told_as_unanswered_first() {
        let unanswered = |effects: &[Effect]| {
            let [
                Effect::Unanswered(told),
                Effect::Send(Request::Subscribe(sent)),
            ] = effects
            else {
                panic!("not an unanswered pair and its subscribe: {effects:?}");
            };
            assert_eq!((&told.instrument, told.kind), (&sent.instrument, sent.kind));
        };
        let later = Outcome::Refused(refusal(Verdict::Later));
        let no = Outcome::Refused(refusal(Verdict::Refused));

        let (mut wanted, now) = linked();
        unanswered(&wanted.subscribe(spec("A"), 1));
        wanted.answered(&pair("A"), later, now);
        unanswered(&wanted.tick(now + ms(500)));
        wanted.answered(&pair("A"), Outcome::Accepted(opened()), now);
        wanted.ended_by_daemon(&pair("A"), now);
        unanswered(&wanted.tick(now + ms(500)));
        wanted.answered(&pair("A"), no, now);
        wanted.answered(&pair("A"), Outcome::Unsubscribed, now);
        unanswered(&wanted.provider_changed(&alpaca(), now + ms(60_000)));
        wanted.link_down();
        unanswered(&wanted.link_up());

        wanted.answered(&pair("A"), Outcome::Accepted(opened()), now);
        assert_eq!(wanted.subscribe(backfill("A"), 2), replace("A"));
        unanswered(&wanted.answered(&pair("A"), Outcome::Unsubscribed, now));
    }

    #[test]
    fn one_request_per_pair_is_in_flight() {
        let (mut wanted, now) = asked();
        assert_eq!(
            wanted.subscribe(spec("A"), 2),
            [],
            "the same spec waits too"
        );
        assert_eq!(
            wanted.subscribe(backfill("A"), 3),
            [withdrawn(1), withdrawn(2)]
        );
        assert_eq!(wanted.unsubscribe(&pair("A")), [withdrawn(3)]);
        assert_eq!(wanted.subscribe(spec("A"), 4), []);
        assert_eq!(wanted.tick(now + ms(60_000)), []);
        assert_eq!(wanted.provider_changed(&alpaca(), now + ms(60_000)), []);

        assert_eq!(wanted.subscribe(spec("B"), 5), subscribe(spec("B")));
    }

    #[test]
    fn replacing_a_spec_unsubscribes_then_subscribes() {
        let (mut wanted, now) = held();
        assert_eq!(
            wanted.subscribe(backfill("A"), 2),
            replace("A"),
            "the first spec's answer is not the second's"
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            subscribe(backfill("A"))
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            accepted(2),
            "the new spec's answer is told though it equals the old one's"
        );
    }

    #[test]
    fn a_replaced_spec_resolves_its_waiter_withdrawn() {
        let (mut wanted, now) = asked();
        assert_eq!(wanted.subscribe(backfill("A"), 2), [withdrawn(1)]);
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            unsubscribe("A"),
            "the withdrawn spec's answer is told to nobody"
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            subscribe(backfill("A"))
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            accepted(2)
        );
    }

    #[test]
    fn a_replaced_spec_that_was_refused_is_not_unsubscribed() {
        let (mut wanted, now) = asked();
        assert_eq!(wanted.subscribe(backfill("A"), 2), [withdrawn(1)]);
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Refused(refusal(Verdict::Later)), now),
            subscribe(backfill("A"))
        );
    }

    #[test]
    fn an_unsubscribe_during_a_subscribe_waits_for_the_answer_then_unsubscribes() {
        let (mut wanted, now) = asked();
        assert_eq!(wanted.unsubscribe(&pair("A")), [withdrawn(1)]);
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            unsubscribe("A")
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            let_go("A")
        );
        assert_eq!(wanted.link_up(), [], "the pair is forgotten");
    }

    #[test]
    fn an_unsubscribe_during_a_subscribe_that_is_refused_sends_nothing() {
        for verdict in [Verdict::Later, Verdict::Refused] {
            let (mut wanted, now) = asked();
            assert_eq!(wanted.unsubscribe(&pair("A")), [withdrawn(1)]);
            let outcome = Outcome::Refused(refusal(verdict));
            assert_eq!(wanted.answered(&pair("A"), outcome, now), let_go("A"));
            assert_eq!(wanted.tick(now + ms(60_000)), []);
        }
    }

    #[test]
    fn an_unsubscribe_during_a_subscribe_left_unanswered_unsubscribes() {
        for outcome in [Outcome::TimedOut, Outcome::Failed] {
            let (mut wanted, now) = asked();
            assert_eq!(wanted.unsubscribe(&pair("A")), [withdrawn(1)]);
            assert_eq!(
                wanted.answered(&pair("A"), outcome, now),
                unsubscribe("A"),
                "the daemon may hold the pair"
            );
        }
    }

    #[test]
    fn an_unsubscribe_left_unanswered_is_asked_again() {
        let later = Outcome::Refused(refusal(Verdict::Later));
        for outcome in [Outcome::TimedOut, Outcome::Failed, later] {
            let (mut wanted, now) = held();
            assert_eq!(wanted.unsubscribe(&pair("A")), unsubscribe("A"));
            assert_eq!(
                wanted.answered(&pair("A"), outcome, now),
                [Effect::WakeAt(now + ms(500))]
            );
            assert_eq!(wanted.tick(now + ms(500)), unsubscribe("A"));
            let not_held = Outcome::Refused(refusal(Verdict::AlreadySo));
            assert_eq!(wanted.answered(&pair("A"), not_held, now), let_go("A"));
            assert_eq!(wanted.link_up(), []);
        }
    }

    #[test]
    fn an_unsubscribe_that_found_nothing_held_is_done_with() {
        for verdict in [Verdict::AlreadySo, Verdict::Refused] {
            let (mut wanted, now) = held();
            assert_eq!(wanted.subscribe(backfill("A"), 2), replace("A"));
            assert_eq!(
                wanted.answered(&pair("A"), Outcome::Refused(refusal(verdict)), now),
                subscribe(backfill("A"))
            );
        }
    }

    #[test]
    fn already_so_resolves_held_already() {
        let (mut wanted, now) = asked();
        let already = Outcome::Refused(refusal(Verdict::AlreadySo));
        assert_eq!(
            wanted.answered(&pair("A"), already, now),
            [
                Effect::AlreadyHeld(pair("A")),
                answer("A", Ok(Held::Already)),
                resolve(1, Ok(Held::Already)),
            ]
        );
        assert_eq!(wanted.tick(now + ms(60_000)), [], "it is not asked again");
        assert_eq!(
            wanted.subscribe(spec("A"), 2),
            [resolve(2, Ok(Held::Already))],
            "a held spec answers at once"
        );
        assert_eq!(wanted.unsubscribe(&pair("A")), unsubscribe("A"));
    }

    #[test]
    fn already_so_after_a_subscribe_left_unanswered_resolves_held_already() {
        let (mut wanted, now) = asked();
        wanted.answered(&pair("A"), Outcome::TimedOut, now);
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        let already = Outcome::Refused(refusal(Verdict::AlreadySo));
        assert_eq!(
            wanted.answered(&pair("A"), already, now),
            [
                Effect::AlreadyHeld(pair("A")),
                answer("A", Ok(Held::Already)),
                resolve(1, Ok(Held::Already)),
            ],
            "the subscribe that timed out took effect"
        );
    }

    #[test]
    fn already_so_after_a_refusal_is_told_held_already() {
        let (mut wanted, now) = asked();
        let later = refusal(Verdict::Later);
        wanted.answered(&pair("A"), Outcome::Refused(later), now);
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        let already = Outcome::Refused(refusal(Verdict::AlreadySo));
        assert_eq!(
            wanted.answered(&pair("A"), already, now),
            [
                Effect::AlreadyHeld(pair("A")),
                answer("A", Ok(Held::Already))
            ],
            "the answer told for the spec was a refusal"
        );
    }

    #[test]
    fn an_over_ask_answered_already_so_leaves_the_told_answer() {
        let already = || Outcome::Refused(refusal(Verdict::AlreadySo));
        let (mut wanted, now) = held();
        wanted.ended_by_daemon(&pair("A"), now);
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        assert_eq!(wanted.subscribe(spec("A"), 2), [], "it waits for the ask");
        assert_eq!(
            wanted.answered(&pair("A"), already(), now),
            [
                Effect::AlreadyHeld(pair("A")),
                resolve(2, Ok(held_opened()))
            ],
            "no answer is told, and the call resolves with the one told"
        );
        assert_eq!(
            wanted.subscribe(spec("A"), 3),
            [resolve(3, Ok(held_opened()))]
        );

        wanted.ended_by_daemon(&pair("A"), now);
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        wanted.answered(&pair("A"), Outcome::TimedOut, now);
        assert_eq!(wanted.tick(now + ms(1_000)), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), already(), now),
            [Effect::AlreadyHeld(pair("A"))],
            "nor after an ask that timed out"
        );
        assert_eq!(
            wanted.subscribe(spec("A"), 4),
            [resolve(4, Ok(held_opened()))]
        );
    }

    #[test]
    fn a_refused_answer_is_never_held() {
        for verdict in [Verdict::Later, Verdict::Refused] {
            let no = refusal(verdict);
            let (mut wanted, now) = asked();
            let effects = wanted.answered(&pair("A"), Outcome::Refused(no.clone()), now);
            assert_eq!(effects[..3], refused(&no), "{verdict:?}");
            assert_eq!(
                wanted.subscribe(spec("A"), 2),
                subscribe(spec("A")),
                "{verdict:?}: nothing is held to answer from, so it is asked"
            );
        }

        let no = refusal(Verdict::Refused);
        let (mut wanted, now) = held();
        wanted.ended_by_daemon(&pair("A"), now);
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Refused(no.clone()), now),
            unsubscribe("A"),
            "the daemon may hold the pair: that is settled first"
        );
        let not_held = Outcome::Refused(refusal(Verdict::AlreadySo));
        assert_eq!(
            wanted.answered(&pair("A"), not_held, now),
            [Effect::NotAccepted(pair("A")), answer("A", Err(no))],
            "the answer told before was `Ok`, and the pair is not held"
        );
        assert_eq!(wanted.subscribe(spec("A"), 3), subscribe(spec("A")));
    }

    #[test]
    fn later_for_a_pair_the_daemon_may_hold_is_no_answer() {
        let later = || Outcome::Refused(refusal(Verdict::Later));

        // An `Ended` was read for a held pair, which the daemon may hold.
        let (mut wanted, now) = held();
        wanted.ended_by_daemon(&pair("A"), now);
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        assert_eq!(wanted.subscribe(spec("A"), 2), [], "it waits for the ask");
        assert_eq!(
            wanted.answered(&pair("A"), later(), now + ms(500)),
            [Effect::WakeAt(now + ms(1_500))],
            "nothing is told, the pair reads as it did and the call waits on"
        );
        assert_eq!(wanted.tick(now + ms(1_500)), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(
                &pair("A"),
                Outcome::Refused(refusal(Verdict::AlreadySo)),
                now
            ),
            [
                Effect::AlreadyHeld(pair("A")),
                resolve(2, Ok(held_opened()))
            ],
            "the daemon held the pair throughout, and the answer told stands"
        );

        // A subscribe was left without an answer, and may have taken effect.
        let (mut wanted, now) = asked();
        wanted.answered(&pair("A"), Outcome::TimedOut, now);
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), later(), now + ms(500)),
            [Effect::WakeAt(now + ms(1_500))]
        );
        assert_eq!(wanted.tick(now + ms(1_500)), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            accepted(1)
        );
    }

    #[test]
    fn relink_asks_for_a_new_link() {
        let (mut wanted, now) = asked();
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Refused(refusal(Verdict::Relink)), now),
            [Effect::Relink],
            "a finished session's refusal is not the spec's answer"
        );
        assert_eq!(wanted.tick(now + ms(60_000)), []);
        wanted.link_down();
        assert_eq!(wanted.link_up(), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            accepted(1)
        );
    }

    #[test]
    fn later_is_retried_with_capped_backoff_while_wanted() {
        let (mut wanted, mut now) = asked();
        let later = refusal(Verdict::Later);
        for (round, wait) in [500, 1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000]
            .map(ms)
            .into_iter()
            .enumerate()
        {
            let wake = Effect::WakeAt(now + wait);
            let effects = wanted.answered(&pair("A"), Outcome::Refused(later.clone()), now);
            if round == 0 {
                assert_eq!(effects, [refused(&later), vec![wake.clone()]].concat());
            } else {
                assert_eq!(effects, [Effect::NotAccepted(pair("A")), wake.clone()]);
            }
            assert_eq!(wanted.tick(now + wait / 2), [wake], "not yet due");
            now += wait;
            assert_eq!(wanted.tick(now), subscribe(spec("A")));
            assert_eq!(wanted.tick(now), [], "one request for one wake");
        }

        let effects = wanted.answered(&pair("A"), Outcome::Accepted(opened()), now);
        assert_eq!(
            effects,
            [Effect::Accepted(pair("A")), answer("A", Ok(held_opened()))]
        );
        assert_eq!(
            wanted.ended_by_daemon(&pair("A"), now),
            [Effect::WakeAt(now + ms(500))],
            "an accepted subscribe starts the schedule over"
        );
    }

    #[test]
    fn a_tick_names_the_earliest_wake_still_waited() {
        let (mut wanted, now) = linked();
        assert_eq!(wanted.subscribe(spec("A"), 1), subscribe(spec("A")));
        assert_eq!(wanted.subscribe(spec("B"), 2), subscribe(spec("B")));
        assert_eq!(
            wanted.answered(&pair("B"), Outcome::TimedOut, now),
            [Effect::WakeAt(now + ms(500))]
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::TimedOut, now + ms(100)),
            [Effect::WakeAt(now + ms(600))]
        );
        assert_eq!(
            wanted.tick(now + ms(500)),
            [subscribe(spec("B")), vec![Effect::WakeAt(now + ms(600))]].concat()
        );
        assert_eq!(wanted.tick(now + ms(700)), subscribe(spec("A")));
    }

    #[test]
    fn a_timed_out_subscribe_touches_only_its_pair() {
        let (mut wanted, now) = held();
        assert_eq!(wanted.subscribe(spec("B"), 2), subscribe(spec("B")));
        assert_eq!(
            wanted.answered(&pair("B"), Outcome::TimedOut, now),
            [Effect::WakeAt(now + ms(500))],
            "no relink, no answer, and its waiter waits on"
        );
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("B")));
        assert_eq!(
            wanted.answered(&pair("B"), Outcome::Accepted(opened()), now),
            [
                Effect::Accepted(pair("B")),
                answer("B", Ok(held_opened())),
                resolve(2, Ok(held_opened())),
            ]
        );
        assert_eq!(
            wanted.subscribe(spec("A"), 3),
            [resolve(3, Ok(held_opened()))],
            "the other pair is held as it was"
        );
    }

    #[test]
    fn a_timed_out_subscribe_that_is_withdrawn_is_unsubscribed() {
        let (mut wanted, now) = asked();
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::TimedOut, now),
            [Effect::WakeAt(now + ms(500))]
        );
        assert_eq!(
            wanted.unsubscribe(&pair("A")),
            [vec![withdrawn(1)], unsubscribe("A")].concat(),
            "the daemon may hold the pair"
        );
    }

    #[test]
    fn a_refusal_after_a_subscribe_left_unanswered_keeps_that_the_daemon_may_hold_the_pair() {
        for verdict in [Verdict::Later, Verdict::Refused] {
            let no = refusal(verdict);
            let (mut wanted, now) = asked();
            wanted.answered(&pair("A"), Outcome::TimedOut, now);
            assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
            let effects = wanted.answered(&pair("A"), Outcome::Refused(no.clone()), now);
            let replaced = if verdict == Verdict::Later {
                assert_eq!(effects, [Effect::WakeAt(now + ms(1_000))], "no answer");
                [vec![withdrawn(1)], unsubscribe("A")].concat()
            } else {
                assert_eq!(effects, unsubscribe("A"), "no answer yet");
                vec![withdrawn(1)]
            };
            assert_eq!(
                wanted.subscribe(backfill("A"), 2),
                replaced,
                "{verdict:?} does not say the daemon holds nothing"
            );

            let (mut wanted, now) = asked();
            wanted.answered(&pair("A"), Outcome::TimedOut, now);
            assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
            assert_eq!(wanted.subscribe(backfill("A"), 2), [withdrawn(1)]);
            assert_eq!(
                wanted.answered(&pair("A"), Outcome::Refused(no), now),
                unsubscribe("A"),
                "nor does it for a spec that is wanted no more"
            );
        }
    }

    /// A wanted set on an up link whose pair `A`, which the daemon may hold,
    /// was refused for good with `no`, and is being unsubscribed for it.
    /// `ended` says how the daemon came to hold the pair, maybe: an `Ended`
    /// read for the held pair, or a subscribe left without an answer.
    fn settling(ended: bool, no: &Refusal) -> (Wanted, Instant) {
        let (mut wanted, now) = if ended { held() } else { asked() };
        if ended {
            wanted.ended_by_daemon(&pair("A"), now);
        } else {
            wanted.answered(&pair("A"), Outcome::TimedOut, now);
        }
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        if ended {
            assert_eq!(wanted.subscribe(spec("A"), 1), [], "it waits for the ask");
        }
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Refused(no.clone()), now),
            unsubscribe("A"),
            "nothing is told while the daemon may hold the pair"
        );
        (wanted, now)
    }

    #[test]
    fn refused_for_a_pair_the_daemon_may_hold_is_told_once_an_unsubscribe_settles_it() {
        let no = refusal(Verdict::Refused);
        let let_go = Outcome::Unsubscribed;
        let not_held = Outcome::Refused(refusal(Verdict::AlreadySo));
        for (ended, settled) in [
            (false, let_go.clone()),
            (false, not_held.clone()),
            (true, let_go),
            (true, not_held),
        ] {
            let (mut wanted, now) = settling(ended, &no);
            assert_eq!(
                wanted.answered(&pair("A"), settled, now),
                refused(&no),
                "the daemon does not hold the pair: the refusal is told"
            );
            assert_eq!(wanted.tick(now + ms(3_600_000)), [], "no time retries it");
            assert_eq!(
                wanted.provider_changed(&alpaca(), now + ms(1)),
                [Effect::WakeAt(now + ms(1_000))],
                "it waits as any refused pair does"
            );
            assert_eq!(wanted.tick(now + ms(1_000)), subscribe(spec("A")));
            let again = Outcome::Refused(no.clone());
            assert_eq!(
                wanted.answered(&pair("A"), again, now),
                [Effect::NotAccepted(pair("A"))],
                "known not held, the same refusal is unsubscribed for no more"
            );
        }
    }

    #[test]
    fn the_unsubscribe_that_settles_a_refusal_is_asked_again_until_it_is_answered() {
        let no = refusal(Verdict::Refused);
        let later = Outcome::Refused(refusal(Verdict::Later));
        for unanswered in [Outcome::TimedOut, Outcome::Failed, later] {
            let (mut wanted, now) = settling(false, &no);
            assert_eq!(
                wanted.answered(&pair("A"), unanswered, now),
                [Effect::WakeAt(now + ms(1_000))],
                "nothing is told yet"
            );
            assert_eq!(wanted.subscribe(spec("A"), 2), [], "the same spec waits");
            assert_eq!(wanted.tick(now + ms(1_000)), unsubscribe("A"));
            assert_eq!(
                wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
                [
                    refused(&no),
                    vec![resolve(2, Err(NoAnswer::Refused(no.clone())))]
                ]
                .concat()
            );
        }
    }

    #[test]
    fn a_refusal_being_settled_is_told_to_nobody_once_its_spec_is_wanted_no_more() {
        let no = refusal(Verdict::Refused);

        let (mut wanted, now) = settling(false, &no);
        assert_eq!(wanted.subscribe(backfill("A"), 2), [withdrawn(1)]);
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            subscribe(backfill("A")),
            "the refusal was the first spec's"
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            accepted(2)
        );

        let (mut wanted, now) = settling(false, &no);
        assert_eq!(wanted.unsubscribe(&pair("A")), [withdrawn(1)]);
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            let_go("A")
        );

        let (mut wanted, now) = settling(false, &no);
        wanted.link_down();
        assert_eq!(wanted.link_up(), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            accepted(1),
            "nor is it kept past its link"
        );
    }

    #[test]
    fn a_transport_failure_is_retried_as_later() {
        let (mut wanted, now) = asked();
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Failed, now),
            [Effect::WakeAt(now + ms(500))]
        );
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Failed, now + ms(500)),
            [Effect::WakeAt(now + ms(1_500))]
        );
    }

    /// A wanted set on an up link whose pair `A` was refused for good.
    fn refused_for_good() -> (Wanted, Instant) {
        let (mut wanted, now) = asked();
        let no = refusal(Verdict::Refused);
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Refused(no.clone()), now),
            refused(&no)
        );
        assert_eq!(wanted.tick(now + ms(3_600_000)), [], "no time retries it");
        (wanted, now)
    }

    #[test]
    fn refused_is_retried_on_the_next_link() {
        let (mut wanted, now) = refused_for_good();
        wanted.link_down();
        assert_eq!(wanted.link_up(), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Refused(refusal(Verdict::Refused)), now),
            [Effect::NotAccepted(pair("A"))]
        );
    }

    #[test]
    fn refused_is_retried_when_its_provider_changes_state() {
        let (mut wanted, now) = refused_for_good();
        let changed = now + ms(500);
        assert_eq!(
            wanted.provider_changed(&alpaca(), changed),
            subscribe(spec("A")),
            "the pair's first step has passed"
        );
        assert_eq!(
            wanted.provider_changed(&alpaca(), changed),
            [],
            "one is in flight"
        );
    }

    #[test]
    fn a_provider_change_during_a_refused_pairs_wait_asks_once_when_the_wait_is_over() {
        let (mut wanted, now) = asked();
        let no = Outcome::Refused(refusal(Verdict::Refused));
        wanted.answered(&pair("A"), no, now);
        let wake = Effect::WakeAt(now + ms(500));
        assert_eq!(wanted.tick(now + ms(50)), [], "no change, no wake");
        for early in [100, 200, 499] {
            assert_eq!(
                wanted.provider_changed(&alpaca(), now + ms(early)),
                std::slice::from_ref(&wake),
                "a change does not shorten the wait"
            );
        }
        assert_eq!(wanted.tick(now + ms(499)), [wake], "not yet due");
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        assert_eq!(wanted.tick(now + ms(3_600_000)), [], "asked once");
    }

    #[test]
    fn each_refusal_for_good_doubles_the_wait_and_an_acceptance_starts_it_over() {
        let (mut wanted, mut now) = asked();
        let no = || Outcome::Refused(refusal(Verdict::Refused));
        for wait in [500, 1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000].map(ms) {
            wanted.answered(&pair("A"), no(), now);
            // The provider's state as the pair's own ask left it.
            assert_eq!(
                wanted.provider_changed(&alpaca(), now + ms(1)),
                [Effect::WakeAt(now + wait)]
            );
            assert_eq!(wanted.tick(now + wait / 2), [Effect::WakeAt(now + wait)]);
            now += wait;
            assert_eq!(wanted.tick(now), subscribe(spec("A")));
        }

        wanted.answered(&pair("A"), Outcome::Accepted(opened()), now);
        wanted.link_down();
        assert_eq!(wanted.link_up(), subscribe(spec("A")));
        wanted.answered(&pair("A"), no(), now);
        assert_eq!(
            wanted.provider_changed(&alpaca(), now + ms(1)),
            [Effect::WakeAt(now + ms(500))],
            "an accepted subscribe starts the schedule over"
        );
    }

    #[test]
    fn a_refused_pair_asked_again_by_its_consumer_or_a_new_link_does_not_wait() {
        let (mut wanted, now) = refused_for_good();
        assert_eq!(
            wanted.provider_changed(&alpaca(), now + ms(1)),
            [Effect::WakeAt(now + ms(500))]
        );
        assert_eq!(wanted.subscribe(spec("A"), 2), subscribe(spec("A")));
        let no = Outcome::Refused(refusal(Verdict::Refused));
        wanted.answered(&pair("A"), no, now + ms(2));
        assert_eq!(
            wanted.tick(now + ms(3_600_000)),
            [],
            "the change seen before that ask is not kept past it"
        );
        assert_eq!(
            wanted.provider_changed(&alpaca(), now + ms(3)),
            [Effect::WakeAt(now + ms(1_002))]
        );
        wanted.link_down();
        assert_eq!(wanted.link_up(), subscribe(spec("A")));
        assert_eq!(wanted.tick(now + ms(3_600_000)), [], "nor past a link");
    }

    #[test]
    fn refused_is_not_retried_when_another_provider_changes() {
        let (mut wanted, now) = refused_for_good();
        assert_eq!(wanted.subscribe(spec("B"), 2), subscribe(spec("B")));
        wanted.answered(&pair("B"), Outcome::Accepted(opened()), now);
        let changed = now + ms(500);
        assert_eq!(
            wanted.provider_changed(&ProviderId::from_static("yahoo"), changed),
            []
        );
        assert_eq!(
            wanted.provider_changed(&alpaca(), changed),
            subscribe(spec("A")),
            "and a held pair of the provider is left alone"
        );
    }

    #[test]
    fn a_refused_spec_subscribed_again_is_asked_again() {
        let (mut wanted, now) = refused_for_good();
        assert_eq!(wanted.subscribe(spec("A"), 2), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            accepted(2)
        );
    }

    #[test]
    fn an_ended_on_an_accepted_pair_is_subscribed_again() {
        let (mut wanted, now) = held();
        assert_eq!(
            wanted.ended_by_daemon(&pair("A"), now),
            [Effect::WakeAt(now + ms(500))]
        );
        assert_eq!(wanted.ended_by_daemon(&pair("A"), now), []);
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        assert_eq!(
            wanted.ended_by_daemon(&pair("A"), now),
            [],
            "not accepted yet"
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            [Effect::Accepted(pair("A"))]
        );
    }

    #[test]
    fn an_ended_read_for_a_held_pair_is_asked_about_and_already_so_is_the_answer() {
        let (mut wanted, now) = held();
        assert_eq!(
            wanted.ended_by_daemon(&pair("A"), now),
            [Effect::WakeAt(now + ms(500))]
        );
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        let held = Outcome::Refused(refusal(Verdict::AlreadySo));
        assert_eq!(
            wanted.answered(&pair("A"), held, now + ms(500)),
            [Effect::AlreadyHeld(pair("A"))],
            "the `Ended` closed an earlier subscription: the daemon holds the pair"
        );
        assert_eq!(wanted.tick(now + ms(60_000)), [], "asked once");
    }

    #[test]
    fn a_spec_replaced_while_an_ended_pair_waits_is_unsubscribed_first() {
        let (mut wanted, now) = held();
        wanted.ended_by_daemon(&pair("A"), now);
        assert_eq!(
            wanted.subscribe(backfill("A"), 2),
            replace("A"),
            "the daemon may still hold the pair with the first spec"
        );

        let (mut wanted, now) = held();
        wanted.ended_by_daemon(&pair("A"), now);
        assert_eq!(wanted.unsubscribe(&pair("A")), unsubscribe("A"));
    }

    #[test]
    fn an_ended_read_while_a_request_is_in_flight_or_waited_for_asks_nothing_more() {
        let (mut wanted, now) = held();
        assert_eq!(wanted.subscribe(backfill("A"), 2), replace("A"));
        assert_eq!(wanted.ended_by_daemon(&pair("A"), now), [], "unsubscribing");
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            subscribe(backfill("A"))
        );
        assert_eq!(wanted.ended_by_daemon(&pair("A"), now), [], "subscribing");
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::TimedOut, now),
            [Effect::WakeAt(now + ms(500))]
        );
        assert_eq!(wanted.ended_by_daemon(&pair("A"), now), [], "waited for");
        assert_eq!(wanted.tick(now + ms(500)), subscribe(backfill("A")));
    }

    #[test]
    fn an_ended_after_a_refused_open_is_not() {
        let (mut wanted, now) = refused_for_good();
        assert_eq!(wanted.ended_by_daemon(&pair("A"), now), []);
        assert_eq!(wanted.tick(now + ms(3_600_000)), []);
        assert_eq!(wanted.ended_by_daemon(&pair("B"), now), [], "not wanted");
    }

    #[test]
    fn an_unsubscribed_pair_is_never_retried() {
        let (mut wanted, now) = asked();
        wanted.answered(&pair("A"), Outcome::Refused(refusal(Verdict::Later)), now);
        assert_eq!(wanted.unsubscribe(&pair("A")), let_go("A"));
        assert_eq!(wanted.tick(now + ms(60_000)), []);

        let (mut wanted, now) = refused_for_good();
        assert_eq!(wanted.unsubscribe(&pair("A")), let_go("A"));
        assert_eq!(wanted.provider_changed(&alpaca(), now + ms(500)), []);
        wanted.link_down();
        assert_eq!(wanted.link_up(), []);

        let (mut wanted, now) = held();
        assert_eq!(wanted.unsubscribe(&pair("A")), unsubscribe("A"));
        assert_eq!(wanted.ended_by_daemon(&pair("A"), now), []);
        wanted.link_down();
        assert_eq!(wanted.link_up(), [], "a lost link holds nothing");
        assert_eq!(wanted.unsubscribe(&pair("A")), []);
    }

    #[test]
    fn an_answer_is_told_only_when_it_differs_from_the_last_for_that_spec() {
        let (mut wanted, now) = asked();
        let later = refusal(Verdict::Later);
        let effects = wanted.answered(&pair("A"), Outcome::Refused(later.clone()), now);
        assert_eq!(
            effects,
            [refused(&later), vec![Effect::WakeAt(now + ms(500))]].concat()
        );
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Refused(later), now),
            [
                Effect::NotAccepted(pair("A")),
                Effect::WakeAt(now + ms(1_000))
            ],
            "the same refusal again"
        );
        assert_eq!(wanted.tick(now + ms(1_000)), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            [Effect::Accepted(pair("A")), answer("A", Ok(held_opened()))],
            "a different answer"
        );

        wanted.link_down();
        assert_eq!(wanted.link_up(), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            [Effect::Accepted(pair("A"))],
            "the same answer on the next link"
        );
    }

    #[test]
    fn close_resolves_every_waiter_withdrawn() {
        let (mut wanted, now) = asked();
        assert_eq!(wanted.subscribe(spec("A"), 2), []);
        assert_eq!(wanted.subscribe(spec("B"), 3), subscribe(spec("B")));
        wanted.answered(&pair("B"), Outcome::TimedOut, now);
        assert_eq!(wanted.close(), [withdrawn(1), withdrawn(2), withdrawn(3)]);
        assert_eq!(wanted.close(), []);

        assert_eq!(wanted.subscribe(spec("C"), 4), [withdrawn(4)]);
        assert_eq!(wanted.tick(now + ms(60_000)), []);
        assert_eq!(wanted.link_up(), []);
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            []
        );
    }

    #[test]
    fn an_answer_nothing_is_waited_for_does_nothing() {
        let (mut wanted, now) = held();
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            []
        );
        assert_eq!(wanted.answered(&pair("B"), Outcome::TimedOut, now), []);
        assert_eq!(
            wanted.subscribe(spec("A"), 2),
            [resolve(2, Ok(held_opened()))]
        );
    }

    #[test]
    fn dropped_calls_for_one_spec_are_not_kept_without_bound() {
        let mut wanted = Wanted::new(&FeedPolicy::default());
        for waiter in 0..100_000 {
            // Nobody waits for an earlier call: each is dropped before the
            // next, and no answer can come with no link.
            wanted.retain_waiters(&pair("A"), |_| false);
            assert_eq!(wanted.subscribe(spec("A"), waiter), []);
        }
        let kept = wanted.pairs[&pair("A")].waiters.len();
        assert!(kept <= 1_000, "{kept} calls are kept for one spec");
        assert_eq!(wanted.link_up(), subscribe(spec("A")), "the spec is wanted");
    }

    #[test]
    fn a_call_let_go_is_not_resolved_and_the_others_are() {
        let (mut wanted, now) = asked();
        assert_eq!(wanted.subscribe(spec("A"), 2), []);
        assert_eq!(wanted.subscribe(spec("A"), 3), []);
        wanted.retain_waiters(&pair("A"), |waiter| waiter != 2);
        wanted.retain_waiters(&pair("B"), |_| false);
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            [
                Effect::Accepted(pair("A")),
                answer("A", Ok(held_opened())),
                resolve(1, Ok(held_opened())),
                resolve(3, Ok(held_opened())),
            ]
        );
    }

    /// A request in flight in a [`World`].
    #[derive(Debug, Clone, PartialEq)]
    enum Flight {
        Subscribe(SubscriptionSpec),
        Unsubscribe,
    }

    /// A fixed sequence of numbers from a seed, so that a walk is the same
    /// on every run.
    struct Walk(u64);

    impl Walk {
        /// The next number, below `n`.
        fn below(&mut self, n: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % n
        }

        /// One of `choices`.
        fn pick<T: Copy>(&mut self, choices: &[T]) -> T {
            let count = u64::try_from(choices.len()).expect("a few choices");
            choices[usize::try_from(self.below(count)).expect("an index")]
        }
    }

    const SYMBOLS: [&str; 2] = ["A", "B"];

    /// A model of the consumer, the link and the daemon's session around a
    /// [`Wanted`] set, which checks each effect against the set's rules.
    struct World {
        set: Wanted,
        now: Instant,
        link: bool,
        closed: bool,
        flight: BTreeMap<&'static str, Flight>,
        /// What the daemon's session holds, not ended.
        daemon: BTreeMap<&'static str, SubscriptionSpec>,
        want: BTreeMap<&'static str, SubscriptionSpec>,
        waiting: BTreeSet<u64>,
        calls: u64,
        log: Vec<String>,
    }

    impl World {
        fn new() -> Self {
            Self {
                set: Wanted::new(&FeedPolicy::default()),
                now: Instant::now(),
                link: false,
                closed: false,
                flight: BTreeMap::new(),
                daemon: BTreeMap::new(),
                want: BTreeMap::new(),
                waiting: BTreeSet::new(),
                calls: 0,
                log: Vec::new(),
            }
        }

        fn fail(&self, why: &str) -> ! {
            panic!("{why}\nwalk:\n  {}", self.log.join("\n  "));
        }

        fn drop_link(&mut self) {
            self.link = false;
            self.flight.clear();
            self.daemon.clear();
        }

        /// Check a refusal the set tells as an answer: its verdict leaves
        /// the pair not held.
        fn not_held(&self, refusal: &Refusal) {
            if !matches!(refusal.verdict, Verdict::Later | Verdict::Refused) {
                self.fail("a refusal told as an answer does not say the pair is not held");
            }
        }

        /// Check a request the set sends, and put it in flight.
        fn sent(&mut self, request: &Request, last: Option<&Effect>) {
            let of = request.pair();
            let symbol = symbol_of(&of);
            if !self.link {
                self.fail("a request is sent with the link down");
            }
            if self.flight.contains_key(symbol) {
                self.fail("a second request in flight for a pair");
            }
            let flight = match request {
                Request::Subscribe(spec) => {
                    if self.want.get(symbol) != Some(spec) {
                        self.fail("a subscribe of a spec that is not wanted");
                    }
                    if self.daemon.get(symbol).is_some_and(|held| held != spec) {
                        self.fail("a subscribe while the daemon holds another spec");
                    }
                    if last != Some(&Effect::Unanswered(of)) {
                        self.fail("a subscribe sent without `Unanswered` before it");
                    }
                    Flight::Subscribe(spec.clone())
                }
                Request::Unsubscribe(_) => Flight::Unsubscribe,
            };
            self.flight.insert(symbol, flight);
        }

        /// Take in what a call on the set did: how many requests it sent.
        fn absorb(&mut self, step: &str, effects: &[Effect]) -> usize {
            self.log.push(format!("{step} -> {effects:?}"));
            let mut sends = 0;
            let mut last = None;
            for effect in effects {
                match effect {
                    Effect::Send(request) => {
                        sends += 1;
                        self.sent(request, last);
                    }
                    Effect::Resolve { waiter, with } => {
                        if !self.waiting.remove(waiter) {
                            self.fail("a call resolved twice, or never made");
                        }
                        if let Err(NoAnswer::Refused(refusal)) = with {
                            self.not_held(refusal);
                        }
                    }
                    Effect::Answer {
                        answer: Err(refusal),
                        ..
                    } => self.not_held(refusal),
                    Effect::Relink => self.drop_link(),
                    _ => {}
                }
                last = Some(effect);
            }
            sends
        }

        fn subscribe(&mut self, symbol: &'static str, wanted: SubscriptionSpec) {
            self.calls += 1;
            self.waiting.insert(self.calls);
            if !self.closed {
                self.want.insert(symbol, wanted.clone());
            }
            let which = if wanted == spec(symbol) {
                ""
            } else {
                " with a backfill"
            };
            let step = format!("subscribe {symbol}{which}");
            let effects = self.set.subscribe(wanted, self.calls);
            self.absorb(&step, &effects);
        }

        fn unsubscribe(&mut self, symbol: &'static str) {
            self.want.remove(symbol);
            let effects = self.set.unsubscribe(&pair(symbol));
            self.absorb(&format!("unsubscribe {symbol}"), &effects);
        }

        /// The daemon carries `flight` out as its session stands, and this
        /// is its answer.
        fn carried_out(&mut self, symbol: &'static str, flight: &Flight) -> Outcome {
            match flight {
                Flight::Subscribe(sent) => match self.daemon.get(symbol) {
                    Some(held) if held == sent => Outcome::Refused(refusal(Verdict::AlreadySo)),
                    Some(_) => Outcome::Refused(refusal(Verdict::Refused)),
                    None => {
                        self.daemon.insert(symbol, sent.clone());
                        Outcome::Accepted(opened())
                    }
                },
                Flight::Unsubscribe => match self.daemon.remove(symbol) {
                    Some(_) => Outcome::Unsubscribed,
                    None => Outcome::Refused(refusal(Verdict::AlreadySo)),
                },
            }
        }

        /// Answer `symbol`'s request in flight: as the daemon's session
        /// stands for `how` 0, and otherwise in one of the ways an answer
        /// goes wrong, a refusal that says nothing of what is held included.
        fn answer(&mut self, symbol: &'static str, how: u64) {
            let Some(flight) = self.flight.remove(symbol) else {
                return;
            };
            let outcome = match (&flight, how) {
                (_, 0) => self.carried_out(symbol, &flight),
                (_, 1) => {
                    self.carried_out(symbol, &flight);
                    Outcome::TimedOut
                }
                (_, 2) => Outcome::TimedOut,
                (_, 3) => Outcome::Refused(refusal(Verdict::Later)),
                (Flight::Subscribe(_), 4) => Outcome::Refused(refusal(Verdict::Refused)),
                (_, 5) => Outcome::Refused(refusal(Verdict::Relink)),
                _ => Outcome::Failed,
            };
            let step = format!("answer {symbol} {flight:?} {outcome:?}");
            let effects = self.set.answered(&pair(symbol), outcome, self.now);
            self.absorb(&step, &effects);
        }

        fn link_up(&mut self) {
            self.drop_link();
            self.link = !self.closed;
            let effects = self.set.link_up();
            self.absorb("link up", &effects);
        }

        /// Let `wait` pass: how many requests the set then sent.
        fn tick(&mut self, wait: Duration) -> usize {
            self.now += wait;
            let effects = self.set.tick(self.now);
            self.absorb(&format!("tick +{wait:?}"), &effects)
        }

        fn close(&mut self) {
            let effects = self.set.close();
            self.closed = true;
            self.want.clear();
            self.drop_link();
            self.absorb("close", &effects);
            if !self.waiting.is_empty() {
                self.fail("close left a call waiting");
            }
        }

        /// One thing that happens, chosen by `walk`.
        fn step(&mut self, walk: &mut Walk) {
            let symbol = walk.pick(&SYMBOLS);
            match walk.below(14) {
                0 | 1 => self.subscribe(symbol, spec(symbol)),
                2 => self.subscribe(symbol, backfill(symbol)),
                3 => self.unsubscribe(symbol),
                4..=7 => {
                    let how = walk.below(7);
                    self.answer(symbol, how);
                }
                8 => {
                    if self.daemon.remove(symbol).is_some() {
                        let effects = self.set.ended_by_daemon(&pair(symbol), self.now);
                        self.absorb(&format!("the daemon ends {symbol}"), &effects);
                    }
                }
                9 => {
                    self.tick(walk.pick(&[ms(100), ms(1_000), ms(60_000)]));
                }
                10 => {
                    let effects = self.set.provider_changed(&alpaca(), self.now);
                    self.absorb("provider changed", &effects);
                }
                11 => self.link_up(),
                12 => {
                    self.set.link_down();
                    self.drop_link();
                    self.log.push("link down".to_owned());
                }
                _ => {
                    if walk.below(6) == 0 {
                        self.close();
                    }
                }
            }
        }

        /// On a new link, with every request answered as the session stands
        /// and time passing, the daemon comes to hold what is wanted and
        /// nothing else.
        fn converge(&mut self) {
            self.link_up();
            for _ in 0..200 {
                for symbol in SYMBOLS {
                    self.answer(symbol, 0);
                }
                if self.flight.is_empty() && self.tick(Duration::from_hours(1)) == 0 {
                    break;
                }
            }
            if self.daemon != self.want {
                let (daemon, want) = (&self.daemon, &self.want);
                self.fail(&format!("the daemon holds {daemon:?}, wanted is {want:?}"));
            }
            if !self.waiting.is_empty() {
                self.fail("a call still waits though its spec is held");
            }
        }
    }

    #[test]
    fn random_walks_keep_the_sets_rules() {
        for seed in 0..WALKS {
            let mut walk = Walk(seed);
            let mut world = World::new();
            let steps = 4 + walk.below(14);
            for _ in 0..steps {
                world.step(&mut walk);
            }
            if !world.closed {
                world.converge();
            }
        }
    }

    /// How many walks each test of a [`Settling`] world makes.
    const SETTLING_WALKS: u64 = 5_000;

    /// A [`World`] whose daemon answers by its session's rules and says each
    /// `Ended` on a stream the set reads later, with what the set told for
    /// each pair. It checks every answer told against what the daemon holds.
    struct Settling {
        world: World,
        /// Whether the daemon refuses `Later` a subscribe of a pair it
        /// holds, and goes on holding the pair.
        busy: bool,
        /// The answer last told for each pair's spec.
        told: BTreeMap<&'static str, Result<Held, Refusal>>,
        /// The pairs whose `Ended` the daemon said and the set has not read.
        unread: BTreeSet<&'static str>,
        /// How many requests the set sent.
        requests: usize,
    }

    impl Settling {
        fn new(seed: u64, busy: bool) -> Self {
            let mut world = World::new();
            world.log.push(format!("seed {seed}, busy: {busy}"));
            Self {
                world,
                busy,
                told: BTreeMap::new(),
                unread: BTreeSet::new(),
                requests: 0,
            }
        }

        /// Take in what a call on the set did: an answer told `Ok` is of a
        /// pair the daemon holds with the wanted spec, and one told `Err` is
        /// of a pair the daemon does not hold.
        fn take(&mut self, step: &str, effects: &[Effect]) {
            self.requests += self.world.absorb(step, effects);
            for effect in effects {
                match effect {
                    Effect::Answer { pair: of, answer } => {
                        let symbol = symbol_of(of);
                        let held = self.world.daemon.get(symbol);
                        if answer.is_ok() && held != self.world.want.get(symbol) {
                            self.world.fail(&format!(
                                "`Ok` is told for {symbol} and the daemon holds {held:?}"
                            ));
                        }
                        if answer.is_err() && held.is_some() {
                            self.world.fail(&format!(
                                "`Err` is told for {symbol} and the daemon holds it"
                            ));
                        }
                        self.told.insert(symbol, answer.clone());
                    }
                    Effect::Unanswer(of) => {
                        self.told.remove(symbol_of(of));
                    }
                    _ => {}
                }
            }
        }

        fn subscribe(&mut self, symbol: &'static str, wanted: SubscriptionSpec) {
            self.world.calls += 1;
            self.world.waiting.insert(self.world.calls);
            self.world.want.insert(symbol, wanted.clone());
            let effects = self.world.set.subscribe(wanted, self.world.calls);
            self.take(&format!("subscribe {symbol}"), &effects);
        }

        fn unsubscribe(&mut self, symbol: &'static str) {
            self.world.want.remove(symbol);
            self.told.remove(symbol);
            let effects = self.world.set.unsubscribe(&pair(symbol));
            self.take(&format!("unsubscribe {symbol}"), &effects);
        }

        /// The daemon carries `flight` out as its session stands, and this
        /// is its answer. It says the `Ended` of a pair it lets go.
        fn carried_out(&mut self, symbol: &'static str, flight: &Flight) -> Outcome {
            let outcome = self.world.carried_out(symbol, flight);
            if outcome == Outcome::Unsubscribed {
                self.unread.insert(symbol);
            }
            outcome
        }

        /// Answer `symbol`'s request in flight. `how`: 1 is carried out and
        /// left without an answer; 2 is lost; 3 is refused `Later` with the
        /// session as it was, which a daemon that is not busy answers only
        /// for a pair it does not hold; anything else is answered as the
        /// session stands.
        fn answer(&mut self, symbol: &'static str, how: u64) {
            let Some(flight) = self.world.flight.remove(symbol) else {
                return;
            };
            let later = match flight {
                Flight::Subscribe(_) => self.busy || !self.world.daemon.contains_key(symbol),
                Flight::Unsubscribe => true,
            };
            let outcome = match how {
                1 => {
                    self.carried_out(symbol, &flight);
                    Outcome::TimedOut
                }
                2 => Outcome::TimedOut,
                3 if later => Outcome::Refused(refusal(Verdict::Later)),
                _ => self.carried_out(symbol, &flight),
            };
            let step = format!("answer {symbol} {flight:?} {outcome:?}");
            let effects = self
                .world
                .set
                .answered(&pair(symbol), outcome, self.world.now);
            self.take(&step, &effects);
        }

        /// The daemon ends `symbol` of its own, and says so on the stream.
        fn daemon_ends(&mut self, symbol: &'static str) {
            if self.world.daemon.remove(symbol).is_some() {
                self.unread.insert(symbol);
                self.world.log.push(format!("the daemon ends {symbol}"));
            }
        }

        /// The `Ended` the daemon said of `symbol` is read, if it said one.
        fn read_ended(&mut self, symbol: &'static str) {
            if self.unread.remove(symbol) {
                let effects = self
                    .world
                    .set
                    .ended_by_daemon(&pair(symbol), self.world.now);
                self.take(&format!("an Ended of {symbol} is read"), &effects);
            }
        }

        fn tick(&mut self, wait: Duration) {
            self.world.now += wait;
            let effects = self.world.set.tick(self.world.now);
            self.take(&format!("tick +{wait:?}"), &effects);
        }

        fn link_up(&mut self) {
            self.world.drop_link();
            self.unread.clear();
            self.world.link = true;
            let effects = self.world.set.link_up();
            self.take("link up", &effects);
        }

        /// One thing that happens, chosen by `walk`.
        fn step(&mut self, walk: &mut Walk) {
            let symbol = walk.pick(&SYMBOLS);
            match walk.below(13) {
                0 | 1 => self.subscribe(symbol, spec(symbol)),
                2 => self.subscribe(symbol, backfill(symbol)),
                3 => self.unsubscribe(symbol),
                4..=7 => {
                    let how = walk.below(5);
                    self.answer(symbol, how);
                }
                8 => self.daemon_ends(symbol),
                9 => self.read_ended(symbol),
                10 | 11 => self.tick(walk.pick(&[ms(100), ms(1_000), ms(60_000)])),
                _ => {
                    if walk.below(4) == 0 {
                        self.link_up();
                    }
                }
            }
        }

        /// On the link that is up, with every `Ended` read, every request
        /// answered as the session stands and time passing: the daemon comes
        /// to hold what is wanted and nothing else, each wanted pair is told
        /// `Ok`, no call waits, and then nothing more is asked.
        fn settle(&mut self) {
            self.world.log.push("-- settle --".to_owned());
            let before = self.requests;
            for _ in 0..400 {
                for symbol in SYMBOLS {
                    self.read_ended(symbol);
                    self.answer(symbol, 0);
                }
                let sent = self.requests;
                if self.world.flight.is_empty() && self.unread.is_empty() {
                    self.tick(Duration::from_hours(1));
                    if self.requests == sent {
                        break;
                    }
                }
            }
            let world = &self.world;
            if self.requests - before > 40 {
                let requests = self.requests - before;
                world.fail(&format!("{requests} requests to settle"));
            }
            if world.daemon != world.want {
                let (daemon, want) = (&world.daemon, &world.want);
                world.fail(&format!("the daemon holds {daemon:?}, wanted is {want:?}"));
            }
            for symbol in world.want.keys() {
                let told = self.told.get(symbol);
                if !matches!(told, Some(Ok(_))) {
                    world.fail(&format!("{symbol} is held and told {told:?}"));
                }
            }
            if !world.waiting.is_empty() {
                world.fail("a call still waits though its spec is held");
            }
            let sent = self.requests;
            for _ in 0..100 {
                self.tick(Duration::from_hours(1));
            }
            if self.requests != sent {
                self.world.fail("asked again with nothing new read");
            }
        }
    }

    /// The symbol of `of`, a pair of the walks.
    fn symbol_of(of: &SubscriptionRef) -> &'static str {
        let symbol = SYMBOLS.into_iter().find(|symbol| pair(symbol) == *of);
        symbol.expect("a pair of the walk")
    }

    /// One walk of a [`Settling`] world, which then settles.
    fn settling_walk(seed: u64, busy: bool) {
        let mut walk = Walk(seed);
        let mut settling = Settling::new(seed, busy);
        let steps = 4 + walk.below(20);
        settling.link_up();
        for _ in 0..steps {
            settling.step(&mut walk);
        }
        if !settling.world.link {
            settling.link_up();
        }
        settling.settle();
    }

    #[test]
    fn walks_settle_as_the_daemon_holds() {
        for seed in 0..SETTLING_WALKS {
            settling_walk(seed, false);
        }
    }

    #[test]
    fn walks_with_a_busy_daemon_tell_err_only_for_a_pair_not_held() {
        for seed in 0..SETTLING_WALKS {
            settling_walk(seed, true);
        }
    }

    /// The wanted set, the fold and the slots together, as the feed's task
    /// joins them, around a model of the daemon's session and its stream and
    /// a consumer that reads when the walk says.
    mod together {
        use std::collections::{BTreeMap, BTreeSet, VecDeque};
        use std::time::{Duration, Instant};

        use datamancer_core::{
            Control, ControlKind, MarketDataState, MarketEvent, SubscriptionState, Timestamp,
        };

        use super::super::{Effect, Outcome, Request, Wanted};
        use super::{SYMBOLS, Walk, alpaca, ms, symbol_of};
        use crate::codes::{Refusal, Verdict};
        use crate::feed::events::{Shared, Slots, lock};
        use crate::feed::fake::{backfill, opened, pair, refusal, spec};
        use crate::feed::fold::{Acceptance, Fold, LinkReads};
        use crate::feed::{FeedPolicy, Held, LinkState};
        use crate::spec::SubscriptionSpec;

        /// How many walks a test makes.
        pub(super) const WALKS: u64 = 20_000;

        /// How many walks the test of a busy daemon makes: the walks in
        /// which a busy daemon's refusal changes what a pair reads are few.
        pub(super) const BUSY_WALKS: u64 = 50_000;

        /// How many walks each test of a harsh daemon makes for one set of
        /// rules: past the first walk in which the daemon refuses for good a
        /// pair it holds and the feed has no word of that yet.
        pub(super) const HARSH_WALKS: u64 = 12_000;

        /// As [`HARSH_WALKS`], for a daemon that is busy too: that walk
        /// comes later.
        pub(super) const HARSH_BUSY_WALKS: u64 = 36_000;

        /// How many walks the test of pairs let go makes for one set of
        /// rules, with a link and without.
        pub(super) const LET_GO_WALKS: u64 = 10_000;

        const REALTIME: SubscriptionState = SubscriptionState::Up {
            data: MarketDataState::Realtime,
        };
        const DELAYED: SubscriptionState = SubscriptionState::Up {
            data: MarketDataState::Delayed,
        };

        /// What a walk's daemon and consumer may do.
        #[derive(Debug, Clone, Copy)]
        pub(super) struct Rules {
            /// Whether the daemon refuses a subscribe `Later` with its
            /// session as it stands, a pair it holds included.
            pub(super) busy: bool,
            /// Whether the consumer unsubscribes a pair whose subscribe has
            /// no answer yet.
            pub(super) unsubscribes_unanswered: bool,
            /// Whether the daemon answers some requests `Relink`, refuses an
            /// unsubscribe `Later`, and refuses for good a subscribe of a
            /// pair it holds, and the link goes unresponsive and recovers.
            pub(super) harsh: bool,
        }

        struct Sim {
            rules: Rules,
            set: Wanted,
            shared: Shared,
            now: Instant,
            /// The daemon's session: the spec held, and whether it has ended.
            held: BTreeMap<&'static str, (SubscriptionSpec, bool)>,
            /// The last state the daemon put on the stream for each pair.
            emitted: BTreeMap<&'static str, SubscriptionState>,
            /// The link's stream, not yet read.
            stream: VecDeque<MarketEvent>,
            /// Sent, and not yet come to the daemon.
            flight: BTreeMap<&'static str, Request>,
            /// Answered by the daemon, the answer not yet with the feed.
            replies: BTreeMap<&'static str, Outcome>,
            want: BTreeMap<&'static str, SubscriptionSpec>,
            /// The last state the consumer was given for each pair.
            given: BTreeMap<&'static str, SubscriptionState>,
            calls: u64,
            requests: usize,
            links: u32,
            log: Vec<String>,
            /// The answer last told for each pair's spec.
            told: BTreeMap<&'static str, Result<Held, Refusal>>,
            /// The calls not yet resolved.
            waiting: BTreeSet<u64>,
            /// Whether the link reads unresponsive.
            silent: bool,
        }

        impl Sim {
            fn new(seed: u64, rules: Rules) -> Self {
                let shared = Slots::new(Fold::new(|| Timestamp(7)));
                {
                    let mut slots = lock(&shared);
                    slots.fold.new_link();
                    slots.fold.link(LinkReads::Up);
                }
                let mut set = Wanted::new(&FeedPolicy::default());
                assert_eq!(set.link_up(), []);
                Self {
                    rules,
                    set,
                    shared,
                    now: Instant::now(),
                    held: BTreeMap::new(),
                    emitted: BTreeMap::new(),
                    stream: VecDeque::new(),
                    flight: BTreeMap::new(),
                    replies: BTreeMap::new(),
                    want: BTreeMap::new(),
                    given: BTreeMap::new(),
                    calls: 0,
                    requests: 0,
                    links: 1,
                    log: vec![format!("seed {seed}, {rules:?}")],
                    told: BTreeMap::new(),
                    waiting: BTreeSet::new(),
                    silent: false,
                }
            }

            fn fail(&self, why: &str) -> ! {
                panic!("{why}\nwalk:\n  {}", self.log.join("\n  "));
            }

            /// The spec the daemon's session holds for `symbol`, not ended.
            fn live(&self, symbol: &str) -> Option<&SubscriptionSpec> {
                let held = self.held.get(symbol).filter(|(_, ended)| !ended);
                held.map(|(spec, _)| spec)
            }

            /// The daemon says `state` of `symbol` on the stream, when it
            /// differs from the last it said.
            fn emit(&mut self, symbol: &'static str, state: SubscriptionState) {
                if self.emitted.get(symbol) == Some(&state) {
                    return;
                }
                self.emitted.insert(symbol, state);
                self.log
                    .push(format!("  the daemon says {symbol} {state:?}"));
                self.stream.push_back(MarketEvent::Control(Control {
                    at: Timestamp(1),
                    kind: ControlKind::Stream {
                        subscription: pair(symbol),
                        state,
                    },
                }));
            }

            /// Take in what `effect` tells the consumer: an answer told is
            /// of a wanted pair, and `Err` only of a pair the daemon does
            /// not hold; a call resolves once.
            fn told(&mut self, effect: &Effect) {
                match effect {
                    Effect::Answer { pair: of, answer } => {
                        let symbol = symbol_of(of);
                        if answer.is_err() && self.live(symbol).is_some() {
                            self.fail(&format!(
                                "`Err` is told for {symbol} and the daemon holds it"
                            ));
                        }
                        if !self.want.contains_key(symbol) {
                            self.fail(&format!("an answer is told for {symbol}, not wanted"));
                        }
                        self.told.insert(symbol, answer.clone());
                    }
                    Effect::Unanswer(of) => {
                        self.told.remove(symbol_of(of));
                    }
                    Effect::Resolve { waiter, .. } if !self.waiting.remove(waiter) => {
                        self.fail(&format!("call {waiter} resolved twice"));
                    }
                    _ => {}
                }
            }

            /// Do what the set asked, as the feed's task does: a new link
            /// follows when the set asked for one.
            fn apply(&mut self, step: &str, effects: Vec<Effect>) {
                self.log.push(format!("{step} -> {effects:?}"));
                for effect in &effects {
                    self.told(effect);
                }
                let mut relink = false;
                {
                    let mut slots = lock(&self.shared);
                    for effect in effects {
                        match effect {
                            Effect::Unanswered(of) => {
                                slots.fold.acceptance(&of, Acceptance::Unanswered);
                            }
                            Effect::Accepted(of) => slots.accepted(&of),
                            Effect::AlreadyHeld(of) => slots.already_held(&of),
                            Effect::NotAccepted(of) => {
                                slots.fold.acceptance(&of, Acceptance::NotAccepted);
                            }
                            Effect::Send(request) => {
                                let symbol = symbol_of(&request.pair());
                                assert!(!self.flight.contains_key(symbol));
                                assert!(!self.replies.contains_key(symbol));
                                self.requests += 1;
                                self.flight.insert(symbol, request);
                            }
                            Effect::LetGo(of) => slots.fold.drop_pair(&of),
                            Effect::Relink => relink = true,
                            _ => {}
                        }
                    }
                }
                if relink {
                    self.new_link();
                }
            }

            fn subscribe(&mut self, symbol: &'static str, wanted: SubscriptionSpec) {
                self.calls += 1;
                self.waiting.insert(self.calls);
                lock(&self.shared).fold.want(pair(symbol));
                self.want.insert(symbol, wanted.clone());
                let effects = self.set.subscribe(wanted, self.calls);
                self.apply(&format!("subscribe {symbol}"), effects);
            }

            /// Unsubscribe `symbol`, unless its subscribe has no answer yet
            /// and the walk's consumer waits for one.
            fn unsubscribe(&mut self, symbol: &'static str) {
                let sent = matches!(self.flight.get(symbol), Some(Request::Subscribe(_)));
                let answered = matches!(
                    self.replies.get(symbol),
                    Some(Outcome::Accepted(_) | Outcome::Refused(_) | Outcome::TimedOut)
                ) && self.want.contains_key(symbol);
                if (sent || answered) && !self.rules.unsubscribes_unanswered {
                    return;
                }
                lock(&self.shared).forget(&pair(symbol));
                self.want.remove(symbol);
                self.told.remove(symbol);
                let effects = self.set.unsubscribe(&pair(symbol));
                self.apply(&format!("unsubscribe {symbol}"), effects);
            }

            /// The request in flight comes to the daemon. `how`: 1 loses it;
            /// 2 fails the open of a pair not held, `Later`; 3 refuses a
            /// subscribe `Later` with the session as it stands, when the
            /// daemon is busy, and an unsubscribe, when it is harsh; 4
            /// refuses for good a pair not held, and one it holds when it is
            /// harsh; 5 asks for a new link; anything else is the session's
            /// rules.
            fn process(&mut self, symbol: &'static str, how: u64) {
                let Some(request) = self.flight.remove(symbol) else {
                    return;
                };
                let live = self.live(symbol).cloned();
                let outcome = match (&request, how) {
                    (_, 1) => Outcome::TimedOut,
                    (_, 5) => Outcome::Refused(refusal(Verdict::Relink)),
                    (Request::Unsubscribe(_), 3) if self.rules.harsh => {
                        Outcome::Refused(refusal(Verdict::Later))
                    }
                    (Request::Subscribe(_), 3) if self.rules.busy => {
                        Outcome::Refused(refusal(Verdict::Later))
                    }
                    (Request::Subscribe(_), 4) if self.rules.harsh => {
                        Outcome::Refused(refusal(Verdict::Refused))
                    }
                    (Request::Subscribe(sent), _) => match live {
                        Some(held) if held == *sent => {
                            Outcome::Refused(refusal(Verdict::AlreadySo))
                        }
                        Some(_) => Outcome::Refused(refusal(Verdict::Refused)),
                        None if how == 2 => {
                            self.emit(symbol, SubscriptionState::Pending);
                            self.emit(symbol, SubscriptionState::Ended);
                            Outcome::Refused(refusal(Verdict::Later))
                        }
                        None if how == 4 => Outcome::Refused(refusal(Verdict::Refused)),
                        None => {
                            self.emit(symbol, SubscriptionState::Pending);
                            self.held.insert(symbol, (sent.clone(), false));
                            Outcome::Accepted(opened())
                        }
                    },
                    (Request::Unsubscribe(_), _) => match self.held.remove(symbol) {
                        Some(_) => {
                            self.emit(symbol, SubscriptionState::Ended);
                            Outcome::Unsubscribed
                        }
                        None => Outcome::Refused(refusal(Verdict::AlreadySo)),
                    },
                };
                self.log
                    .push(format!("  the daemon answers {symbol} {outcome:?}"));
                self.replies.insert(symbol, outcome);
            }

            /// The daemon's answer comes to the feed, or, `lost`, the request
            /// times out.
            fn deliver(&mut self, symbol: &'static str, lost: bool) {
                let Some(outcome) = self.replies.remove(symbol) else {
                    return;
                };
                let outcome = if lost { Outcome::TimedOut } else { outcome };
                let effects = self.set.answered(&pair(symbol), outcome, self.now);
                self.apply(&format!("answer {symbol}, lost: {lost}"), effects);
            }

            /// The daemon says `state` of a pair it holds that has not ended.
            fn daemon_state(&mut self, symbol: &'static str, state: SubscriptionState) {
                if self.live(symbol).is_some() {
                    self.emit(symbol, state);
                }
            }

            /// The daemon ends a pair it holds.
            fn daemon_ends(&mut self, symbol: &'static str) {
                if let Some((_, ended)) = self.held.get_mut(symbol)
                    && !*ended
                {
                    *ended = true;
                    self.emit(symbol, SubscriptionState::Ended);
                }
            }

            /// The consumer is given `event`.
            fn give(&mut self, event: &MarketEvent, from: &str) {
                if let MarketEvent::Control(Control {
                    kind:
                        ControlKind::Stream {
                            subscription,
                            state,
                        },
                    ..
                }) = event
                {
                    let symbol = symbol_of(subscription);
                    self.log.push(format!(
                        "  the consumer is given {symbol} {state:?} ({from})"
                    ));
                    self.given.insert(symbol, *state);
                }
            }

            /// The consumer is given every state the fold owes.
            fn owed(&mut self) {
                loop {
                    let owed = lock(&self.shared).fold.owed();
                    let Some(event) = owed else { break };
                    self.give(&event, "the fold");
                }
            }

            /// The consumer reads up to `count` of the stream's events, what
            /// the fold owes before each, as the feed's events do.
            fn read(&mut self, count: u64) {
                for _ in 0..count {
                    self.owed();
                    let Some(event) = self.stream.pop_front() else {
                        break;
                    };
                    let forwarded = lock(&self.shared).read(event);
                    if let Some(event) = forwarded {
                        self.give(&event, "the stream");
                    }
                }
                self.owed();
            }

            /// The task takes what the slots noted.
            fn notes(&mut self) {
                let ended = lock(&self.shared).take_ended();
                for of in ended {
                    let effects = self.set.ended_by_daemon(&of, self.now);
                    self.apply(&format!("noted ended {}", symbol_of(&of)), effects);
                }
            }

            /// The link is lost and another comes up, its session holding
            /// nothing.
            fn new_link(&mut self) {
                self.set.link_down();
                self.held.clear();
                self.emitted.clear();
                self.stream.clear();
                self.flight.clear();
                self.replies.clear();
                self.silent = false;
                self.links += 1;
                let up = LinkState::Up {
                    epoch: self.links,
                    daemon_version: String::new(),
                    responsive: true,
                };
                {
                    let mut slots = lock(&self.shared);
                    slots.link_ended(self.links - 1);
                    slots.link_up(self.links, Box::new(futures::stream::empty()), up);
                }
                self.owed();
                let effects = self.set.link_up();
                self.apply("new link", effects);
            }

            fn tick(&mut self, wait: Duration) {
                self.now += wait;
                let effects = self.set.tick(self.now);
                self.apply(&format!("tick +{wait:?}"), effects);
            }

            /// The link goes unresponsive, or recovers.
            fn toggle_silent(&mut self) {
                self.silent = !self.silent;
                let state = LinkState::Up {
                    epoch: self.links,
                    daemon_version: String::new(),
                    responsive: !self.silent,
                };
                let reads = if self.silent {
                    LinkReads::Down
                } else {
                    LinkReads::Up
                };
                lock(&self.shared).link_reads(reads, state);
                self.log.push(format!("silent: {}", self.silent));
            }

            /// The pairs' provider changes state: a pair refused for good is
            /// asked for again.
            fn provider_changed(&mut self) {
                let effects = self.set.provider_changed(&alpaca(), self.now);
                self.apply("provider changed", effects);
            }

            /// One thing that happens, chosen by `walk`.
            fn step(&mut self, walk: &mut Walk) {
                let symbol = walk.pick(&SYMBOLS);
                match walk.below(16) {
                    0 | 1 => self.subscribe(symbol, spec(symbol)),
                    2 => self.subscribe(symbol, backfill(symbol)),
                    3 => self.unsubscribe(symbol),
                    4 | 5 => {
                        let how = walk.below(8).min(3);
                        let how = if how == 3 { walk.pick(&[0, 3, 4]) } else { how };
                        let how = if self.rules.harsh && walk.below(10) == 0 {
                            5
                        } else {
                            how
                        };
                        self.process(symbol, how);
                    }
                    6 | 7 => {
                        let lost = walk.below(6) == 0;
                        self.deliver(symbol, lost);
                    }
                    8 => self.daemon_ends(symbol),
                    9 => self.daemon_state(symbol, walk.pick(&[REALTIME, DELAYED, REALTIME])),
                    10 | 11 => self.read(1 + walk.below(4)),
                    12 => self.notes(),
                    13 | 14 => self.tick(walk.pick(&[ms(100), ms(600), ms(60_000)])),
                    _ => match walk.below(if self.rules.harsh { 6 } else { 4 }) {
                        0 => self.provider_changed(),
                        1 => self.new_link(),
                        4 | 5 => self.toggle_silent(),
                        _ => {
                            self.read(u64::MAX);
                            self.notes();
                        }
                    },
                }
            }

            /// On the link that is up, with every request answered by the
            /// session's rules, everything read and time passing: the daemon
            /// comes to hold what is wanted and nothing else, and each wanted
            /// pair reads the last state the daemon said of it.
            fn settle(&mut self) {
                self.log.push("-- settle --".to_owned());
                if self.silent {
                    self.toggle_silent();
                }
                let before = self.requests;
                for round in 0..200 {
                    for symbol in SYMBOLS {
                        self.process(symbol, 0);
                        self.deliver(symbol, false);
                    }
                    self.read(u64::MAX);
                    self.notes();
                    self.provider_changed();
                    if self.flight.is_empty() && self.replies.is_empty() {
                        let sent = self.requests;
                        self.tick(Duration::from_hours(1));
                        if self.requests == sent {
                            break;
                        }
                    }
                    if round == 199 {
                        self.fail("the feed never settles");
                    }
                }
                self.read(u64::MAX);
                if self.requests - before > 40 {
                    self.fail("too many requests to settle");
                }
                for symbol in SYMBOLS {
                    let live = self.live(symbol);
                    let want = self.want.get(symbol);
                    if live != want {
                        self.fail(&format!(
                            "the daemon holds {live:?} of {symbol}, wanted is {want:?}"
                        ));
                    }
                    let (given, said) = (self.given.get(symbol), self.emitted.get(symbol));
                    if want.is_some() && given != said {
                        self.fail(&format!(
                            "{symbol} reads {given:?} and the daemon last said {said:?}"
                        ));
                    }
                    let told = self.told.get(symbol);
                    if want.is_some() && !matches!(told, Some(Ok(_))) {
                        self.fail(&format!("{symbol} is held and told {told:?}"));
                    }
                }
                if !self.waiting.is_empty() {
                    let waiting = &self.waiting;
                    self.fail(&format!("calls {waiting:?} still wait"));
                }
            }
        }

        /// The steps of one walk, and its provider's change of state after
        /// them.
        fn walked(seed: u64, rules: Rules) -> Sim {
            let mut walk = Walk(seed);
            let mut sim = Sim::new(seed, rules);
            let steps = 4 + walk.below(24);
            for _ in 0..steps {
                sim.step(&mut walk);
            }
            sim.provider_changed();
            sim
        }

        /// One walk, which settles, or whose link is lost with none to
        /// follow; then every pair is unsubscribed and, `linked`, it settles
        /// again. The set knows no pair, nor does the fold on a link, and no
        /// call waits.
        pub(super) fn walk_then_let_go(seed: u64, rules: Rules, linked: bool) {
            let mut sim = walked(seed, rules);
            if linked {
                sim.settle();
            } else {
                // The link is lost with whatever is in flight, and none follows.
                sim.set.link_down();
                sim.held.clear();
                sim.flight.clear();
                sim.replies.clear();
                lock(&sim.shared).link_ended(sim.links);
            }
            sim.rules.unsubscribes_unanswered = true;
            for symbol in SYMBOLS {
                sim.unsubscribe(symbol);
            }
            if linked {
                sim.settle();
            }
            if !sim.set.pairs.is_empty() {
                let pairs = format!("{:?}", sim.set.pairs);
                sim.fail(&format!("the set still knows {pairs}"));
            }
            let fold = format!("{:?}", lock(&sim.shared).fold);
            if linked && fold.contains("Pair {") {
                sim.fail(&format!("the fold still knows a pair: {fold}"));
            }
            if !sim.waiting.is_empty() {
                sim.fail("a call still waits");
            }
        }

        /// One walk, which then settles.
        pub(super) fn walk(seed: u64, rules: Rules) {
            walked(seed, rules).settle();
        }
    }

    #[test]
    fn a_settled_pair_reads_what_the_daemon_last_said() {
        let rules = together::Rules {
            busy: false,
            unsubscribes_unanswered: false,
            harsh: false,
        };
        for seed in 0..together::WALKS {
            together::walk(seed, rules);
        }
    }

    #[test]
    fn with_a_busy_daemon_a_settled_pair_reads_what_the_daemon_last_said() {
        let rules = together::Rules {
            busy: true,
            unsubscribes_unanswered: false,
            harsh: false,
        };
        for seed in 0..together::BUSY_WALKS {
            together::walk(seed, rules);
        }
    }

    #[test]
    fn a_pair_unsubscribed_during_its_subscribe_settles_reading_what_the_daemon_last_said() {
        let rules = together::Rules {
            busy: false,
            unsubscribes_unanswered: true,
            harsh: false,
        };
        for seed in 0..together::WALKS {
            together::walk(seed, rules);
        }
    }

    #[test]
    fn with_a_busy_daemon_a_pair_unsubscribed_during_its_subscribe_settles() {
        let rules = together::Rules {
            busy: true,
            unsubscribes_unanswered: true,
            harsh: false,
        };
        for seed in 0..together::BUSY_WALKS {
            together::walk(seed, rules);
        }
    }

    #[test]
    fn with_a_harsh_daemon_and_link_a_settled_pair_reads_what_the_daemon_last_said() {
        for unsubscribes_unanswered in [false, true] {
            let rules = together::Rules {
                busy: false,
                unsubscribes_unanswered,
                harsh: true,
            };
            for seed in 0..together::HARSH_WALKS {
                together::walk(seed, rules);
            }
        }
    }

    #[test]
    fn with_a_harsh_and_busy_daemon_a_settled_pair_reads_what_the_daemon_last_said() {
        for unsubscribes_unanswered in [false, true] {
            let rules = together::Rules {
                busy: true,
                unsubscribes_unanswered,
                harsh: true,
            };
            for seed in 0..together::HARSH_BUSY_WALKS {
                together::walk(seed, rules);
            }
        }
    }

    #[test]
    fn walks_whose_pairs_are_then_unsubscribed_leave_no_pair_known() {
        for busy in [false, true] {
            let rules = together::Rules {
                busy,
                unsubscribes_unanswered: true,
                harsh: true,
            };
            for seed in 0..together::LET_GO_WALKS {
                together::walk_then_let_go(seed, rules, true);
                together::walk_then_let_go(seed, rules, false);
            }
        }
    }
}
