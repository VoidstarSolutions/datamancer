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
//! - The spec sent for a pair is settled when a link comes up, from the
//!   pair's resume point as it is then given: a wanted backfill the daemon
//!   held before is sent from [`RESUME_STEP_NS`] after that point, and no
//!   earlier than the wanted spec's own start; any other spec is sent as it
//!   was given. Every subscribe of the pair on that link sends that spec, so
//!   one asked again after a request left without an answer, or after an
//!   `Ended`, is asked as the daemon may hold it.
//! - The daemon replays from the start it is sent, that start included. A
//!   backfill so taken up skips no event whose `source_ts` is later than the
//!   resume point, and replays none at the resume point itself: an event
//!   that shares the `source_ts` of the last one given, and was not given,
//!   is not replayed. Bars sent again for a period in progress carry one
//!   `source_ts`, and are the common case.
//! - A backfill the daemon held before and refuses as `backfill_too_old` or
//!   `backfill_not_in_past` is asked at once as an unseeded live
//!   subscription, for the rest of the link: the refusal is no answer and
//!   takes no step of the backoff. While the daemon may hold the pair, the
//!   pair is unsubscribed first. The same refusal of a spec the daemon never
//!   held is told as any refusal is.
//! - The first time the daemon holds a pair for a spec is told as
//!   [`Effect::FirstHeld`], before the acceptance: what the consumer was
//!   given for the pair until then moves no resume point of that spec's.
//! - An accepted subscribe is told as [`Effect::Accepted`] only when the
//!   daemon answers that it created the subscription with the scope the
//!   subscribe asked for, and as [`Effect::Joined`] otherwise: a subscribe
//!   that joins a session already open is served what that session's
//!   creator asked for, and no backfill of its own. Both hold the pair and
//!   tell the same answer; only the first lets the pair's data move the
//!   resume point the next link's spec is settled from.
//! - Each subscribe sent is told as [`Effect::Unanswered`], and how it ended
//!   is told once, whichever spec is wanted by then: as
//!   [`Effect::Accepted`], [`Effect::Joined`] or [`Effect::AlreadyHeld`]
//!   when the daemon so holds the pair for its wanted spec, and as
//!   [`Effect::AskEnded`] in
//!   every other case. A link that ends, a `Relink` verdict included, ends
//!   every subscribe sent on it.
//!
//! The set is pure: it holds no channel and waits for nothing, and its only
//! clock is the `now` it is given.

use std::collections::BTreeMap;
use std::mem;
use std::time::Instant;

use datamancer_core::{LiveScope, ProviderId, Subscribed, SubscriptionRef, Timestamp};

use super::fold::AskEnd;
use super::policy::{Backoff, FeedPolicy, after};
use super::{Held, NoAnswer};
use crate::codes::{Code, Refusal, Verdict};
use crate::spec::{SubscriptionSpec, UnsubscribeSpec};

/// A request to send on the current link.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Request {
    /// Subscribe the spec: the wanted one, or the one sent in its place on
    /// the current link.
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
    /// The pair's current spec took the place of another, and has no
    /// answer: an answer told for the spec before it, and not yet read by
    /// the consumer, is not for it, and neither is the data given for the
    /// pair, nor what the link's stream still holds of that spec's
    /// subscriptions.
    Unanswer(SubscriptionRef),
    /// Resolve one subscribe call.
    Resolve {
        /// The call, as [`Wanted::subscribe`] was given it.
        waiter: u64,
        /// What it resolves with.
        with: Result<Held, NoAnswer>,
    },
    /// A subscribe of the pair's spec is sent on the current link, by the
    /// [`Send`](Self::Send) that follows, and has no answer yet. How it
    /// ends is told once, unless the link ends first: as
    /// [`Accepted`](Self::Accepted), [`Joined`](Self::Joined) or
    /// [`AlreadyHeld`](Self::AlreadyHeld) when the daemon so holds the pair
    /// for its wanted spec, and as [`AskEnded`](Self::AskEnded) otherwise.
    Unanswered(SubscriptionRef),
    /// The pair's subscribe in flight ended, and the daemon does not hold
    /// the pair for its wanted spec by it: it was refused or left without
    /// an answer, or it was sent for a spec that is wanted no more.
    AskEnded {
        /// The pair the subscribe was of.
        pair: SubscriptionRef,
        /// What the subscribe did to the link's session.
        end: AskEnd,
    },
    /// The daemon holds the pair for its wanted spec, which it had not held
    /// before: what the consumer was given for the pair so far moves no
    /// resume point of that spec's. The [`Accepted`](Self::Accepted),
    /// [`Joined`](Self::Joined) or [`AlreadyHeld`](Self::AlreadyHeld) that
    /// says how follows.
    FirstHeld(SubscriptionRef),
    /// The pair's subscribe is accepted on the current link, and the daemon
    /// created the subscription with the scope it was sent: its data is the
    /// spec's, and moves the pair's resume point.
    Accepted(SubscriptionRef),
    /// The pair's subscribe is accepted on the current link, and the
    /// subscription is not one the daemon created with the scope it was
    /// sent: the subscribe joined a session already open, which carries
    /// what its creator asked for. The pair is held as by
    /// [`Accepted`](Self::Accepted), and its data moves no resume point.
    Joined(SubscriptionRef),
    /// The pair's subscribe was answered `AlreadySo` on the current link:
    /// the session holds the pair as it did before the ask.
    AlreadyHeld(SubscriptionRef),
    /// The pair's wanted spec is refused on the current link, and the
    /// daemon does not hold the pair.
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
    /// A subscribe of this spec, as it was sent, is in flight.
    Subscribing(SubscriptionSpec),
    /// The daemon holds the pair with this spec, as it was sent, or with one
    /// that is not known (`None`).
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
    /// Whether the daemon has held the pair for `want`, on any link.
    held_before: bool,
    /// The spec sent for `want` on the current link, when it is not `want`
    /// itself: a backfill from the pair's resume point, or the live
    /// subscription a refused backfill falls back to.
    sent: Option<SubscriptionSpec>,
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

/// How far after a pair's resume point, in nanoseconds, a backfill that
/// takes the pair's data up starts. The daemon replays from its start, that
/// start included, so the event at the resume point is not given twice, and
/// neither is any other event that shares its `source_ts`.
const RESUME_STEP_NS: i64 = 1;

/// `spec` as a backfill is sent to take its data up after `resume`, the
/// `source_ts` of the last data event given for its pair: from
/// [`RESUME_STEP_NS`] after it, and no earlier than `spec` itself starts.
/// `None` when `spec` is sent as it is: it asks for no backfill, or starts
/// later.
fn resumed(spec: &SubscriptionSpec, resume: Timestamp) -> Option<SubscriptionSpec> {
    let from = spec.scope.backfill_from()?;
    let next = Timestamp(resume.0.saturating_add(RESUME_STEP_NS));
    (next > from).then(|| spec.clone().with_backfill_from(next))
}

/// `spec` as the live subscription a refused backfill falls back to: with
/// no seed, as a backfill has none.
fn live(spec: &SubscriptionSpec) -> SubscriptionSpec {
    let mut live = spec.clone();
    live.scope = LiveScope::unseeded();
    live
}

/// Whether `outcome` says the daemon created a subscription with the scope
/// `sent` asks for. A subscribe that joins a session already open is served
/// what that session's creator asked for, whatever `sent` asks.
fn created_as_sent(outcome: &Outcome, sent: &SubscriptionSpec) -> bool {
    matches!(outcome, Outcome::Accepted(Subscribed::Created { 0: scope, .. }) if *scope == sent.scope)
}

impl Pair {
    /// Whether `spec` is the wanted spec.
    fn wants(&self, spec: &SubscriptionSpec) -> bool {
        self.want.as_ref() == Some(spec)
    }

    /// Settle the spec sent for the wanted one on a link that has come up.
    /// `resume` is the `source_ts` of the last data event given for the
    /// pair. A spec the daemon never held is sent as it was given: the data
    /// given was not its own.
    fn fix_sent(&mut self, resume: Option<Timestamp>) {
        let held_before = self.held_before;
        let resumed = |spec| resumed(spec, resume.filter(|_| held_before)?);
        self.sent = self.want.as_ref().and_then(resumed);
    }

    /// The spec a subscribe for the wanted one sends on the current link.
    fn sending(&self) -> Option<&SubscriptionSpec> {
        self.sent.as_ref().or(self.want.as_ref())
    }

    /// The wanted spec stops being wanted: nothing of it is kept.
    fn unwant(&mut self) {
        self.told = None;
        self.settling = None;
        self.held_before = false;
        self.sent = None;
        self.want = None;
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

    /// Whether `outcome` refuses the wanted spec's backfill in a way an
    /// unseeded live subscription gets past: the daemon held the spec
    /// before, and says its backfill starts too far back, or not in the
    /// past.
    fn falls_back(&self, outcome: &Outcome) -> bool {
        let Outcome::Refused(refusal) = outcome else {
            return false;
        };
        let start_refused = matches!(refusal.code, Code::BackfillTooOld | Code::BackfillNotInPast);
        let backfill =
            |sent: &SubscriptionSpec| matches!(sent.scope, LiveScope::LiveBackfill { .. });
        start_refused && self.held_before && self.sending().is_some_and(backfill)
    }

    /// How the subscribe in flight ended, when the daemon answered it
    /// `answer`. A `Later` refusal of a pair the daemon may hold says
    /// nothing of what the session holds, as a request left without an
    /// answer does not.
    fn ask_end(&self, answer: &Result<Held, Refusal>) -> AskEnd {
        match answer {
            Ok(Held::Opened(_)) => AskEnd::Opened,
            Ok(Held::Already) => AskEnd::AlreadyHeld,
            Err(refusal) if self.may_hold && refusal.verdict == Verdict::Later => AskEnd::NotKnown,
            Err(_) => AskEnd::OpenedNothing,
        }
    }

    /// The subscribe of `sent` came out as `outcome`. It answers for the
    /// wanted spec when `sent` is what a subscribe for that spec sends: one
    /// sent for a spec that was wanted before is another spec's. The pair is
    /// left [`State::Idle`] where nothing else is set.
    ///
    /// How the subscribe ended is told whichever spec it was sent for: by
    /// the acceptance of the wanted spec, and as [`Effect::AskEnded`] in
    /// every other case but a `Relink` verdict, which ends the link. An
    /// acceptance is [`Effect::Accepted`] when the daemon answers that it
    /// created the subscription with the scope `sent` asks for, and
    /// [`Effect::Joined`] otherwise.
    fn subscribe_answered(
        &mut self,
        pair: &SubscriptionRef,
        sent: SubscriptionSpec,
        outcome: Outcome,
        now: Instant,
        effects: &mut Vec<Effect>,
    ) {
        let wanted = self.sending() == Some(&sent);
        let created = created_as_sent(&outcome, &sent);
        let ended = |end| Effect::AskEnded {
            pair: pair.clone(),
            end,
        };
        if wanted && self.falls_back(&outcome) {
            // No answer: the live subscription is asked for in its place,
            // after an unsubscribe when the daemon may hold the pair.
            effects.push(ended(AskEnd::OpenedNothing));
            self.sent = self.want.as_ref().map(live);
            self.state = self.let_go_first(false);
            return;
        }
        let answer = match outcome {
            Outcome::Accepted(subscribed) => Ok(Held::Opened(subscribed)),
            Outcome::Refused(refusal) if refusal.verdict == Verdict::AlreadySo => Ok(Held::Already),
            Outcome::Refused(refusal) => Err(refusal),
            Outcome::TimedOut | Outcome::Failed | Outcome::Unsubscribed => {
                self.may_hold = true;
                effects.push(ended(AskEnd::NotKnown));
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
        let held = answer.is_ok();
        if !(wanted && held) {
            effects.push(ended(self.ask_end(&answer)));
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
            if !mem::replace(&mut self.held_before, true) {
                effects.push(Effect::FirstHeld(pair.clone()));
            }
            effects.push(match answer {
                Ok(Held::Already) => Effect::AlreadyHeld(pair.clone()),
                _ if created => Effect::Accepted(pair.clone()),
                _ => Effect::Joined(pair.clone()),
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
    /// again at once. So is another spec that equals the one the daemon
    /// holds the pair with, sent in place of the spec wanted before: the
    /// daemon's answer for it, `AlreadySo` while it holds the pair, is its
    /// first.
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
            held_before: false,
            sent: None,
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
            if held.want.is_some() {
                effects.push(Effect::Unanswer(pair.clone()));
            }
            if held.state == State::Held(Some(spec.clone())) {
                // The daemon holds the pair with this very spec, sent for
                // the spec wanted before. It has given no answer for this
                // one: the spec is asked as given, and the pair is settled
                // as one the daemon may hold if the answer is a refusal.
                held.state = State::Idle;
                held.may_hold = true;
            }
            held.unwant();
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
            held.unwant();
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

    /// A new link is up, holding nothing: every wanted pair is subscribed,
    /// with the spec that is sent for it on this link.
    ///
    /// # Arguments
    ///
    /// * `resume` - the `source_ts` of the last data event the consumer was
    ///   given for a pair, if it was given any: where a backfill of the
    ///   pair that the daemon held before takes its data up.
    pub(super) fn link_up(
        &mut self,
        resume: impl Fn(&SubscriptionRef) -> Option<Timestamp>,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();
        self.link_down();
        self.link_up = !self.closed;
        for pair in self.pairs_where(|_, _| true) {
            if let Some(held) = self.pairs.get_mut(&pair) {
                held.fix_sent(resume(&pair));
            }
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
        let request = match (&held.state, held.sending()) {
            (State::Idle, Some(spec)) => {
                let spec = spec.clone();
                held.state = State::Subscribing(spec.clone());
                effects.push(Effect::Unanswered(pair.clone()));
                Request::Subscribe(spec)
            }
            (State::Held(spec), sending)
                if spec.as_ref().is_none_or(|spec| Some(spec) != sending) =>
            {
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

    use datamancer_core::{
        EventKind, LiveScope, ProviderId, Subscribed, SubscriptionRef, Timestamp,
    };

    use super::{AskEnd, Effect, Outcome, Request, Wanted, pair_of};
    use crate::codes::{Code, Refusal, Verdict};
    use crate::feed::fake::{
        backfill, backfill_from, held_opened, instrument, opened, pair, refusal, spec,
    };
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

    /// The subscribe of pair `symbol` in flight ended as `end` says, and
    /// the daemon does not hold the pair for its wanted spec by it.
    fn ask_ended(symbol: &'static str, end: AskEnd) -> Effect {
        Effect::AskEnded {
            pair: pair(symbol),
            end,
        }
    }

    /// The subscribe of pair `symbol` in flight was left without an answer,
    /// or with one that says nothing of what the daemon holds.
    fn not_known(symbol: &'static str) -> Effect {
        ask_ended(symbol, AskEnd::NotKnown)
    }

    /// The subscribe of pair `symbol` in flight was refused.
    fn opened_nothing(symbol: &'static str) -> Effect {
        ask_ended(symbol, AskEnd::OpenedNothing)
    }

    /// What another spec for pair `symbol` tells of the one it replaces.
    fn unanswer(symbol: &'static str) -> Effect {
        Effect::Unanswer(pair(symbol))
    }

    /// What another spec for pair `symbol` does when the daemon holds the
    /// pair's spec and has answered it.
    fn replace(symbol: &'static str) -> Vec<Effect> {
        [vec![unanswer(symbol)], unsubscribe(symbol)].concat()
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
    /// What follows the first is what telling that refusal does.
    fn refused(refusal: &Refusal) -> Vec<Effect> {
        vec![
            opened_nothing("A"),
            Effect::NotAccepted(pair("A")),
            answer("A", Err(refusal.clone())),
            resolve(1, Err(NoAnswer::Refused(refusal.clone()))),
        ]
    }

    /// No pair has a resume point: the consumer was given no data.
    fn no_resume(_: &SubscriptionRef) -> Option<Timestamp> {
        None
    }

    /// Every pair's resume point is `at`.
    fn resume_at(at: i64) -> impl Fn(&SubscriptionRef) -> Option<Timestamp> {
        move |_| Some(Timestamp(at))
    }

    /// The live subscription pair `A`'s refused backfill falls back to.
    fn live_unseeded() -> SubscriptionSpec {
        spec("A").without_seed()
    }

    /// The daemon refusing a backfill for where it starts, with `code`.
    fn start_refused(code: Code) -> Refusal {
        Refusal::new(code, Verdict::Refused, "the backfill's start")
    }

    /// Everything a first acceptance of pair `A`'s spec does, for `waiter`.
    fn accepted(waiter: u64) -> Vec<Effect> {
        vec![
            Effect::FirstHeld(pair("A")),
            Effect::Accepted(pair("A")),
            answer("A", Ok(held_opened())),
            resolve(waiter, Ok(held_opened())),
        ]
    }

    /// The daemon accepting a subscribe of `spec` by creating the
    /// subscription it asks for.
    fn created(spec: &SubscriptionSpec) -> Outcome {
        Outcome::Accepted(Subscribed::created(spec.scope))
    }

    /// What a consumer is told of a subscribe of `spec` that the daemon
    /// [`created`] a subscription for.
    fn held_created(spec: &SubscriptionSpec) -> Held {
        Held::Opened(Subscribed::created(spec.scope))
    }

    /// Everything a first acceptance of pair `A`'s `spec` does, for
    /// `waiter`, when the daemon [`created`] the subscription.
    fn accepted_as(waiter: u64, spec: &SubscriptionSpec) -> Vec<Effect> {
        vec![
            Effect::FirstHeld(pair("A")),
            Effect::Accepted(pair("A")),
            answer("A", Ok(held_created(spec))),
            resolve(waiter, Ok(held_created(spec))),
        ]
    }

    /// A wanted set on an up link.
    fn linked() -> (Wanted, Instant) {
        let mut wanted = Wanted::new(&FeedPolicy::default());
        assert_eq!(wanted.link_up(no_resume), []);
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
            wanted.link_up(no_resume),
            [subscribe(spec("A")), subscribe(spec("B"))].concat()
        );
        assert_eq!(
            wanted.link_up(no_resume),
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
        unanswered(&wanted.link_up(no_resume));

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
            [withdrawn(1), withdrawn(2), unanswer("A")]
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
            [
                Effect::FirstHeld(pair("A")),
                Effect::Joined(pair("A")),
                answer("A", Ok(held_opened())),
                resolve(2, Ok(held_opened())),
            ],
            "the new spec's answer is told though it equals the old one's"
        );
    }

    #[test]
    fn a_replaced_spec_resolves_its_waiter_withdrawn() {
        let (mut wanted, now) = asked();
        assert_eq!(
            wanted.subscribe(backfill("A"), 2),
            [withdrawn(1), unanswer("A")]
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            [vec![ask_ended("A", AskEnd::Opened)], unsubscribe("A")].concat(),
            "the withdrawn spec's answer is told to nobody"
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            subscribe(backfill("A"))
        );
        assert_eq!(
            wanted.answered(&pair("A"), created(&backfill("A")), now),
            accepted_as(2, &backfill("A"))
        );
    }

    #[test]
    fn a_replaced_spec_that_was_refused_is_not_unsubscribed() {
        let (mut wanted, now) = asked();
        assert_eq!(
            wanted.subscribe(backfill("A"), 2),
            [withdrawn(1), unanswer("A")]
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Refused(refusal(Verdict::Later)), now),
            [vec![opened_nothing("A")], subscribe(backfill("A"))].concat()
        );
    }

    #[test]
    fn a_subscribe_answered_already_so_for_a_spec_wanted_no_more_is_told_its_end() {
        let (mut wanted, now) = asked();
        wanted.subscribe(backfill("A"), 2);
        let already = Outcome::Refused(refusal(Verdict::AlreadySo));
        assert_eq!(
            wanted.answered(&pair("A"), already, now),
            [vec![ask_ended("A", AskEnd::AlreadyHeld)], unsubscribe("A")].concat(),
            "the session holds the pair, with a spec that is not the wanted one"
        );
    }

    #[test]
    fn an_unsubscribe_during_a_subscribe_waits_for_the_answer_then_unsubscribes() {
        let (mut wanted, now) = asked();
        assert_eq!(wanted.unsubscribe(&pair("A")), [withdrawn(1)]);
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            [vec![ask_ended("A", AskEnd::Opened)], unsubscribe("A")].concat()
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            let_go("A")
        );
        assert_eq!(wanted.link_up(no_resume), [], "the pair is forgotten");
    }

    #[test]
    fn an_unsubscribe_during_a_subscribe_that_is_refused_sends_nothing() {
        for verdict in [Verdict::Later, Verdict::Refused] {
            let (mut wanted, now) = asked();
            assert_eq!(wanted.unsubscribe(&pair("A")), [withdrawn(1)]);
            let outcome = Outcome::Refused(refusal(verdict));
            assert_eq!(
                wanted.answered(&pair("A"), outcome, now),
                [vec![opened_nothing("A")], let_go("A")].concat()
            );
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
                [vec![not_known("A")], unsubscribe("A")].concat(),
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
            assert_eq!(wanted.link_up(no_resume), []);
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
                Effect::FirstHeld(pair("A")),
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
                Effect::FirstHeld(pair("A")),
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
                Effect::FirstHeld(pair("A")),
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
            assert_eq!(effects[..4], refused(&no), "{verdict:?}");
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
            [vec![opened_nothing("A")], unsubscribe("A")].concat(),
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
            [not_known("A"), Effect::WakeAt(now + ms(1_500))],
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
            [not_known("A"), Effect::WakeAt(now + ms(1_500))]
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
        assert_eq!(wanted.link_up(no_resume), subscribe(spec("A")));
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
                assert_eq!(
                    effects,
                    [
                        opened_nothing("A"),
                        Effect::NotAccepted(pair("A")),
                        wake.clone()
                    ]
                );
            }
            assert_eq!(wanted.tick(now + wait / 2), [wake], "not yet due");
            now += wait;
            assert_eq!(wanted.tick(now), subscribe(spec("A")));
            assert_eq!(wanted.tick(now), [], "one request for one wake");
        }

        let effects = wanted.answered(&pair("A"), Outcome::Accepted(opened()), now);
        assert_eq!(
            effects,
            [
                Effect::FirstHeld(pair("A")),
                Effect::Accepted(pair("A")),
                answer("A", Ok(held_opened()))
            ]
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
            [not_known("B"), Effect::WakeAt(now + ms(500))]
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::TimedOut, now + ms(100)),
            [not_known("A"), Effect::WakeAt(now + ms(600))]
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
            [not_known("B"), Effect::WakeAt(now + ms(500))],
            "no relink, no answer, and its waiter waits on"
        );
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("B")));
        assert_eq!(
            wanted.answered(&pair("B"), Outcome::Accepted(opened()), now),
            [
                Effect::FirstHeld(pair("B")),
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
            [not_known("A"), Effect::WakeAt(now + ms(500))]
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
                assert_eq!(
                    effects,
                    [not_known("A"), Effect::WakeAt(now + ms(1_000))],
                    "no answer"
                );
                [vec![withdrawn(1), unanswer("A")], unsubscribe("A")].concat()
            } else {
                assert_eq!(
                    effects,
                    [vec![opened_nothing("A")], unsubscribe("A")].concat(),
                    "no answer yet"
                );
                vec![withdrawn(1), unanswer("A")]
            };
            assert_eq!(
                wanted.subscribe(backfill("A"), 2),
                replaced,
                "{verdict:?} does not say the daemon holds nothing"
            );

            let (mut wanted, now) = asked();
            wanted.answered(&pair("A"), Outcome::TimedOut, now);
            assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
            assert_eq!(
                wanted.subscribe(backfill("A"), 2),
                [withdrawn(1), unanswer("A")]
            );
            let end = if verdict == Verdict::Later {
                not_known("A")
            } else {
                opened_nothing("A")
            };
            assert_eq!(
                wanted.answered(&pair("A"), Outcome::Refused(no), now),
                [vec![end], unsubscribe("A")].concat(),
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
            [vec![opened_nothing("A")], unsubscribe("A")].concat(),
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
                refused(&no)[1..],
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
                [opened_nothing("A"), Effect::NotAccepted(pair("A"))],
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
                    refused(&no)[1..].to_vec(),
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
        assert_eq!(
            wanted.subscribe(backfill("A"), 2),
            [withdrawn(1), unanswer("A")]
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            subscribe(backfill("A")),
            "the refusal was the first spec's"
        );
        assert_eq!(
            wanted.answered(&pair("A"), created(&backfill("A")), now),
            accepted_as(2, &backfill("A"))
        );

        let (mut wanted, now) = settling(false, &no);
        assert_eq!(wanted.unsubscribe(&pair("A")), [withdrawn(1)]);
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            let_go("A")
        );

        let (mut wanted, now) = settling(false, &no);
        wanted.link_down();
        assert_eq!(wanted.link_up(no_resume), subscribe(spec("A")));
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
            [not_known("A"), Effect::WakeAt(now + ms(500))]
        );
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Failed, now + ms(500)),
            [not_known("A"), Effect::WakeAt(now + ms(1_500))]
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
        assert_eq!(wanted.link_up(no_resume), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Refused(refusal(Verdict::Refused)), now),
            [opened_nothing("A"), Effect::NotAccepted(pair("A"))]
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
        assert_eq!(wanted.link_up(no_resume), subscribe(spec("A")));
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
        assert_eq!(wanted.link_up(no_resume), subscribe(spec("A")));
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
            [not_known("A"), Effect::WakeAt(now + ms(500))]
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
        assert_eq!(wanted.link_up(no_resume), []);

        let (mut wanted, now) = held();
        assert_eq!(wanted.unsubscribe(&pair("A")), unsubscribe("A"));
        assert_eq!(wanted.ended_by_daemon(&pair("A"), now), []);
        wanted.link_down();
        assert_eq!(wanted.link_up(no_resume), [], "a lost link holds nothing");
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
                opened_nothing("A"),
                Effect::NotAccepted(pair("A")),
                Effect::WakeAt(now + ms(1_000))
            ],
            "the same refusal again"
        );
        assert_eq!(wanted.tick(now + ms(1_000)), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            [
                Effect::FirstHeld(pair("A")),
                Effect::Accepted(pair("A")),
                answer("A", Ok(held_opened()))
            ],
            "a different answer"
        );

        wanted.link_down();
        assert_eq!(wanted.link_up(no_resume), subscribe(spec("A")));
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
        assert_eq!(wanted.link_up(no_resume), []);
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
        assert_eq!(
            wanted.link_up(no_resume),
            subscribe(spec("A")),
            "the spec is wanted"
        );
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
                Effect::FirstHeld(pair("A")),
                Effect::Accepted(pair("A")),
                answer("A", Ok(held_opened())),
                resolve(1, Ok(held_opened())),
                resolve(3, Ok(held_opened())),
            ]
        );
    }

    /// A wanted set with no link whose pair `A`, wanted as a backfill from
    /// 10 by waiter 1, the daemon held on a link that has ended.
    fn held_then_unlinked() -> (Wanted, Instant) {
        let (mut wanted, now) = linked();
        assert_eq!(
            wanted.subscribe(backfill_from(10), 1),
            subscribe(backfill_from(10))
        );
        let effects = wanted.answered(&pair("A"), created(&backfill_from(10)), now);
        assert_eq!(effects, accepted_as(1, &backfill_from(10)));
        wanted.link_down();
        (wanted, now)
    }

    #[test]
    fn a_backfill_resumes_one_nanosecond_after_the_last_delivered_event() {
        let (mut wanted, _) = held_then_unlinked();
        assert_eq!(
            wanted.link_up(resume_at(250)),
            subscribe(backfill_from(251))
        );
    }

    #[test]
    fn a_backfill_with_no_data_delivered_is_sent_as_given() {
        let (mut wanted, _) = held_then_unlinked();
        assert_eq!(wanted.link_up(no_resume), subscribe(backfill_from(10)));
    }

    #[test]
    fn a_live_pair_is_sent_as_given() {
        let (mut wanted, _) = held();
        wanted.link_down();
        assert_eq!(wanted.link_up(resume_at(250)), subscribe(spec("A")));
    }

    #[test]
    fn a_backfill_resumes_no_earlier_than_it_was_given_to_start() {
        for (resume, from) in [(5, 10), (9, 10), (10, 11), (i64::MAX, i64::MAX)] {
            let (mut wanted, _) = held_then_unlinked();
            assert_eq!(
                wanted.link_up(resume_at(resume)),
                subscribe(backfill_from(from)),
                "{resume}"
            );
        }
    }

    #[test]
    fn a_retry_of_an_ask_sends_the_same_spec() {
        let already = Outcome::Refused(refusal(Verdict::AlreadySo));
        for unanswered in [Outcome::TimedOut, Outcome::Failed] {
            let (mut wanted, now) = held_then_unlinked();
            assert_eq!(
                wanted.link_up(resume_at(250)),
                subscribe(backfill_from(251))
            );
            wanted.answered(&pair("A"), unanswered, now);
            assert_eq!(
                wanted.tick(now + ms(500)),
                subscribe(backfill_from(251)),
                "as the daemon may hold it"
            );
            assert_eq!(
                wanted.answered(&pair("A"), already.clone(), now),
                [Effect::AlreadyHeld(pair("A"))],
                "held, and the answer told for the spec stands"
            );
            assert_eq!(
                wanted.subscribe(backfill_from(10), 2),
                [resolve(2, Ok(held_created(&backfill_from(10))))],
                "the spec as it was given is the one held"
            );
            assert_eq!(wanted.tick(now + ms(3_600_000)), []);
        }

        let (mut wanted, now) = held_then_unlinked();
        wanted.link_up(resume_at(250));
        wanted.answered(&pair("A"), Outcome::Refused(refusal(Verdict::Later)), now);
        assert_eq!(
            wanted.tick(now + ms(500)),
            subscribe(backfill_from(251)),
            "refused `later`"
        );
    }

    #[test]
    fn a_pair_asked_again_on_its_link_is_sent_the_spec_the_link_was() {
        let (mut wanted, now) = held_then_unlinked();
        assert_eq!(
            wanted.link_up(resume_at(250)),
            subscribe(backfill_from(251))
        );
        wanted.answered(&pair("A"), created(&backfill_from(251)), now);

        wanted.ended_by_daemon(&pair("A"), now);
        assert_eq!(
            wanted.tick(now + ms(500)),
            subscribe(backfill_from(251)),
            "an `Ended` read for a held pair asks as the daemon may hold it"
        );
        let no = Outcome::Refused(refusal(Verdict::Refused));
        wanted.answered(&pair("A"), no, now);
        wanted.answered(&pair("A"), Outcome::Unsubscribed, now);
        assert_eq!(
            wanted.provider_changed(&alpaca(), now + ms(60_000)),
            subscribe(backfill_from(251)),
            "a refused pair asked again"
        );
        let no = Outcome::Refused(refusal(Verdict::Refused));
        wanted.answered(&pair("A"), no, now);
        assert_eq!(
            wanted.subscribe(backfill_from(10), 2),
            subscribe(backfill_from(251)),
            "the same spec subscribed again"
        );
    }

    #[test]
    fn a_backfill_refused_as_too_old_is_replayed_live() {
        let live = Subscribed::created(LiveScope::unseeded());
        for code in [Code::BackfillTooOld, Code::BackfillNotInPast] {
            let (mut wanted, now) = held_then_unlinked();
            assert_eq!(
                wanted.link_up(resume_at(250)),
                subscribe(backfill_from(251))
            );
            assert_eq!(
                wanted.answered(&pair("A"), Outcome::Refused(start_refused(code)), now),
                [vec![opened_nothing("A")], subscribe(live_unseeded())].concat(),
                "{code:?}: at once, and no refusal is told"
            );
            assert_eq!(
                wanted.answered(&pair("A"), Outcome::Refused(refusal(Verdict::Later)), now)[3..],
                [Effect::WakeAt(now + ms(500))],
                "{code:?}: the fall-back took no step of the backoff"
            );
            assert_eq!(wanted.tick(now + ms(500)), subscribe(live_unseeded()));
            assert_eq!(
                wanted.answered(&pair("A"), Outcome::Accepted(live), now),
                [
                    Effect::Accepted(pair("A")),
                    answer("A", Ok(Held::Opened(live)))
                ],
                "{code:?}: what the daemon opened is told"
            );
            assert_eq!(
                wanted.subscribe(backfill_from(10), 2),
                [resolve(2, Ok(Held::Opened(live)))],
                "{code:?}: the daemon holds the pair for the spec as given"
            );
        }
    }

    #[test]
    fn a_backfill_never_resumed_and_refused_as_too_old_is_replayed_live() {
        let (mut wanted, now) = held_then_unlinked();
        assert_eq!(wanted.link_up(no_resume), subscribe(backfill_from(10)));
        let too_old = Outcome::Refused(start_refused(Code::BackfillTooOld));
        assert_eq!(
            wanted.answered(&pair("A"), too_old, now),
            [vec![opened_nothing("A")], subscribe(live_unseeded())].concat(),
            "a spec the daemon held before, sent as it was given"
        );
    }

    #[test]
    fn the_fall_back_is_tried_once_per_ask() {
        let (mut wanted, now) = held_then_unlinked();
        let too_old = start_refused(Code::BackfillTooOld);
        wanted.link_up(resume_at(250));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Refused(too_old.clone()), now),
            [vec![opened_nothing("A")], subscribe(live_unseeded())].concat()
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Refused(too_old.clone()), now),
            [
                opened_nothing("A"),
                Effect::NotAccepted(pair("A")),
                answer("A", Err(too_old.clone()))
            ],
            "the live subscribe refused is a refusal like any other"
        );
        assert_eq!(wanted.tick(now + ms(3_600_000)), [], "no time retries it");
        assert_eq!(
            wanted.provider_changed(&alpaca(), now + ms(500)),
            subscribe(live_unseeded()),
            "and is asked again as it was sent"
        );
    }

    #[test]
    fn the_next_ask_tries_the_backfill_again() {
        let (mut wanted, now) = held_then_unlinked();
        let too_old = || Outcome::Refused(start_refused(Code::BackfillTooOld));
        wanted.link_up(resume_at(250));
        assert_eq!(
            wanted.answered(&pair("A"), too_old(), now),
            [vec![opened_nothing("A")], subscribe(live_unseeded())].concat()
        );
        let live = Subscribed::created(LiveScope::unseeded());
        wanted.answered(&pair("A"), Outcome::Accepted(live), now);

        wanted.ended_by_daemon(&pair("A"), now);
        assert_eq!(
            wanted.tick(now + ms(500)),
            subscribe(live_unseeded()),
            "on the same link the daemon may hold the live subscription"
        );
        wanted.link_down();
        assert_eq!(
            wanted.link_up(resume_at(300)),
            subscribe(backfill_from(301)),
            "the next link"
        );
        assert_eq!(
            wanted.answered(&pair("A"), too_old(), now),
            [vec![opened_nothing("A")], subscribe(live_unseeded())].concat(),
            "and falls back again"
        );
    }

    #[test]
    fn a_spec_equal_to_the_one_sent_for_the_wanted_spec_is_asked_as_given() {
        let (mut wanted, now) = held_then_unlinked();
        wanted.link_up(resume_at(250));
        let taken_up = Subscribed::created(backfill_from(251).scope);
        wanted.answered(&pair("A"), Outcome::Accepted(taken_up), now);

        assert_eq!(
            wanted.subscribe(backfill_from(251), 7),
            [vec![unanswer("A")], subscribe(backfill_from(251))].concat(),
            "another spec, which the daemon is asked for"
        );
        let already = Outcome::Refused(refusal(Verdict::AlreadySo));
        assert_eq!(
            wanted.answered(&pair("A"), already, now),
            [
                Effect::FirstHeld(pair("A")),
                Effect::AlreadyHeld(pair("A")),
                answer("A", Ok(Held::Already)),
                resolve(7, Ok(Held::Already))
            ],
            "the session holds it: the subscription goes on"
        );
    }

    #[test]
    fn a_spec_equal_to_the_one_sent_and_refused_is_settled_by_an_unsubscribe() {
        let (mut wanted, now) = held_then_unlinked();
        wanted.link_up(resume_at(250));
        let taken_up = Subscribed::created(backfill_from(251).scope);
        wanted.answered(&pair("A"), Outcome::Accepted(taken_up), now);
        wanted.subscribe(backfill_from(251), 7);

        let no = Outcome::Refused(refusal(Verdict::Refused));
        assert_eq!(
            wanted.answered(&pair("A"), no, now),
            [vec![opened_nothing("A")], unsubscribe("A")].concat(),
            "the daemon held the pair when the spec was asked"
        );
    }

    #[test]
    fn a_spec_never_accepted_and_refused_as_too_old_is_told_err() {
        for code in [Code::BackfillTooOld, Code::BackfillNotInPast] {
            let no = start_refused(code);
            let (mut wanted, now) = linked();
            assert_eq!(
                wanted.subscribe(backfill_from(10), 1),
                subscribe(backfill_from(10))
            );
            assert_eq!(
                wanted.answered(&pair("A"), Outcome::Refused(no.clone()), now),
                refused(&no),
                "{code:?}: the consumer's own spec"
            );
            wanted.link_down();
            assert_eq!(
                wanted.link_up(resume_at(250)),
                subscribe(backfill_from(10)),
                "{code:?}: never held, it is sent as given"
            );
            assert_eq!(
                wanted.answered(&pair("A"), Outcome::Refused(no), now),
                [opened_nothing("A"), Effect::NotAccepted(pair("A"))],
                "{code:?}: and refused the same on the next link"
            );
        }
    }

    #[test]
    fn a_fall_back_for_a_pair_the_daemon_may_hold_unsubscribes_first() {
        let (mut wanted, now) = held_then_unlinked();
        wanted.link_up(resume_at(250));
        wanted.answered(&pair("A"), Outcome::TimedOut, now);
        assert_eq!(wanted.tick(now + ms(500)), subscribe(backfill_from(251)));
        let too_old = Outcome::Refused(start_refused(Code::BackfillTooOld));
        assert_eq!(
            wanted.answered(&pair("A"), too_old, now),
            [vec![opened_nothing("A")], unsubscribe("A")].concat(),
            "the daemon may hold the backfill: a live subscribe would differ"
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            subscribe(live_unseeded())
        );
    }

    #[test]
    fn a_replaced_spec_is_sent_as_given() {
        let (mut wanted, now) = held_then_unlinked();
        assert_eq!(
            wanted.link_up(resume_at(250)),
            subscribe(backfill_from(251))
        );
        wanted.answered(&pair("A"), created(&backfill_from(251)), now);
        assert_eq!(wanted.subscribe(backfill_from(20), 2), replace("A"));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            subscribe(backfill_from(20)),
            "on the link it is given on"
        );
        wanted.link_down();
        assert_eq!(
            wanted.link_up(resume_at(300)),
            subscribe(backfill_from(20)),
            "and on the next: the data given was another spec's"
        );
        assert_eq!(
            wanted.answered(&pair("A"), created(&backfill_from(20)), now),
            accepted_as(2, &backfill_from(20)),
            "its first hold starts the pair's data over"
        );
        wanted.link_down();
        assert_eq!(
            wanted.link_up(resume_at(400)),
            subscribe(backfill_from(401)),
            "held before, it resumes"
        );

        wanted.link_down();
        assert_eq!(wanted.unsubscribe(&pair("A")), let_go("A"));
        assert_eq!(wanted.subscribe(backfill_from(20), 3), []);
        assert_eq!(
            wanted.link_up(resume_at(500)),
            subscribe(backfill_from(20)),
            "nor does an unsubscribed pair wanted again"
        );
    }

    #[test]
    fn a_subscribe_sent_for_a_spec_wanted_before_answers_for_no_spec_wanted_now() {
        let (mut wanted, now) = held_then_unlinked();
        assert_eq!(
            wanted.link_up(resume_at(250)),
            subscribe(backfill_from(251))
        );
        // Another spec is wanted, then the first again, with the first's
        // resumed subscribe still in flight.
        assert_eq!(
            wanted.subscribe(spec("A"), 2),
            [Effect::Unanswer(pair("A"))]
        );
        assert_eq!(
            wanted.subscribe(backfill_from(10), 3),
            [withdrawn(2), unanswer("A")]
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            [vec![ask_ended("A", AskEnd::Opened)], unsubscribe("A")].concat(),
            "the daemon holds a spec the wanted one does not send"
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Unsubscribed, now),
            subscribe(backfill_from(10))
        );
        assert_eq!(
            wanted.answered(&pair("A"), created(&backfill_from(10)), now),
            accepted_as(3, &backfill_from(10))
        );
    }

    #[test]
    fn the_first_hold_of_a_spec_is_told_once() {
        let (mut wanted, now) = held();
        wanted.link_down();
        assert_eq!(wanted.link_up(no_resume), subscribe(spec("A")));
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(opened()), now),
            [Effect::Accepted(pair("A"))],
            "held before, on the last link"
        );

        let (mut wanted, now) = asked();
        wanted.answered(&pair("A"), Outcome::TimedOut, now);
        assert_eq!(wanted.tick(now + ms(500)), subscribe(spec("A")));
        let already = Outcome::Refused(refusal(Verdict::AlreadySo));
        assert_eq!(
            wanted.answered(&pair("A"), already, now)[..2],
            [Effect::FirstHeld(pair("A")), Effect::AlreadyHeld(pair("A"))],
            "a first hold the daemon tells as held already"
        );
    }

    #[test]
    fn a_subscribe_that_joins_a_session_is_held_and_told_as_joined() {
        let joined = Subscribed::joined(LiveScope::live()).with_backfill_in_flight();
        let (mut wanted, now) = linked();
        assert_eq!(
            wanted.subscribe(backfill_from(10), 1),
            subscribe(backfill_from(10))
        );
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(joined), now),
            [
                Effect::FirstHeld(pair("A")),
                Effect::Joined(pair("A")),
                answer("A", Ok(Held::Opened(joined))),
                resolve(1, Ok(Held::Opened(joined))),
            ],
            "held, and what the subscribe opened is told"
        );
        assert_eq!(
            wanted.subscribe(backfill_from(10), 2),
            [resolve(2, Ok(Held::Opened(joined)))],
            "the daemon holds the pair for the spec"
        );
        assert_eq!(
            wanted.tick(now + ms(3_600_000)),
            [],
            "it is not asked again"
        );

        // A session of the very scope asked for is joined all the same.
        wanted.link_down();
        assert_eq!(
            wanted.link_up(resume_at(250)),
            subscribe(backfill_from(251))
        );
        let same_scope = Subscribed::joined(backfill_from(251).scope);
        assert_eq!(
            wanted.answered(&pair("A"), Outcome::Accepted(same_scope), now),
            [
                Effect::Joined(pair("A")),
                answer("A", Ok(Held::Opened(same_scope)))
            ]
        );
    }

    #[test]
    fn a_subscription_created_as_it_was_sent_is_told_as_accepted() {
        let (mut wanted, now) = held_then_unlinked();
        assert_eq!(
            wanted.link_up(resume_at(250)),
            subscribe(backfill_from(251))
        );
        assert_eq!(
            wanted.answered(&pair("A"), created(&backfill_from(251)), now),
            [
                Effect::Accepted(pair("A")),
                answer("A", Ok(held_created(&backfill_from(251))))
            ],
            "created with the scope the link was sent"
        );

        // Created with another scope than was sent: not the spec's own.
        let (mut wanted, now) = held_then_unlinked();
        wanted.link_up(resume_at(250));
        assert_eq!(
            wanted.answered(&pair("A"), created(&backfill_from(10)), now),
            [Effect::Joined(pair("A"))],
            "the answer told for the spec stands, and the data is not known its own"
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

    /// Whether `sent` is a spec the set may send to have `want` held: `want`
    /// itself, or, for a backfill, the same from a later start or as an
    /// unseeded live subscription.
    fn sent_for(want: &SubscriptionSpec, sent: &SubscriptionSpec) -> bool {
        if sent == want {
            return true;
        }
        let LiveScope::LiveBackfill { from, .. } = want.scope else {
            return false;
        };
        let mut as_given = sent.clone();
        as_given.scope = want.scope;
        as_given == *want
            && match sent.scope {
                LiveScope::LiveBackfill { from: later, .. } => later > from,
                live => live == LiveScope::unseeded(),
            }
    }

    /// The spec a walk mostly wants for `symbol`: live for `A`, and a
    /// backfill for `B`.
    fn usual(symbol: &'static str) -> SubscriptionSpec {
        if symbol == "A" {
            spec(symbol)
        } else {
            backfill(symbol)
        }
    }

    /// The spec a walk wants for `symbol` in place of the [`usual`] one.
    fn other(symbol: &'static str) -> SubscriptionSpec {
        if symbol == "A" {
            backfill(symbol)
        } else {
            spec(symbol)
        }
    }

    /// The spec a walk wants for `symbol` in place of the [`usual`] one:
    /// the [`other`] one, or one time in three the spec the daemon's session
    /// holds the pair with, `as_held`, which is the spec the link was sent
    /// in the wanted one's place when the two differ.
    fn another(
        walk: &mut Walk,
        symbol: &'static str,
        as_held: Option<SubscriptionSpec>,
    ) -> SubscriptionSpec {
        let as_held = as_held.filter(|_| walk.below(3) == 0);
        as_held.unwrap_or_else(|| other(symbol))
    }

    /// The `count`th refusal for good of a subscribe of `sent`. Of a
    /// backfill, two in three are for where it starts, one code and then the
    /// other.
    fn for_good(sent: &SubscriptionSpec, count: u32) -> Refusal {
        match (backfills(sent), count % 3) {
            (true, 1) => start_refused(Code::BackfillTooOld),
            (true, 2) => start_refused(Code::BackfillNotInPast),
            _ => refusal(Verdict::Refused),
        }
    }

    /// Whether `spec` asks for a backfill.
    fn backfills(spec: &SubscriptionSpec) -> bool {
        matches!(spec.scope, LiveScope::LiveBackfill { .. })
    }

    /// The spec a link that comes up is sent for `want`, by the rule the
    /// walks check the set against: a backfill the daemon held before, whose
    /// pair was given data up to `resume`, starts 1 ns after it, when that is
    /// later than `want` starts. `None` when `want` is sent as it is.
    fn taken_up(
        want: &SubscriptionSpec,
        held_before: bool,
        resume: Option<i64>,
    ) -> Option<SubscriptionSpec> {
        let LiveScope::LiveBackfill { from, .. } = want.scope else {
            return None;
        };
        let next = Timestamp(resume.filter(|_| held_before)?.checked_add(1)?);
        (next > from).then(|| want.clone().with_backfill_from(next))
    }

    /// Whether `sent` is the one spec a subscribe for `want` sends on a link
    /// that was to send `taken_up` in its place: that spec, or `want` when
    /// there is none, or the unseeded live subscription a backfill refused
    /// for where it starts falls back to.
    fn sent_exactly(
        want: &SubscriptionSpec,
        taken_up: Option<&SubscriptionSpec>,
        sent: &SubscriptionSpec,
    ) -> bool {
        let mut fallen_back = want.clone();
        fallen_back.scope = LiveScope::unseeded();
        sent == taken_up.unwrap_or(want) || (backfills(want) && *sent == fallen_back)
    }

    /// How often the walks of a test had the set send, for a wanted
    /// backfill, a spec other than the one given.
    #[derive(Debug, Default, Clone, Copy)]
    struct Resent {
        /// Backfills sent from a pair's resume point.
        resumed: usize,
        /// Live subscriptions sent in place of a refused backfill.
        live: usize,
    }

    impl Resent {
        /// Count `sent`, a subscribe sent for `want`.
        fn count(&mut self, want: &SubscriptionSpec, sent: &SubscriptionSpec) {
            if sent != want {
                if backfills(sent) {
                    self.resumed += 1;
                } else {
                    self.live += 1;
                }
            }
        }

        fn add(&mut self, other: Self) {
            self.resumed += other.resumed;
            self.live += other.live;
        }

        /// Check the walks sent both kinds: they try the rules they check.
        fn check(self) {
            assert!(self.resumed > 0 && self.live > 0, "the walks sent {self:?}");
        }
    }

    /// A model of the consumer, the link and the daemon's session around a
    /// [`Wanted`] set, which checks each effect against the set's rules.
    struct World {
        set: Wanted,
        now: Instant,
        link: bool,
        closed: bool,
        flight: BTreeMap<&'static str, Flight>,
        /// The pairs with a subscribe sent on the link whose end the set has
        /// not told.
        asking: BTreeSet<&'static str>,
        /// What the daemon's session holds, not ended: each pair with the
        /// spec it was sent.
        daemon: BTreeMap<&'static str, SubscriptionSpec>,
        want: BTreeMap<&'static str, SubscriptionSpec>,
        waiting: BTreeSet<u64>,
        calls: u64,
        log: Vec<String>,
        /// The `source_ts` of the last data the consumer was given for each
        /// pair, as the fold keeps it.
        resume: BTreeMap<&'static str, i64>,
        /// The `source_ts` of the last data the daemon delivered.
        delivered: i64,
        /// The pairs the daemon has held for the wanted spec.
        held_before: BTreeSet<&'static str>,
        /// The spec the current link is sent for a wanted backfill in its
        /// place, as [`taken_up`] gave it when the link came up.
        taken_up: BTreeMap<&'static str, SubscriptionSpec>,
        /// How many subscribes the daemon refused for good.
        refusals: u32,
        /// How many subscriptions the daemon opened, counted from the
        /// walk's seed: every third joins a session already open.
        opens: u64,
        /// The pairs the daemon's session holds by a join.
        joined: BTreeSet<&'static str>,
        /// The pairs whose data moves a resume point, as the fold keeps it:
        /// the last the set told of the pair's subscribes on the link is
        /// that the daemon created the subscription for the spec sent.
        counted: BTreeSet<&'static str>,
        resent: Resent,
    }

    /// What the daemon answers the `opens`th subscribe it accepts, of
    /// `sent`, and whether that is a join: every third joins a session
    /// another client created, live, and any other is created as it was
    /// sent.
    fn opened_as(opens: u64, sent: &SubscriptionSpec) -> (Subscribed, bool) {
        if opens.is_multiple_of(3) {
            (Subscribed::joined(LiveScope::live()), true)
        } else {
            (Subscribed::created(sent.scope), false)
        }
    }

    impl World {
        fn new(seed: u64) -> Self {
            Self {
                set: Wanted::new(&FeedPolicy::default()),
                now: Instant::now(),
                link: false,
                closed: false,
                flight: BTreeMap::new(),
                asking: BTreeSet::new(),
                daemon: BTreeMap::new(),
                want: BTreeMap::new(),
                waiting: BTreeSet::new(),
                calls: 0,
                log: Vec::new(),
                resume: BTreeMap::new(),
                delivered: 100,
                held_before: BTreeSet::new(),
                taken_up: BTreeMap::new(),
                refusals: 0,
                opens: seed,
                joined: BTreeSet::new(),
                counted: BTreeSet::new(),
                resent: Resent::default(),
            }
        }

        fn fail(&self, why: &str) -> ! {
            panic!("{why}\nwalk:\n  {}", self.log.join("\n  "));
        }

        /// The consumer wants `wanted` for `symbol`, or nothing. A pair
        /// wanted no more, or with another spec, starts over.
        fn wants(&mut self, symbol: &'static str, wanted: Option<SubscriptionSpec>) {
            if self.want.get(symbol) == wanted.as_ref() {
                return;
            }
            self.held_before.remove(symbol);
            self.resume.remove(symbol);
            self.taken_up.remove(symbol);
            self.counted.remove(symbol);
            match wanted {
                Some(wanted) => self.want.insert(symbol, wanted),
                None => self.want.remove(symbol),
            };
        }

        /// The daemon delivers data for each pair it holds, later in market
        /// time than any before, and the consumer is given it. It moves the
        /// pair's resume point when the set said the subscription is one the
        /// daemon created for the spec sent, which a joined one never is.
        fn deliver(&mut self) {
            for symbol in SYMBOLS {
                if !(self.daemon.contains_key(symbol) && self.want.contains_key(symbol)) {
                    continue;
                }
                self.delivered += 10;
                if !self.counted.contains(symbol) {
                    continue;
                }
                if self.joined.contains(symbol) {
                    self.fail(&format!("data of {symbol}, joined, moves its resume point"));
                }
                self.resume.insert(symbol, self.delivered);
            }
        }

        /// The daemon refuses a subscribe of `sent` for good.
        fn for_good(&mut self, sent: &SubscriptionSpec) -> Outcome {
            self.refusals += 1;
            Outcome::Refused(for_good(sent, self.refusals))
        }

        /// Check the daemon holds what is wanted and nothing else: each
        /// wanted pair with a spec the set may send for the wanted one.
        fn holds_wanted(&self) {
            let held = SYMBOLS.into_iter().all(|symbol| {
                match (self.daemon.get(symbol), self.want.get(symbol)) {
                    (Some(held), Some(want)) => sent_for(want, held),
                    (None, None) => true,
                    _ => false,
                }
            });
            if !held {
                let (daemon, want) = (&self.daemon, &self.want);
                self.fail(&format!("the daemon holds {daemon:?}, wanted is {want:?}"));
            }
        }

        fn drop_link(&mut self) {
            self.link = false;
            self.flight.clear();
            self.asking.clear();
            self.daemon.clear();
            self.joined.clear();
            self.counted.clear();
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
                    let Some(want) = self.want.get(symbol) else {
                        self.fail("a subscribe for a pair that is not wanted");
                    };
                    if !sent_exactly(want, self.taken_up.get(symbol), spec) {
                        let taken_up = self.taken_up.get(symbol);
                        self.fail(&format!(
                            "a subscribe of {spec:?}: wanted is {want:?}, taken up as {taken_up:?}"
                        ));
                    }
                    if self.daemon.get(symbol).is_some_and(|held| held != spec) {
                        self.fail("a subscribe while the daemon holds another spec");
                    }
                    self.resent.count(want, spec);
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
                    Effect::Unanswered(of) => {
                        self.counted.remove(symbol_of(of));
                        if !self.asking.insert(symbol_of(of)) {
                            self.fail("a subscribe is sent, and the one before has no end told");
                        }
                    }
                    Effect::Accepted(of)
                    | Effect::Joined(of)
                    | Effect::AlreadyHeld(of)
                    | Effect::AskEnded { pair: of, .. } => {
                        let symbol = symbol_of(of);
                        if !self.asking.remove(symbol) {
                            self.fail("a subscribe's end is told, and none is in flight");
                        }
                        self.opened_as_told(symbol, effect);
                    }
                    Effect::FirstHeld(of) => {
                        // No data given before the spec is held moves the
                        // pair's resume point.
                        let symbol = symbol_of(of);
                        self.resume.remove(symbol);
                        self.held_before.insert(symbol);
                    }
                    _ => {}
                }
                last = Some(effect);
            }
            sends
        }

        /// Check what the set told of an accepted subscribe of `symbol`
        /// against what the daemon opened: a creation as it was sent is told
        /// as `Accepted`, and a join as `Joined`. Only the first has the
        /// pair's data move its resume point.
        fn opened_as_told(&mut self, symbol: &'static str, effect: &Effect) {
            let joined = self.joined.contains(symbol);
            match effect {
                Effect::Accepted(_) if joined => {
                    self.fail(&format!("{symbol} joined, and is told as created"));
                }
                Effect::Joined(_) if !joined => {
                    self.fail(&format!("{symbol} was created, and is told as joined"));
                }
                Effect::Accepted(_) => {
                    self.counted.insert(symbol);
                }
                _ => {}
            }
        }

        fn subscribe(&mut self, symbol: &'static str, wanted: SubscriptionSpec) {
            self.calls += 1;
            self.waiting.insert(self.calls);
            if !self.closed {
                self.wants(symbol, Some(wanted.clone()));
            }
            let step = format!("subscribe {symbol} {:?}", wanted.scope);
            let effects = self.set.subscribe(wanted, self.calls);
            self.absorb(&step, &effects);
        }

        fn unsubscribe(&mut self, symbol: &'static str) {
            self.wants(symbol, None);
            let effects = self.set.unsubscribe(&pair(symbol));
            self.absorb(&format!("unsubscribe {symbol}"), &effects);
        }

        /// The daemon carries `flight` out as its session stands, and this
        /// is its answer. A subscribe of a pair it holds with another spec
        /// than it was sent before is one it answers `subscription_differs`,
        /// which no walk is to be answered.
        fn carried_out(&mut self, symbol: &'static str, flight: &Flight) -> Outcome {
            match flight {
                Flight::Subscribe(sent) => match self.daemon.get(symbol) {
                    Some(held) if held == sent => Outcome::Refused(refusal(Verdict::AlreadySo)),
                    Some(held) => self.fail(&format!(
                        "`subscription_differs`: {symbol} is held as {held:?} and sent {sent:?}"
                    )),
                    None => {
                        self.daemon.insert(symbol, sent.clone());
                        self.opens += 1;
                        let (opened, joined) = opened_as(self.opens, sent);
                        if joined {
                            self.joined.insert(symbol);
                        }
                        Outcome::Accepted(opened)
                    }
                },
                Flight::Unsubscribe => {
                    self.joined.remove(symbol);
                    match self.daemon.remove(symbol) {
                        Some(_) => Outcome::Unsubscribed,
                        None => Outcome::Refused(refusal(Verdict::AlreadySo)),
                    }
                }
            }
        }

        /// Answer `symbol`'s request in flight: as the daemon's session
        /// stands for `how` 0, and otherwise in one of the ways an answer
        /// goes wrong, a refusal that says nothing of what is held included.
        /// `how` 7 refuses a backfill for where it starts, and answers any
        /// other request as the session stands.
        fn answer(&mut self, symbol: &'static str, how: u64) {
            let Some(flight) = self.flight.remove(symbol) else {
                return;
            };
            let outcome = match (&flight, how) {
                (Flight::Subscribe(sent), 7) if backfills(sent) => {
                    Outcome::Refused(start_refused(Code::BackfillTooOld))
                }
                (_, 0 | 7) => self.carried_out(symbol, &flight),
                (_, 1) => {
                    self.carried_out(symbol, &flight);
                    Outcome::TimedOut
                }
                (_, 2) => Outcome::TimedOut,
                (_, 3) => Outcome::Refused(refusal(Verdict::Later)),
                (Flight::Subscribe(sent), 4) => self.for_good(sent),
                (_, 5) => Outcome::Refused(refusal(Verdict::Relink)),
                _ => Outcome::Failed,
            };
            let step = format!("answer {symbol} {flight:?} {outcome:?}");
            let effects = self.set.answered(&pair(symbol), outcome, self.now);
            self.absorb(&step, &effects);
        }

        /// A link comes up on the set, which is given each pair's resume
        /// point: what the set then does.
        fn set_linked(&mut self) -> Vec<Effect> {
            self.taken_up.clear();
            for (symbol, want) in &self.want {
                let held_before = self.held_before.contains(symbol);
                let resume = self.resume.get(symbol).copied();
                if let Some(sent) = taken_up(want, held_before, resume) {
                    self.taken_up.insert(symbol, sent);
                }
            }
            let resume = &self.resume;
            self.set
                .link_up(|of| resume.get(symbol_of(of)).copied().map(Timestamp))
        }

        fn link_up(&mut self) {
            self.drop_link();
            self.link = !self.closed;
            let effects = self.set_linked();
            self.absorb("link up", &effects);
        }

        /// Let `wait` pass, the daemon delivering data meanwhile: how many
        /// requests the set then sent.
        fn tick(&mut self, wait: Duration) -> usize {
            self.deliver();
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
                0 | 1 => self.subscribe(symbol, usual(symbol)),
                2 => {
                    let as_held = self.daemon.get(symbol).cloned();
                    self.subscribe(symbol, another(walk, symbol, as_held));
                }
                3 => self.unsubscribe(symbol),
                4..=7 => {
                    let how = walk.below(7);
                    self.answer(symbol, how);
                }
                8 => {
                    if self.daemon.remove(symbol).is_some() {
                        self.joined.remove(symbol);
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
        /// nothing else. `refused` has the daemon first refuse each backfill
        /// for where it starts.
        fn converge(&mut self, refused: bool) {
            self.link_up();
            for symbol in SYMBOLS {
                self.answer(symbol, if refused { 7 } else { 0 });
            }
            for _ in 0..200 {
                for symbol in SYMBOLS {
                    self.answer(symbol, 0);
                }
                if self.flight.is_empty() && self.tick(Duration::from_hours(1)) == 0 {
                    break;
                }
            }
            self.holds_wanted();
            if !self.waiting.is_empty() {
                self.fail("a call still waits though its spec is held");
            }
        }

        /// Each pair the daemon holds with a spec the link was sent in the
        /// wanted one's place is subscribed with that very spec: the daemon
        /// is asked for it, and its answer resolves the call.
        fn subscribe_as_held(&mut self) {
            for symbol in SYMBOLS {
                let held = self.daemon.get(symbol).cloned();
                let wanted = self.want.get(symbol);
                if let Some(held) = held.filter(|held| wanted.is_some_and(|want| want != held)) {
                    self.subscribe(symbol, held);
                    self.answer(symbol, 0);
                }
            }
            self.holds_wanted();
            if !self.waiting.is_empty() {
                self.fail("a call for the spec the daemon holds still waits");
            }
        }
    }

    #[test]
    fn random_walks_keep_the_sets_rules() {
        let mut resent = Resent::default();
        for seed in 0..WALKS {
            let mut walk = Walk(seed);
            let mut world = World::new(seed);
            let steps = 4 + walk.below(14);
            for _ in 0..steps {
                world.step(&mut walk);
            }
            if !world.closed {
                world.converge(false);
                // Each pair held was delivered data: on one more link each
                // wanted backfill takes its data up, and in every other
                // walk is refused for where it then starts.
                world.converge(seed % 2 == 1);
                world.subscribe_as_held();
            }
            resent.add(world.resent);
        }
        resent.check();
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
            let mut world = World::new(seed);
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
                        let want = self.world.want.get(symbol);
                        let held_as_wanted = match (held, want) {
                            (Some(held), Some(want)) => sent_for(want, held),
                            _ => false,
                        };
                        if answer.is_ok() && !held_as_wanted {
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
            self.world.wants(symbol, Some(wanted.clone()));
            let effects = self.world.set.subscribe(wanted, self.world.calls);
            self.take(&format!("subscribe {symbol}"), &effects);
        }

        fn unsubscribe(&mut self, symbol: &'static str) {
            self.world.wants(symbol, None);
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
        /// for a pair it does not hold; 4 refuses, for where it starts, a
        /// backfill of a pair the daemon held before and does not hold;
        /// anything else is answered as the session stands.
        fn answer(&mut self, symbol: &'static str, how: u64) {
            let Some(flight) = self.world.flight.remove(symbol) else {
                return;
            };
            let held = self.world.daemon.contains_key(symbol);
            let (later, too_far_back) = match &flight {
                Flight::Subscribe(sent) => (
                    self.busy || !held,
                    backfills(sent) && !held && self.world.held_before.contains(symbol),
                ),
                Flight::Unsubscribe => (true, false),
            };
            let outcome = match how {
                1 => {
                    self.carried_out(symbol, &flight);
                    Outcome::TimedOut
                }
                2 => Outcome::TimedOut,
                3 if later => Outcome::Refused(refusal(Verdict::Later)),
                4 if too_far_back => {
                    self.world.refusals += 1;
                    let code = if self.world.refusals.is_multiple_of(2) {
                        Code::BackfillNotInPast
                    } else {
                        Code::BackfillTooOld
                    };
                    Outcome::Refused(start_refused(code))
                }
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
                self.world.joined.remove(symbol);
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

        /// Let `wait` pass, the daemon delivering data meanwhile.
        fn tick(&mut self, wait: Duration) {
            self.world.deliver();
            self.world.now += wait;
            let effects = self.world.set.tick(self.world.now);
            self.take(&format!("tick +{wait:?}"), &effects);
        }

        fn link_up(&mut self) {
            self.world.drop_link();
            self.unread.clear();
            self.world.link = true;
            let effects = self.world.set_linked();
            self.take("link up", &effects);
        }

        /// One thing that happens, chosen by `walk`.
        fn step(&mut self, walk: &mut Walk) {
            let symbol = walk.pick(&SYMBOLS);
            match walk.below(13) {
                0 | 1 => self.subscribe(symbol, usual(symbol)),
                2 => {
                    let as_held = self.world.daemon.get(symbol).cloned();
                    self.subscribe(symbol, another(walk, symbol, as_held));
                }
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
            world.holds_wanted();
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

    /// One walk of a [`Settling`] world, which then settles: what it sent
    /// in place of a given spec.
    fn settling_walk(seed: u64, busy: bool) -> Resent {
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
        // Each pair held was delivered data: on one more link each wanted
        // backfill takes its data up, and in every other walk is refused for
        // where it then starts.
        settling.link_up();
        if seed % 2 == 1 {
            for symbol in SYMBOLS {
                settling.answer(symbol, 4);
            }
        }
        settling.settle();
        settling.world.resent
    }

    #[test]
    fn walks_settle_as_the_daemon_holds() {
        let mut resent = Resent::default();
        for seed in 0..SETTLING_WALKS {
            resent.add(settling_walk(seed, false));
        }
        resent.check();
    }

    #[test]
    fn walks_with_a_busy_daemon_tell_err_only_for_a_pair_not_held() {
        let mut resent = Resent::default();
        for seed in 0..SETTLING_WALKS {
            resent.add(settling_walk(seed, true));
        }
        resent.check();
    }

    /// The wanted set, the fold, the slots and the feed's events together,
    /// as the feed's task joins them, around a model of the daemon's session
    /// and its links' streams and a consumer that reads the feed's events
    /// when the walk says.
    mod together {
        use std::collections::{BTreeMap, BTreeSet};
        use std::time::{Duration, Instant};

        use datamancer_core::{
            Control, ControlKind, LiveScope, MarketDataState, MarketEvent, Price, Quantity, Seq,
            Subscribed, SubscriptionState, Timestamp, Trade,
        };
        use futures::channel::mpsc;
        use futures::{FutureExt as _, StreamExt as _};

        use super::super::{Effect, Outcome, Request, Wanted};
        use super::{
            Resent, SYMBOLS, Walk, alpaca, another, for_good, ms, opened_as, sent_exactly,
            sent_for, symbol_of, taken_up, usual,
        };
        use crate::codes::{Refusal, Verdict};
        use crate::feed::events::{Shared, Slots, lock};
        use crate::feed::fake::{pair, refusal};
        use crate::feed::fold::{Acceptance, Fold, LinkReads};
        use crate::feed::{FeedEvent, FeedEvents, FeedPolicy, Held, LinkState};
        use crate::spec::SubscriptionSpec;

        /// The stamp of what the walk's fold adds; the daemon's is 1.
        const ADDED: Timestamp = Timestamp(7);

        /// Where a trade the daemon put on a stream came from.
        #[derive(Debug, Clone, Copy)]
        struct Put {
            symbol: &'static str,
            /// The link whose stream it is on.
            link: u32,
            /// Which wanted spec of the pair the subscription was opened
            /// for, as [`Sim::generation`] counts them.
            generation: u64,
            /// Whether the daemon created that subscription as it was sent:
            /// `false` for one that joined a session already open.
            created: bool,
        }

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

        /// Link `epoch` as it comes up.
        fn up(epoch: u32) -> LinkState {
            LinkState::Up {
                epoch,
                daemon_version: String::new(),
                responsive: true,
            }
        }

        struct Sim {
            rules: Rules,
            set: Wanted,
            shared: Shared,
            now: Instant,
            /// The daemon's session: the spec held, as it was sent, and
            /// whether it has ended.
            held: BTreeMap<&'static str, (SubscriptionSpec, bool)>,
            /// The last state the daemon put on the stream for each pair.
            emitted: BTreeMap<&'static str, SubscriptionState>,
            /// What feeds the current link's stream. A link's stream ends
            /// with the link, and what it holds then is read as its tail.
            stream: mpsc::UnboundedSender<MarketEvent>,
            /// What the consumer reads.
            events: FeedEvents,
            /// Each trade the daemon put on a stream, by its `source_ts`.
            trades: BTreeMap<i64, Put>,
            /// How many specs were wanted for each pair, one after another:
            /// the count names the one wanted, and is 0 for a pair never
            /// wanted.
            generation: BTreeMap<&'static str, u64>,
            /// The wanted spec's count when the request in flight was sent.
            sent_under: BTreeMap<&'static str, u64>,
            /// The wanted spec's count when the subscribe that opened the
            /// subscription the daemon holds was sent.
            opened_under: BTreeMap<&'static str, u64>,
            /// The pairs the daemon's session holds, ended or not, by a
            /// subscribe that joined a session already open.
            joined: BTreeSet<&'static str>,
            /// How many subscriptions the daemon opened, counted from the
            /// walk's seed: every third joins.
            opens: u64,
            /// The `source_ts` of the last trade the consumer was given from
            /// a subscription the daemon created for the spec that is
            /// wanted. A joined subscription's trade is none of them: it is
            /// served no history of the spec's own.
            own: BTreeMap<&'static str, i64>,
            /// The pairs the set said the daemon first held for the wanted
            /// spec.
            held_before: BTreeSet<&'static str>,
            /// The pairs whose consumer was given a trade of the pair that a
            /// subscription of the wanted spec may have served: one given
            /// since the set said so, of whichever subscription, or one of
            /// a subscription whose subscribe was sent for the wanted spec,
            /// whenever the set comes to know the daemon holds it.
            given_data: BTreeSet<&'static str>,
            /// The spec the current link is sent for a wanted backfill in
            /// its place, as [`taken_up`] gave it when the link came up.
            taken_up: BTreeMap<&'static str, SubscriptionSpec>,
            /// The link the consumer was last told is up.
            reading: u32,
            /// The gaps the feed added for each pair since `reading` was
            /// told up.
            gaps: BTreeMap<&'static str, u32>,
            /// The pairs given a trade of `reading`'s stream while that
            /// link was the current one.
            traded: BTreeSet<&'static str>,
            /// How many subscribes of each pair each link was sent.
            asks: BTreeMap<(u32, &'static str), u32>,
            /// Whether the link was lost with none to follow.
            unlinked: bool,
            /// Sent, and not yet come to the daemon.
            flight: BTreeMap<&'static str, Request>,
            /// The pairs with a subscribe sent on the link whose end the set
            /// has not told.
            asking: BTreeSet<&'static str>,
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
            /// The `source_ts` of the last data the daemon put on a stream.
            delivered: i64,
            /// How many subscribes the daemon refused for good.
            refusals: u32,
            resent: Resent,
        }

        impl Sim {
            fn new(seed: u64, rules: Rules) -> Self {
                let shared = Slots::new(Fold::new(|| ADDED));
                let events = FeedEvents::new(Shared::clone(&shared));
                let (stream, pushed) = mpsc::unbounded();
                lock(&shared).link_up(1, Box::new(pushed), up(1));
                let mut set = Wanted::new(&FeedPolicy::default());
                assert_eq!(set.link_up(|_| None), []);
                Self {
                    rules,
                    set,
                    shared,
                    now: Instant::now(),
                    held: BTreeMap::new(),
                    emitted: BTreeMap::new(),
                    stream,
                    events,
                    trades: BTreeMap::new(),
                    generation: BTreeMap::new(),
                    sent_under: BTreeMap::new(),
                    opened_under: BTreeMap::new(),
                    joined: BTreeSet::new(),
                    opens: seed,
                    own: BTreeMap::new(),
                    held_before: BTreeSet::new(),
                    given_data: BTreeSet::new(),
                    taken_up: BTreeMap::new(),
                    reading: 0,
                    gaps: BTreeMap::new(),
                    traded: BTreeSet::new(),
                    asks: BTreeMap::new(),
                    unlinked: false,
                    flight: BTreeMap::new(),
                    asking: BTreeSet::new(),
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
                    delivered: 100,
                    refusals: 0,
                    resent: Resent::default(),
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
                self.put(MarketEvent::Control(Control {
                    at: Timestamp(1),
                    kind: ControlKind::Stream {
                        subscription: pair(symbol),
                        state,
                    },
                }));
            }

            /// Put `event` on the current link's stream. A stream the feed
            /// let go unread takes nothing more.
            fn put(&mut self, event: MarketEvent) {
                let _ = self.stream.unbounded_send(event);
            }

            /// Which wanted spec of `symbol` is wanted, counted from 1.
            fn generation(&self, symbol: &str) -> u64 {
                self.generation.get(symbol).copied().unwrap_or(0)
            }

            /// The consumer wants another spec for `symbol`, or none: what
            /// it was given for the pair is not the next spec's.
            fn wanted_changed(&mut self, symbol: &'static str) {
                *self.generation.entry(symbol).or_default() += 1;
                self.own.remove(symbol);
                self.held_before.remove(symbol);
                self.given_data.remove(symbol);
                self.taken_up.remove(symbol);
            }

            /// Check a subscribe the set sends for `symbol`: it is the one
            /// spec the link is to be sent for the wanted one, and a
            /// backfill taken up starts no later than 1 ns after the last
            /// trade the consumer was given of the wanted spec's own, which
            /// no trade of a joined subscription is, whether or not the
            /// feed was told of the join.
            fn check_sent(&mut self, symbol: &'static str, sent: &SubscriptionSpec) {
                let want = self.want.get(symbol);
                let want = want.expect("a subscribe for a wanted pair");
                assert!(sent_for(want, sent), "{sent:?} for {want:?}");
                let taken_up = self.taken_up.get(symbol);
                if !sent_exactly(want, taken_up, sent) {
                    self.fail(&format!(
                        "a subscribe of {sent:?}: wanted is {want:?}, taken up as {taken_up:?}"
                    ));
                }
                if let LiveScope::LiveBackfill { from, .. } = sent.scope
                    && sent != want
                {
                    let own = self.own.get(symbol);
                    if own.is_none_or(|own| from.0 > own + 1) {
                        self.fail(&format!(
                            "{symbol} is taken up from {from:?}: the last given of its spec is {own:?}"
                        ));
                    }
                }
                self.resent.count(want, sent);
                *self.asks.entry((self.links, symbol)).or_default() += 1;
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
                    Effect::FirstHeld(of) => {
                        self.held_before.insert(symbol_of(of));
                    }
                    Effect::Unanswered(of) if !self.asking.insert(symbol_of(of)) => {
                        self.fail("a subscribe is sent, and the one before has no end told");
                    }
                    Effect::Accepted(of)
                    | Effect::Joined(of)
                    | Effect::AlreadyHeld(of)
                    | Effect::AskEnded { pair: of, .. }
                        if !self.asking.remove(symbol_of(of)) =>
                    {
                        self.fail("a subscribe's end is told, and none is in flight");
                    }
                    Effect::Accepted(of) if self.joined.contains(symbol_of(of)) => {
                        self.fail("a join is told as a creation");
                    }
                    Effect::Joined(of) if !self.joined.contains(symbol_of(of)) => {
                        self.fail("a creation is told as a join");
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
                    if let Effect::Send(request) = effect {
                        let symbol = symbol_of(&request.pair());
                        assert!(!self.flight.contains_key(symbol));
                        assert!(!self.replies.contains_key(symbol));
                        if let Request::Subscribe(sent) = request {
                            self.check_sent(symbol, sent);
                        }
                        self.sent_under.insert(symbol, self.generation(symbol));
                    }
                }
                let mut relink = false;
                {
                    let mut slots = lock(&self.shared);
                    for effect in effects {
                        match effect {
                            Effect::Unanswered(of) => slots.fold.asked(&of),
                            Effect::AskEnded { pair: of, end } => {
                                slots.fold.ask_ended(&of, end);
                            }
                            Effect::FirstHeld(of) => slots.fold.first_held(&of),
                            Effect::Accepted(of) => slots.accepted(&of),
                            Effect::Joined(of) => slots.joined(&of),
                            Effect::AlreadyHeld(of) => slots.already_held(&of),
                            Effect::NotAccepted(of) => {
                                slots.fold.acceptance(&of, Acceptance::NotAccepted);
                            }
                            Effect::Send(request) => {
                                self.requests += 1;
                                self.flight.insert(symbol_of(&request.pair()), request);
                            }
                            Effect::LetGo(of) => slots.fold.drop_pair(&of),
                            Effect::Unanswer(of) => slots.unanswer(&of),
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
                if self.want.get(symbol) != Some(&wanted) {
                    self.wanted_changed(symbol);
                }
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
                if self.want.remove(symbol).is_some() {
                    self.wanted_changed(symbol);
                }
                self.told.remove(symbol);
                let effects = self.set.unsubscribe(&pair(symbol));
                self.apply(&format!("unsubscribe {symbol}"), effects);
            }

            /// The daemon refuses a subscribe of `sent` for good.
            fn for_good(&mut self, sent: &SubscriptionSpec) -> Outcome {
                self.refusals += 1;
                Outcome::Refused(for_good(sent, self.refusals))
            }

            /// The request in flight comes to the daemon. `how`: 1 loses it;
            /// 2 fails the open of a pair not held, `Later`; 3 refuses a
            /// subscribe `Later` with the session as it stands, when the
            /// daemon is busy, and an unsubscribe, when it is harsh; 4
            /// refuses for good a pair not held, and one it holds when it is
            /// harsh; 5 asks for a new link; anything else is the session's
            /// rules, by which a subscribe of a pair held with another spec
            /// than it was sent before is answered `subscription_differs`:
            /// no walk is to be answered that.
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
                    (Request::Subscribe(sent), 4) if self.rules.harsh => self.for_good(sent),
                    (Request::Subscribe(sent), _) => match live {
                        Some(held) if held == *sent => {
                            Outcome::Refused(refusal(Verdict::AlreadySo))
                        }
                        Some(held) => self.fail(&format!(
                            "`subscription_differs`: {symbol} is held as {held:?} and sent {sent:?}"
                        )),
                        None if how == 2 => {
                            self.emit(symbol, SubscriptionState::Pending);
                            self.emit(symbol, SubscriptionState::Ended);
                            Outcome::Refused(refusal(Verdict::Later))
                        }
                        None if how == 4 => self.for_good(sent),
                        None => Outcome::Accepted(self.open(symbol, sent)),
                    },
                    (Request::Unsubscribe(_), _) => match self.held.remove(symbol) {
                        Some(_) => {
                            self.joined.remove(symbol);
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

            /// The daemon's session opens a subscription of `symbol` for a
            /// subscribe of `sent`, and delivers its first trade: what the
            /// subscribe is answered. Every third joins a session already
            /// open.
            fn open(&mut self, symbol: &'static str, sent: &SubscriptionSpec) -> Subscribed {
                let under = self.sent_under.get(symbol).copied().unwrap_or(0);
                self.opened_under.insert(symbol, under);
                self.opens += 1;
                let (opened, joined) = opened_as(self.opens, sent);
                if joined {
                    self.joined.insert(symbol);
                } else {
                    self.joined.remove(symbol);
                }
                self.emit(symbol, SubscriptionState::Pending);
                self.trade(symbol);
                self.held.insert(symbol, (sent.clone(), false));
                opened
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

            /// The daemon says `state` of a pair it holds that has not ended,
            /// and delivers a trade of it.
            fn daemon_state(&mut self, symbol: &'static str, state: SubscriptionState) {
                if self.live(symbol).is_some() {
                    self.emit(symbol, state);
                    self.trade(symbol);
                }
            }

            /// The daemon puts a trade of `symbol` on the stream, later in
            /// market time than any before.
            fn trade(&mut self, symbol: &'static str) {
                self.delivered += 10;
                let put = Put {
                    symbol,
                    link: self.links,
                    generation: self.opened_under.get(symbol).copied().unwrap_or(0),
                    created: !self.joined.contains(symbol),
                };
                self.trades.insert(self.delivered, put);
                self.put(MarketEvent::Trade(Trade {
                    instrument: pair(symbol).instrument,
                    source_ts: Timestamp(self.delivered),
                    rx_ts: Timestamp(1),
                    seq: Seq(1),
                    price: Price(1),
                    size: Quantity(1),
                }));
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
            fn give(&mut self, event: &MarketEvent) {
                match event {
                    MarketEvent::Control(Control {
                        kind:
                            ControlKind::Stream {
                                subscription,
                                state,
                            },
                        ..
                    }) => {
                        let symbol = symbol_of(subscription);
                        self.log
                            .push(format!("  the consumer is given {symbol} {state:?}"));
                        self.given.insert(symbol, *state);
                    }
                    MarketEvent::Control(Control {
                        at: ADDED,
                        kind: ControlKind::Gap { subscription, .. },
                    }) => self.given_gap(symbol_of(subscription)),
                    MarketEvent::Trade(trade) => self.given_trade(trade.source_ts.0),
                    _ => {}
                }
            }

            /// The consumer is given a gap the feed added for `symbol`: no
            /// more of them than the link being read was sent subscribes of
            /// the pair, each of which opens one subscription at most.
            fn given_gap(&mut self, symbol: &'static str) {
                self.log
                    .push(format!("  the consumer is given a gap of {symbol}"));
                let gaps = self.gaps.entry(symbol).or_default();
                *gaps += 1;
                let gaps = *gaps;
                let asks = self.asks.get(&(self.reading, symbol)).copied().unwrap_or(0);
                if gaps > asks {
                    self.fail(&format!(
                        "{gaps} gaps of {symbol} on link {}, which was sent {asks} subscribes",
                        self.reading
                    ));
                }
            }

            /// The consumer is given the trade at `source_ts`. The first
            /// trade of a pair read from a link's stream while that link is
            /// up is of a subscription the link opened: a pair that was
            /// given a trade since the daemon first held its wanted spec,
            /// whichever subscription that trade was of, was told a gap on
            /// that link before it. So was a pair given a trade of a
            /// subscription whose subscribe was sent for the wanted spec,
            /// read before the set knew the daemon holds that spec: the
            /// answer and the stream are not ordered.
            fn given_trade(&mut self, source_ts: i64) {
                let Some(put) = self.trades.get(&source_ts).copied() else {
                    self.fail(&format!("a trade at {source_ts} the daemon never sent"));
                };
                let symbol = put.symbol;
                self.log
                    .push(format!("  the consumer is given {symbol} at {source_ts}"));
                let own = put.created && put.generation == self.generation(symbol);
                if self.want.contains_key(symbol) && own {
                    self.own.insert(symbol, source_ts);
                }
                let had = self.given_data.contains(symbol);
                let of_wanted = put.generation == self.generation(symbol);
                if self.want.contains_key(symbol)
                    && (of_wanted || self.held_before.contains(symbol))
                {
                    self.given_data.insert(symbol);
                }
                let live = put.link == self.links && put.link == self.reading && !self.unlinked;
                if live && self.traded.insert(symbol) {
                    let gaps = self.gaps.get(symbol).copied().unwrap_or(0);
                    if had && gaps == 0 {
                        self.fail(&format!(
                            "{symbol} had data, and link {} gives its first with no gap",
                            put.link
                        ));
                    }
                }
            }

            /// The consumer reads the feed's events, as far as the `count`th
            /// control of the daemon's among them.
            fn read(&mut self, count: u64) {
                let mut controls = 0;
                while controls < count {
                    let Some(Some(event)) = self.events.next().now_or_never() else {
                        break;
                    };
                    match event {
                        FeedEvent::Link(LinkState::Up { epoch, .. }) if epoch != self.reading => {
                            self.log
                                .push(format!("  the consumer is told link {epoch}"));
                            self.reading = epoch;
                            self.gaps.clear();
                            self.traded.clear();
                        }
                        FeedEvent::Market(event) => {
                            let daemons = matches!(
                                event,
                                MarketEvent::Control(Control { at, .. }) if at != ADDED
                            );
                            controls += u64::from(daemons);
                            self.give(&event);
                        }
                        _ => {}
                    }
                }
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
                self.joined.clear();
                self.emitted.clear();
                self.flight.clear();
                self.asking.clear();
                self.replies.clear();
                self.sent_under.clear();
                self.opened_under.clear();
                self.silent = false;
                self.links += 1;
                // The last link's stream ends, holding what was not read.
                let (stream, pushed) = mpsc::unbounded();
                self.stream = stream;
                let resume: BTreeMap<&'static str, i64> = {
                    let mut slots = lock(&self.shared);
                    slots.link_ended(self.links - 1);
                    slots.link_up(self.links, Box::new(pushed), up(self.links));
                    let resume = |symbol| Some((symbol, slots.resume_point(&pair(symbol))?.0));
                    SYMBOLS.into_iter().filter_map(resume).collect()
                };
                self.taken_up.clear();
                for (symbol, want) in &self.want {
                    let held_before = self.held_before.contains(symbol);
                    let resume = resume.get(symbol).copied();
                    if let Some(sent) = taken_up(want, held_before, resume) {
                        self.taken_up.insert(symbol, sent);
                    }
                }
                let effects = self
                    .set
                    .link_up(|of| resume.get(symbol_of(of)).copied().map(Timestamp));
                self.apply("new link", effects);
            }

            /// The link is lost with whatever is in flight, and none
            /// follows.
            fn link_lost(&mut self) {
                self.set.link_down();
                self.held.clear();
                self.joined.clear();
                self.flight.clear();
                self.asking.clear();
                self.replies.clear();
                self.unlinked = true;
                lock(&self.shared).link_ended(self.links);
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
                    0 | 1 => self.subscribe(symbol, usual(symbol)),
                    2 => {
                        let as_held = self.held.get(symbol).map(|(held, _)| held.clone());
                        self.subscribe(symbol, another(walk, symbol, as_held));
                    }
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
                    let held_as_wanted = match (live, want) {
                        (Some(live), Some(want)) => sent_for(want, live),
                        (None, None) => true,
                        _ => false,
                    };
                    if !held_as_wanted {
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
                sim.link_lost();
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

        /// One walk, which then settles: what it sent in place of a given
        /// spec.
        ///
        /// Settled, each pair held is delivered data that the consumer
        /// reads, and the link is replaced once more: each wanted backfill
        /// takes its data up, in every other walk the daemon refuses for
        /// good what it is first asked, and the walk settles again.
        pub(super) fn walk(seed: u64, rules: Rules) -> Resent {
            let mut sim = walked(seed, rules);
            sim.settle();
            for symbol in SYMBOLS {
                if sim.live(symbol).is_some() {
                    sim.trade(symbol);
                }
            }
            sim.read(u64::MAX);
            sim.new_link();
            if seed % 2 == 1 {
                for symbol in SYMBOLS {
                    sim.process(symbol, 4);
                }
            }
            sim.settle();
            sim.resent
        }
    }

    #[test]
    fn a_settled_pair_reads_what_the_daemon_last_said() {
        let mut resent = Resent::default();
        let rules = together::Rules {
            busy: false,
            unsubscribes_unanswered: false,
            harsh: false,
        };
        for seed in 0..together::WALKS {
            resent.add(together::walk(seed, rules));
        }
        resent.check();
    }

    #[test]
    fn with_a_busy_daemon_a_settled_pair_reads_what_the_daemon_last_said() {
        let mut resent = Resent::default();
        let rules = together::Rules {
            busy: true,
            unsubscribes_unanswered: false,
            harsh: false,
        };
        for seed in 0..together::BUSY_WALKS {
            resent.add(together::walk(seed, rules));
        }
        resent.check();
    }

    #[test]
    fn a_pair_unsubscribed_during_its_subscribe_settles_reading_what_the_daemon_last_said() {
        let mut resent = Resent::default();
        let rules = together::Rules {
            busy: false,
            unsubscribes_unanswered: true,
            harsh: false,
        };
        for seed in 0..together::WALKS {
            resent.add(together::walk(seed, rules));
        }
        resent.check();
    }

    #[test]
    fn with_a_busy_daemon_a_pair_unsubscribed_during_its_subscribe_settles() {
        let mut resent = Resent::default();
        let rules = together::Rules {
            busy: true,
            unsubscribes_unanswered: true,
            harsh: false,
        };
        for seed in 0..together::BUSY_WALKS {
            resent.add(together::walk(seed, rules));
        }
        resent.check();
    }

    #[test]
    fn with_a_harsh_daemon_and_link_a_settled_pair_reads_what_the_daemon_last_said() {
        let mut resent = Resent::default();
        for unsubscribes_unanswered in [false, true] {
            let rules = together::Rules {
                busy: false,
                unsubscribes_unanswered,
                harsh: true,
            };
            for seed in 0..together::HARSH_WALKS {
                resent.add(together::walk(seed, rules));
            }
        }
        resent.check();
    }

    #[test]
    fn with_a_harsh_and_busy_daemon_a_settled_pair_reads_what_the_daemon_last_said() {
        // The two halves take the longest of any walks here: side by side.
        let half = |unsubscribes_unanswered| {
            let rules = together::Rules {
                busy: true,
                unsubscribes_unanswered,
                harsh: true,
            };
            let mut resent = Resent::default();
            for seed in 0..together::HARSH_BUSY_WALKS {
                resent.add(together::walk(seed, rules));
            }
            resent
        };
        let mut resent = Resent::default();
        std::thread::scope(|scope| {
            let halves = [false, true].map(|unanswered| scope.spawn(move || half(unanswered)));
            for half in halves {
                match half.join() {
                    Ok(half) => resent.add(half),
                    Err(failed) => std::panic::resume_unwind(failed),
                }
            }
        });
        resent.check();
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
