//! Resume: what a consumer that was away or fell behind is owed, and in what order.
//!
//! This is the one written copy of the resume contract, as a consumer sees
//! it; the crate README and the docs of [`ClientSession::subscribe`],
//! [`ClientSession::take_events`], [`Session::take_events`] and
//! [`LiveScope::backfill`] point here.
//! "Guarantees" is the contract: everything a consumer can rely on is stated
//! there, in terms of what a stream it reads will and will not receive. The
//! sections after it explain the mechanisms those guarantees come from.
//!
//! # Guarantees
//!
//! Per subscription, on one stream. A lifetime of a subscription runs from a
//! state to the `Ended` that closes it; what comes after an `Ended` belongs
//! to the next lifetime.
//!
//! - Its first event on a stream is its state, and no data goes out under a
//!   state the stream was not told. A stream taken again may first repeat a
//!   `Gap` or an `Ended` the dropped stream was sent (see [Loss rule](#loss-rule)).
//! - A subscribe a [`ClientSession`] accepts opens its subscription with
//!   `Pending`, told by the client without waiting for the pair to open, even
//!   for a pair already up; the state the pair's session is in follows, when
//!   it is another. A pair subscribed again while an earlier lifetime's
//!   `Ended` is still to be told opens after that `Ended`: with `Pending`,
//!   or, if the pair has opened meanwhile, with the state its session is in.
//! - An `Ended` can close a subscription that never opened at its provider:
//!   an accepted subscribe whose open fails or is cancelled is told
//!   `Pending`, then `Ended`, or, folded as any lifetime that lost nothing
//!   and ended may be, its `Ended` alone. If an earlier lifetime's `Ended`
//!   was still to be told by then, nothing is told of the new one.
//! - Every loss is a [`Gap`] naming its subscription, told before the data
//!   after the loss and in the lifetime the loss happened in, so before that
//!   lifetime's `Ended`. A loss whose span is not known is still a `Gap`,
//!   with `span: None`.
//! - Every lifetime is told its state before any `Gap` or data of it, with
//!   two exceptions: a lifetime that lost nothing and ended may arrive as its
//!   `Ended` alone, and a stream taken again may open with a
//!   `Gap { span: None }`. That `Gap` is followed by the lifetime's latest
//!   state, told even when the lifetime has ended since, or by its `Ended`
//!   alone when there is no state of it to tell again.
//! - Loss raised while the stream is behind is told as one `Gap` per
//!   lifetime, widened to cover all of it. A `Gap` is not bound to the state
//!   it arrives next to: one told just before a state may also cover loss
//!   that happened after that state.
//! - Two data events with no loss between them have consecutive `seq`; a
//!   hole in `seq` is always told by a `Gap`. A new subscription of the pair
//!   starts `seq` over, and an `Ended` always comes between the two.
//! - Data goes out under the state it arrived under. Behind, you are owed
//!   the latest state, not every state between; a state equal to the one
//!   already sent is not sent again.
//! - A subscription's end arrives, however far behind the consumer is, and
//!   never twice in a row: a lifetime that lost nothing and ended while the
//!   consumer was behind arrives folded into the `Ended` after it. At close,
//!   only what is read within the wait [`ClientSession::close`] sets.
//! - A stream taken again may repeat a state, a `Gap` or an `Ended` the
//!   consumer already had, and may report a `Gap` for a loss that did not
//!   happen. Drain before dropping if you need every event, or record via the
//!   tap log.
//! - Not loss, and never a `Gap`: an event repeated or missing at a
//!   backfill's seam ([Backfill seam](#backfill-seam)), and a provider's errors.
//!
//! Within these guarantees the client keeps a further order of its own,
//! chosen by what it sent a stream of each lifetime. That order is not part
//! of the contract and may change; code only against the guarantees above.
//!
//! # Buffering
//!
//! The [`Session`] handle is the lifecycle anchor: hold it and the session
//! keeps running (and recording, when configured) whether or not a stream is
//! attached. [`Session::take_events`] is async and multi-shot for live scope:
//! drop the stream, re-take later, and delivery resumes from a bounded
//! in-memory buffer (the size [`DatamancerBuilder::resume_buffer_events`]
//! sets). An overflow is a `Gap` for the evicted span, before the survivors.
//! `seq` is stamped once at the source, not per consumer, so survivors keep
//! their `seq` and the evicted span is a real `seq` hole. The live arrivals
//! buffered during a backfill are bounded by the same setting and overflow
//! the same way: the evicted prints' `seq` slots stay empty ahead of the
//! survivors.
//!
//! At a backfill's seam, data arrives under the state it arrived under. Of
//! states that arrived with nothing between them, only the last arrives, an
//! `Ended` included. An overflow never loses a state: the state ahead of the
//! lost data still arrives, to the stream and to any later joiner.
//!
//! # Loss rule
//!
//! - Every failed fetch of a backfill sends a `Gap` (see the read-through
//!   section of the crate README). A backfill whose provider ends the
//!   subscription stops fetching there, and tells the span it had not fetched
//!   as a failed fetch's `Gap`, before the `Ended`.
//! - A cached span whose read fails sends a `Gap` from the last instant read
//!   inside the span, or the span's start, to the span's end, and the backfill
//!   goes on.
//! - Events still unread in a dropped stream's channel are lost, and how many
//!   is not known, so a stream taken again opens like a new joiner, whatever
//!   was read of the dropped one. Per subscription it may first repeat the
//!   newest `Ended` the dropped stream was sent, even when the pair is
//!   subscribed again: only that `Ended` tells the consumer `seq` started
//!   over. A `Gap { span: None }` stands for what may have been left unread,
//!   and the stream goes on past the `seq` slots of what was. A subscription
//!   the dropped stream was sent nothing of opens with its state, as for any
//!   joiner. The buffered events follow, with no state told again that the
//!   new stream was just told. Every retake repeats this, so a stream dropped
//!   unread leaves what it was sent owed to the next.
//! - The iceoryx2 sink refuses a sample when no subscriber is attached; the
//!   daemon holds it until a consumer attaches, so no `seq` hole goes untold.
//!   A transport failure stops that client's pump, with a warning in the log.
//! - A provider's errors are no loss and no control: they are its health
//!   notices ([`ProviderHealth::notices`]; [`ProviderNotice`]'s rustdoc says
//!   how many are kept and how a repeat folds) and its `detail`, and a failed
//!   fetch also records `Failing` on `surfaces.history`.
//!
//! # Backfill seam
//!
//! [`LiveScope::backfill`]`(t)` stitches history ahead of the live tail: the
//! window `[t, live-edge)` is served through the historical read-through path
//! (cache + provider gap-fetch, honoring the session's
//! `read_cache`/`write_cache` axes) while live arrivals buffer; the seam
//! drains in arrival order. The live edge is the local wall clock sampled
//! once the provider has confirmed the live subscription
//! ([`LiveHandle::subscribe`] returned), so a provider that connects lazily
//! on the first subscribe has its socket up and the pair acknowledged by
//! then. Coverage for the segment touching the live edge is claimed only up
//! to the last instant before the edge the fetch received (history endpoints
//! lag the live feed and may not yet hold every event of that instant), and
//! never into the last minute (for bars, plus one bar's length), which history
//! may not hold in its final form. What is not claimed is not stored, and a
//! later request re-fetches it; the fetch succeeded, so no `Gap` is sent.
//!
//! Every fetch and every cache read delivers only the data inside the range
//! it asked for, whatever the source yields, so an event stamped at or after
//! the live edge arrives only from the live stream. With a venue clock ahead
//! of the local one, such an event can come before the provider's acknowledgement and be
//! missing, with no `Gap`. Nothing dedupes at the seam: an event between the
//! provider's acknowledgement and the local clock reading can arrive on both
//! sides, and with clock skew or a lagging history endpoint events can be
//! missing. None of these is known loss, so none is a
//! `Gap`; a `Gap` reports a failed fetch or cache read, a buffer overflow or a
//! subscriber that stops pacing the replay. The tap log captures only the
//! live tail; backfill data belongs to the cache. Live arrivals buffered for the seam
//! are logged at the seam; those the provider's end of the subscription
//! finds still buffered are delivered but not logged, since the pair is let
//! go at the end and its next session may log first.
//!
//! See `examples/resume.rs` for a runnable, credential-free demo.
//!
//! [`Gap`]: crate::ControlKind::Gap
//! [`Session`]: crate::Session
//! [`ClientSession`]: crate::ClientSession
//! [`Session::take_events`]: crate::Session::take_events
//! [`ClientSession::subscribe`]: crate::ClientSession::subscribe
//! [`ClientSession::take_events`]: crate::ClientSession::take_events
//! [`ClientSession::close`]: crate::ClientSession::close
//! [`DatamancerBuilder::resume_buffer_events`]: crate::DatamancerBuilder::resume_buffer_events
//! [`LiveScope::backfill`]: crate::LiveScope::backfill
//! [`LiveHandle::subscribe`]: crate::LiveHandle::subscribe
//! [`ProviderHealth::notices`]: crate::ProviderHealth::notices
//! [`ProviderNotice`]: crate::ProviderNotice
