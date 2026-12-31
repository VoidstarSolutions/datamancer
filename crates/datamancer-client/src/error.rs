//! The two-layer client error: control-plane rejections are normalized to the
//! stable [`crate::codes`] vocabulary identically across transports (they are
//! the daemon's contract); only genuine transport failures are the
//! per-implementation `E`.

use datamancer_core::LiveScope;

use crate::codes::{Code, Refusal, Verdict};
use crate::link::LinkEnd;
use crate::spec::QueryId;

/// Error from a [`crate::Client`] operation.
///
/// `#[non_exhaustive]`: future variants must not be a breaking change for
/// downstream `match` arms.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError<E: std::error::Error> {
    /// The request was refused: by the daemon, identically across transports,
    /// or by the client itself, which then sends nothing: an op its transport
    /// does not carry ([`Code::UnsupportedTransport`]), or, before a WebSocket
    /// connect, a client name the daemon takes from no remote client
    /// ([`Code::BadRequest`]). The refusal's [`verdict`](Refusal::verdict) says
    /// what it calls for.
    ///
    /// It is also the last item of a [query's stream](crate::Client::Query)
    /// when the query ended on an error in the daemon: its fetch failed or
    /// panicked; its provider was disabled when an uncached stretch came due, or
    /// refused the fetch as disabled; a read of its cache failed; or the query
    /// was interrupted. Events the stream already yielded are a prefix of the
    /// query.
    #[error("request refused: {0}")]
    Refused(Refusal),
    /// The request is longer than the daemon takes, as one that names very many
    /// instruments can be. The client did not send it, and the session goes on.
    #[error("the request is {length} bytes long, and the daemon takes {max}")]
    RequestTooLong {
        /// The length of the request, in bytes.
        length: usize,
        /// The longest the daemon takes, in bytes:
        /// [`MAX_REQUEST_LINE`](crate::protocol::control::MAX_REQUEST_LINE).
        max: usize,
    },
    /// The transport itself failed (socket, handshake, shared-memory attach,
    /// codec).
    #[error(transparent)]
    Transport(#[from] E),
    /// The connection has ended, and with it the session, so the request has no
    /// answer. A call ended this way may or may not have been carried out, so
    /// [`may_have_taken_effect`](Self::may_have_taken_effect) is `true` of it.
    /// WebSocket requests change only the session, which has ended too.
    #[error("the connection has ended: {0}")]
    Ended(LinkEnd),
    /// No answer came within the daemon's own bound and
    /// [`MISSED_BEATS`](crate::LinkWatch::MISSED_BEATS) beats more. The
    /// request may still take effect; a subscribe or a query it still opens is
    /// undone. Of a [`connect`](crate::Client::connect) over WebSocket, no
    /// session was made in its time. This is evidence about one call:
    /// [`Client::link`](crate::Client::link) says how the connection stands. A
    /// daemon that answers in time that it could not is
    /// [`Refused`](Self::Refused) with
    /// [`Code::TimedOut`](crate::codes::Code::TimedOut). Match it as
    /// `TimedOut { .. }`, and make one with [`ClientError::timed_out`].
    #[non_exhaustive]
    #[error("no answer in time")]
    TimedOut,
    /// The daemon created the session with a scope other than the one asked
    /// for. The client has asked the daemon to drop the subscription; events
    /// the session sent before that, or all of them if that request failed,
    /// still reach the event stream.
    #[error("daemon created the session as {got:?}, not as the {asked:?} asked for")]
    ScopeNotHonored {
        /// The scope the subscribe asked for.
        asked: LiveScope,
        /// The scope the daemon created.
        got: LiveScope,
    },
    /// The daemon ended the query without its terminal
    /// [`SessionClosing`](datamancer_core::ControlKind::SessionClosing),
    /// and told no error that ended it, which is [`Refused`](Self::Refused):
    ///
    /// - no client had attached when it gave up waiting;
    /// - it was cancelled before it had ended on an error, though it may have
    ///   met one with events still to be published;
    /// - the client that opened it was closed or its last clone dropped, or the
    ///   daemon shut down;
    /// - its events could not be published, as when a reader stopped taking
    ///   them, or the daemon's task that publishes them failed.
    ///
    /// On the iceoryx2 transport it is also what a query whose events ended
    /// short yields when its end is not told. Either the control connection
    /// closed first, a killed daemon's included: the client is then finished,
    /// and its next request fails with [`ClientError::Ended`], which is how to
    /// tell this apart. Or the daemon told nothing for
    /// [as long as a call waits for its answer](Self::TimedOut), or by the end
    /// of the events if the client could not start the thread that times that
    /// wait.
    ///
    /// The cause is not carried. Events the stream already yielded are a prefix
    /// of the query.
    #[error("the daemon dropped query {query} before delivering all of it")]
    QueryDropped {
        /// The dropped query.
        query: QueryId,
    },
}

impl<E: std::error::Error> ClientError<E> {
    /// A [`TimedOut`](Self::TimedOut) call: for a [`Client`](crate::Client) of
    /// one's own, a test's fake say.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_client::ClientError;
    ///
    /// let error = ClientError::<std::io::Error>::timed_out();
    /// assert!(matches!(error, ClientError::TimedOut { .. }));
    /// ```
    #[must_use]
    pub fn timed_out() -> Self {
        Self::TimedOut
    }

    /// What the failure calls for, or `None` where this client cannot tell.
    ///
    /// Only a [`Refused`](Self::Refused) carries the daemon's word, its
    /// refusal's own [`verdict`](Refusal::verdict). The others are this
    /// client's reading of what it saw:
    ///
    /// - [`Verdict::Relink`] for [`Ended`](Self::Ended), with two exceptions
    ///   that are `None`. After [`LinkEnd::Closed`] it is for whoever closed the
    ///   connection to say whether to connect again. After
    ///   [`LinkEnd::Unreadable`] a fresh connection to the same daemon will
    ///   probably meet the same data;
    /// - [`Verdict::Later`] for [`TimedOut`](Self::TimedOut), which says nothing
    ///   against the connection;
    /// - [`Verdict::Refused`] for [`RequestTooLong`](Self::RequestTooLong), which
    ///   is too long however often it is made.
    ///
    /// It does not say what became of the request:
    /// [`may_have_taken_effect`](Self::may_have_taken_effect) does.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_client::codes::Verdict;
    /// use datamancer_client::{ClientError, LinkEnd};
    ///
    /// type Error = ClientError<std::io::Error>;
    ///
    /// assert_eq!(Error::Ended(LinkEnd::Shutdown).verdict(), Some(Verdict::Relink));
    /// assert_eq!(Error::timed_out().verdict(), Some(Verdict::Later));
    /// assert_eq!(Error::Ended(LinkEnd::Closed).verdict(), None);
    /// ```
    #[must_use]
    pub fn verdict(&self) -> Option<Verdict> {
        match self {
            Self::Refused(refusal) => Some(refusal.verdict),
            Self::Ended(LinkEnd::Shutdown | LinkEnd::Lost { .. }) => Some(Verdict::Relink),
            Self::TimedOut => Some(Verdict::Later),
            Self::RequestTooLong { .. } => Some(Verdict::Refused),
            Self::Ended(LinkEnd::Closed | LinkEnd::Unreadable { .. })
            | Self::Transport(_)
            | Self::ScopeNotHonored { .. }
            | Self::QueryDropped { .. } => None,
        }
    }

    /// Whether the request may have been carried out, in whole or in part,
    /// though the call failed. `false` is the daemon's word, or the client's
    /// own for a request it does not send, that the request changed nothing;
    /// `true` promises nothing either way.
    ///
    /// It is `true` for every error but a [`Refused`](Self::Refused) and a
    /// [`RequestTooLong`](Self::RequestTooLong), since no other says that the
    /// request was not carried out. Of the refusals it is `true` for:
    ///
    /// - [`Code::TimedOut`], whatever was asked;
    /// - [`Code::Internal`], unless its verdict is [`Verdict::Later`];
    /// - [`Code::Unknown`], a refusal this build cannot read.
    ///
    /// A call that sets one whole value, such as a mode, settles it when made
    /// again, on another connection if this one has ended.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_client::codes::{Code, Refusal, Verdict};
    /// use datamancer_client::{ClientError, LinkEnd};
    ///
    /// type Error = ClientError<std::io::Error>;
    ///
    /// assert!(Error::Ended(LinkEnd::Shutdown).may_have_taken_effect());
    ///
    /// let busy = Refusal::new(Code::SessionBusy, Verdict::Later, "queue full");
    /// assert!(!Error::Refused(busy).may_have_taken_effect());
    /// ```
    #[must_use]
    pub fn may_have_taken_effect(&self) -> bool {
        match self {
            Self::Refused(refusal) => match refusal.code {
                Code::TimedOut | Code::Unknown => true,
                // A verdict this build does not know reads `Refused`, so only
                // `Later` is the daemon's word that nothing changed.
                Code::Internal => refusal.verdict != Verdict::Later,
                _ => false,
            },
            Self::RequestTooLong { .. } => false,
            Self::Transport(_)
            | Self::Ended(_)
            | Self::TimedOut
            | Self::ScopeNotHonored { .. }
            | Self::QueryDropped { .. } => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use datamancer_core::LiveScope;

    use super::ClientError;
    use crate::codes::{Code, Refusal, Verdict};
    use crate::link::LinkEnd;

    type Error = ClientError<std::io::Error>;

    const TOO_LONG: Error = ClientError::RequestTooLong { length: 9, max: 8 };

    const VERDICTS: [Verdict; 4] = [
        Verdict::AlreadySo,
        Verdict::Relink,
        Verdict::Later,
        Verdict::Refused,
    ];

    /// Only a time-out, a lost answer and a code this build does not know leave
    /// it open whether a refused request was carried out.
    #[test]
    fn a_refused_request_may_have_taken_effect_only_where_its_code_says_so() {
        for &code in Code::ALL.iter().chain([&Code::Unknown]) {
            for verdict in VERDICTS {
                let open = match code {
                    Code::TimedOut | Code::Unknown => true,
                    Code::Internal => verdict != Verdict::Later,
                    _ => false,
                };
                let refused = Error::Refused(Refusal::new(code, verdict, "m"));
                assert_eq!(refused.may_have_taken_effect(), open, "{refused}");
            }
        }
    }

    /// A refusal's verdict is the daemon's; an end and a time-out are read by
    /// the client; nothing is said of the rest.
    #[test]
    fn a_failed_call_says_what_it_calls_for_where_the_client_can_tell() {
        for verdict in VERDICTS {
            let refused = Error::Refused(Refusal::new(Code::Internal, verdict, "m"));
            assert_eq!(refused.verdict(), Some(verdict));
        }
        for (error, verdict) in [
            (Error::Ended(LinkEnd::Shutdown), Some(Verdict::Relink)),
            (Error::Ended(LinkEnd::lost("cut")), Some(Verdict::Relink)),
            (Error::Ended(LinkEnd::Closed), None),
            (Error::Ended(LinkEnd::unreadable("not JSON")), None),
            (Error::TimedOut, Some(Verdict::Later)),
            (Error::Transport(std::io::Error::other("cut")), None),
            (
                Error::ScopeNotHonored {
                    asked: LiveScope::DEFAULT,
                    got: LiveScope::DEFAULT,
                },
                None,
            ),
            (Error::QueryDropped { query: 1 }, None),
            (TOO_LONG, Some(Verdict::Refused)),
        ] {
            assert_eq!(error.verdict(), verdict, "{error}");
        }
    }

    #[test]
    fn a_timed_out_call_can_be_made() {
        assert!(matches!(Error::timed_out(), ClientError::TimedOut));
    }

    #[test]
    fn a_request_too_long_to_send_took_no_effect_and_says_both_lengths() {
        assert!(!TOO_LONG.may_have_taken_effect());
        assert_eq!(
            TOO_LONG.to_string(),
            "the request is 9 bytes long, and the daemon takes 8"
        );
    }

    #[test]
    fn a_request_left_without_a_word_on_it_may_have_taken_effect() {
        for error in [
            Error::Transport(std::io::Error::other("cut")),
            Error::TimedOut,
            Error::Ended(LinkEnd::Closed),
            Error::Ended(LinkEnd::Shutdown),
            Error::Ended(LinkEnd::lost("cut")),
            Error::Ended(LinkEnd::unreadable("not JSON")),
            Error::ScopeNotHonored {
                asked: LiveScope::DEFAULT,
                got: LiveScope::DEFAULT,
            },
            Error::QueryDropped { query: 1 },
        ] {
            assert!(error.may_have_taken_effect(), "{error}");
        }
    }
}
