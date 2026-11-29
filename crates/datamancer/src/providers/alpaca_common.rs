//! What the two Alpaca providers share on the streaming side: the one
//! classifier of `oxidized_alpaca` failures the hub parks or backs off on,
//! and the symbol lists of an Alpaca subscription list the hub fills.

use datamancer_core::{BarInterval, EventKind, Instrument};
use oxidized_alpaca::streaming::StreamErrorCode;

use super::hub::{Answered, Classify, StreamFailure, error_chain};

/// A probe's re-subscribe outcome as [`super::hub::Upstream::probe`]
/// reports it: a refusal or error envelope from the server is an answer,
/// so `Ok`, unless it rejects the credentials; a failure that carries no
/// envelope is no answer and stays an error.
pub(super) fn answered(
    result: std::result::Result<(), oxidized_alpaca::Error>,
) -> std::result::Result<Answered, oxidized_alpaca::Error> {
    match result {
        Ok(()) => Ok(Answered::Applied),
        Err(
            ref err @ (oxidized_alpaca::Error::StreamingSubscribe(ref e)
            | oxidized_alpaca::Error::StreamingError(ref e)),
        ) if e.code != StreamErrorCode::AuthFailed => Ok(Answered::Refused(error_chain(err))),
        Err(e) => Err(e),
    }
}

/// Classify a connect-time, subscribe or mid-stream error from
/// `oxidized_alpaca`.
///
/// `406 connection limit exceeded` is transient: another connection on the
/// same key pair holds the slot, which clears when it closes. So is
/// `407 slow client`, and a dropped socket. Only `402 auth failed` means the
/// credentials themselves are rejected, whether it arrives mid-stream
/// (`Error::StreamingError`) or as the server's refusal of a subscribe
/// (`Error::StreamingSubscribe`). Any other code on either variant,
/// `401 not authenticated` included, is transient.
///
/// Limitation to know about: at **connect** time `oxidized_alpaca` 0.0.10
/// (and 0.0.11) collapses every non-`authenticated` auth response into the
/// payload-less `Error::StreamingAuth` and only logs the envelope, so a 406
/// there is indistinguishable from a 402 and lands in the park. The hub
/// itself never opens a second connection, so a connect-time rejection is
/// treated as the credential case it is in practice; once upstream carries
/// the `StreamError` on that path, it classifies through the same arm as
/// the mid-stream case below with no further change here.
impl Classify for oxidized_alpaca::Error {
    fn classify(&self) -> StreamFailure {
        match self {
            Self::StreamingAuth => StreamFailure::Unauthenticated,
            Self::StreamingError(e) | Self::StreamingSubscribe(e) => match e.code {
                StreamErrorCode::AuthFailed => StreamFailure::Unauthenticated,
                _ => StreamFailure::Transient,
            },
            _ => StreamFailure::Transient,
        }
    }
}

/// The symbol lists of an Alpaca subscription list that the hub fills, one
/// per streamed [`EventKind`]. The stock and crypto lists both have these
/// four, as `Option<Vec<String>>` that is `None` when empty, and the hub
/// subscribes to nothing else, so one insert serves both.
pub(super) struct SymbolLists<'a> {
    pub(super) trades: &'a mut Option<Vec<String>>,
    pub(super) quotes: &'a mut Option<Vec<String>>,
    pub(super) bars: &'a mut Option<Vec<String>>,
    pub(super) daily_bars: &'a mut Option<Vec<String>>,
}

/// The list of a [`SymbolLists`] a streamed [`EventKind`] lands in: the one
/// classification of the kinds the stream carries, behind both `supports`
/// and the inserts, so a kind the providers promise is one the lists hold.
#[derive(Debug, Clone, Copy)]
enum Slot {
    Trades,
    Quotes,
    Bars,
    DailyBars,
}

impl Slot {
    /// The slot for `kind`; `None` for a bar interval the stream does not
    /// carry.
    const fn of(kind: EventKind) -> Option<Self> {
        match kind {
            EventKind::Trade => Some(Self::Trades),
            EventKind::Quote => Some(Self::Quotes),
            EventKind::Bar(BarInterval::OneMinute) => Some(Self::Bars),
            EventKind::Bar(BarInterval::OneDay) => Some(Self::DailyBars),
            EventKind::Bar(_) => None,
        }
    }
}

impl<'a> SymbolLists<'a> {
    /// Whether the stream carries `kind`: trades, quotes, and minute and
    /// daily bars. Both providers answer `supports` for the live surface
    /// from this.
    pub(super) const fn carries(kind: EventKind) -> bool {
        Slot::of(kind).is_some()
    }

    /// Add `instrument` to the list for `kind`, once.
    pub(super) fn insert(self, instrument: &Instrument, kind: EventKind) {
        if let Some(field) = self.list(kind) {
            let list = field.get_or_insert_with(Vec::new);
            if !list.iter().any(|s| s == instrument.symbol()) {
                list.push(instrument.symbol().to_string());
            }
        }
    }

    /// The list `kind` lands in.
    fn list(self, kind: EventKind) -> Option<&'a mut Option<Vec<String>>> {
        Some(match Slot::of(kind)? {
            Slot::Trades => self.trades,
            Slot::Quotes => self.quotes,
            Slot::Bars => self.bars,
            Slot::DailyBars => self.daily_bars,
        })
    }
}

#[cfg(test)]
mod tests {
    use oxidized_alpaca::Error;
    use oxidized_alpaca::streaming::StreamError;

    use super::answered;
    use crate::providers::hub::{Answered, Classify, StreamFailure};

    fn envelope(code: u16) -> StreamError {
        serde_json::from_value(serde_json::json!({ "code": code, "msg": "refused" }))
            .expect("a streaming error envelope")
    }

    /// The server refusing the re-subscribe, for a symbol limit say, has
    /// answered: the connection is alive, and the answer keeps the server's
    /// refusal for the log.
    #[test]
    fn a_subscribe_refusal_is_an_answer() {
        let answer = answered(Err(Error::StreamingSubscribe(envelope(405))));
        assert!(
            matches!(answer, Ok(Answered::Refused(ref why)) if why.contains("SymbolLimitExceeded")),
            "{answer:?}"
        );
    }

    /// An error envelope the server sends while the probe waits is an
    /// answer too.
    #[test]
    fn an_error_envelope_is_an_answer() {
        assert!(matches!(
            answered(Err(Error::StreamingError(envelope(407)))),
            Ok(Answered::Refused(_))
        ));
    }

    /// A refusal that rejects the credentials is not proof of life to keep
    /// serving on: it stays an error, classified as unauthenticated.
    #[test]
    fn a_rejected_credential_stays_an_error() {
        let err = answered(Err(Error::StreamingSubscribe(envelope(402)))).unwrap_err();
        assert_eq!(err.classify(), StreamFailure::Unauthenticated);
    }

    /// A re-subscribe the server took applied the set.
    #[test]
    fn a_taken_subscribe_applied_the_set() {
        assert!(matches!(answered(Ok(())), Ok(Answered::Applied)));
    }

    /// A failure that carries no word from the server is no answer.
    #[test]
    fn a_failure_without_an_envelope_is_no_answer() {
        let err = answered(Err(Error::UnexpectedConnectionMessage("eof".to_string())));
        assert!(err.is_err());
    }
}
