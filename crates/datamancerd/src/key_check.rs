//! `check-credentials`: one key checked against its brokerage for a mode,
//! with nothing stored or applied, and the book of each brokerage's last
//! decisive check; and `provider-status`, which reads that book beside the
//! keys the entries hold and their health.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use datamancer::providers::AccountType;
use datamancer::providers::alpaca::{self, KeyCheck};
use datamancer::providers::runtime::wall_clock_ts;
use datamancer::{AlpacaCredentials, KeyIdentity, Refusals};
use datamancer_client::protocol::uds::{BrokerageStatus, Check, EntryStatus, Held, Judged, Reason};
use datamancer_core::{HealthView, ProviderHealth, ProviderId, ProviderState, Timestamp};
use datamancer_provider::{Mode, ProviderCredentials};

use crate::brokerage::{self, BrokerageId};
use crate::config::Config;
use crate::config_hub::ConfigHub;
use crate::control::{Code, Reply, refuse};
use crate::credentials::{CredentialHub, HeldKey};
use crate::provider_entries;

/// How long a check may take before its outcome is `unreachable`: the
/// daemon's promise, which the client vocabulary publishes.
const DEADLINE: Duration = datamancer_client::protocol::uds::CHECK_DEADLINE;

/// A brokerage's last decisive check: the key it checked, by its identity
/// (so a check of another secret under the same id is told apart, and no
/// secret is kept), in which mode, the provider's [`Verdict`] on it, and
/// when it was sent (wall clock, as health stamps a surface's attempts): the
/// provider judged the key no earlier, so a refusal after that is newer
/// news, however late the check's answer came back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LastCheck {
    pub(crate) identity: KeyIdentity,
    pub(crate) mode: Mode,
    pub(crate) verdict: Verdict,
    pub(crate) at: Timestamp,
}

/// What the provider said of a key it was sent: the only checks the book
/// keeps. A key never sent, a provider not reached and nothing held say
/// nothing about the key, so none of them is a verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    Accepted,
    Refused,
}

/// How many checks each brokerage keeps, one per key and mode, before a
/// new one pushes out the oldest of a key no entry holds.
const KEPT_CHECKS: usize = 16;

/// Each brokerage's [`LastCheck`] of each key in each mode, the latest sent
/// first: every check of a key an entry holds, and of others the last
/// checked, up to [`KEPT_CHECKS`] in all. A check of a key the entries do
/// not hold (one a launcher tries before setting it) never pushes out a held
/// key's. Only a check with a [`Verdict`] is kept.
#[derive(Debug, Default)]
pub(crate) struct KeyChecks {
    last: Mutex<HashMap<ProviderId, Book>>,
}

/// One brokerage's checks, the latest sent first, and the latest send time
/// of any check pushed out of them.
#[derive(Debug, Default)]
struct Book {
    checks: Vec<LastCheck>,
    pushed_out: Option<Timestamp>,
}

impl KeyChecks {
    /// `brokerage`'s last decisive check of `key` in `mode`, or in either
    /// mode when `mode` is `None`, if it had one.
    pub(crate) fn last_of(
        &self,
        brokerage: &BrokerageId,
        key: &KeyIdentity,
        mode: Option<Mode>,
    ) -> Option<LastCheck> {
        self.books()
            .get(brokerage.id())?
            .checks
            .iter()
            .find(|last| last.identity == *key && mode.is_none_or(|mode| mode == last.mode))
            .cloned()
    }

    /// `brokerage`'s latest-sent decisive check, of whichever key.
    #[cfg(test)]
    pub(crate) fn last(&self, brokerage: &BrokerageId) -> Option<LastCheck> {
        self.books().get(brokerage.id())?.checks.first().cloned()
    }

    /// Keep `last`, replacing an earlier-sent check of its key and mode, and
    /// never a later-sent one, whichever was answered last; past
    /// [`KEPT_CHECKS`], drop the earliest-sent check of a key not in `held`.
    /// A check of a key and mode the book does not hold, sent no later than
    /// a check pushed out, is not kept: the pushed-out check may have been a
    /// later one of the same key and mode, and an earlier one never stands
    /// in for it, even once its key is held. That key then reads unchecked
    /// until it is checked again.
    fn record(&self, brokerage: &BrokerageId, last: LastCheck, held: &[KeyIdentity]) {
        let mut books = self.books();
        let book = books.entry(brokerage.id().clone()).or_default();
        let same = |kept: &LastCheck| kept.mode == last.mode && kept.identity == last.identity;
        if let Some(i) = book.checks.iter().position(same) {
            if book.checks[i].at > last.at {
                return;
            }
            book.checks.remove(i);
        } else if book.pushed_out.is_some_and(|out| last.at <= out) {
            return;
        }
        let at = book.checks.partition_point(|kept| kept.at > last.at);
        book.checks.insert(at, last);
        if book.checks.len() > KEPT_CHECKS {
            let oldest = book
                .checks
                .iter()
                .rposition(|kept| !held.contains(&kept.identity))
                .unwrap_or(KEPT_CHECKS);
            let out = book.checks.remove(oldest).at;
            book.pushed_out = book.pushed_out.max(Some(out));
        }
    }

    /// The books. A panic while it was held left no half-written entry (each
    /// write runs to its end without a call that panics), so a poisoned
    /// lock is read through.
    fn books(&self) -> MutexGuard<'_, HashMap<ProviderId, Book>> {
        self.last.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Answer `check-credentials`: check `credentials`, or else the key
/// `brokerage`'s entries hold, against the brokerage for `mode`, within
/// [`DEADLINE`].
pub(crate) async fn check_credentials(
    brokerage: ProviderId,
    mode: Mode,
    credentials: Option<ProviderCredentials>,
    hub: &CredentialHub,
) -> Reply {
    check_with(
        brokerage,
        mode,
        credentials,
        hub,
        |account_type, key| async move { alpaca::check_key(account_type, &key).await },
    )
    .await
}

/// [`check_credentials`] with the provider call `check` given, so a test
/// can answer for the provider.
async fn check_with<F, Fut>(
    brokerage: ProviderId,
    mode: Mode,
    credentials: Option<ProviderCredentials>,
    hub: &CredentialHub,
    check: F,
) -> Reply
where
    F: FnOnce(AccountType, AlpacaCredentials) -> Fut,
    Fut: Future<Output = KeyCheck>,
{
    let Some(brokerage) = BrokerageId::from_wire(&brokerage) else {
        return refuse(
            Code::UnknownProvider,
            format!("no brokerage {:?}", brokerage.as_str()),
        );
    };
    let (held_id, key) = match credentials {
        Some(credentials) => match to_alpaca(credentials) {
            Some(key) => (None, key),
            None => return refuse(Code::BadRequest, "alpaca takes an api_key_pair"),
        },
        None => match brokerage.key_of(|entry| hub.held_credentials(entry)) {
            Some(key) => (Some(key.key_id.clone()), key),
            None => return Reply::checked(Check::nothing_held()),
        },
    };
    let account_type = match mode {
        Mode::Paper => AccountType::Paper,
        Mode::Live => AccountType::Live,
    };
    let identity = KeyIdentity::of(&key);
    let sent = wall_clock_ts();
    let (result, verdict) = match tokio::time::timeout(DEADLINE, check(account_type, key)).await {
        Err(_elapsed) => (Check::past_deadline(), None),
        Ok(KeyCheck::Accepted) => (Check::accepted(), Some(Verdict::Accepted)),
        Ok(KeyCheck::Rejected { reason }) => (
            Check::rejected(Reason::new(reason.cut(Reason::MAX_CHARS))),
            Some(Verdict::Refused),
        ),
        Ok(KeyCheck::Unsendable { cause }) => {
            (Check::unsendable(Reason::new(&cause.to_string())), None)
        }
        Ok(KeyCheck::Unreachable { cause }) => {
            tracing::info!(brokerage = %brokerage.id(), %cause, "key check could not reach the provider");
            (Check::provider_unreachable(), None)
        }
    };
    if let Some(verdict) = verdict {
        let held = held_keys(hub, &brokerage);
        hub.key_checks().record(
            &brokerage,
            LastCheck {
                identity,
                mode,
                verdict,
                at: sent,
            },
            &held,
        );
    }
    tracing::info!(brokerage = %brokerage.id(), outcome = ?result.outcome(), "key checked");
    Reply::checked(match held_id {
        Some(id) => {
            let held_by = brokerage
                .entries()
                .iter()
                .filter(|entry| hub.held(entry).is_some_and(|key| key.identity == identity))
                .cloned()
                .collect();
            result.of_held_key(id, held_by)
        }
        None => result,
    })
}

/// The identities of the keys `brokerage`'s entries hold now.
fn held_keys(hub: &CredentialHub, brokerage: &BrokerageId) -> Vec<KeyIdentity> {
    brokerage
        .entries()
        .iter()
        .filter_map(|entry| hub.held(entry).map(|key| key.identity))
        .collect()
}

/// The Alpaca shape of a launcher's credentials; `None` for any other
/// shape.
fn to_alpaca(credentials: ProviderCredentials) -> Option<AlpacaCredentials> {
    match credentials {
        ProviderCredentials::ApiKeyPair { key_id, secret } => Some(AlpacaCredentials {
            key_id,
            secret: secret.expose().to_owned(),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use datamancer::providers::AccountType;
    use datamancer::providers::alpaca::{KeyCheck, ShownReason, UnreachableCause, UnsendableCause};
    use datamancer::providers::{alpaca, alpaca_crypto};
    use datamancer::{AlpacaCredentials, KeyIdentity};
    use datamancer_client::codes::Code;
    use datamancer_client::protocol::uds::CheckCode;
    use datamancer_client::protocol::uds::{Check, Outcome, Reply};
    use datamancer_core::ProviderId;
    use datamancer_provider::{Mode, ProviderCredentials, Secret};

    use super::{Verdict, check_with};
    use crate::brokerage::BrokerageId;
    use crate::credentials::CredentialHub;

    fn hub(dir: &tempfile::TempDir) -> CredentialHub {
        let store = datamancer_credentials::CredentialStore::with_backend(Box::new(
            datamancer_credentials::FileBackend::new(dir.path().join("c.json")),
        ));
        CredentialHub::with_store(store, &[alpaca::PROVIDER_ID, alpaca_crypto::PROVIDER_ID]).0
    }

    fn pair(key_id: &str, secret: &str) -> ProviderCredentials {
        ProviderCredentials::ApiKeyPair {
            key_id: key_id.to_owned(),
            secret: Secret::new(secret.to_owned()),
        }
    }

    fn check_of(reply: &Reply) -> &Check {
        reply
            .check()
            .unwrap_or_else(|| panic!("a check: {reply:?}"))
    }

    fn alpaca_brokerage() -> BrokerageId {
        BrokerageId::from_wire(&alpaca::PROVIDER_ID).expect("in the table")
    }

    /// A checker that records what it was asked and answers `answer`.
    fn answering(
        answer: KeyCheck,
        asked: &Arc<Mutex<Vec<(AccountType, AlpacaCredentials)>>>,
    ) -> impl FnOnce(AccountType, AlpacaCredentials) -> std::future::Ready<KeyCheck> {
        let asked = Arc::clone(asked);
        move |account_type, credentials| {
            asked.lock().unwrap().push((account_type, credentials));
            std::future::ready(answer)
        }
    }

    #[tokio::test]
    async fn no_credentials_and_none_held_is_nothing_held() {
        let dir = tempfile::tempdir().unwrap();
        let hub = hub(&dir);
        let asked = Arc::default();
        let reply = check_with(
            alpaca::PROVIDER_ID,
            Mode::Paper,
            None,
            &hub,
            answering(KeyCheck::Accepted, &asked),
        )
        .await;
        let check = check_of(&reply);
        assert_eq!(check.outcome(), Outcome::NothingHeld);
        assert_eq!(check.code(), Some(CheckCode::NothingHeld));
        assert!(asked.lock().unwrap().is_empty(), "nothing was checked");
        assert_eq!(hub.key_checks().last(&alpaca_brokerage()), None);
    }

    #[tokio::test]
    async fn a_gateway_for_alpaca_is_bad_request() {
        let dir = tempfile::tempdir().unwrap();
        let asked = Arc::default();
        let gateway = ProviderCredentials::Gateway {
            host: "127.0.0.1".into(),
            port: 4002,
            client_id: 1,
        };
        let reply = check_with(
            alpaca::PROVIDER_ID,
            Mode::Live,
            Some(gateway),
            &hub(&dir),
            answering(KeyCheck::Accepted, &asked),
        )
        .await;
        assert_eq!(reply.code(), Some(Code::BadRequest));
        assert_eq!(reply.message(), Some("alpaca takes an api_key_pair"));
    }

    #[tokio::test]
    async fn an_entry_id_or_unknown_brokerage_is_unknown_provider() {
        let dir = tempfile::tempdir().unwrap();
        for id in [
            alpaca_crypto::PROVIDER_ID,
            ProviderId::from_static("schwab"),
        ] {
            let asked = Arc::default();
            let reply = check_with(
                id.clone(),
                Mode::Paper,
                Some(pair("AK1", "s")),
                &hub(&dir),
                answering(KeyCheck::Accepted, &asked),
            )
            .await;
            assert_eq!(reply.code(), Some(Code::UnknownProvider), "{id}");
            assert!(asked.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn the_given_key_is_checked_in_the_given_mode_and_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let hub = hub(&dir);
        let asked = Arc::default();
        let reply = check_with(
            alpaca::PROVIDER_ID,
            Mode::Live,
            Some(pair("AK1", "s3")),
            &hub,
            answering(KeyCheck::Accepted, &asked),
        )
        .await;
        assert_eq!(check_of(&reply), &Check::accepted());
        let asked = asked.lock().unwrap();
        let (account_type, credentials) = &asked[0];
        assert_eq!(*account_type, AccountType::Live);
        assert_eq!(
            (credentials.key_id.as_str(), credentials.secret.as_str()),
            ("AK1", "s3")
        );
        let last = hub
            .key_checks()
            .last(&alpaca_brokerage())
            .expect("recorded");
        let checked = KeyIdentity::of(&AlpacaCredentials {
            key_id: "AK1".into(),
            secret: "s3".into(),
        });
        assert_eq!(
            (last.identity, last.mode, last.verdict),
            (checked, Mode::Live, Verdict::Accepted)
        );
        assert!(last.at.0 > 0, "{:?}", last.at);
    }

    #[tokio::test]
    async fn without_credentials_the_held_key_is_checked() {
        let dir = tempfile::tempdir().unwrap();
        let hub = hub(&dir);
        let held = datamancer_core::ProviderCredentials::ApiKeyPair {
            key_id: "PKHELD".into(),
            secret: "held-secret".into(),
        };
        assert!(hub.set(&alpaca_crypto::PROVIDER_ID, held).await.is_ok());
        let asked = Arc::default();
        let reply = check_with(
            alpaca::PROVIDER_ID,
            Mode::Paper,
            None,
            &hub,
            answering(KeyCheck::Accepted, &asked),
        )
        .await;
        assert_eq!(check_of(&reply).outcome(), Outcome::Accepted);
        assert_eq!(
            check_of(&reply).key_id(),
            Some("PKHELD"),
            "names the key it judged"
        );
        let asked = asked.lock().unwrap();
        assert_eq!(asked[0].0, AccountType::Paper);
        assert_eq!(asked[0].1.key_id, "PKHELD");
    }

    #[tokio::test]
    async fn a_held_key_check_names_only_the_entries_holding_that_key() {
        let dir = tempfile::tempdir().unwrap();
        let hub = hub(&dir);
        for (entry, secret) in [
            (alpaca::PROVIDER_ID, "s1"),
            (alpaca_crypto::PROVIDER_ID, "s2"),
        ] {
            let key = datamancer_core::ProviderCredentials::ApiKeyPair {
                key_id: "AK1".into(),
                secret: secret.into(),
            };
            assert!(hub.set(&entry, key).await.is_ok());
        }
        let asked = Arc::default();
        let reply = check_with(
            alpaca::PROVIDER_ID,
            Mode::Paper,
            None,
            &hub,
            answering(KeyCheck::Accepted, &asked),
        )
        .await;
        assert_eq!(
            check_of(&reply).held_by(),
            [alpaca::PROVIDER_ID],
            "the same id with another secret is another key"
        );
    }

    #[tokio::test]
    async fn a_key_never_sent_is_rejected_with_its_own_code() {
        let dir = tempfile::tempdir().unwrap();
        let hub = hub(&dir);
        let asked = Arc::default();
        let reply = check_with(
            alpaca::PROVIDER_ID,
            Mode::Paper,
            Some(pair("AK1", "s3\n")),
            &hub,
            answering(
                KeyCheck::Unsendable {
                    cause: UnsendableCause::Character,
                },
                &asked,
            ),
        )
        .await;
        let check = check_of(&reply);
        assert_eq!(check.outcome(), Outcome::Rejected);
        assert_eq!(check.code(), Some(CheckCode::KeyUnsendable));
        assert_eq!(
            check.reason(),
            Some(UnsendableCause::Character.to_string().as_str())
        );
        assert_eq!(
            check.key_id(),
            None,
            "a given key's caller knows it already"
        );
    }

    #[tokio::test]
    async fn a_rejection_carries_a_bounded_reason() {
        let dir = tempfile::tempdir().unwrap();
        let hub = hub(&dir);
        let asked = Arc::default();
        let body = format!("forbidden{}", "é".repeat(10_000));
        let reply = check_with(
            alpaca::PROVIDER_ID,
            Mode::Live,
            Some(pair("AK1", "s3")),
            &hub,
            answering(
                KeyCheck::Rejected {
                    reason: ShownReason::for_tests(body),
                },
                &asked,
            ),
        )
        .await;
        let check = check_of(&reply);
        assert_eq!(check.outcome(), Outcome::Rejected);
        assert_eq!(check.code(), Some(CheckCode::KeyRejected));
        let reason = check.reason().expect("a reason");
        assert!(reason.starts_with("forbidden\u{e9}"), "{reason}");
        assert_eq!(reason.chars().count(), 200);
        assert_eq!(
            hub.key_checks()
                .last(&alpaca_brokerage())
                .map(|last| last.verdict),
            Some(Verdict::Refused)
        );
    }

    #[tokio::test]
    async fn the_book_never_shows_a_checked_secret() {
        let dir = tempfile::tempdir().unwrap();
        let hub = hub(&dir);
        let asked = Arc::default();
        check_with(
            alpaca::PROVIDER_ID,
            Mode::Live,
            Some(pair("AK1", "s3cr3t")),
            &hub,
            answering(KeyCheck::Accepted, &asked),
        )
        .await;
        let last = hub
            .key_checks()
            .last(&alpaca_brokerage())
            .expect("recorded");
        let shown = format!("{last:?}");
        assert!(!shown.contains("s3cr3t"), "{shown}");
        assert!(shown.contains("KeyIdentity(..)"), "{shown}");
    }

    #[tokio::test]
    async fn an_empty_rejection_body_gives_no_reason() {
        let dir = tempfile::tempdir().unwrap();
        let asked = Arc::default();
        let reply = check_with(
            alpaca::PROVIDER_ID,
            Mode::Live,
            Some(pair("AK1", "s3")),
            &hub(&dir),
            answering(
                KeyCheck::Rejected {
                    reason: ShownReason::for_tests(""),
                },
                &asked,
            ),
        )
        .await;
        assert_eq!(check_of(&reply).reason(), None);
    }

    #[tokio::test]
    async fn an_unreachable_check_keeps_the_last_decisive_outcome() {
        let dir = tempfile::tempdir().unwrap();
        let hub = hub(&dir);
        let asked = Arc::default();
        check_with(
            alpaca::PROVIDER_ID,
            Mode::Live,
            Some(pair("AK1", "s3")),
            &hub,
            answering(KeyCheck::Accepted, &asked),
        )
        .await;
        let reply = check_with(
            alpaca::PROVIDER_ID,
            Mode::Live,
            Some(pair("AK1", "s3")),
            &hub,
            answering(
                KeyCheck::Unreachable {
                    cause: UnreachableCause::Network,
                },
                &asked,
            ),
        )
        .await;
        let check = check_of(&reply);
        assert_eq!(check.outcome(), Outcome::Unreachable);
        assert_eq!(check.code(), Some(CheckCode::ProviderUnreachable));
        assert_eq!(
            hub.key_checks()
                .last(&alpaca_brokerage())
                .map(|last| last.verdict),
            Some(Verdict::Accepted)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_hung_check_is_unreachable_at_the_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let started = tokio::time::Instant::now();
        let reply = check_with(
            alpaca::PROVIDER_ID,
            Mode::Live,
            Some(pair("AK1", "s3")),
            &hub(&dir),
            |_, _| std::future::pending::<KeyCheck>(),
        )
        .await;
        let check = check_of(&reply);
        assert_eq!(check.outcome(), Outcome::Unreachable);
        assert_eq!(check.code(), Some(CheckCode::Deadline));
        assert_eq!(started.elapsed(), Duration::from_secs(10));
    }
}
