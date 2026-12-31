//! `check-credentials`: one key checked against its brokerage for a mode,
//! with nothing stored or applied, and the book of each brokerage's last
//! decisive check; and `provider-status`, which reads that book beside the
//! keys the entries hold and their health.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use datamancer::providers::key_check::KeyCheck;
use datamancer::providers::runtime::wall_clock_ts;
use datamancer::{KeyIdentity, Refusals};
use datamancer_client::protocol::control::{
    BrokerageStatus, Check, EntryStatus, Held, Judged, Reason,
};
use datamancer_core::{HealthView, ProviderHealth, ProviderId, ProviderState, Timestamp};
use datamancer_provider::{Mode, ProviderCredentials};

use crate::brokerage::{self, BrokerageId, BrokerageKey, KeyFault};
use crate::config::Config;
use crate::config_hub::ConfigHub;
use crate::control::{Code, Reply, refuse};
use crate::credentials::{CredentialHub, HeldKey};
use crate::provider_entries;

/// How long a check may take before its outcome is `unreachable`: the
/// daemon's promise, which the client vocabulary publishes.
const DEADLINE: Duration = datamancer_client::protocol::control::CHECK_DEADLINE;

/// A brokerage's last decisive check: the key it checked, by its identity
/// (so a check of another secret under the same id is told apart, and no
/// secret is kept), in which mode, the provider's [`Answer`] on it, and
/// when it was sent (wall clock, as health stamps a surface's attempts): the
/// provider judged the key no earlier, so a refusal after that is newer
/// news, however late the check's answer came back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LastCheck {
    pub(crate) identity: KeyIdentity,
    pub(crate) mode: Mode,
    pub(crate) answer: Answer,
    pub(crate) at: Timestamp,
}

/// What the provider said of a key it was sent: the only checks the book
/// keeps. A key never sent, a provider not reached and nothing held say
/// nothing about the key, so none of them is an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Answer {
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
/// key's. Only a check with an [`Answer`] is kept.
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
    check_with(brokerage, mode, credentials, hub, |mode, key| {
        key.check(mode)
    })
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
    F: FnOnce(Mode, BrokerageKey) -> Fut,
    Fut: Future<Output = KeyCheck>,
{
    let Some(brokerage) = BrokerageId::from_wire(&brokerage) else {
        return refuse(
            Code::UnknownProvider,
            format!("no brokerage {:?}", brokerage.as_str()),
        );
    };
    let checks_held = credentials.is_none();
    let key = match credentials {
        Some(credentials) => match brokerage.key(&credentials) {
            Ok(key) => key,
            Err(KeyFault::WrongShape { takes }) => {
                return Reply::refused(brokerage.wrong_shape(takes));
            }
            Err(KeyFault::Unsendable { why }) => {
                let result = Check::unsendable(Reason::new(&why.to_string()));
                log_checked(&brokerage, &result);
                return Reply::checked(result);
            }
        },
        None => match brokerage.key_of(|entry| hub.held_credentials(entry)) {
            Some(key) => key,
            None => return Reply::checked(Check::nothing_held()),
        },
    };
    let identity = key.identity();
    let key_id = key.key_id().map(str::to_owned);
    let sent = wall_clock_ts();
    let (result, answer) = match tokio::time::timeout(DEADLINE, check(mode, key)).await {
        Err(_elapsed) => (Check::past_deadline(), None),
        Ok(KeyCheck::Accepted) => (Check::accepted(), Some(Answer::Accepted)),
        Ok(KeyCheck::Rejected { reason }) => (
            Check::rejected(Reason::new(reason.cut(Reason::MAX_CHARS))),
            Some(Answer::Refused),
        ),
        Ok(KeyCheck::Unsendable { why }) => {
            (Check::unsendable(Reason::new(&why.to_string())), None)
        }
        Ok(KeyCheck::Unreachable { cause }) => {
            tracing::info!(brokerage = %brokerage.id(), %cause, "key check could not reach the provider");
            (Check::provider_unreachable(), None)
        }
    };
    if let Some(answer) = answer {
        let held = held_keys(hub, &brokerage);
        hub.key_checks().record(
            &brokerage,
            LastCheck {
                identity,
                mode,
                answer,
                at: sent,
            },
            &held,
        );
    }
    log_checked(&brokerage, &result);
    if !checks_held {
        return Reply::checked(result);
    }
    let held_by = brokerage
        .entries()
        .iter()
        .filter(|entry| hub.held(entry).is_some_and(|key| key.identity == identity))
        .cloned()
        .collect();
    Reply::checked(result.of_held_key(key_id, held_by))
}

/// Log what a check of `brokerage`'s key came to.
fn log_checked(brokerage: &BrokerageId, result: &Check) {
    tracing::info!(brokerage = %brokerage.id(), outcome = ?result.outcome(), "key checked");
}

/// The identities of the keys `brokerage`'s entries hold now.
fn held_keys(hub: &CredentialHub, brokerage: &BrokerageId) -> Vec<KeyIdentity> {
    brokerage
        .entries()
        .iter()
        .filter_map(|entry| hub.held(entry).map(|key| key.identity))
        .collect()
}

/// Answer `provider-status`: one row per brokerage, read from the keys its
/// entries' watches hold (never the store), the config, live health and
/// the brokerage's last decisive check.
pub(crate) async fn provider_status(
    hub: &CredentialHub,
    config_hub: &ConfigHub,
    dm: &datamancer::Datamancer,
) -> Reply {
    let config = config_hub.current().await;
    let health = HealthView::from_snapshot(&dm.snapshot_live(), HealthView::DEFAULT_QUIET_AFTER_NS);
    let switch = crate::server::wire_switch(*config_hub.switch().borrow());
    Reply::from_status(switch, status_rows(hub, &config, &health.providers))
}

/// The `provider-status` rows for the keys `hub` holds, `config`'s sections
/// and `health`'s provider rows.
fn status_rows(
    hub: &CredentialHub,
    config: &Config,
    health: &[ProviderHealth],
) -> Vec<BrokerageStatus> {
    brokerage::all()
        .map(|brokerage| {
            let rows: Vec<_> = brokerage
                .entries()
                .iter()
                .map(|entry| {
                    let (state, detail) = health
                        .iter()
                        .find(|row| row.provider == *entry)
                        .map_or((ProviderState::Disabled, None), |row| {
                            (row.state, row.detail.clone())
                        });
                    EntryRow {
                        entry,
                        held: hub.held(entry),
                        environment: provider_entries::find(&config.provider, entry)
                            .and_then(|found| found.environment(&config.provider)),
                        state,
                        detail,
                        refusals: hub.refusals(entry),
                    }
                })
                .collect();
            let judged = brokerage
                .key_of(|entry| rows.iter().find(|row| row.entry == entry)?.held.as_ref())
                .map(|key| (key.clone(), keys(hub, &brokerage, key, &rows)));
            let entries = rows
                .into_iter()
                .map(|row| {
                    let holds_judged = judged.as_ref().is_some_and(|(judged, _)| {
                        row.held
                            .as_ref()
                            .is_some_and(|held| held.identity == judged.identity)
                    });
                    let held = row.held.map(|key| Held::new(key.key_id, row.environment));
                    let entry = EntryStatus::new(row.entry.clone(), held, row.state, row.detail);
                    if holds_judged {
                        entry.holding_the_judged_key()
                    } else {
                        entry
                    }
                })
                .collect();
            match judged {
                Some((key, answer)) => {
                    BrokerageStatus::judged(brokerage.id().clone(), key.key_id, answer, entries)
                }
                None => BrokerageStatus::no_key(brokerage.id().clone(), entries),
            }
        })
        .collect()
}

/// One entry's row before it is written.
struct EntryRow<'a> {
    /// The entry.
    entry: &'a ProviderId,
    /// The key it holds.
    held: Option<HeldKey>,
    /// Its config section's environment.
    environment: Option<Mode>,
    /// Its state, as health reports it.
    state: ProviderState,
    /// Health's detail for it.
    detail: Option<String>,
    /// Its stream's record of when it last refused each key not given or
    /// connected with since.
    refusals: Option<&'a Refusals>,
}

/// Whether `brokerage`'s key was accepted, by the rule the README's
/// `provider-status` section states: judged on `key`, the brokerage's key
/// ([`BrokerageId::key_of`]). A holding entry's refusal counts only while
/// the key has not been given again or connected since, so once the hub has
/// judged the key (its standing and refusal record both written, before any
/// route hears of the event) the key never reads rejected while its
/// provider stands it accepted.
fn keys(
    hub: &CredentialHub,
    brokerage: &BrokerageId,
    key: &HeldKey,
    rows: &[EntryRow<'_>],
) -> Judged {
    let holding = || {
        rows.iter().filter(|row| {
            row.held
                .as_ref()
                .is_some_and(|held| held.identity == key.identity)
        })
    };
    if holding().any(|row| row.state == ProviderState::Connected) {
        return Judged::Accepted;
    }
    // The environment the key is used in: that of the first entry holding
    // it whose config section names one.
    let environment = holding().find_map(|row| row.environment);
    let checked = hub
        .key_checks()
        .last_of(brokerage, &key.identity, environment);
    let refused = holding()
        .filter_map(|row| row.refusals?.refused_at(&key.identity))
        .max();
    if let Some(refused) = refused
        && checked.as_ref().is_none_or(|last| refused >= last.at)
    {
        return Judged::Rejected;
    }
    match checked.map(|last| last.answer) {
        Some(Answer::Accepted) => Judged::Accepted,
        Some(Answer::Refused) => Judged::Rejected,
        None => Judged::Unchecked,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use datamancer::providers::credentials::ProviderKey;
    use datamancer::providers::key_check::{KeyCheck, ShownReason, UnreachableCause, unsendable};
    use datamancer::providers::{alpaca, alpaca_crypto};
    use datamancer::{AlpacaCredentials, KeyIdentity};
    use datamancer_client::codes::Code;
    use datamancer_client::protocol::control::CheckCode;
    use datamancer_client::protocol::control::{Check, CheckedHeld, Outcome, Reply};
    use datamancer_core::ProviderId;
    use datamancer_provider::{Mode, ProviderCredentials, Secret};

    use super::{Answer, check_with};
    use crate::brokerage::{AlpacaBrokerage, BrokerageId, BrokerageKey};
    use crate::credentials::CredentialHub;
    use crate::credentials::tests::file_store;

    fn hub(dir: &tempfile::TempDir) -> CredentialHub {
        CredentialHub::with_store(file_store(dir)).0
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

    /// What a check answers for a key `given` holds that it never sends.
    fn never_sent<K: ProviderKey>(given: &ProviderCredentials) -> KeyCheck {
        let key = K::from_credentials(given).expect("the key's own shape");
        let why = unsendable(&key).expect("a key never sent");
        KeyCheck::Unsendable { why }
    }

    /// The held key the check `reply` answers judged.
    fn held_of(reply: &Reply) -> CheckedHeld<'_> {
        check_of(reply)
            .held()
            .unwrap_or_else(|| panic!("a check of the held key: {reply:?}"))
    }

    fn alpaca_brokerage() -> BrokerageId {
        BrokerageId::from_wire(&alpaca::PROVIDER_ID).expect("in the table")
    }

    /// A checker that records what it was asked and answers `answer`.
    fn answering(
        answer: KeyCheck,
        asked: &Arc<Mutex<Vec<(Mode, BrokerageKey)>>>,
    ) -> impl FnOnce(Mode, BrokerageKey) -> std::future::Ready<KeyCheck> {
        let asked = Arc::clone(asked);
        move |mode, key| {
            asked.lock().unwrap().push((mode, key));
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
        let (mode, key) = &asked[0];
        let credentials = key.of::<AlpacaBrokerage>().expect("alpaca's key");
        assert_eq!(*mode, Mode::Live);
        assert_eq!(
            (credentials.key_id.as_str(), credentials.secret.expose()),
            ("AK1", "s3")
        );
        let last = hub
            .key_checks()
            .last(&alpaca_brokerage())
            .expect("recorded");
        let checked = KeyIdentity::of(&AlpacaCredentials {
            key_id: "AK1".into(),
            secret: Secret::new("s3".to_owned()),
        });
        assert_eq!(
            (last.identity, last.mode, last.answer),
            (checked, Mode::Live, Answer::Accepted)
        );
        assert!(last.at.0 > 0, "{:?}", last.at);
    }

    #[tokio::test]
    async fn without_credentials_the_held_key_is_checked() {
        let dir = tempfile::tempdir().unwrap();
        let hub = hub(&dir);
        let held = ProviderCredentials::ApiKeyPair {
            key_id: "PKHELD".into(),
            secret: Secret::new("held-secret".to_owned()),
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
            held_of(&reply).key_id(),
            Some("PKHELD"),
            "names the key it judged"
        );
        let asked = asked.lock().unwrap();
        assert_eq!(asked[0].0, Mode::Paper);
        assert_eq!(asked[0].1.key_id(), Some("PKHELD"));
    }

    #[tokio::test]
    async fn a_held_key_check_names_only_the_entries_holding_that_key() {
        let dir = tempfile::tempdir().unwrap();
        let hub = hub(&dir);
        for (entry, secret) in [
            (alpaca::PROVIDER_ID, "s1"),
            (alpaca_crypto::PROVIDER_ID, "s2"),
        ] {
            let key = ProviderCredentials::ApiKeyPair {
                key_id: "AK1".into(),
                secret: Secret::new(secret.to_owned()),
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
            held_of(&reply).held_by(),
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
                never_sent::<AlpacaCredentials>(&pair("AK1", "s3\n")),
                &asked,
            ),
        )
        .await;
        let check = check_of(&reply);
        assert_eq!(check.outcome(), Outcome::Rejected);
        assert_eq!(check.code(), Some(CheckCode::KeyUnsendable));
        assert_eq!(
            check.reason(),
            Some("the key holds a character no brokerage's key holds, such as a line break")
        );
        assert_eq!(check.held(), None, "a given key's caller knows it already");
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
                .map(|last| last.answer),
            Some(Answer::Refused)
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
                .map(|last| last.answer),
            Some(Answer::Accepted)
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

    mod status {
        use datamancer::providers::{alpaca, alpaca_crypto};
        use datamancer_client::protocol::control::Keys;
        use datamancer_core::{ProviderHealth, Timestamp};
        use datamancer_provider::{Mode, ProviderCredentials, Secret};

        use datamancer::{AlpacaCredentials, KeyIdentity};

        use std::sync::Arc;
        use std::time::Duration;

        use datamancer::providers::key_check::{KeyCheck, ShownReason};

        use super::super::{Answer, LastCheck, check_with, held_keys, status_rows, wall_clock_ts};
        use super::{alpaca_brokerage, answering, hub, never_sent, pair};
        use crate::config::Config;
        use crate::credentials::CredentialHub;

        fn health(states: &[(&str, &str, Option<&str>)]) -> Vec<ProviderHealth> {
            states
                .iter()
                .map(|(provider, state, detail)| {
                    serde_json::from_value(serde_json::json!({
                        "provider": provider, "state": state, "detail": detail,
                        "notices": [],
                    }))
                    .expect("a provider health row")
                })
                .collect()
        }

        async fn hold(hub: &CredentialHub, entry: &datamancer_core::ProviderId, key_id: &str) {
            let key = ProviderCredentials::ApiKeyPair {
                key_id: key_id.into(),
                secret: Secret::new("s".to_owned()),
            };
            assert!(hub.set(entry, key).await.is_ok());
        }

        fn paper_alpaca() -> Config {
            Config::parse("[provider.alpaca]\naccount_type = \"paper\"\n").expect("parse")
        }

        fn record(hub: &CredentialHub, key_id: &str, secret: &str, mode: Mode, answer: Answer) {
            record_at(hub, key_id, secret, mode, answer, Timestamp(0));
        }

        fn record_at(
            hub: &CredentialHub,
            key_id: &str,
            secret: &str,
            mode: Mode,
            answer: Answer,
            at: Timestamp,
        ) {
            let held = held_keys(hub, &alpaca_brokerage());
            hub.key_checks().record(
                &alpaca_brokerage(),
                LastCheck {
                    identity: KeyIdentity::of(&AlpacaCredentials {
                        key_id: key_id.into(),
                        secret: Secret::new(secret.to_owned()),
                    }),
                    mode,
                    answer,
                    at,
                },
                &held,
            );
        }

        #[tokio::test]
        async fn the_status_has_the_spec_shape() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let rows = status_rows(
                &hub,
                &paper_alpaca(),
                &health(&[
                    ("alpaca", "connected", None),
                    (
                        "alpaca-crypto",
                        "unauthenticated",
                        Some("waiting for credentials"),
                    ),
                ]),
            );
            assert_eq!(
                serde_json::to_value(&rows).unwrap(),
                serde_json::json!([{"brokerage":"alpaca","keys":"accepted","key_id":"AK1","entries":[
                    {"entry":"alpaca","held":{"key_id":"AK1","environment":"paper"},"state":"connected","detail":null,"judged":true},
                    {"entry":"alpaca-crypto","held":null,"state":"unauthenticated","detail":"waiting for credentials"}]},
                    {"brokerage":"solo","keys":"none","entries":[
                    {"entry":"solo","held":null,"state":"disabled","detail":null}]}])
            );
        }

        #[tokio::test]
        async fn the_row_names_the_key_its_answer_is_about() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            assert_eq!(status_rows(&hub, &paper_alpaca(), &[])[0].key_id(), None);
            hold(&hub, &alpaca_crypto::PROVIDER_ID, "AK2").await;
            assert_eq!(
                status_rows(&hub, &paper_alpaca(), &[])[0].key_id(),
                Some("AK2")
            );
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            assert_eq!(
                status_rows(&hub, &paper_alpaca(), &[])[0].key_id(),
                Some("AK1"),
                "the first entry holding a key is the one judged"
            );
        }

        #[tokio::test]
        async fn a_held_key_without_a_section_has_no_environment_and_an_entry_not_running_is_disabled()
         {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca_crypto::PROVIDER_ID, "AK1").await;
            let rows = status_rows(&hub, &paper_alpaca(), &[]);
            let entries = serde_json::to_value(rows[0].entries()).unwrap();
            assert_eq!(
                entries,
                serde_json::json!([
                    {"entry":"alpaca","held":null,"state":"disabled","detail":null},
                    {"entry":"alpaca-crypto","held":{"key_id":"AK1"},"state":"disabled","detail":null,"judged":true}
                ])
            );
        }

        #[tokio::test]
        async fn a_check_of_another_key_keeps_the_held_keys_check() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let asked = Arc::default();
            let _ = check_with(
                alpaca::PROVIDER_ID,
                Mode::Paper,
                None,
                &hub,
                answering(KeyCheck::Accepted, &asked),
            )
            .await;
            assert_eq!(
                status_rows(&hub, &paper_alpaca(), &[])[0].keys(),
                Keys::Accepted
            );
            let _ = check_with(
                alpaca::PROVIDER_ID,
                Mode::Paper,
                Some(pair("AK2", "typo")),
                &hub,
                answering(
                    KeyCheck::Rejected {
                        reason: ShownReason::for_tests("forbidden"),
                    },
                    &asked,
                ),
            )
            .await;
            assert_eq!(
                status_rows(&hub, &paper_alpaca(), &[])[0].keys(),
                Keys::Accepted,
                "the held key's last check was accepted"
            );
        }

        #[tokio::test]
        async fn a_key_held_by_an_entry_without_a_section_is_judged_in_the_holders_environment() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            hold(&hub, &alpaca_crypto::PROVIDER_ID, "AK1").await;
            let crypto_paper =
                Config::parse("[provider.alpaca_crypto]\naccount_type = \"paper\"\n")
                    .expect("parse");
            let idle = health(&[("alpaca-crypto", "idle", None)]);
            record_at(
                &hub,
                "AK1",
                "s",
                Mode::Paper,
                Answer::Accepted,
                Timestamp(1),
            );
            assert_eq!(
                status_rows(&hub, &crypto_paper, &idle)[0].keys(),
                Keys::Accepted
            );
            record_at(&hub, "AK1", "s", Mode::Live, Answer::Refused, Timestamp(2));
            assert_eq!(
                status_rows(&hub, &crypto_paper, &idle)[0].keys(),
                Keys::Accepted,
                "a live check says nothing of the key held in paper"
            );
        }

        #[tokio::test]
        async fn a_check_of_the_held_key_in_another_mode_keeps_this_modes() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let asked = Arc::default();
            let _ = check_with(
                alpaca::PROVIDER_ID,
                Mode::Paper,
                None,
                &hub,
                answering(KeyCheck::Accepted, &asked),
            )
            .await;
            assert_eq!(
                status_rows(&hub, &paper_alpaca(), &[])[0].keys(),
                Keys::Accepted
            );
            // The operator asks whether the same (paper) key works on live; it does not.
            let _ = check_with(
                alpaca::PROVIDER_ID,
                Mode::Live,
                None,
                &hub,
                answering(
                    KeyCheck::Rejected {
                        reason: ShownReason::for_tests("forbidden"),
                    },
                    &asked,
                ),
            )
            .await;
            assert_eq!(
                status_rows(&hub, &paper_alpaca(), &[])[0].keys(),
                Keys::Accepted,
                "the last check of the key in its entry's environment (paper) was accepted"
            );
        }

        #[tokio::test]
        async fn checks_of_other_keys_never_push_out_the_held_keys() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let keys = || status_rows(&hub, &paper_alpaca(), &[])[0].keys();
            refuse(&hub, "AK1", "s", Timestamp(1));
            record_at(
                &hub,
                "AK1",
                "s",
                Mode::Paper,
                Answer::Accepted,
                Timestamp(2),
            );
            for n in 0..16 {
                record_at(
                    &hub,
                    &format!("TRY{n}"),
                    "x",
                    Mode::Paper,
                    Answer::Refused,
                    Timestamp(3 + n),
                );
            }
            assert_eq!(
                keys(),
                Keys::Accepted,
                "the held key's newer acceptance still counts"
            );
        }

        #[tokio::test]
        async fn a_brokerage_keeps_its_last_sixteen_checks_of_a_key_and_mode() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let keys = || status_rows(&hub, &paper_alpaca(), &[])[0].keys();
            record(&hub, "AK1", "s", Mode::Paper, Answer::Accepted);
            record(&hub, "AK1", "s", Mode::Live, Answer::Refused);
            for other in 2..=8 {
                for mode in [Mode::Paper, Mode::Live] {
                    record(&hub, &format!("AK{other}"), "s", mode, Answer::Refused);
                }
            }
            assert_eq!(keys(), Keys::Accepted, "sixteen checks are kept");
            record(&hub, "AK9", "s", Mode::Paper, Answer::Refused);
            assert_eq!(keys(), Keys::Accepted, "the held key's check stays");
            let oldest_other = AlpacaCredentials {
                key_id: "AK2".into(),
                secret: Secret::new("s".to_owned()),
            };
            assert!(
                hub.key_checks()
                    .last_of(
                        &alpaca_brokerage(),
                        &KeyIdentity::of(&oldest_other),
                        Some(Mode::Paper)
                    )
                    .is_none(),
                "the seventeenth pushes out the oldest of another key"
            );
        }

        #[tokio::test]
        async fn keys_reads_none_unchecked_accepted_or_rejected() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            let idle = health(&[("alpaca", "idle", None), ("alpaca-crypto", "idle", None)]);
            let keys =
                |health: &[ProviderHealth]| status_rows(&hub, &paper_alpaca(), health)[0].keys();
            assert_eq!(keys(&idle), Keys::NoKey);

            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            assert_eq!(keys(&idle), Keys::Unchecked);

            record(&hub, "AK1", "s", Mode::Paper, Answer::Accepted);
            assert_eq!(keys(&idle), Keys::Accepted);
            record(&hub, "AK1", "s", Mode::Paper, Answer::Refused);
            assert_eq!(keys(&idle), Keys::Rejected);

            // A check of another key says nothing about the key held, and
            // leaves its own check standing; one of the held key in
            // another mode says nothing of this mode and leaves it too.
            record(&hub, "AK2", "s", Mode::Paper, Answer::Accepted);
            assert_eq!(keys(&idle), Keys::Rejected);
            record(&hub, "AK1", "s", Mode::Live, Answer::Accepted);
            assert_eq!(keys(&idle), Keys::Rejected);

            assert_eq!(
                keys(&health(&[
                    ("alpaca", "connected", None),
                    ("alpaca-crypto", "idle", None)
                ])),
                Keys::Accepted
            );
            refuse(&hub, "AK1", "s", Timestamp(1));
            assert_eq!(keys(&idle), Keys::Rejected);
        }

        /// Record that alpaca's stream refused the key `key_id`/`secret` at
        /// `at`.
        fn refuse(hub: &CredentialHub, key_id: &str, secret: &str, at: Timestamp) {
            hub.refusals(&alpaca::PROVIDER_ID)
                .expect("alpaca")
                .record_for_tests(
                    KeyIdentity::of(&AlpacaCredentials {
                        key_id: key_id.into(),
                        secret: Secret::new(secret.to_owned()),
                    }),
                    at,
                );
        }

        #[tokio::test]
        async fn the_later_check_of_a_key_counts_when_an_earlier_one_finishes_after_it() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let (earlier_tx, earlier_rx) = tokio::sync::oneshot::channel::<KeyCheck>();
            let (later_tx, later_rx) = tokio::sync::oneshot::channel::<KeyCheck>();
            let earlier = check_with(
                alpaca::PROVIDER_ID,
                Mode::Paper,
                None,
                &hub,
                |_, _| async move { earlier_rx.await.expect("an answer") },
            );
            let later = check_with(
                alpaca::PROVIDER_ID,
                Mode::Paper,
                None,
                &hub,
                |_, _| async move { later_rx.await.expect("an answer") },
            );
            let driver = async {
                later_tx
                    .send(KeyCheck::Rejected {
                        reason: ShownReason::for_tests("forbidden"),
                    })
                    .expect("sent");
                while hub.key_checks().last(&alpaca_brokerage()).is_none() {
                    tokio::task::yield_now().await;
                }
                earlier_tx.send(KeyCheck::Accepted).expect("sent");
            };
            let _ = tokio::join!(earlier, later, driver);
            assert_eq!(
                status_rows(&hub, &paper_alpaca(), &[])[0].keys(),
                Keys::Rejected,
                "the later check was rejected; an earlier one finishing after it must not stand in for it"
            );
        }

        #[tokio::test]
        async fn a_refusal_while_a_check_is_answered_outranks_its_late_acceptance() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let (answer_tx, answer_rx) = tokio::sync::oneshot::channel::<KeyCheck>();
            let (sent_tx, sent_rx) = tokio::sync::oneshot::channel::<()>();
            let check = check_with(
                alpaca::PROVIDER_ID,
                Mode::Paper,
                None,
                &hub,
                |_, _| async move {
                    sent_tx.send(()).expect("told");
                    answer_rx.await.expect("an answer")
                },
            );
            let driver = async {
                sent_rx.await.expect("sent");
                // The key is revoked after the provider took the check, and the
                // stream is refused before the check's answer comes back.
                tokio::time::sleep(Duration::from_millis(5)).await;
                refuse(&hub, "AK1", "s", wall_clock_ts());
                answer_tx.send(KeyCheck::Accepted).expect("sent");
            };
            let _ = tokio::join!(check, driver);
            assert_eq!(
                status_rows(&hub, &paper_alpaca(), &[])[0].keys(),
                Keys::Rejected,
                "the key was refused after it was checked"
            );
        }

        #[tokio::test]
        async fn with_no_environment_the_later_sent_check_in_either_mode_counts() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let no_section = Config::parse("").expect("parse");
            // A live check sent at 2 is answered first: rejected.
            record_at(&hub, "AK1", "s", Mode::Live, Answer::Refused, Timestamp(2));
            // A paper check sent earlier, at 1, is answered after it: accepted.
            record_at(
                &hub,
                "AK1",
                "s",
                Mode::Paper,
                Answer::Accepted,
                Timestamp(1),
            );
            assert_eq!(
                status_rows(&hub, &no_section, &[])[0].keys(),
                Keys::Rejected,
                "with no environment, the later-sent check (live, rejected) is the last check"
            );
        }

        #[tokio::test]
        async fn only_the_entries_holding_the_judged_key_say_so() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            for (entry, secret) in [
                (alpaca::PROVIDER_ID, "s1"),
                (alpaca_crypto::PROVIDER_ID, "s2"),
            ] {
                let key = ProviderCredentials::ApiKeyPair {
                    key_id: "AK1".into(),
                    secret: Secret::new(secret.to_owned()),
                };
                assert!(hub.set(&entry, key).await.is_ok());
            }
            let rows = status_rows(&hub, &paper_alpaca(), &[]);
            let judged: Vec<bool> = rows[0]
                .entries()
                .iter()
                .map(datamancer_client::protocol::control::EntryStatus::holds_judged_key)
                .collect();
            assert_eq!(judged, [true, false], "the same id with another secret");
        }

        #[tokio::test]
        async fn an_earlier_sent_check_never_stands_once_the_later_one_was_pushed_out() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            // The later-sent check of AK1 (sent at 10) is answered first: rejected.
            record_at(
                &hub,
                "AK1",
                "s",
                Mode::Paper,
                Answer::Refused,
                Timestamp(10),
            );
            // Sixteen checks of other keys push it out.
            for n in 0..16 {
                record_at(
                    &hub,
                    &format!("TRY{n}"),
                    "x",
                    Mode::Paper,
                    Answer::Refused,
                    Timestamp(11 + n),
                );
            }
            // The earlier-sent check (sent at 5) is answered last: accepted.
            record_at(
                &hub,
                "AK1",
                "s",
                Mode::Paper,
                Answer::Accepted,
                Timestamp(5),
            );
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            assert_ne!(
                status_rows(&hub, &paper_alpaca(), &[])[0].keys(),
                Keys::Accepted,
                "the later-sent check of AK1 was rejected; the earlier-sent one must not stand"
            );
        }

        #[tokio::test]
        async fn an_earlier_sent_check_never_stands_once_the_later_one_was_pushed_out_and_its_key_set()
         {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            record_at(
                &hub,
                "AK1",
                "s",
                Mode::Paper,
                Answer::Refused,
                Timestamp(10),
            );
            for n in 0..16 {
                record_at(
                    &hub,
                    &format!("TRY{n}"),
                    "x",
                    Mode::Paper,
                    Answer::Refused,
                    Timestamp(11 + n),
                );
            }
            // AK1 is set before the earlier-sent check is answered.
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            record_at(
                &hub,
                "AK1",
                "s",
                Mode::Paper,
                Answer::Accepted,
                Timestamp(5),
            );
            assert_ne!(
                status_rows(&hub, &paper_alpaca(), &[])[0].keys(),
                Keys::Accepted,
                "the later-sent check of AK1 was rejected; the earlier-sent one must not stand"
            );
        }

        #[tokio::test]
        async fn a_held_key_never_sent_leaves_keys_as_it_was() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let keys = || status_rows(&hub, &paper_alpaca(), &[])[0].keys();
            let unsendable = |hub| {
                check_with(alpaca::PROVIDER_ID, Mode::Paper, None, hub, |_, _| {
                    std::future::ready(never_sent::<AlpacaCredentials>(&pair("AK1", "s\n")))
                })
            };
            let _ = unsendable(&hub).await;
            assert_eq!(keys(), Keys::Unchecked, "no provider judged the key");
            record_at(
                &hub,
                "AK1",
                "s",
                Mode::Paper,
                Answer::Accepted,
                Timestamp(1),
            );
            let _ = unsendable(&hub).await;
            assert_eq!(keys(), Keys::Accepted, "the provider's last answer stands");
        }

        #[tokio::test]
        async fn a_keys_refusal_survives_a_later_refusal_of_another_key() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            let idle = health(&[("alpaca", "idle", None), ("alpaca-crypto", "idle", None)]);
            let keys = || status_rows(&hub, &paper_alpaca(), &idle)[0].keys();
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            record_at(
                &hub,
                "AK1",
                "s",
                Mode::Paper,
                Answer::Accepted,
                Timestamp(1_000),
            );
            refuse(&hub, "AK1", "s", Timestamp(2_000));
            assert_eq!(keys(), Keys::Rejected, "refused after its check");
            hold(&hub, &alpaca::PROVIDER_ID, "AK2").await;
            refuse(&hub, "AK2", "s", Timestamp(3_000));
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            assert_eq!(
                keys(),
                Keys::Rejected,
                "AK1 was refused at 2000 and no check of it came later"
            );
        }

        #[tokio::test]
        async fn the_newer_of_the_streams_refusal_and_the_check_counts() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let idle = health(&[("alpaca", "idle", None), ("alpaca-crypto", "idle", None)]);
            let keys = || status_rows(&hub, &paper_alpaca(), &idle)[0].keys();
            refuse(&hub, "AK1", "s", Timestamp(1_000));
            assert_eq!(keys(), Keys::Rejected, "a refusal with no check");
            record_at(
                &hub,
                "AK1",
                "s",
                Mode::Paper,
                Answer::Accepted,
                Timestamp(2_000),
            );
            assert_eq!(keys(), Keys::Accepted, "a check after the refusal");
            refuse(&hub, "AK1", "s", Timestamp(3_000));
            assert_eq!(keys(), Keys::Rejected, "a refusal after the check");
        }

        #[tokio::test]
        async fn a_refusal_of_another_key_says_nothing_of_the_held_key() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK2").await;
            let idle = health(&[("alpaca", "idle", None), ("alpaca-crypto", "idle", None)]);
            let keys = || status_rows(&hub, &paper_alpaca(), &idle)[0].keys();
            refuse(&hub, "AK1", "s", Timestamp(1_000));
            assert_eq!(keys(), Keys::Unchecked);
            refuse(&hub, "AK2", "mistyped", Timestamp(2_000));
            assert_eq!(keys(), Keys::Unchecked, "the same id with another secret");
        }

        /// An unauthenticated health row whose live surface last failed at
        /// `at`, for a reason that is no refusal.
        fn failing_at(provider: &str, at: i64) -> ProviderHealth {
            serde_json::from_value(serde_json::json!({
                "provider": provider, "state": "unauthenticated", "detail": null,
                "notices": [],
                "surfaces": {
                    "history": {"state": "unknown"},
                    "live": {"state": "failing", "at": at, "error": "connection reset"},
                },
            }))
            .expect("a provider health row")
        }

        #[tokio::test]
        async fn a_network_failure_after_an_old_keys_refusal_is_no_refusal_of_the_held_key() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            refuse(&hub, "AK1", "s", Timestamp(1_000));
            hold(&hub, &alpaca::PROVIDER_ID, "AK2").await;
            record_at(
                &hub,
                "AK2",
                "s",
                Mode::Paper,
                Answer::Accepted,
                Timestamp(2_000),
            );
            let idle_crypto = health(&[("alpaca-crypto", "idle", None)]).remove(0);
            let rows = [failing_at("alpaca", 3_000), idle_crypto];
            assert_eq!(
                status_rows(&hub, &paper_alpaca(), &rows)[0].keys(),
                Keys::Accepted
            );
        }

        #[tokio::test]
        async fn a_check_of_the_same_key_id_with_another_secret_says_nothing_of_the_held_key() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let idle = health(&[("alpaca", "idle", None), ("alpaca-crypto", "idle", None)]);
            record(&hub, "AK1", "mistyped", Mode::Paper, Answer::Refused);
            assert_eq!(
                status_rows(&hub, &paper_alpaca(), &idle)[0].keys(),
                Keys::Unchecked
            );
            record(&hub, "AK1", "mistyped", Mode::Paper, Answer::Accepted);
            assert_eq!(
                status_rows(&hub, &paper_alpaca(), &idle)[0].keys(),
                Keys::Unchecked
            );
        }

        #[tokio::test]
        async fn an_unauthenticated_entry_holding_no_key_says_nothing_of_the_key() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            let rows = status_rows(
                &hub,
                &paper_alpaca(),
                &health(&[
                    ("alpaca", "connecting", None),
                    (
                        "alpaca-crypto",
                        "unauthenticated",
                        Some("waiting for credentials"),
                    ),
                ]),
            );
            assert_eq!(rows[0].keys(), Keys::Unchecked);
            assert_eq!(rows[0].entries().len(), 2, "no sub-row merged");
        }

        #[tokio::test]
        async fn a_rotated_key_shows_once_set_answers() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            let held = |hub: &CredentialHub| {
                status_rows(hub, &paper_alpaca(), &[])[0].entries()[0]
                    .held()
                    .and_then(|held| held.key_id().map(str::to_owned))
            };
            hold(&hub, &alpaca::PROVIDER_ID, "AK1").await;
            assert_eq!(held(&hub).as_deref(), Some("AK1"));
            hold(&hub, &alpaca::PROVIDER_ID, "AK2").await;
            assert_eq!(held(&hub).as_deref(), Some("AK2"));
        }
    }

    /// Solo's single key, checked beside Alpaca's pair.
    mod single_key {
        use std::sync::Arc;

        use datamancer::providers::key_check::KeyCheck;
        use datamancer_client::codes::Code;
        use datamancer_client::protocol::control::{CheckCode, CheckedHeld, Keys, Outcome, Reply};
        use datamancer_provider::Mode;

        use super::super::{Answer, check_credentials, check_with, provider_status};
        use super::{answering, check_of, held_of, hub, never_sent, pair};
        use crate::brokerage::BrokerageId;
        use crate::config::Config;
        use crate::config_hub::ConfigHub;
        use crate::credentials::tests::{log_capture, single};
        use crate::mode_file::ModeFile;
        use crate::solo;

        const UNSENDABLE: &str =
            "the API key holds a character no provider's key holds, such as a line break";

        fn solo_brokerage() -> BrokerageId {
            BrokerageId::from_wire(&solo::PROVIDER_ID).expect("in the table")
        }

        /// The outcome, code and reason `reply` gives, having asserted that
        /// it shows no key: each key here holds `s3cret`.
        fn said(reply: &Reply) -> (Outcome, Option<CheckCode>, Option<&str>) {
            let shown = format!("{reply:?}{}", serde_json::to_string(reply).unwrap());
            assert!(!shown.contains("s3cret"), "{shown}");
            let check = check_of(reply);
            let key_id = check.held().and_then(CheckedHeld::key_id);
            assert_eq!(key_id, None, "no part of it is public");
            (check.outcome(), check.code(), check.reason())
        }

        #[tokio::test]
        async fn a_single_key_is_checked() {
            // That a reason shows no part of it is proved by the library's
            // `no_part_of_a_quoted_single_key_is_shown`.
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            let (subscriber, logged) = log_capture();
            let _captured = datamancer::test_support::capture(subscriber);
            let check = |given| check_credentials(solo::PROVIDER_ID, Mode::Live, given, &hub);
            let last = || hub.key_checks().last(&solo_brokerage()).map(|l| l.answer);

            let accepted = (Outcome::Accepted, None, None);
            let rejected = (
                Outcome::Rejected,
                Some(CheckCode::KeyRejected),
                Some("no such key"),
            );
            for (key, says, answer) in [
                ("db-s3cret", accepted, Answer::Accepted),
                ("reject-s3cret", rejected, Answer::Refused),
            ] {
                let given = check(Some(single(key))).await;
                assert_eq!(said(&given), says);
                assert_eq!(check_of(&given).held(), None);
                assert_eq!(last(), Some(answer));

                assert!(hub.set(&solo::PROVIDER_ID, single(key)).await.is_ok());
                let held = check(None).await;
                assert_eq!(said(&held), says);
                assert_eq!(held_of(&held).held_by(), [solo::PROVIDER_ID]);
                assert_eq!(last(), Some(answer));
            }

            let unsendable = (
                Outcome::Rejected,
                Some(CheckCode::KeyUnsendable),
                Some(UNSENDABLE),
            );
            let given = check(Some(single("db-s3cret\n"))).await;
            assert_eq!(said(&given), unsendable);

            let shape = check(Some(pair("AK1", "db-s3cret"))).await;
            assert_eq!(shape.code(), Some(Code::BadRequest));
            assert_eq!(shape.message(), Some("solo takes an api_key"));

            let logs = logged();
            assert_eq!(logs.matches("key checked").count(), 5, "{logs}");
            assert!(!logs.contains("s3cret"), "{logs}");
        }

        /// A held key replaced while its check runs is held by no entry when
        /// the answer comes, and has no public id to be known by, so the
        /// reply still says it is of the held key.
        #[tokio::test]
        async fn a_held_check_overtaken_by_a_rotation_does_not_read_as_a_given_keys() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            let set = async |key| hub.set(&solo::PROVIDER_ID, single(key)).await;
            assert!(set("db-s3cret").await.is_ok());
            let overtaken = check_with(solo::PROVIDER_ID, Mode::Paper, None, &hub, |_, _| async {
                assert!(set("db-s3cret-2").await.is_ok());
                KeyCheck::Accepted
            })
            .await;
            let given = check_with(
                solo::PROVIDER_ID,
                Mode::Paper,
                Some(single("db-s3cret")),
                &hub,
                answering(KeyCheck::Accepted, &Arc::default()),
            )
            .await;
            assert_eq!(said(&overtaken), said(&given));
            assert!(held_of(&overtaken).held_by().is_empty());
            assert_eq!(check_of(&given).held(), None);
        }

        #[tokio::test]
        async fn a_check_that_never_sent_a_single_key_says_so_in_its_own_words() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            let key = || single("db-s3cret");
            assert!(hub.set(&solo::PROVIDER_ID, key()).await.is_ok());
            for given in [Some(key()), None] {
                let unsendable = never_sent::<solo::SoloKey>(&single("db-s3cret\n"));
                let reply = check_with(
                    solo::PROVIDER_ID,
                    Mode::Paper,
                    given,
                    &hub,
                    answering(unsendable, &Arc::default()),
                )
                .await;
                assert_eq!(
                    said(&reply),
                    (
                        Outcome::Rejected,
                        Some(CheckCode::KeyUnsendable),
                        Some(UNSENDABLE)
                    )
                );
            }
            assert_eq!(hub.key_checks().last(&solo_brokerage()), None);
        }

        #[tokio::test]
        async fn a_single_keys_check_counts_in_either_mode() {
            let dir = tempfile::tempdir().unwrap();
            let hub = hub(&dir);
            let (config_hub, _seeds) = ConfigHub::unkeyed(
                Config::parse("[provider.solo]\n").expect("parse"),
                dir.path().join("config.toml"),
                ModeFile::in_dir(dir.path()),
            );
            let dm = datamancer::Datamancer::builder().build().unwrap();
            let solo_row = async || {
                let status = provider_status(&hub, &config_hub, &dm).await;
                let row = status
                    .brokerages()
                    .expect("rows")
                    .iter()
                    .find(|row| *row.brokerage() == solo::PROVIDER_ID)
                    .expect("solo's row")
                    .clone();
                assert_eq!(row.key_id(), None);
                let held = row.entries()[0].held().expect("held");
                assert_eq!((held.key_id(), held.environment()), (None, None));
                row.keys()
            };

            for (key, keys) in [
                ("db-s3cret", Keys::Accepted),
                ("reject-s3cret", Keys::Rejected),
            ] {
                for (checked_in, then) in [(Mode::Paper, Mode::Live), (Mode::Live, Mode::Paper)] {
                    let key = format!("{key}-{}", checked_in.as_str());
                    assert!(hub.set(&solo::PROVIDER_ID, single(&key)).await.is_ok());
                    config_hub.set_mode(checked_in).await.expect("kept");
                    assert_eq!(solo_row().await, Keys::Unchecked);
                    check_credentials(solo::PROVIDER_ID, checked_in, None, &hub).await;
                    assert_eq!(solo_row().await, keys);
                    config_hub.set_mode(then).await.expect("kept");
                    assert_eq!(solo_row().await, keys, "checked in {checked_in:?}");
                }
            }
        }
    }
}
