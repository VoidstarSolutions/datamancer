//! What the hub keeps and does only for the web UI: the revision a
//! whole-config save names, the restart flag the UI streams, and the web's
//! read of the config file and its whole-config save.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::{ConfigHub, HubState, Locked};
use crate::config::{Config, EchoedConfig, Resolved};
use crate::error::Result;

/// Which accepted write the running config is: a tag this boot of the
/// daemon chose, so a revision from before a restart never names one after
/// it, and the count of writes accepted since boot. Its text,
/// `<boot>-<writes>`, is opaque to a client: the web UI's `ETag`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Revision {
    boot: u64,
    writes: u64,
}

impl std::fmt::Display for Revision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:x}-{}", self.boot, self.writes)
    }
}

/// The revisions a whole-config save may be made from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Precondition {
    /// Whichever is current: the save replaces any config.
    Any,
    /// A revision whose text is one of these strong entity tags' opaque
    /// text, compared character for character (RFC 9110 8.8.3.2).
    OneOf(Vec<String>),
}

impl Precondition {
    fn admits(&self, current: Revision) -> bool {
        match self {
            Self::Any => true,
            Self::OneOf(tags) => tags.contains(&current.to_string()),
        }
    }
}

/// A config as the hub read or saved it: the config, whether it takes a
/// restart to take effect, and the revision a save made from it names.
#[derive(Debug)]
pub(crate) struct ConfigView {
    /// The config: the file's, hand edits included, for a read; the one
    /// persisted and applied, for a save.
    pub(crate) config: Config,
    /// Whether `config` takes a restart to take effect.
    pub(crate) restart_required: bool,
    /// The revision of the config the hub runs.
    pub(crate) revision: Revision,
}

/// Why a whole-config save was not answered as made. Nothing was written,
/// except that after
/// [`DaemonError::ConfigWriteLost`](crate::error::DaemonError::ConfigWriteLost)
/// the file may have been.
#[derive(Debug, thiserror::Error)]
pub(crate) enum NotReplaced {
    /// The save was not made from the config as it now stands: read it
    /// again and make the change on it.
    #[error(transparent)]
    Stale(#[from] Stale),
    /// The daemon is hosted and the save changes a provider section of the
    /// config file, which is its launcher's to set.
    #[error("this daemon's launcher sets its providers; save without changing them")]
    Hosted,
    /// The save failed: the stored config could not be read to restore an
    /// echoed secret, the config failed validation, or it could not be
    /// written.
    #[error(transparent)]
    Failed(#[from] crate::error::DaemonError),
}

/// How a save's view of the config is not the config as it now stands.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Stale {
    /// The save names no revision that is current: another write was
    /// accepted since its view was read, the daemon restarted, or its tag is
    /// not one this daemon issued (a weak tag never is).
    #[error(
        "this save does not name the current config's revision (it changed since, or the tag is not this daemon's); read it again"
    )]
    Changed,
    /// The save keeps a secret, as the placeholder, that the config file no
    /// longer holds: a hand edit removed it since the view was read, which
    /// moves no revision.
    #[error(
        "this save keeps a secret the config file no longer holds (a hand edit removed it); read the config again and set the secret, or save without it"
    )]
    SecretGone,
}

/// What only the web UI reads of the hub beside its locked state: this
/// boot's tag, which with the state's write count makes the [`Revision`], and
/// the restart flag the UI streams without taking the lock. The flag is
/// stored only through a [`Locked`], so it follows the order of the writes
/// and reads that store it.
pub(super) struct WebBook {
    boot_tag: u64,
    restart_owed: AtomicBool,
}

impl WebBook {
    pub(super) fn new() -> Self {
        Self {
            boot_tag: boot_tag(),
            restart_owed: AtomicBool::new(false),
        }
    }

    /// Record whether a restart is owed, under the lock.
    pub(super) fn record_restart(&self, _locked: &Locked, restart_required: bool) {
        self.restart_owed.store(restart_required, Ordering::Relaxed);
    }

    fn revision(&self, state: &HubState) -> Revision {
        Revision {
            boot: self.boot_tag,
            writes: state.writes,
        }
    }
}

impl ConfigHub {
    /// The config file this hub writes.
    pub(crate) fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// The config file as stored, hand edits included, with its restart flag
    /// and the revision of the config the hub runs, read together under the
    /// hub's lock, so no write lands between them. The file takes a restart
    /// when it [`takes_restart`](Self::takes_restart), or when it differs at
    /// all from the config the hub runs: a hand edit the
    /// hub has not seen, which, hand edits being read only at boot, never
    /// applies live. The flag is also stored as the one the web UI streams.
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigRead`](crate::error::DaemonError::ConfigRead) /
    /// [`DaemonError::ConfigParse`](crate::error::DaemonError::ConfigParse).
    pub(crate) async fn read_file(self: &Arc<Self>) -> Result<ConfigView> {
        self.to_the_end(|hub, state| async move {
            let config = hub.read_stored().await?;
            let mut running = state.current.clone();
            if hub.is_hosted() {
                // The file's providers never run here, so they are no edit.
                running.provider = config.provider.clone();
            }
            let restart_required = hub.takes_restart(&config) || config != running;
            hub.web.record_restart(&state, restart_required);
            Ok(ConfigView {
                config,
                restart_required,
                revision: hub.web.revision(&state),
            })
        })
        .await
        .map_err(|e| std::io::Error::other(format!("config task failed: {e}")))?
    }

    /// Whether `precondition` admits the revision current now: what a save
    /// is judged on from its head, before its body is read. A write may land
    /// between that and the save, so the save's own check is
    /// [`replace`](Self::replace)'s, made with its write.
    pub(crate) async fn admits(&self, precondition: &Precondition) -> bool {
        let revision = self.state.read(|state| self.web.revision(state)).await;
        precondition.admits(revision)
    }

    /// Whether a restart is owed, as the last accepted write or
    /// [`read_file`](Self::read_file) found it.
    pub(crate) fn restart_owed(&self) -> bool {
        self.web.restart_owed.load(Ordering::Relaxed)
    }

    /// Replace the whole config with one a client sent back (the web UI's PUT
    /// path), if it was made from a revision `precondition` admits and that
    /// revision is still current; run to the end once started. Hot provider
    /// changes apply live. Answers the config persisted and applied, with the
    /// restart flag `get-config` reports for it, also stored as the one the
    /// web UI streams, and its revision.
    ///
    /// The revision check, the file read that restores an echoed secret
    /// ([`NeedsStored::with`](crate::config::NeedsStored::with)) and the write are one step under the
    /// hub's lock, so no other write lands between them.
    ///
    /// # Errors
    ///
    /// [`NotReplaced::Hosted`] on a hosted daemon when the save changes a
    /// provider section. [`NotReplaced::Stale`]: [`Stale::Changed`] when the current revision
    /// is not one `precondition` admits, [`Stale::SecretGone`] when it echoes
    /// a secret the stored file no longer holds. [`NotReplaced::Failed`] with
    /// [`DaemonError::ConfigRead`](crate::error::DaemonError::ConfigRead) /
    /// [`DaemonError::ConfigParse`](crate::error::DaemonError::ConfigParse)
    /// when a secret was echoed and the stored config cannot be read (nothing
    /// is written then, rather than clearing a secret it could not read),
    /// [`DaemonError::ConfigInvalid`](crate::error::DaemonError::ConfigInvalid)
    /// for a config that fails validation,
    /// [`DaemonError::ConfigWriteLost`](crate::error::DaemonError::ConfigWriteLost)
    /// when the save's task panicked or was cancelled, else an I/O-shaped
    /// [`DaemonError`](crate::error::DaemonError).
    pub(crate) async fn replace(
        self: &Arc<Self>,
        echoed: EchoedConfig,
        precondition: Precondition,
    ) -> std::result::Result<ConfigView, NotReplaced> {
        self.to_the_end(|hub, mut state| async move {
            if !precondition.admits(hub.web.revision(&state)) {
                return Err(Stale::Changed.into());
            }
            let config = match echoed.resolve() {
                Resolved::Config(config) => config,
                Resolved::NeedsStored(needs_stored) => needs_stored
                    .with(hub.read_stored().await?)
                    .ok_or(Stale::SecretGone)?,
            };
            if hub.is_hosted() && config.provider != hub.read_stored().await?.provider {
                return Err(NotReplaced::Hosted);
            }
            let restart_required = hub.commit(&mut state, config.clone()).await?;
            Ok(ConfigView {
                config,
                restart_required,
                revision: hub.web.revision(&state),
            })
        })
        .await
        .map_err(crate::error::DaemonError::ConfigWriteLost)?
    }
}

/// A tag for this boot of the daemon: the wall clock at boot, in
/// nanoseconds. Two boots of one config file do not share it, on a clock
/// set before 1970 too.
fn boot_tag() -> u64 {
    boot_tag_at(SystemTime::now())
}

fn boot_tag_at(now: SystemTime) -> u64 {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the low 64 bits of the nanoseconds tell boots apart"
    )]
    let nanos = |d: Duration| d.as_nanos() as u64;
    match now.duration_since(UNIX_EPOCH) {
        Ok(since) => nanos(since),
        Err(before) => !nanos(before.duration()),
    }
}

#[cfg(test)]
mod tests {
    use super::{Duration, UNIX_EPOCH, boot_tag_at};

    #[test]
    fn boots_on_a_clock_before_1970_do_not_share_a_tag() {
        let first = UNIX_EPOCH - Duration::from_secs(2);
        let second = UNIX_EPOCH - Duration::from_secs(1);
        assert_ne!(boot_tag_at(first), boot_tag_at(second));
    }
}
