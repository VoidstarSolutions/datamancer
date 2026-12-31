//! The daemon-side config service: the authoritative in-memory [`Config`],
//! the config file, and one settings watch per compiled-in provider.
//! Mutating ops follow the credential hub's discipline — one hub lock
//! serializes validate → **persist** → **apply**, so a store failure leaves
//! the running daemon untouched and concurrent writers can never tear the
//! file or leave the file and the live watches on different values.
//!
//! Each write runs in a task of its own, so a caller that goes away cannot
//! split it, and each accepted write moves the hub's revision on: the web
//! UI's whole-config save names the revision it was made from and is refused
//! when another write has been accepted since.

use std::path::PathBuf;
use std::sync::Arc;

use datamancer::ProviderId;
use datamancer_provider::Mode;
use tokio::sync::watch;

use crate::config::{Config, ProviderConfig, REDACTED_SECRET, holds_placeholder};
use crate::config_class::restart_divergence;
use crate::control::{Code, Refusal, Reply, Verdict, outcome_unknown, refuse};
use crate::error::Result;
use crate::mode_file;
use crate::provider_entries::{ProviderSeeds, SettingsSlot, SourcedEntries, entries, find, start};

#[cfg(feature = "web-ui")]
mod web;
#[cfg(feature = "web-ui")]
pub(crate) use web::{ConfigView, NotReplaced, Precondition, Stale};

struct HubState {
    /// The authoritative current config (starts as the boot config).
    current: Config,
    /// Writes accepted since boot: the count in the web UI's revision.
    #[cfg(feature = "web-ui")]
    writes: u64,
}

pub(crate) struct ConfigHub {
    path: PathBuf,
    /// The config applied at boot, which [`takes_restart`](Self::takes_restart)
    /// measures against.
    boot: Config,
    /// What only the web UI reads: the revision and the restart flag.
    #[cfg(feature = "web-ui")]
    web: web::WebBook,
    state: HubLock,
    /// One settings watch per compiled-in provider, in list order.
    slots: Vec<Box<dyn SettingsSlot>>,
    /// The daemon's live/paper switch, which ping and every health stamp
    /// read, and the mode file `set-mode` keeps it in.
    switch: locked::SwitchKeeper,
}

/// The keys a [`provision`](ConfigHub::provision) step applies beside the
/// provider sections, so both change under one hold of the hub's lock.
pub(crate) trait ProvisionKeys: Send + 'static {
    /// Give the listed brokerages' entries their keys.
    fn give(&self);
    /// Withdraw the keys of every other brokerage's entries.
    fn withdraw_the_rest(&self);
}

impl ConfigHub {
    /// Seed one settings watch per compiled-in provider from the boot
    /// config (section present => enabled, absent => disabled), read the
    /// switch from an owner's mode file (paper by default when there is
    /// none), and return the seeds for `build_runtime`. `sourced` is every
    /// entry as the credential hub started it.
    ///
    /// With a launcher for its mode the daemon is hosted: the config's
    /// sections for providers that take a brokerage's key are left out of what
    /// runs, until [`provision`](Self::provision) gives them. The file keeps
    /// them.
    pub(crate) fn bootstrap(
        mut config: Config,
        path: PathBuf,
        mode: impl Into<mode_file::ModeSource>,
        sourced: SourcedEntries,
    ) -> (Arc<Self>, ProviderSeeds) {
        let switch = locked::SwitchKeeper::new(mode.into());
        if switch.is_hosted() {
            clear_keyed(&mut config.provider);
        }
        let (slots, seeds) = start(sourced, &config.provider);
        let hub = Self {
            path,
            boot: config.clone(),
            #[cfg(feature = "web-ui")]
            web: web::WebBook::new(),
            state: HubLock::new(HubState {
                current: config,
                #[cfg(feature = "web-ui")]
                writes: 0,
            }),
            slots,
            switch,
        };
        (Arc::new(hub), seeds)
    }

    /// [`bootstrap`](Self::bootstrap) over entries none of which is ever
    /// given a key.
    #[cfg(test)]
    pub(crate) fn unkeyed(
        config: Config,
        path: PathBuf,
        mode: impl Into<mode_file::ModeSource>,
    ) -> (Arc<Self>, ProviderSeeds) {
        Self::bootstrap(config, path, mode, SourcedEntries::unkeyed())
    }

    /// Whether `config` takes a restart to take effect in full: a Cold field
    /// differs from the boot config, or an `always_on` startup session skipped
    /// at boot has its provider enabled and stays unopened. A hosted daemon
    /// is judged without the providers its launcher gives it, which no restart
    /// keeps.
    fn takes_restart(&self, config: &Config) -> bool {
        if self.switch.is_hosted() {
            let mut config = config.clone();
            config.provider = self.boot.provider.clone();
            return !restart_divergence(&self.boot, &config).is_empty();
        }
        !restart_divergence(&self.boot, config).is_empty()
    }

    /// Whether the current config [takes a restart](Self::takes_restart),
    /// stored as the restart flag: what every accepted write ends in.
    fn record_takes_restart(&self, state: &Locked) -> bool {
        let restart_required = self.takes_restart(&state.current);
        #[cfg(feature = "web-ui")]
        self.web.record_restart(state, restart_required);
        restart_required
    }

    /// The authoritative current config (clones under the lock).
    pub(crate) async fn current(&self) -> Config {
        self.state.read(|state| state.current.clone()).await
    }

    /// The current config as JSON plus whether it
    /// [takes a restart](Self::takes_restart).
    ///
    /// `get-config` is deliberately ungated (same posture as `snapshot`), so
    /// the config goes out as a
    /// [`RedactedConfig`](crate::config::RedactedConfig) — this reply must
    /// never let the real token leave the process. Round-trip safety: the only
    /// mutating ops that accept a client-supplied config
    /// (`configure-provider`/`remove-provider`) touch only `provider.*`
    /// sections, and `configure-provider` refuses settings that hold the
    /// placeholder, so a client that echoes this redacted config back through
    /// those ops can never persist the placeholder in place of a secret.
    pub(crate) async fn get_config(&self) -> Reply {
        let current = self.current().await;
        let restart_required = self.takes_restart(&current);
        current.redacted().into_reply(restart_required)
    }

    /// Enable or re-configure a provider: validate → persist → apply, run to
    /// the end once started.
    pub(crate) async fn configure_provider(
        self: &Arc<Self>,
        provider: &ProviderId,
        settings: serde_json::Value,
    ) -> Reply {
        if self.is_hosted() {
            return hosted("configure-provider");
        }
        let provider = provider.clone();
        self.to_the_end(|hub, mut state| async move {
            // An omitted/null settings payload means "defaults".
            let settings = if settings.is_null() {
                serde_json::Value::Object(serde_json::Map::new())
            } else {
                settings
            };
            if holds_placeholder(&settings) {
                return refuse(
                    Code::BadRequest,
                    format!(
                        "settings hold the {REDACTED_SECRET:?} placeholder; send the real value"
                    ),
                );
            }
            let mut candidate = state.current.clone();
            let Some(entry) = find(&candidate.provider, &provider) else {
                return unknown_provider(&provider);
            };
            if let Err(e) = entry.set_from_json(&mut candidate.provider, settings) {
                return settings_error(&e);
            }
            let reply = hub.commit_op(&mut state, candidate).await;
            if reply.is_ok() {
                tracing::info!(%provider, "provider configured and hot-applied");
            }
            reply
        })
        .await
        .unwrap_or_else(|e| write_failed(&e))
    }

    /// Disable a provider (remove its section; stored credentials are
    /// untouched — re-enabling reuses them), run to the end once started.
    pub(crate) async fn remove_provider(self: &Arc<Self>, provider: &ProviderId) -> Reply {
        if self.is_hosted() {
            return hosted("remove-provider");
        }
        let provider = provider.clone();
        self.to_the_end(|hub, mut state| async move {
            let mut candidate = state.current.clone();
            let Some(entry) = find(&candidate.provider, &provider) else {
                return unknown_provider(&provider);
            };
            entry.clear(&mut candidate.provider);
            let reply = hub.commit_op(&mut state, candidate).await;
            if reply.is_ok() {
                tracing::info!(%provider, "provider disabled");
            }
            reply
        })
        .await
        .unwrap_or_else(|e| write_failed(&e))
    }

    /// The daemon's live/paper switch, as it stands and as it changes.
    pub(crate) fn switch(&self) -> watch::Receiver<mode_file::SwitchState> {
        self.switch.subscribe()
    }

    /// Whether the daemon was started with `--hosted`.
    pub(crate) fn is_hosted(&self) -> bool {
        self.switch.is_hosted()
    }

    /// Whether a [`provision`](Self::provision) for `mode` would be taken now.
    ///
    /// # Errors
    ///
    /// The refusal `provision` would give.
    pub(crate) fn admits_provision(&self, mode: Mode) -> std::result::Result<(), Refusal> {
        self.switch.admits(mode)
    }

    /// Run a hosted daemon in `mode` with `keyed`'s sections for the providers
    /// that take a brokerage's key, and `keys` for them, replacing what an
    /// earlier call gave. Nothing is written to a file.
    ///
    /// # Errors
    ///
    /// The refusal, nothing changed: `not_hosted` on a standalone daemon,
    /// `mode_mismatch` when the daemon already runs in another mode.
    pub(crate) async fn provision(
        self: &Arc<Self>,
        mode: Mode,
        keyed: ProviderConfig,
        keys: impl ProvisionKeys,
    ) -> std::result::Result<(), Refusal> {
        self.to_the_end(move |hub, mut state| async move {
            hub.apply_provision(&mut state, mode, &keyed, &keys)
        })
        .await
        .unwrap_or_else(|e| {
            Err(Refusal::new(
                Code::Internal,
                Verdict::Relink,
                format!("provision failed: {e}"),
            ))
        })
    }

    /// Set the live/paper mode a standalone daemon runs in: keep it in the mode
    /// file, then publish it, and answer the state it published. Runs under
    /// the hub's lock, so two choices land in the file in the order they
    /// publish, but moves no revision: the config is untouched.
    ///
    /// # Errors
    ///
    /// [`ModeNotKept`], naming the mode file, when the choice was not kept.
    /// Nothing changes then, except that after [`NotKept::TaskFailed`] the
    /// file may hold the choice.
    pub(crate) async fn set_mode(
        self: &Arc<Self>,
        mode: Mode,
    ) -> std::result::Result<mode_file::ModeState, ModeNotKept> {
        self.to_the_end(move |hub, locked| async move {
            hub.switch
                .keep(&locked, mode)
                .await
                .inspect(|_| tracing::info!(mode = mode.as_str(), "mode set"))
        })
        .await
        .unwrap_or_else(|e| {
            tracing::error!(error = %e, "set-mode task failed");
            Err(self.switch.not_kept(NotKept::TaskFailed))
        })
    }

    /// The config file as stored.
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigRead`](crate::error::DaemonError::ConfigRead) /
    /// [`DaemonError::ConfigParse`](crate::error::DaemonError::ConfigParse).
    async fn read_stored(&self) -> Result<Config> {
        let path = self.path.clone();
        let read = tokio::task::spawn_blocking(move || crate::config::read_text(&path))
            .await
            .map_err(|e| std::io::Error::other(format!("config read task failed: {e}")))
            .and_then(|read| read);
        let text = read.map_err(|source| crate::error::DaemonError::ConfigRead {
            path: self.path.clone(),
            source,
        })?;
        Config::parse(&text)
    }

    /// [`commit`](Self::commit) for a provider op, answered as its reply:
    /// applied `restart_required` when the commit says a restart is owed,
    /// else `live`; a validation failure is the caller's (`bad_request`), a
    /// serialize/I-O failure ours (`internal`), and a write that ended without
    /// a result is [`outcome_unknown`]. An op that changes nothing,
    /// in the running config or the file, commits nothing: it rewrites no
    /// file (keeping what a hand edit added that parses the same) and moves
    /// no revision, but stores the restart flag as a commit would.
    async fn commit_op(&self, state: &mut Locked, candidate: Config) -> Reply {
        let unchanged = candidate == state.current
            && self
                .read_stored()
                .await
                .is_ok_and(|stored| stored == candidate);
        let committed = if unchanged {
            Ok(self.record_takes_restart(state))
        } else {
            self.commit(state, candidate).await
        };
        match committed {
            Ok(true) => Reply::applied_restart_required(),
            Ok(false) => Reply::applied_live(),
            Err(e @ crate::error::DaemonError::ConfigInvalid(_)) => {
                refuse(Code::BadRequest, e.client_message())
            }
            Err(e @ crate::error::DaemonError::ConfigWriteLost(_)) => {
                outcome_unknown(e.client_message())
            }
            Err(e) => refuse(
                Code::Internal,
                format!("config persist failed: {}", e.client_message()),
            ),
        }
    }
}

/// The hub's lock and the one way the running config changes: a step runs
/// under the lock only through [`ConfigHub::to_the_end`], and only
/// [`ConfigHub::commit`], here, writes the file, changes what the lock holds
/// and applies it to the watches, in that order.
mod locked {
    use std::sync::Arc;

    use tokio::sync::watch;

    use super::{
        Config, ConfigHub, HubState, ModeNotKept, NotKept, ProvisionKeys, Result, replace_keyed,
    };
    use crate::config::ProviderConfig;
    use crate::control::{Code, Refusal, refusal};
    use crate::error::DaemonError;
    use crate::mode_file::{ModeFile, ModeSource, ModeState, SwitchState};
    use datamancer_provider::Mode;

    /// The hub's lock. Only this module takes it: a write or the web's file
    /// read through [`to_the_end`](ConfigHub::to_the_end), any other read
    /// through [`read`](Self::read), which hands out no way to change the
    /// state.
    pub(super) struct HubLock(Arc<tokio::sync::Mutex<HubState>>);

    impl HubLock {
        pub(super) fn new(state: HubState) -> Self {
            Self(Arc::new(tokio::sync::Mutex::new(state)))
        }

        /// Read the state under the lock.
        pub(super) async fn read<R>(&self, read: impl FnOnce(&HubState) -> R) -> R {
            read(&*self.0.lock().await)
        }
    }

    /// The daemon's live/paper switch and, on a standalone daemon, the mode
    /// file it is kept in. Only a step holding the hub's lock changes either,
    /// through [`keep`](Self::keep) or [`host`](Self::host), so a change
    /// reaches the file and the watch in the order of the lock.
    pub(super) struct SwitchKeeper {
        /// `None` on a hosted daemon.
        file: Option<Arc<ModeFile>>,
        watch: watch::Sender<SwitchState>,
    }

    impl SwitchKeeper {
        /// The switch as `source` sets it at start.
        pub(super) fn new(source: ModeSource) -> Self {
            let (file, state) = match source {
                ModeSource::Owner(file) => {
                    let state = SwitchState::Standalone(file.read());
                    (Some(Arc::new(file)), state)
                }
                ModeSource::Launcher => (None, SwitchState::HostedWaiting),
            };
            Self {
                file,
                watch: watch::Sender::new(state),
            }
        }

        pub(super) fn is_hosted(&self) -> bool {
            self.file.is_none()
        }

        pub(super) fn subscribe(&self) -> watch::Receiver<SwitchState> {
            self.watch.subscribe()
        }

        /// Whether the launcher may run the daemon in `mode`: the refusal when
        /// it is standalone or already runs in another.
        pub(super) fn admits(&self, mode: Mode) -> std::result::Result<(), Refusal> {
            match *self.watch.borrow() {
                SwitchState::Standalone(_) => Err(refusal(
                    Code::NotHosted,
                    "this daemon was started without --hosted; its owner sets its mode and keys",
                )),
                SwitchState::Hosted(running) if running != mode => Err(refusal(
                    Code::ModeMismatch,
                    format!(
                        "the daemon runs in {}; restart it to run in {}",
                        running.as_str(),
                        mode.as_str()
                    ),
                )),
                SwitchState::HostedWaiting | SwitchState::Hosted(_) => Ok(()),
            }
        }

        /// Publish the launcher's `mode`, under the lock `_locked` proves held;
        /// the same mode again wakes no receiver.
        fn host(&self, _locked: &Locked, mode: Mode) {
            let next = SwitchState::Hosted(mode);
            self.watch
                .send_if_modified(|state| std::mem::replace(state, next) != next);
        }

        /// A failed keep, for `fault`, naming the file.
        pub(super) fn not_kept(&self, fault: NotKept) -> ModeNotKept {
            ModeNotKept {
                fault,
                file: self
                    .file
                    .as_ref()
                    .map(|file| file.display().to_string())
                    .unwrap_or_default(),
            }
        }

        /// Keep `mode` in the file, then publish it, under the lock `locked`
        /// proves held, and answer the state published.
        ///
        /// # Errors
        ///
        /// [`ModeNotKept`], naming the file, when the write failed or the
        /// daemon is hosted; nothing is published then.
        pub(super) async fn keep(
            &self,
            locked: &Locked,
            mode: Mode,
        ) -> std::result::Result<ModeState, ModeNotKept> {
            let Some(file) = self.file.clone() else {
                return Err(self.not_kept(NotKept::Hosted));
            };
            match locked.write(move |turn| file.write(mode, turn)).await {
                Ok(Ok(())) => {
                    let state = ModeState::Chosen(mode);
                    self.watch.send_replace(SwitchState::Standalone(state));
                    Ok(state)
                }
                Ok(Err(e)) => Err(self.not_kept(NotKept::Io(e.kind()))),
                Err(e) => {
                    tracing::error!(error = %e, "mode write task failed");
                    Err(self.not_kept(NotKept::TaskFailed))
                }
            }
        }
    }

    /// Leave to replace one of the files the hub keeps (the config, the mode
    /// file): no write reaches [`atomic_write`](crate::paths::atomic_write)
    /// without one. Only [`Locked::write`] mints one, inside the blocking task
    /// it awaits while the lock is held, and a turn is neither `Send` nor
    /// `Sync`, so it cannot leave that task: the writes are serialized by
    /// construction.
    pub(crate) struct WriteTurn(std::marker::PhantomData<*const ()>);

    #[cfg(test)]
    impl WriteTurn {
        /// A turn for a test that seeds a file with no hub running.
        pub(crate) fn for_test() -> Self {
            Self(std::marker::PhantomData)
        }
    }

    /// Proof that the hub's lock is held, for the length of one step. It
    /// reads the state; the one change to it is
    /// [`commit`](ConfigHub::commit)'s, made once the write has persisted.
    pub(super) struct Locked(tokio::sync::OwnedMutexGuard<HubState>);

    impl std::ops::Deref for Locked {
        type Target = HubState;

        fn deref(&self) -> &HubState {
            &self.0
        }
    }

    impl Locked {
        /// Run `write` off the shared runtime with a [`WriteTurn`] minted in
        /// its own blocking task, and await it while this lock is held, so no
        /// write outlives the step that made it.
        ///
        /// # Errors
        ///
        /// The task's [`JoinError`](tokio::task::JoinError) when `write`
        /// panicked or the task was cancelled.
        async fn write<T: Send + 'static>(
            &self,
            write: impl FnOnce(WriteTurn) -> T + Send + 'static,
        ) -> std::result::Result<T, tokio::task::JoinError> {
            tokio::task::spawn_blocking(move || write(WriteTurn(std::marker::PhantomData))).await
        }

        /// Make `config` the hub's current one, an accepted write: the web
        /// UI's revision moves on with it.
        fn accept(&mut self, config: Config) {
            self.0.current = config;
            #[cfg(feature = "web-ui")]
            {
                self.0.writes += 1;
            }
        }
    }

    impl ConfigHub {
        /// Run `step` (a write, or a read that stores the restart flag) in a
        /// task of its own, under the hub's lock, and await it: once started
        /// it runs to the end, whether or not its caller is still waiting.
        /// `step` reads the state through its [`Locked`], never through a hub
        /// method that takes the lock ([`current`](ConfigHub::current),
        /// `get_config`, `admits`): the lock is not reentrant, so that call
        /// would wait on itself and every later config op behind it.
        ///
        /// # Errors
        ///
        /// The task's [`JoinError`](tokio::task::JoinError) when it panicked
        /// or was cancelled. A write it had started may have been made.
        pub(super) async fn to_the_end<T, F, S>(
            self: &Arc<Self>,
            step: S,
        ) -> std::result::Result<T, tokio::task::JoinError>
        where
            S: FnOnce(Arc<Self>, Locked) -> F + Send + 'static,
            F: Future<Output = T> + Send + 'static,
            T: Send + 'static,
        {
            let hub = Arc::clone(self);
            tokio::spawn(async move {
                let locked = Locked(Arc::clone(&hub.state.0).lock_owned().await);
                step(hub, locked).await
            })
            .await
        }

        /// The one step every accepted write ends in: validate and atomically
        /// persist `candidate`, then make it `current`, move the revision on,
        /// apply it to the watches and store whether it
        /// [takes a restart](Self::takes_restart), which it answers. On failure
        /// nothing changes, except that after
        /// [`DaemonError::ConfigWriteLost`] the file may hold `candidate`.
        ///
        /// # Errors
        ///
        /// [`DaemonError::ConfigInvalid`] for a config that fails validation,
        /// [`DaemonError::ConfigWriteLost`] when the write ended without a
        /// result, else an I/O-shaped [`DaemonError`].
        ///
        /// On a hosted daemon the running providers are the launcher's, so they
        /// stay as they are and `candidate`'s reach only the file.
        pub(super) async fn commit(&self, state: &mut Locked, candidate: Config) -> Result<bool> {
            let mut candidate = self.save_to_disk(state, candidate).await?;
            if self.is_hosted() {
                candidate.provider = state.current.provider.clone();
            }
            state.accept(candidate);
            self.apply(&state.current);
            Ok(self.record_takes_restart(state))
        }

        /// Atomically persist `candidate` to the config file, off the shared
        /// runtime (small-file blocking I/O), and hand it back. A join failure
        /// (the blocking task panicked or was cancelled) leaves it unknown
        /// whether the file was written: [`DaemonError::ConfigWriteLost`].
        async fn save_to_disk(&self, locked: &Locked, candidate: Config) -> Result<Config> {
            let path = self.path.clone();
            locked
                .write(move |turn| candidate.save(&path, turn).map(|()| candidate))
                .await
                .map_err(DaemonError::ConfigWriteLost)?
        }

        /// The body of [`provision`](ConfigHub::provision), in one step with no
        /// wait in it. Keys go out before the sections that enable their
        /// providers, and are withdrawn after the sections that disabled
        /// theirs, so no enabled provider is seen without its key.
        pub(super) fn apply_provision(
            &self,
            state: &mut Locked,
            mode: Mode,
            keyed: &ProviderConfig,
            keys: &impl ProvisionKeys,
        ) -> std::result::Result<(), Refusal> {
            self.switch.admits(mode)?;
            keys.give();
            replace_keyed(&mut state.0.current.provider, keyed);
            self.apply(&state.current);
            keys.withdraw_the_rest();
            self.switch.host(state, mode);
            Ok(())
        }

        /// Push the current provider sections onto the settings watches; each
        /// slot pushes only a changed value (see `SettingsSlot::apply`).
        fn apply(&self, current: &Config) {
            for slot in &self.slots {
                slot.apply(&current.provider);
            }
        }
    }
}
pub(crate) use locked::WriteTurn;
use locked::{HubLock, Locked};

/// Map a settings-payload deserialization failure to a stable code:
/// unknown keys are the operator-contract `unknown_config_field`; anything
/// else (bad enum value, wrong type) is `bad_request`. serde names an
/// unknown key only at the start of its message; a bad value's message
/// quotes the value, which may hold any text.
fn settings_error(e: &serde_json::Error) -> Reply {
    let msg = e.to_string();
    if msg.starts_with("unknown field `") {
        refuse(Code::UnknownConfigField, msg)
    } else {
        refuse(Code::BadRequest, format!("invalid settings: {msg}"))
    }
}

/// Why `set-mode` did not keep the mode: the fault and the mode file, and never
/// more, which its refusal names.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ModeNotKept {
    fault: NotKept,
    file: String,
}

/// What failed when the mode was not kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotKept {
    /// Writing the mode file failed, of this kind.
    Io(std::io::ErrorKind),
    /// The daemon's write task panicked or was cancelled: a fault of ours,
    /// not of the file, which may hold the mode all the same.
    TaskFailed,
    /// The daemon is hosted: its launcher sets the mode.
    Hosted,
}

impl ModeNotKept {
    /// The refusal the socket answers: `config` for a file that could not be
    /// written, [`outcome_unknown`] for the daemon's own fault.
    pub(crate) fn into_reply(self) -> Reply {
        let file = self.file;
        match self.fault {
            NotKept::Io(kind) => refuse(
                Code::Config,
                format!("mode persist failed: {kind} ({file})"),
            ),
            NotKept::TaskFailed => outcome_unknown(format!(
                "mode persist failed: the write task failed ({file})"
            )),
            NotKept::Hosted => hosted("set-mode"),
        }
    }
}

/// The reply to a provider op whose task panicked or was cancelled, its write
/// made or not.
fn write_failed(e: &tokio::task::JoinError) -> Reply {
    outcome_unknown(format!("config write failed: {e}"))
}

/// The refusal of `op` on a hosted daemon.
pub(crate) fn hosted(op: &str) -> Reply {
    refuse(
        Code::Hosted,
        format!("{op} is not available: this daemon's launcher sets its mode, keys and providers"),
    )
}

/// Remove the sections of the providers that take a brokerage's key.
fn clear_keyed(provider: &mut ProviderConfig) {
    for entry in entries(provider) {
        if entry.brokerage().is_some() {
            entry.clear(provider);
        }
    }
}

/// Make `keyed`'s sections `running`'s, for the providers that take a
/// brokerage's key; the others keep theirs.
fn replace_keyed(running: &mut ProviderConfig, keyed: &ProviderConfig) {
    for entry in entries(running) {
        if entry.brokerage().is_some() {
            entry.copy(keyed, running);
        }
    }
}

fn unknown_provider(provider: &ProviderId) -> Reply {
    refuse(
        Code::UnknownProvider,
        format!("no compiled-in provider {:?}", provider.as_str()),
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::provider_entries::{AlpacaCryptoEntry, AlpacaEntry, DaemonProvider, settings_rx};
    use datamancer::providers::{
        AccountType, AlpacaHistoryFeed, AlpacaSettings, alpaca, alpaca_crypto,
    };
    use datamancer_client::protocol::control::Applied;
    use tokio::sync::watch;

    mod switch {
        use datamancer_client::codes::Verdict;
        use datamancer_provider::Mode;

        use super::{Code, Config, ConfigHub, WriteTurn};
        use crate::mode_file::{ModeFile, ModeState, SwitchState};

        fn hub(mode_file: ModeFile) -> (std::sync::Arc<ConfigHub>, tempfile::TempDir) {
            let dir = tempfile::tempdir().unwrap();
            let config = Config::parse("[provider]\n").expect("parse");
            let path = dir.path().join("config.toml");
            config.seed(&path).expect("seed file");
            (ConfigHub::unkeyed(config, path, mode_file).0, dir)
        }

        #[tokio::test]
        async fn set_mode_persists_then_publishes() {
            let dir = tempfile::tempdir().unwrap();
            let mode_file = ModeFile::in_dir(dir.path());
            let (hub, _config_dir) = hub(ModeFile::in_dir(dir.path()));
            let mut watched = hub.switch();
            assert_eq!(
                *watched.borrow_and_update(),
                SwitchState::Standalone(ModeState::Default)
            );

            let published = hub.set_mode(Mode::Live).await;

            let live = ModeState::Chosen(Mode::Live);
            assert_eq!(published, Ok(live));
            assert!(watched.has_changed().unwrap());
            assert_eq!(*watched.borrow(), SwitchState::Standalone(live));
            assert_eq!(mode_file.read(), live);
        }

        #[tokio::test]
        async fn set_mode_that_cannot_write_changes_nothing() {
            let dir = tempfile::tempdir().unwrap();
            let blocking_file = dir.path().join("not_a_dir");
            std::fs::write(&blocking_file, b"blocking").unwrap();
            let (hub, _config_dir) = hub(ModeFile::in_dir(&blocking_file));
            let before = *hub.switch().borrow();

            let reply = hub
                .set_mode(Mode::Live)
                .await
                .expect_err("refused")
                .into_reply();

            assert_eq!(reply.code(), Some(Code::Config));
            assert!(
                reply.message().unwrap_or_default().contains("mode"),
                "{reply:?}"
            );
            assert_eq!(*hub.switch().borrow(), before);
        }

        /// A write task that panicked or was cancelled reads as the daemon's
        /// own failure, never as an I/O fault of the mode file.
        #[test]
        fn a_failed_write_task_is_not_reported_as_a_file_fault() {
            use crate::config_hub::{ModeNotKept, NotKept};
            let reply = ModeNotKept {
                fault: NotKept::TaskFailed,
                file: "mode.toml".to_string(),
            }
            .into_reply();
            let message = reply.message().unwrap_or_default();
            assert_eq!(reply.code(), Some(Code::Internal));
            assert_eq!(reply.verdict(), Some(Verdict::Relink));
            assert!(message.contains("write task failed"), "{message}");
            assert!(!message.contains("other error"), "{message}");
        }

        #[cfg(feature = "web-ui")]
        #[tokio::test]
        async fn set_mode_moves_no_revision() {
            let dir = tempfile::tempdir().unwrap();
            let (hub, _config_dir) = hub(ModeFile::in_dir(dir.path()));
            let before = hub.read_file().await.unwrap().revision;
            assert!(hub.set_mode(Mode::Live).await.is_ok());
            assert_eq!(hub.read_file().await.unwrap().revision, before);
        }

        /// Two set-modes that overlap land one after the other: neither fails
        /// on the other's temp file, and the file ends holding the mode the
        /// hub publishes.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn concurrent_set_modes_are_serialized() {
            let dir = tempfile::tempdir().unwrap();
            let mode_file = ModeFile::in_dir(dir.path());
            let (hub, _config_dir) = hub(ModeFile::in_dir(dir.path()));
            let (mut failed, mut diverged) = (0, 0);
            for _ in 0..200 {
                let calls: Vec<_> = [Mode::Live, Mode::Paper]
                    .into_iter()
                    .map(|mode| {
                        let hub = hub.clone();
                        tokio::spawn(async move { hub.set_mode(mode).await })
                    })
                    .collect();
                for call in calls {
                    if call.await.unwrap().is_err() {
                        failed += 1;
                    }
                }
                if SwitchState::Standalone(mode_file.read()) != *hub.switch().borrow() {
                    diverged += 1;
                }
            }
            assert_eq!(
                (failed, diverged),
                (0, 0),
                "(failed set-modes, file != published)"
            );
        }

        /// A `set-mode` whose task the runtime's shutdown cuts off, as at the
        /// daemon's exit, may have written the file all the same: a refusal
        /// that does not say so leaves the mode as it was.
        #[test]
        fn a_set_mode_cut_off_at_the_exit_is_not_refused_as_if_nothing_changed() {
            let mut refused = 0;
            for after in super::cut_off_delays() {
                let dir = tempfile::tempdir().unwrap();
                let mode_file = ModeFile::in_dir(dir.path());
                mode_file.write(Mode::Paper, WriteTurn::for_test()).unwrap();
                let (hub, _config_dir) = hub(ModeFile::in_dir(dir.path()));
                let set = async move { hub.set_mode(Mode::Live).await };
                if let Err(not_kept) = super::cut_off_at_the_exit(after, set) {
                    refused += 1;
                    let reply = not_kept.into_reply();
                    let unchanged = mode_file.read() == ModeState::Chosen(Mode::Paper);
                    assert!(
                        unchanged || reply.verdict() == Some(Verdict::Relink),
                        "the file changed: {reply:?}"
                    );
                }
            }
            assert_ne!(refused, 0, "no set-mode was cut off");
        }

        #[test]
        fn boot_switch_is_what_the_file_says() {
            let dir = tempfile::tempdir().unwrap();
            let mode_file = ModeFile::in_dir(dir.path());
            mode_file.write(Mode::Live, WriteTurn::for_test()).unwrap();
            let (hub, _config_dir) = hub(mode_file);
            assert_eq!(
                *hub.switch().borrow(),
                SwitchState::Standalone(ModeState::Chosen(Mode::Live))
            );
        }
    }

    fn hub_with(toml: &str) -> (std::sync::Arc<ConfigHub>, ProviderSeeds, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let config = Config::parse(toml).expect("parse");
        config.seed(&path).expect("seed file");
        let (hub, seeds) =
            ConfigHub::unkeyed(config, path.clone(), mode_file::ModeFile::beside(&path));
        (hub, seeds, dir)
    }

    /// A provider op that changes nothing, in the running config or the
    /// file, writes nothing: the file keeps what a hand edit added that
    /// parses to the same config, and the revision does not move, so an open
    /// settings page is not refused for it.
    #[tokio::test]
    async fn a_provider_op_that_changes_nothing_writes_nothing() {
        let (hub, _seeds, dir) = hub_with("[provider.alpaca]\naccount_type = \"paper\"\n");
        let path = dir.path().join("config.toml");
        let mut text = std::fs::read_to_string(&path).unwrap();
        text.push_str("# a note the operator added\n");
        std::fs::write(&path, &text).unwrap();
        #[cfg(feature = "web-ui")]
        let before = hub.read_file().await.unwrap().revision;
        let configured = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper"}),
            )
            .await;
        assert!(configured.is_ok(), "{configured:?}");
        let removed = hub.remove_provider(&alpaca_crypto::PROVIDER_ID).await;
        assert!(removed.is_ok(), "{removed:?}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
        #[cfg(feature = "web-ui")]
        assert_eq!(hub.read_file().await.unwrap().revision, before);
    }

    /// A provider op that changes nothing still recomputes the restart flag,
    /// as every accepted write does: a flag a read stored for a hand edit
    /// since reverted is cleared.
    #[cfg(feature = "web-ui")]
    #[tokio::test]
    async fn a_provider_op_that_changes_nothing_recomputes_the_restart_flag() {
        let (hub, _seeds, dir) = hub_with("[provider.alpaca]\naccount_type = \"paper\"\n");
        let path = dir.path().join("config.toml");
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, text.replace("max_queries = 2", "max_queries = 3")).unwrap();
        hub.read_file().await.unwrap();
        assert!(
            hub.restart_owed(),
            "a hand edit of a cold field owes a restart"
        );
        std::fs::write(&path, &text).unwrap();
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert!(!hub.restart_owed(), "the op answered live; the flag agrees");
    }

    /// Provider settings that are a JSON array are not settings: a struct
    /// would take them by position (#237).
    #[tokio::test]
    async fn configure_provider_refuses_settings_that_are_an_array() {
        let (hub, seeds, dir) = hub_with("[provider]\n");
        let rx = settings_rx::<AlpacaEntry>(&seeds);
        for settings in [
            serde_json::json!(["live"]),
            serde_json::json!([]),
            serde_json::json!([{}]),
        ] {
            let reply = hub
                .configure_provider(&alpaca::PROVIDER_ID, settings.clone())
                .await;
            assert_eq!(
                reply.code(),
                Some(Code::BadRequest),
                "{settings}: {reply:?}"
            );
            assert_eq!(*rx.borrow(), None, "{settings}: must not apply");
            let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
            assert!(
                on_disk.provider.alpaca.is_none(),
                "{settings}: must not persist"
            );
        }
    }

    /// Wait (up to two seconds) for the config file to differ from `before`.
    pub(crate) async fn file_changed_from(path: &std::path::Path, before: &str) -> bool {
        for _ in 0..200 {
            if std::fs::read_to_string(path).unwrap() != before {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        false
    }

    /// Poll `op` once, drop it while its write is in flight, then check the
    /// write still landed and the running config follows the file.
    async fn dropped_after_one_poll_still_commits(
        hub: &ConfigHub,
        path: &std::path::Path,
        before: &str,
        alpaca_rx: &watch::Receiver<Option<AlpacaSettings>>,
        op: impl Future,
    ) {
        let mut op = Box::pin(op);
        // One poll spawns the write's task and leaves the op waiting on it.
        assert!(
            futures::FutureExt::now_or_never(&mut op).is_none(),
            "the op finished in one poll; nothing to drop"
        );
        drop(op);
        assert!(
            file_changed_from(path, before).await,
            "the write never landed"
        );
        let on_disk = Config::load(path).expect("reload");
        // `current` waits on the hub's lock, which the write holds until it
        // has committed and applied.
        assert_eq!(
            hub.current().await,
            on_disk,
            "file and running config differ"
        );
        assert!(
            alpaca_rx.borrow().is_some(),
            "the file's provider is not applied"
        );
    }

    /// A provider op whose caller goes away while the file is being written
    /// still leaves the file and the running config agreeing (#236).
    #[tokio::test]
    async fn a_configure_dropped_mid_write_leaves_file_and_running_config_agreeing() {
        let (hub, seeds, dir) = hub_with("[provider]\n");
        let rx = settings_rx::<AlpacaEntry>(&seeds);
        let path = dir.path().join("config.toml");
        let before = std::fs::read_to_string(&path).unwrap();
        let id = alpaca::PROVIDER_ID;
        let op = hub.configure_provider(&id, serde_json::json!({"account_type": "live"}));
        dropped_after_one_poll_still_commits(&hub, &path, &before, &rx, op).await;
    }

    /// The same for a whole-config save (the web path).
    #[cfg(feature = "web-ui")]
    #[tokio::test]
    async fn a_full_save_dropped_mid_write_leaves_file_and_running_config_agreeing() {
        let (hub, seeds, dir) = hub_with("[provider]\n");
        let rx = settings_rx::<AlpacaEntry>(&seeds);
        let path = dir.path().join("config.toml");
        let before = std::fs::read_to_string(&path).unwrap();
        let mut new = hub.current().await;
        new.provider.alpaca = Some(crate::config::AlpacaSection {
            account_type: crate::config::AccountTypeCfg::Live,
            history_feed: None,
        });
        let save = hub.replace(new.into(), Precondition::Any);
        dropped_after_one_poll_still_commits(&hub, &path, &before, &rx, save).await;
    }

    /// How long after a call starts to shut its runtime down, over the length
    /// of one small file write.
    fn cut_off_delays() -> impl Iterator<Item = std::time::Duration> {
        (0..30).map(|step| std::time::Duration::from_micros(step * 200))
    }

    /// What `call` answers when the runtime that runs its tasks is shut down
    /// `after` it starts, as at the daemon's exit. `call` itself stands on a
    /// thread of its own, a connection the shutdown has not reached yet.
    fn cut_off_at_the_exit<T: Send + 'static>(
        after: std::time::Duration,
        call: impl Future<Output = T> + Send + 'static,
    ) -> T {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let handle = runtime.handle().clone();
        let caller = std::thread::spawn(move || {
            let _in_runtime = handle.enter();
            futures::executor::block_on(call)
        });
        std::thread::sleep(after);
        runtime.shutdown_timeout(std::time::Duration::from_secs(5));
        caller.join().unwrap()
    }

    /// A provider op cut off the same way may have written the config file,
    /// so its refusal says to connect again and check.
    #[test]
    fn a_provider_op_cut_off_at_the_exit_is_not_refused_as_if_nothing_changed() {
        use datamancer_client::codes::Verdict;
        for configure in [true, false] {
            let mut refused = 0;
            for after in cut_off_delays() {
                let (hub, _seeds, dir) = hub_with(if configure {
                    "[provider]\n"
                } else {
                    "[provider.alpaca]\naccount_type = \"paper\"\n"
                });
                let path = dir.path().join("config.toml");
                let before = std::fs::read_to_string(&path).unwrap();
                let reply = cut_off_at_the_exit(after, async move {
                    let id = alpaca::PROVIDER_ID;
                    if configure {
                        hub.configure_provider(&id, serde_json::Value::Null).await
                    } else {
                        hub.remove_provider(&id).await
                    }
                });
                if !reply.is_ok() {
                    refused += 1;
                    assert_eq!(reply.code(), Some(Code::Internal), "{reply:?}");
                    let unchanged = std::fs::read_to_string(&path).unwrap() == before;
                    assert!(
                        unchanged || reply.verdict() == Some(Verdict::Relink),
                        "configure {configure}: the file changed: {reply:?}"
                    );
                }
            }
            assert_ne!(refused, 0, "configure {configure}: no op was cut off");
        }
    }

    /// A whole-config save cut off the same way says the file may have been
    /// written, where any other failed save wrote nothing.
    #[cfg(feature = "web-ui")]
    #[test]
    fn a_full_save_cut_off_at_the_exit_says_the_file_may_have_changed() {
        let mut refused = 0;
        for after in cut_off_delays() {
            let (hub, _seeds, dir) = hub_with("[provider]\n");
            let path = dir.path().join("config.toml");
            let before = std::fs::read_to_string(&path).unwrap();
            let mut new = Config::parse(&before).unwrap();
            new.session.resume_buffer_events = 42;
            let saved = cut_off_at_the_exit(after, async move {
                hub.replace(new.into(), Precondition::Any).await
            });
            if let Err(e) = saved {
                refused += 1;
                let unchanged = std::fs::read_to_string(&path).unwrap() == before;
                assert!(
                    unchanged || e.to_string().contains("may or may not"),
                    "the file changed: {e}"
                );
            }
        }
        assert_ne!(refused, 0, "no save was cut off");
    }

    /// Configure, refuse and remove `P`, watching the receiving end `rx` of
    /// its settings watch; answers its id.
    async fn reached<P: DaemonProvider>(
        hub: &std::sync::Arc<ConfigHub>,
        mut rx: watch::Receiver<Option<P::Settings>>,
    ) -> ProviderId {
        let id = P::ID;
        assert!(!rx.has_changed().unwrap(), "{id}: nothing pushed yet");
        let reply = hub.configure_provider(&id, serde_json::Value::Null).await;
        assert!(reply.is_ok(), "{id}: {reply:?}");
        assert!(rx.has_changed().unwrap(), "{id}: configure must push");
        assert!(rx.borrow_and_update().is_some(), "{id}");
        assert!(hub.current().await.provider_ids().contains(&id), "{id}");

        let reply = hub
            .configure_provider(&id, serde_json::json!({"no_such_key": 1}))
            .await;
        assert_eq!(
            reply.code(),
            Some(Code::UnknownConfigField),
            "{id}: {reply:?}"
        );
        assert!(
            !rx.has_changed().unwrap(),
            "{id}: a refused payload must not push"
        );

        let reply = hub.remove_provider(&id).await;
        assert!(reply.is_ok(), "{id}: {reply:?}");
        assert!(rx.borrow_and_update().is_none(), "{id}");
        assert!(!hub.current().await.provider_ids().contains(&id), "{id}");
        id
    }

    #[tokio::test]
    async fn every_listed_provider_is_reached_by_configure_apply_and_remove() {
        let (hub, seeds, _dir) = hub_with("[provider]\n");
        let listed = vec![
            reached::<AlpacaEntry>(&hub, settings_rx::<AlpacaEntry>(&seeds)).await,
            reached::<AlpacaCryptoEntry>(&hub, settings_rx::<AlpacaCryptoEntry>(&seeds)).await,
            #[cfg(feature = "scripted-provider")]
            reached::<crate::scripted::ScriptedEntry>(
                &hub,
                settings_rx::<crate::scripted::ScriptedEntry>(&seeds),
            )
            .await,
            reached::<crate::solo::SoloEntry>(&hub, settings_rx::<crate::solo::SoloEntry>(&seeds))
                .await,
        ];
        assert_eq!(listed, crate::config::compiled_provider_ids());
    }

    #[tokio::test]
    async fn boot_seeds_watches_from_sections() {
        let (_hub, seeds, _dir) = hub_with("[provider.alpaca]\naccount_type = \"live\"\n");
        assert_eq!(
            *settings_rx::<AlpacaEntry>(&seeds).borrow(),
            Some(AlpacaSettings {
                account_type: AccountType::Live,
                history_feed: None,
            })
        );
        // Unconfigured provider: constructed but disabled.
        assert_eq!(*settings_rx::<AlpacaCryptoEntry>(&seeds).borrow(), None);
    }

    /// `history_feed` is a `provider.*` field, so it is Hot: `configure-provider`
    /// lands it on the running provider's settings watch without a restart.
    #[tokio::test]
    async fn configure_provider_hot_applies_the_history_feed() {
        let (hub, seeds, _dir) = hub_with("[provider.alpaca]\naccount_type = \"paper\"\n");
        let rx = settings_rx::<AlpacaEntry>(&seeds);
        let settings = |history_feed| {
            Some(AlpacaSettings {
                account_type: AccountType::Paper,
                history_feed,
            })
        };
        assert_eq!(*rx.borrow(), settings(None));
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper", "history_feed": "iex"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(*rx.borrow(), settings(Some(AlpacaHistoryFeed::Iex)));
        // Omitting it again returns to the default rule.
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(*rx.borrow(), settings(None));
    }

    #[tokio::test]
    async fn configure_provider_persists_then_applies() {
        let (hub, seeds, dir) = hub_with("[provider]\n");
        let rx = settings_rx::<AlpacaEntry>(&seeds);
        assert_eq!(*rx.borrow(), None);
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "live"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::Live));
        // Applied live on the watch:
        assert_eq!(
            *rx.borrow(),
            Some(AlpacaSettings {
                account_type: AccountType::Live,
                history_feed: None,
            })
        );
        // Persisted atomically:
        let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
        assert!(on_disk.provider.alpaca.is_some());
    }

    const SKIPPED_ANCHOR: &str = r#"
[provider]

[[startup_session]]
provider = "alpaca"
symbol = "AAPL"
kind = "trade"
always_on = true
"#;

    #[tokio::test]
    async fn enabling_a_provider_with_a_skipped_anchor_answers_restart_required() {
        let (hub, seeds, _dir) = hub_with(SKIPPED_ANCHOR);
        let rx = settings_rx::<AlpacaEntry>(&seeds);
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::RestartRequired));
        assert!(rx.borrow().is_some(), "the provider still applies live");
        assert_eq!(hub.get_config().await.restart_required(), Some(true));
    }

    /// The restart flag the web UI streams follows every accepted write,
    /// a control-socket provider op included, not only the web's own reads
    /// and saves.
    #[cfg(feature = "web-ui")]
    #[tokio::test]
    async fn a_provider_op_updates_the_streamed_restart_flag() {
        let (hub, _seeds, _dir) = hub_with(SKIPPED_ANCHOR);
        hub.read_file().await.expect("read");
        assert!(!hub.restart_owed(), "nothing owed at boot");
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper"}),
            )
            .await;
        assert_eq!(reply.applied(), Some(Applied::RestartRequired));
        assert!(
            hub.restart_owed(),
            "the stream must say a restart is owed, as get-config does"
        );
        hub.remove_provider(&alpaca::PROVIDER_ID).await;
        assert!(!hub.restart_owed(), "and stop saying it");
    }

    #[tokio::test]
    async fn a_provider_with_no_skipped_anchor_answers_applied_live() {
        let (hub, _seeds, _dir) = hub_with(SKIPPED_ANCHOR);
        let reply = hub
            .configure_provider(
                &alpaca_crypto::PROVIDER_ID,
                serde_json::json!({"account_type": "paper", "venue": "us"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::Live));
        assert_eq!(hub.get_config().await.restart_required(), Some(false));
    }

    #[tokio::test]
    async fn remove_provider_answers_restart_required_while_a_skipped_anchor_waits() {
        let (hub, _seeds, _dir) = hub_with(SKIPPED_ANCHOR);
        hub.configure_provider(
            &alpaca::PROVIDER_ID,
            serde_json::json!({"account_type": "paper"}),
        )
        .await;
        hub.configure_provider(
            &alpaca_crypto::PROVIDER_ID,
            serde_json::json!({"account_type": "paper", "venue": "us"}),
        )
        .await;
        let reply = hub.remove_provider(&alpaca_crypto::PROVIDER_ID).await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::RestartRequired));
        assert_eq!(hub.get_config().await.restart_required(), Some(true));

        let reply = hub.remove_provider(&alpaca::PROVIDER_ID).await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::Live));
        assert_eq!(hub.get_config().await.restart_required(), Some(false));
    }

    #[tokio::test]
    async fn configure_provider_rejects_unknown_field_without_applying() {
        let (hub, seeds, dir) = hub_with("[provider]\n");
        let rx = settings_rx::<AlpacaEntry>(&seeds);
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "live", "bogus": 1}),
            )
            .await;
        assert!(!reply.is_ok());
        assert_eq!(reply.code(), Some(Code::UnknownConfigField));
        assert_eq!(*rx.borrow(), None, "must not apply");
        let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
        assert!(on_disk.provider.alpaca.is_none(), "must not persist");
    }

    #[tokio::test]
    async fn configure_provider_rejects_unknown_provider() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        let reply = hub
            .configure_provider(&ProviderId::from_static("nope"), serde_json::json!({}))
            .await;
        assert_eq!(reply.code(), Some(Code::UnknownProvider));
    }

    #[tokio::test]
    async fn remove_provider_disables_and_persists() {
        let (hub, seeds, dir) = hub_with("[provider.alpaca]\naccount_type = \"paper\"\n");
        let rx = settings_rx::<AlpacaEntry>(&seeds);
        assert!(rx.borrow().is_some());
        let reply = hub.remove_provider(&alpaca::PROVIDER_ID).await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::Live));
        assert_eq!(*rx.borrow(), None);
        let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
        assert!(on_disk.provider.alpaca.is_none());
    }

    #[tokio::test]
    async fn get_config_reports_no_divergence_at_boot_and_after_hot_ops() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        let reply = hub.get_config().await;
        assert!(reply.is_ok());
        assert_eq!(reply.restart_required(), Some(false));
        hub.configure_provider(
            &alpaca::PROVIDER_ID,
            serde_json::json!({"account_type": "paper"}),
        )
        .await;
        let reply = hub.get_config().await;
        assert_eq!(
            reply.restart_required(),
            Some(false),
            "hot ops never require restart"
        );
        assert!(reply.config().unwrap()["provider"]["alpaca"].is_object());
    }

    #[tokio::test]
    async fn configure_provider_persist_failure_leaves_state_and_watch_untouched() {
        // Point the hub's config path at a location that can never be written:
        // its "parent" is actually a file, so `atomic_write`'s temp-file
        // creation fails with an I/O error (not a validation error) every time.
        let dir = tempfile::tempdir().unwrap();
        let blocking_file = dir.path().join("not_a_dir");
        std::fs::write(&blocking_file, b"blocking").unwrap();
        let bad_path = blocking_file.join("config.toml");

        let config = Config::parse("[provider]\n").expect("parse");
        let (hub, seeds) =
            ConfigHub::unkeyed(config, bad_path, mode_file::ModeFile::in_dir(dir.path()));
        let rx = settings_rx::<AlpacaEntry>(&seeds);

        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "live"}),
            )
            .await;
        assert!(
            !reply.is_ok(),
            "persist failure must surface as an error reply"
        );
        assert_eq!(
            reply.code(),
            Some(Code::Internal),
            "an I/O persist failure (not a validation error) must map to internal, not bad_request"
        );

        // The settings watch never observed the candidate: persist failed
        // before `apply` ran.
        assert_eq!(*rx.borrow(), None, "a failed persist must not hot-apply");

        // `get_config` (backed by the same `state.current`) still lacks the
        // section: the in-memory state was never committed either.
        let get_reply = hub.get_config().await;
        assert!(get_reply.is_ok());
        assert!(
            get_reply.config().unwrap()["provider"]["alpaca"].is_null(),
            "in-memory state must not diverge from what was actually persisted"
        );
    }

    #[cfg(feature = "web-ui")]
    #[tokio::test]
    async fn replace_with_cold_and_hot_changes_reports_divergence_applies_and_persists() {
        let (hub, seeds, dir) = hub_with("[provider]\n");
        let rx = settings_rx::<AlpacaEntry>(&seeds);
        assert_eq!(*rx.borrow(), None);

        let mut new = hub.current().await;
        new.provider.alpaca = Some(crate::config::AlpacaSection {
            account_type: crate::config::AccountTypeCfg::Live,
            history_feed: None,
        });
        new.session.resume_buffer_events = 42;

        let restart_required = hub
            .replace(new.clone().into(), Precondition::Any)
            .await
            .expect("replace")
            .restart_required;
        assert!(restart_required, "cold field changed vs boot");
        assert_eq!(
            *rx.borrow(),
            Some(AlpacaSettings {
                account_type: AccountType::Live,
                history_feed: None,
            }),
            "hot provider change applied live"
        );
        let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
        assert_eq!(on_disk, new, "file round-trips the new config");
    }

    #[cfg(feature = "web-ui")]
    #[tokio::test]
    async fn replace_with_only_hot_changes_reports_no_divergence() {
        let (hub, seeds, _dir) = hub_with("[provider]\n");
        let rx = settings_rx::<AlpacaEntry>(&seeds);

        let mut new = hub.current().await;
        new.provider.alpaca = Some(crate::config::AlpacaSection {
            account_type: crate::config::AccountTypeCfg::Paper,
            history_feed: None,
        });

        let restart_required = hub
            .replace(new.into(), Precondition::Any)
            .await
            .expect("replace")
            .restart_required;
        assert!(!restart_required, "no cold field changed vs boot");
        assert!(rx.borrow().is_some());
    }

    #[tokio::test]
    async fn reconfiguring_with_identical_settings_does_not_bump_the_watch() {
        let (hub, seeds, _dir) = hub_with("[provider.alpaca]\naccount_type = \"paper\"\n");
        let rx = settings_rx::<AlpacaEntry>(&seeds);
        assert!(!rx.has_changed().unwrap());

        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert!(
            !rx.has_changed().unwrap(),
            "a no-op reconfigure must not bump the watch and force a reconnect"
        );
    }

    #[cfg(feature = "scripted-provider")]
    #[tokio::test]
    async fn get_config_omits_an_absent_scripted_section() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        let reply = hub.get_config().await;
        assert!(reply.is_ok(), "{reply:?}");
        let config = reply.config().expect("config");
        assert_eq!(config["provider"].get("scripted"), None, "{config}");

        let (hub, _seeds, _dir) = hub_with("[provider.scripted]\n");
        let reply = hub.get_config().await;
        let config = reply.config().expect("config");
        assert!(config["provider"]["scripted"].is_object(), "{config}");
    }

    #[tokio::test]
    async fn get_config_redacts_ws_auth_token() {
        let (hub, _seeds, _dir) =
            hub_with("[provider]\n\n[ws]\nenabled = true\nauth_token = \"super-secret-token\"\n");
        let reply = hub.get_config().await;
        assert!(reply.is_ok(), "{reply:?}");
        let text = serde_json::to_string(&reply.config()).expect("serialize reply");
        assert!(
            !text.contains("super-secret-token"),
            "token leaked in get-config reply: {text}"
        );
        assert!(
            text.contains(REDACTED_SECRET),
            "no placeholder in get-config reply: {text}"
        );
    }

    /// The built Alpaca provider reads the watch the hub pushes to: it goes
    /// from disabled to lacking a key and back, without a request.
    #[tokio::test]
    async fn the_hub_reaches_a_built_alpaca_provider() {
        let (hub, seeds, _dir) = hub_with("[provider]\n");
        let seed = seeds
            .into_iter()
            .find(|s| s.id() == alpaca::PROVIDER_ID)
            .expect("alpaca seed");
        let provider = seed.build();
        let instrument = datamancer::Instrument::from_static(alpaca::PROVIDER_ID, "AAPL");
        let latest = || provider.latest(&instrument, datamancer::EventKind::Trade);
        let disabled = latest().await;
        assert!(
            matches!(disabled, Err(datamancer::Error::ProviderDisabled { .. })),
            "{disabled:?}"
        );
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        let enabled = latest().await;
        assert!(
            matches!(enabled, Err(datamancer::Error::Unauthenticated { .. })),
            "configure-provider must reach the built provider: {enabled:?}"
        );
        let reply = hub.remove_provider(&alpaca::PROVIDER_ID).await;
        assert!(reply.is_ok(), "{reply:?}");
        let removed = latest().await;
        assert!(
            matches!(removed, Err(datamancer::Error::ProviderDisabled { .. })),
            "{removed:?}"
        );
    }

    /// The seed the runtime builds a provider from is the receiving end of
    /// the watch the hub pushes to, so configure and remove reach the built
    /// provider itself.
    #[cfg(feature = "scripted-provider")]
    #[tokio::test]
    async fn the_built_provider_follows_the_hub() {
        let (hub, seeds, _dir) = hub_with("[provider]\n");
        let seed = seeds
            .into_iter()
            .find(|s| s.id() == crate::scripted::PROVIDER_ID)
            .expect("scripted seed");
        let provider = seed.build();
        let instrument = datamancer::Instrument::from_static(crate::scripted::PROVIDER_ID, "AAPL");
        let disabled = provider
            .latest(&instrument, datamancer::EventKind::Trade)
            .await;
        assert!(
            matches!(disabled, Err(datamancer::Error::ProviderDisabled { .. })),
            "{disabled:?}"
        );
        let reply = hub
            .configure_provider(&crate::scripted::PROVIDER_ID, serde_json::Value::Null)
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        let enabled = provider
            .latest(&instrument, datamancer::EventKind::Trade)
            .await;
        assert!(
            matches!(enabled, Ok(Some(_))),
            "configure-provider must reach the built provider: {enabled:?}"
        );
        let reply = hub.remove_provider(&crate::scripted::PROVIDER_ID).await;
        assert!(reply.is_ok(), "{reply:?}");
        let removed = provider
            .latest(&instrument, datamancer::EventKind::Trade)
            .await;
        assert!(
            matches!(removed, Err(datamancer::Error::ProviderDisabled { .. })),
            "{removed:?}"
        );
    }

    #[tokio::test]
    async fn a_bad_value_that_reads_unknown_field_is_bad_request() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "unknown field"}),
            )
            .await;
        assert_eq!(reply.code(), Some(Code::BadRequest), "{reply:?}");
    }

    #[cfg(feature = "scripted-provider")]
    #[tokio::test]
    async fn provider_settings_holding_the_secret_placeholder_are_refused() {
        let (hub, _seeds, dir) = hub_with("[provider]\n");
        let before = std::fs::read_to_string(dir.path().join("config.toml")).unwrap();
        let reply = hub
            .configure_provider(
                &crate::scripted::PROVIDER_ID,
                serde_json::json!({"failing_symbol": REDACTED_SECRET}),
            )
            .await;
        assert_eq!(reply.code(), Some(Code::BadRequest), "{reply:?}");
        let after = std::fs::read_to_string(dir.path().join("config.toml")).unwrap();
        assert_eq!(after, before, "nothing is written");
    }
}
