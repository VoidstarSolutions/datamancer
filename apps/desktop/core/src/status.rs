//! The status view: everything the page shows besides the rows.
//!
//! [`status_view`] gathers the connection, the providers' health, the
//! brokerage notices, the views and the unserved data into one value the
//! page receives. It computes nothing: each part is a restatement of what
//! the machine, the daemon, the board or the session already holds.

use std::collections::{BTreeMap, BTreeSet};

use datamancer_board::{BrokerageNotice, DataKind, row_key};
use datamancer_core::{HealthView, Instrument, ProviderState};
use serde::Serialize;

use crate::machine::Connection;
use crate::session::{Arrangement, Session};

/// The connection as the page receives it, tagged by `state`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(
    tag = "state",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
#[non_exhaustive]
pub enum ConnectionView {
    /// An attempt to reach the daemon is in flight.
    Connecting {
        /// The attempt number.
        attempt: u32,
        /// Whether an established stream was lost before this attempt.
        after_loss: bool,
    },
    /// The daemon is reachable and streaming.
    Connected {
        /// The version the daemon reported.
        daemon_version: String,
    },
    /// The last attempt failed and a retry is scheduled.
    Waiting {
        /// The attempt that failed.
        attempt: u32,
        /// The whole wait before the retry in seconds, from when it began;
        /// it does not count down.
        retry_in_secs: u64,
        /// Whether an established stream was lost before these attempts.
        after_loss: bool,
        /// Why the attempt failed.
        reason: String,
    },
    /// The daemon cannot be used until the user retries.
    Refused {
        /// Why the connection was refused.
        reason: String,
    },
}

impl From<&Connection> for ConnectionView {
    fn from(connection: &Connection) -> Self {
        match connection {
            Connection::Connecting {
                attempt,
                after_loss,
            } => Self::Connecting {
                attempt: *attempt,
                after_loss: *after_loss,
            },
            Connection::Connected { daemon_version } => Self::Connected {
                daemon_version: daemon_version.clone(),
            },
            Connection::Waiting {
                attempt,
                retry_in,
                after_loss,
                reason,
            } => Self::Waiting {
                attempt: *attempt,
                retry_in_secs: retry_in.as_secs(),
                after_loss: *after_loss,
                reason: reason.clone(),
            },
            Connection::Refused { reason, .. } => Self::Refused {
                reason: reason.clone(),
            },
        }
    }
}

/// Whether the daemon runs on paper or live accounts, as it reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ModeView {
    /// The daemon reports paper accounts.
    Paper,
    /// The daemon reports live accounts.
    Live,
    /// The daemon reports no mode.
    NotReported,
}

/// The daemon's mode.
///
/// Health carries no global live or paper switch yet, so this is
/// [`ModeView::NotReported`] for every input. It becomes a read of the
/// daemon's report when health carries the switch.
///
/// # Arguments
///
/// * `_health` - the latest [`HealthView`], if any has arrived.
#[must_use]
pub fn mode(_health: Option<&HealthView>) -> ModeView {
    ModeView::NotReported
}

/// One provider's health as the page receives it.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderView {
    /// The provider's name.
    pub provider: String,
    /// The provider's state, as health serialises it.
    pub state: ProviderState,
    /// The provider's own words about its state, if any.
    pub detail: Option<String>,
}

/// One brokerage notice as the page receives it.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NoticeView {
    /// The provider that sent the message.
    pub provider: String,
    /// The message, exactly as received.
    pub message: String,
    /// The source time as nanoseconds in a decimal string.
    pub at: String,
}

/// The saved views as the page receives them.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ViewsView {
    /// The names of all views in file order.
    pub names: Vec<String>,
    /// The name of the active view.
    pub active: String,
    /// How the active view shows the board.
    pub arrangement: Arrangement,
}

/// An instrument and the kinds of data the daemon does not serve for it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnservedView {
    /// The instrument's row key.
    pub key: String,
    /// The kinds, in [`KindView`] order.
    pub kinds: Vec<KindView>,
}

/// A kind of data the board shows, as the page names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum KindView {
    /// Trades.
    Trade,
    /// Quotes.
    Quote,
    /// The day's bar.
    Day,
}

impl From<KindView> for DataKind {
    fn from(kind: KindView) -> Self {
        match kind {
            KindView::Trade => Self::Trade,
            KindView::Quote => Self::Quote,
            KindView::Day => Self::DayBar,
        }
    }
}

/// Everything the page shows besides the rows.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusView {
    /// The connection to the daemon.
    pub connection: ConnectionView,
    /// The daemon's mode.
    pub mode: ModeView,
    /// The providers in the order health lists them.
    pub providers: Vec<ProviderView>,
    /// The brokerage notices, oldest first.
    pub notices: Vec<NoticeView>,
    /// The views and the active arrangement.
    pub views: ViewsView,
    /// The data the daemon does not serve.
    pub unserved: Vec<UnservedView>,
    /// Why the views file could not be used, if it could not.
    pub views_error: Option<String>,
    /// Why the last save of the views failed, until a save succeeds.
    pub save_error: Option<String>,
    /// The words of the last refused action, if any.
    pub action_error: Option<String>,
}

/// The kinds the daemon refused to serve, one entry per instrument.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Unserved {
    entries: BTreeMap<String, BTreeSet<KindView>>,
}

impl Unserved {
    /// Records that `kind` is not served for `instrument`.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument the kind is not served for.
    /// * `kind` - the [`KindView`] the daemon refused.
    pub fn mark(&mut self, instrument: &Instrument, kind: KindView) {
        self.entries
            .entry(row_key(instrument))
            .or_default()
            .insert(kind);
    }

    /// Forgets everything recorded for `instrument`.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument to forget.
    pub fn forget(&mut self, instrument: &Instrument) {
        self.entries.remove(&row_key(instrument));
    }

    /// Forgets everything.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// The entries sorted by key, each with its kinds in display order.
    #[must_use]
    pub fn view(&self) -> Vec<UnservedView> {
        self.entries
            .iter()
            .map(|(key, kinds)| UnservedView {
                key: key.clone(),
                kinds: kinds.iter().copied().collect(),
            })
            .collect()
    }
}

/// What [`status_view`] reads.
#[derive(Debug, Clone, Copy)]
pub struct StatusInputs<'a> {
    /// The connection to the daemon.
    pub connection: &'a Connection,
    /// The latest health, if any has arrived.
    pub health: Option<&'a HealthView>,
    /// The board's brokerage notices.
    pub notices: &'a [BrokerageNotice],
    /// The saved views.
    pub session: &'a Session,
    /// The data the daemon does not serve.
    pub unserved: &'a Unserved,
    /// Why the views file could not be used, if it could not.
    pub views_error: Option<&'a str>,
    /// Why the last save of the views failed, if it did.
    pub save_error: Option<&'a str>,
    /// The words of the last refused action, if any.
    pub action_error: Option<&'a str>,
}

/// Builds the status the page receives from its inputs.
///
/// # Arguments
///
/// * `inputs` - the [`StatusInputs`] the status restates.
#[must_use]
pub fn status_view(inputs: &StatusInputs<'_>) -> StatusView {
    StatusView {
        connection: inputs.connection.into(),
        mode: mode(inputs.health),
        providers: inputs
            .health
            .map(|h| {
                h.providers
                    .iter()
                    .map(|p| ProviderView {
                        provider: p.provider.as_str().to_owned(),
                        state: p.state,
                        detail: p.detail.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        notices: inputs
            .notices
            .iter()
            .map(|n| NoticeView {
                provider: n.provider.clone(),
                message: n.message.clone(),
                at: n.at.0.to_string(),
            })
            .collect(),
        views: ViewsView {
            names: inputs.session.names(),
            active: inputs.session.active().name.clone(),
            arrangement: inputs.session.arrangement(),
        },
        unserved: inputs.unserved.view(),
        views_error: inputs.views_error.map(str::to_owned),
        save_error: inputs.save_error.map(str::to_owned),
        action_error: inputs.action_error.map(str::to_owned),
    }
}
