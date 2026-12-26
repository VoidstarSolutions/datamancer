//! Helpers shared by the integration tests.

use datamancer::{LiveScope, Subscribed};

/// Whether `outcome` joined a session created with `session`, with that
/// backfill state. The seed state is not compared: it races the provider's
/// `latest`.
#[allow(dead_code, reason = "not every test file joins a session")]
pub fn joined_as(outcome: Subscribed, session: LiveScope, backfill_in_flight: bool) -> bool {
    matches!(outcome, Subscribed::Joined { backfill_in_flight: b, .. } if b == backfill_in_flight)
        && outcome.session_scope() == session
}

#[allow(
    dead_code,
    reason = "not every test file ends or holds up a live stream"
)]
pub mod endable;

#[allow(dead_code, reason = "not every test file reads bounded history")]
pub mod history;
