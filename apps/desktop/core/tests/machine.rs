//! Transitions of the daemon connection machine.

use std::time::Duration;

use datamancer_desktop_core::machine::{Connection, Effect, Event, Failure, Machine, backoff};

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn started() -> Machine {
    Machine::start().0
}

fn connected() -> Machine {
    let mut m = started();
    let effects = m.apply(Event::Ensured {
        daemon_version: "0.11.1".into(),
    });
    assert_eq!(effects, vec![Effect::Rebuild]);
    m
}

fn fail_retryable(m: &mut Machine) -> u32 {
    let effects = m.apply(Event::EnsureFailed(Failure::Retryable("not ready".into())));
    let [Effect::ArmRetry { attempt, .. }] = effects[..] else {
        panic!("expected one ArmRetry, got {effects:?}");
    };
    attempt
}

fn waiting(attempts: u32) -> Machine {
    let mut m = started();
    for _ in 1..attempts {
        let attempt = fail_retryable(&mut m);
        assert_eq!(m.apply(Event::RetryDue { attempt }), vec![Effect::Ensure]);
    }
    fail_retryable(&mut m);
    m
}

#[test]
fn start_ensures() {
    let (m, effects) = Machine::start();
    assert_eq!(effects, vec![Effect::Ensure]);
    assert_eq!(
        m.connection(),
        &Connection::Connecting {
            attempt: 1,
            after_loss: false
        }
    );
}

#[test]
fn ensured_connects_and_rebuilds() {
    let mut m = started();
    let effects = m.apply(Event::Ensured {
        daemon_version: "0.11.1".into(),
    });
    assert_eq!(effects, vec![Effect::Rebuild]);
    assert_eq!(
        m.connection(),
        &Connection::Connected {
            daemon_version: "0.11.1".into()
        }
    );
}

#[test]
fn a_retryable_failure_waits_with_backoff() {
    let mut m = started();
    let effects = m.apply(Event::EnsureFailed(Failure::Retryable("not ready".into())));
    assert_eq!(
        effects,
        vec![Effect::ArmRetry {
            attempt: 1,
            after: secs(1)
        }]
    );
    assert_eq!(
        m.connection(),
        &Connection::Waiting {
            attempt: 1,
            retry_in: secs(1),
            after_loss: false,
            reason: "not ready".into()
        }
    );
    assert_eq!(
        m.apply(Event::RetryDue { attempt: 1 }),
        vec![Effect::Ensure]
    );
    assert!(matches!(
        m.connection(),
        Connection::Connecting { attempt: 2, .. }
    ));
    let effects = m.apply(Event::EnsureFailed(Failure::Retryable("again".into())));
    assert_eq!(
        effects,
        vec![Effect::ArmRetry {
            attempt: 2,
            after: secs(2)
        }]
    );
}

#[test]
fn a_stale_retry_is_ignored() {
    let mut m = waiting(2);
    let before = m.connection().clone();
    assert!(matches!(before, Connection::Waiting { attempt: 2, .. }));
    assert_eq!(m.apply(Event::RetryDue { attempt: 1 }), vec![]);
    assert_eq!(m.connection(), &before);
}

#[test]
fn a_lost_stream_waits_the_first_backoff_then_reconnects_as_attempt_two() {
    let mut m = connected();
    assert_eq!(
        m.apply(Event::StreamEnded),
        vec![Effect::ArmRetry {
            attempt: 1,
            after: secs(1)
        }]
    );
    assert_eq!(
        m.connection(),
        &Connection::Waiting {
            attempt: 1,
            retry_in: secs(1),
            after_loss: true,
            reason: "The daemon stopped answering".into()
        }
    );
    assert_eq!(
        m.apply(Event::RetryDue { attempt: 1 }),
        vec![Effect::Ensure]
    );
    assert_eq!(
        m.connection(),
        &Connection::Connecting {
            attempt: 2,
            after_loss: true
        }
    );
    assert_eq!(
        fail_retryable(&mut m),
        2,
        "the next failure backs off as attempt 2"
    );
    assert!(matches!(
        m.connection(),
        Connection::Waiting {
            attempt: 2,
            after_loss: true,
            ..
        }
    ));
}

#[test]
fn a_fatal_failure_refuses_and_waits_for_retry_now() {
    let reason = "version skew: daemon 0.10.0, app 0.11.1";
    let mut m = started();
    assert_eq!(
        m.apply(Event::EnsureFailed(Failure::Fatal(reason.into()))),
        vec![]
    );
    let refused = Connection::Refused {
        reason: reason.into(),
        after_loss: false,
    };
    assert_eq!(m.connection(), &refused);
    assert_eq!(m.apply(Event::RetryDue { attempt: 1 }), vec![]);
    assert_eq!(m.connection(), &refused);
    assert_eq!(m.apply(Event::RetryNow), vec![Effect::Ensure]);
    assert_eq!(
        m.connection(),
        &Connection::Connecting {
            attempt: 1,
            after_loss: false
        }
    );
}

#[test]
fn retry_now_while_waiting_skips_the_timer() {
    let mut m = waiting(3);
    assert!(matches!(
        m.connection(),
        Connection::Waiting { attempt: 3, .. }
    ));
    assert_eq!(m.apply(Event::RetryNow), vec![Effect::Ensure]);
    assert!(matches!(
        m.connection(),
        Connection::Connecting { attempt: 4, .. }
    ));
    assert_eq!(m.apply(Event::RetryDue { attempt: 3 }), vec![]);
    assert!(matches!(
        m.connection(),
        Connection::Connecting { attempt: 4, .. }
    ));
}

#[test]
fn events_that_do_not_fit_change_nothing() {
    let mut connecting = started();
    let before = connecting.connection().clone();
    assert_eq!(connecting.apply(Event::StreamEnded), vec![]);
    assert_eq!(connecting.connection(), &before);

    let mut up = connected();
    let before = up.connection().clone();
    assert_eq!(up.apply(Event::RetryNow), vec![]);
    assert_eq!(up.connection(), &before);

    let mut refused = started();
    assert_eq!(
        refused.apply(Event::EnsureFailed(Failure::Fatal("no".into()))),
        vec![]
    );
    let before = refused.connection().clone();
    let effects = refused.apply(Event::Ensured {
        daemon_version: "0.11.1".into(),
    });
    assert_eq!(effects, vec![]);
    assert_eq!(refused.connection(), &before);
}

#[test]
fn backoff_values() {
    assert_eq!(backoff(1), secs(1));
    assert_eq!(backoff(2), secs(2));
    assert_eq!(backoff(4), secs(8));
    assert_eq!(backoff(5), secs(16));
    assert_eq!(backoff(6), secs(30));
    assert_eq!(backoff(u32::MAX), secs(30));
}

#[test]
fn a_retry_after_a_refusal_keeps_that_a_stream_was_lost() {
    let mut m = connected();
    let _ = m.apply(Event::StreamEnded);
    let _ = m.apply(Event::RetryDue { attempt: 1 });
    let _ = m.apply(Event::EnsureFailed(Failure::Fatal("no".into())));
    assert_eq!(m.apply(Event::RetryNow), vec![Effect::Ensure]);
    assert_eq!(
        m.connection(),
        &Connection::Connecting {
            attempt: 1,
            after_loss: true
        }
    );
}
