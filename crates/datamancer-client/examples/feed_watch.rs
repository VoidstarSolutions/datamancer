//! Watch one pair through a [`Feed`] over the same-host iceoryx2 transport,
//! against a running `datamancerd`.
//!
//! Opens a feed that attaches to an **already-running** daemon's control
//! socket (it starts none), wants one `(instrument, kind)` and prints one
//! line for each thing the feed tells: the link's state, the daemon's answer
//! for the pair, a provider's state, the pair's state, and once a second how
//! many data events arrived. Stop the daemon and start it again while this
//! runs to see the feed tell the pair down for the link, connect again and
//! bring the pair back up with no second subscribe.
//!
//! Requires the `feed` and `iceoryx2` features:
//!
//! ```text
//! # terminal 1 — the daemon
//! cargo run -p datamancerd -- --config datamancerd.toml
//!
//! # terminal 2 — this watch
//! cargo run -p datamancer-client --features feed,iceoryx2 --example feed_watch -- \
//!     alpaca-crypto:BTC/USD trade --socket /path/to/control.sock
//! ```
//!
//! Arguments: the instrument as `provider:symbol`, the event kind (`trade`,
//! `quote`, `bar1s`, `bar1m`, `bar5m`, `bar15m`, `bar1h`, `bar1d`), and
//! optionally `--socket <path>` (default: the platform's well-known control
//! endpoint). It runs until it is interrupted or the feed fails for good.
//!
//! Reading the output:
//!
//! - `link` lines follow the feed's [`LinkState`]. `up 2` is the feed's
//!   second link: a pair's `seq` starts over on it.
//! - `answer` is the daemon's answer for the pair's spec: `opened` with what
//!   the subscribe opened, `held already` when the daemon's session held the
//!   pair when asked, or `not subscribed` with the refusal. The same answer
//!   on a later link is not printed again.
//! - `pair` is the one state the pair reads: `Down { cause: Link }` while no
//!   link is up or the link is unresponsive, `Down { cause: Refused }` until
//!   the daemon accepts the pair on the link, then what the daemon sends.
//! - `provider` lines print each provider's state when its health changes.
//! - Each client this makes is named `feed-watch-<pid>-<attempt>`, so a link
//!   made while the daemon still holds the last one's session is not refused
//!   as its duplicate.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use datamancer_client::Attach;
use datamancer_client::feed::{Feed, FeedEvent, FeedPolicy, Held, LinkState};
use datamancer_client::iceoryx2::{Iceoryx2Client, Iceoryx2Config};
use datamancer_client::spec::SubscriptionSpec;
use datamancer_core::{ControlKind, EventKind, Instrument, MarketEvent};
use futures::StreamExt as _;

const USAGE: &str = "usage: feed_watch <provider:symbol> <kind> [--socket <path>]";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse()?;
    let started = Instant::now();
    let socket = args.socket.clone();
    let connect = Attach::<Iceoryx2Client>::with(move |attempt| {
        let name = format!("feed-watch-{}-{attempt}", std::process::id());
        Iceoryx2Config::new(socket.clone(), name)
    });
    let (feed, mut events) = Feed::open(connect, FeedPolicy::default());
    println!(
        "watching {} {} on {}",
        args.instrument,
        args.kind,
        args.socket.display()
    );
    // The answer is told as an event too, so the value returned is dropped.
    drop(feed.subscribe(SubscriptionSpec::new(args.instrument, args.kind)));

    let mut data = 0_u64;
    let mut second = tokio::time::interval(Duration::from_secs(1));
    second.tick().await;
    loop {
        let at = |line: String| println!("{:8.3}s  {line}", started.elapsed().as_secs_f64());
        tokio::select! {
            _ = second.tick() => {
                if data > 0 {
                    at(format!("data      {data} events in the last second"));
                    data = 0;
                }
            }
            event = events.next() => match event {
                None => break,
                Some(FeedEvent::Link(state)) => {
                    at(format!("link      {}", link_line(&state)));
                    if matches!(state, LinkState::Failed { .. }) {
                        break;
                    }
                }
                Some(FeedEvent::Subscription { pair, answer }) => {
                    let pair = format!("{} {}", pair.instrument, pair.kind);
                    match answer {
                        Ok(Held::Opened(opened)) => {
                            at(format!("answer    {pair}: opened, {opened:?}"));
                        }
                        Ok(Held::Already) => at(format!("answer    {pair}: held already")),
                        Err(refusal) => {
                            at(format!("answer    {pair}: not subscribed, {refusal}"));
                        }
                    }
                }
                Some(FeedEvent::Provider(health)) => {
                    at(format!("provider  {}: {:?}", health.provider, health.state));
                }
                Some(FeedEvent::Market(MarketEvent::Control(control))) => match control.kind {
                    ControlKind::Stream { subscription, state } => at(format!(
                        "pair      {} {}: {state:?}",
                        subscription.instrument, subscription.kind
                    )),
                    other => at(format!("control   {other:?}")),
                },
                Some(FeedEvent::Market(_)) => data += 1,
            }
        }
    }
    feed.close().await;
    Ok(())
}

/// One line for a link state.
fn link_line(state: &LinkState) -> String {
    match state {
        LinkState::Connecting { attempt } => format!("connecting, try {attempt}"),
        LinkState::Up {
            epoch,
            daemon_version,
            responsive: true,
        } => format!("up {epoch}, daemon {daemon_version}"),
        LinkState::Up { epoch, .. } => format!("up {epoch}, unresponsive"),
        LinkState::Waiting {
            attempt,
            retry_in,
            cause,
        } => format!("try {attempt} failed, next in {retry_in:?}: {cause}"),
        LinkState::Failed { cause } => format!("failed for good: {cause}"),
    }
}

/// What to watch, and where.
struct Args {
    instrument: Instrument,
    kind: EventKind,
    socket: PathBuf,
}

impl Args {
    fn parse() -> Result<Self, Box<dyn std::error::Error>> {
        let mut positional = Vec::new();
        let mut socket = None;
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            if arg == "--socket" {
                let path = args.next().ok_or(USAGE)?;
                socket = Some(PathBuf::from(path));
            } else {
                positional.push(arg);
            }
        }
        let [instrument, kind] = positional.as_slice() else {
            return Err(USAGE.into());
        };
        let socket = socket
            .or_else(datamancer_client::default_control_socket)
            .ok_or("no default control socket on this platform: pass --socket")?;
        Ok(Self {
            instrument: instrument
                .parse()
                .map_err(|e| format!("{instrument}: {e}\n{USAGE}"))?,
            kind: kind.parse().map_err(|e| format!("{kind}: {e}\n{USAGE}"))?,
            socket,
        })
    }
}
