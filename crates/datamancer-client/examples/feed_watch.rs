//! Watch one pair through a [`Feed`] over the same-host iceoryx2 transport,
//! against a running `datamancerd`.
//!
//! Opens a feed that attaches to an **already-running** daemon's control
//! socket (it starts none), wants one `(instrument, kind)` and prints one
//! line for each thing the feed tells: the link's state, the daemon's answer
//! for the pair, a provider's state, the pair's state, a gap, and once a
//! second how many data events arrived. Stop the daemon and start it again
//! while this runs to see the feed tell the pair down for the link, connect
//! again, bring the pair back up with no second subscribe and tell the gap
//! between the data of the two links.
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
//! endpoint) and `--backfill-minutes <n>`, which asks for the pair's history
//! from `n` minutes before the start. It runs until it is interrupted or the
//! feed fails for good.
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
//! - `gap` is a loss in the pair's data. One with `span unknown` that
//!   follows the pair's first state after a later `up N` is usually the
//!   feed's own: the pair had data before, and the subscription the feed
//!   opened for it on link `N` starts after a stretch nobody measured. The
//!   feed tells one too for a subscription it opens on the same link after
//!   an `Ended`. It is printed before the first data of that
//!   subscription, and after the pair's first state on it unless data
//!   arrived before the daemon's answer did. One the daemon sends for a loss
//!   on its side prints the same way, with its span when the daemon knows
//!   it.
//! - `data` lines count the data events of the last second and give the
//!   `source_ts` of the first and the last, in nanoseconds. With
//!   `--backfill-minutes`, the first `data` line after a later `up N` starts
//!   1 ns after the last `source_ts` printed before it, or later.
//! - `provider` lines print each provider's state when its health changes.
//! - Each client this makes is named `feed-watch-<pid>-<attempt>`, so a link
//!   made while the daemon still holds the last one's session is not refused
//!   as its duplicate.

use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use datamancer_client::Attach;
use datamancer_client::feed::{Feed, FeedEvent, FeedPolicy, Held, LinkState};
use datamancer_client::iceoryx2::{Iceoryx2Client, Iceoryx2Config};
use datamancer_client::spec::SubscriptionSpec;
use datamancer_core::{ControlKind, EventKind, Instrument, MarketEvent, Timestamp};
use futures::StreamExt as _;

const USAGE: &str =
    "usage: feed_watch <provider:symbol> <kind> [--socket <path>] [--backfill-minutes <n>]";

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
    let mut spec = SubscriptionSpec::new(args.instrument, args.kind);
    if let Some(from) = args.backfill_from {
        spec = spec.with_backfill_from(from);
    }
    drop(feed.subscribe(spec));

    let mut data = Data::default();
    let mut second = tokio::time::interval(Duration::from_secs(1));
    second.tick().await;
    loop {
        let at = |line: String| println!("{:8.3}s  {line}", started.elapsed().as_secs_f64());
        tokio::select! {
            _ = second.tick() => {
                if let Some(line) = data.take_line() {
                    at(line);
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
                    ControlKind::Gap { subscription, span } => {
                        let span = span.map_or_else(
                            || "span unknown".to_owned(),
                            |span| format!("{} to {}", span.from_source_ts.0, span.to_source_ts.0),
                        );
                        at(format!(
                            "gap       {} {}: {span}",
                            subscription.instrument, subscription.kind
                        ));
                    }
                    ControlKind::SessionClosing => at("control   SessionClosing".to_owned()),
                },
                Some(FeedEvent::Market(event)) => data.count(&event),
            }
        }
    }
    feed.close().await;
    Ok(())
}

/// The data events of one second.
#[derive(Default)]
struct Data {
    events: u64,
    /// The `source_ts` of the first and of the last.
    span: Option<(Timestamp, Timestamp)>,
}

impl Data {
    fn count(&mut self, event: &MarketEvent) {
        let source_ts = match event {
            MarketEvent::Trade(trade) => trade.source_ts,
            MarketEvent::Quote(quote) => quote.source_ts,
            MarketEvent::Bar(bar) => bar.source_ts,
            _ => return,
        };
        self.events += 1;
        let first = self.span.map_or(source_ts, |(first, _)| first);
        self.span = Some((first, source_ts));
    }

    /// The second's line, `None` when it had no data; the count starts over.
    fn take_line(&mut self) -> Option<String> {
        let (first, last) = self.span.take()?;
        let events = std::mem::take(&mut self.events);
        Some(format!(
            "data      {events} events in the last second, source_ts {} to {}",
            first.0, last.0
        ))
    }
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
    /// Where the history asked for starts, `None` for live data alone.
    backfill_from: Option<Timestamp>,
}

impl Args {
    fn parse() -> Result<Self, Box<dyn std::error::Error>> {
        let mut positional = Vec::new();
        let mut socket = None;
        let mut backfill_from = None;
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            if arg == "--socket" {
                let path = args.next().ok_or(USAGE)?;
                socket = Some(PathBuf::from(path));
            } else if arg == "--backfill-minutes" {
                let minutes: u64 = args.next().ok_or(USAGE)?.parse().map_err(|_| USAGE)?;
                backfill_from = Some(minutes_ago(minutes)?);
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
            backfill_from,
        })
    }
}

/// The time `minutes` before now.
fn minutes_ago(minutes: u64) -> Result<Timestamp, Box<dyn std::error::Error>> {
    let from = SystemTime::now()
        .checked_sub(Duration::from_secs(minutes.saturating_mul(60)))
        .ok_or(USAGE)?
        .duration_since(UNIX_EPOCH)?;
    Ok(Timestamp(i64::try_from(from.as_nanos())?))
}
