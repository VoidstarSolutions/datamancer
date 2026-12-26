//! Real-time crypto ticker.
//!
//! Subscribes to Trade + Quote streams for a few major crypto pairs via the
//! Alpaca crypto streaming feed and prints a compact, in-place table showing
//! last trade, best bid/ask, and the current spread.
//!
//! Run with:
//!
//! ```text
//! cargo run --example crypto_ticker
//! ```
//!
//! Requires `ALPACA_PAPER_API_KEY_ID` / `ALPACA_PAPER_API_SECRET_KEY` (paper)
//! or `ALPACA_LIVE_API_KEY_ID` / `ALPACA_LIVE_API_SECRET_KEY` (live) in the
//! environment. Defaults to paper.
//!
//! Press Ctrl-C to exit.

use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use datamancer::{
    ControlKind, Datamancer, EventKind, Instrument, LiveScope, MarketEvent, PersistenceOptions,
    Price, ProviderId, Session, Timestamp,
    providers::{
        AlpacaCryptoProvider, AlpacaCryptoProviderConfig, AlpacaCryptoSettings, AlpacaCryptoVenue,
        SettingsSource,
    },
};
use futures::StreamExt;
use oxidized_alpaca::AccountType;
use tokio::sync::Mutex;

/// Pairs we subscribe to. Symbols use Alpaca's `BASE/QUOTE` format.
const SYMBOLS: &[&str] = &["BTC/USD", "ETH/USD", "SOL/USD", "DOGE/USD"];

#[derive(Default, Clone, Copy)]
struct Ticker {
    last_trade: Option<Price>,
    last_trade_ts: Option<Timestamp>,
    bid: Option<Price>,
    ask: Option<Price>,
    quote_ts: Option<Timestamp>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .init();
    }
    // Build datamancer with the Alpaca crypto provider.
    let provider = Arc::new(AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig {
        settings: SettingsSource::Static(AlpacaCryptoSettings {
            account_type: AccountType::Paper,
            venue: AlpacaCryptoVenue::Us,
        }),
        ..Default::default()
    }));
    let dm = Datamancer::builder().provider_arc(provider).build()?;

    // Open one session per (instrument, kind) pair. Two kinds × N symbols.
    // Each session is single-owner; we pin them in a Vec so they stay alive
    // for the lifetime of the program.
    let mut sessions: Vec<Session> = Vec::with_capacity(SYMBOLS.len() * 2);
    let state: Arc<Mutex<HashMap<String, Ticker>>> = Arc::new(Mutex::new(HashMap::new()));

    for sym in SYMBOLS {
        for kind in [EventKind::Trade, EventKind::Quote] {
            let session = dm
                .session(
                    Instrument::from_static(ProviderId::from_static("alpaca-crypto"), sym),
                    kind,
                    LiveScope::live(),
                    PersistenceOptions::none(),
                )
                .await?;
            let mut stream = session.take_events().await?;
            sessions.push(session);

            let state = state.clone();
            let symbol = (*sym).to_string();
            tokio::spawn(async move {
                while let Some(ev) = stream.next().await {
                    match ev {
                        MarketEvent::Trade(t) => {
                            let mut map = state.lock().await;
                            let entry = map.entry(symbol.clone()).or_default();
                            entry.last_trade = Some(t.price);
                            entry.last_trade_ts = Some(t.source_ts);
                        }
                        MarketEvent::Quote(q) => {
                            let mut map = state.lock().await;
                            let entry = map.entry(symbol.clone()).or_default();
                            entry.bid = Some(q.bid);
                            entry.ask = Some(q.ask);
                            entry.quote_ts = Some(q.source_ts);
                        }
                        MarketEvent::Control(c) => {
                            // Surface subscription state changes to stderr so the
                            // table itself stays clean; useful when debugging with
                            // `RUST_LOG=…` since the table redraws over stdout. A
                            // provider's errors are its health's notices.
                            if let ControlKind::Stream {
                                subscription,
                                state,
                            } = &c.kind
                            {
                                eprintln!(
                                    "{} {:?}: {state:?}",
                                    subscription.instrument.symbol(),
                                    subscription.kind
                                );
                            }
                        }
                        _ => {}
                    }
                }
            });
        }
    }

    // Hide the cursor while we redraw. Restore it on Ctrl-C.
    print!("\x1b[?25l");
    let render_state = state.clone();
    let render = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(250));
        // Reserve N rows + header so we're not flicker-clearing the whole
        // screen each tick.
        for _ in 0..(SYMBOLS.len() + 2) {
            println!();
        }
        loop {
            interval.tick().await;
            let snapshot: HashMap<String, Ticker> = render_state.lock().await.clone();
            render_table(&snapshot);
            let _ = std::io::stdout().flush();
        }
    });

    tokio::signal::ctrl_c().await?;
    render.abort();
    // Restore cursor and drop down past the table.
    print!("\x1b[?25h");
    println!();
    Ok(())
}

fn render_table(state: &HashMap<String, Ticker>) {
    // Move cursor up by (rows + header + blank) to the top of our reserved
    // region, then redraw. `\x1b[<n>A` moves up; each line ends with
    // `\x1b[K` to clear to end-of-line so a shrunken value doesn't leave
    // stale chars behind.
    let rows = SYMBOLS.len() + 2;
    print!("\x1b[{rows}A");
    println!(
        "{:<10} {:>14} {:>14} {:>14} {:>10} {:>12}\x1b[K",
        "Symbol", "Last", "Bid", "Ask", "Spread", "Updated"
    );
    println!("{}\x1b[K", "-".repeat(78));
    for sym in SYMBOLS {
        let t = state.get(*sym).copied().unwrap_or_default();
        let show = |p: Option<Price>| p.map_or_else(|| "-".into(), fmt_price);
        let last = show(t.last_trade);
        let bid = show(t.bid);
        let ask = show(t.ask);
        let spread = match (t.bid, t.ask) {
            (Some(b), Some(a)) => fmt_price(a - b),
            _ => "-".into(),
        };
        let updated = latest_ts(&t).map_or_else(|| "-".into(), format_local_time);
        println!("{sym:<10} {last:>14} {bid:>14} {ask:>14} {spread:>10} {updated:>12}\x1b[K");
    }
}

fn fmt_price(p: Price) -> String {
    // Through `Price`'s exact `Display`, with thousands separators and at
    // least 2-4 fractional digits depending on magnitude (the precision is a
    // minimum: digits the price holds are never cut). Crypto prices span
    // ~$0.01 (memecoins) to ~$100k (BTC).
    const ONE: u64 = 1_000_000_000; // raw units in 1.0
    let magnitude = p.raw().unsigned_abs();
    let frac = if magnitude >= 100 * ONE {
        2
    } else if magnitude >= ONE {
        3
    } else {
        4
    };
    let formatted = format!("{p:.frac$}");
    let (int_part, frac_part) = match formatted.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (formatted.as_str(), None),
    };
    let with_commas = insert_thousands(int_part);
    match frac_part {
        Some(f) => format!("{with_commas}.{f}"),
        None => with_commas,
    }
}

fn insert_thousands(s: &str) -> String {
    let (sign, digits) = match s.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", s),
    };
    let bytes = digits.as_bytes();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 + sign.len());
    out.push_str(sign);
    let first_group = bytes.len() % 3;
    if first_group > 0 {
        out.push_str(std::str::from_utf8(&bytes[..first_group]).unwrap());
        if bytes.len() > first_group {
            out.push(',');
        }
    }
    for (i, chunk) in bytes[first_group..].chunks(3).enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(std::str::from_utf8(chunk).unwrap());
    }
    out
}

fn latest_ts(t: &Ticker) -> Option<Timestamp> {
    match (t.last_trade_ts, t.quote_ts) {
        (Some(a), Some(b)) => Some(if a.0 > b.0 { a } else { b }),
        (Some(a), None) | (None, Some(a)) => Some(a),
        _ => None,
    }
}

fn format_local_time(ts: Timestamp) -> String {
    match jiff::Timestamp::from_nanosecond(i128::from(ts.0)) {
        Ok(t) => t
            .to_zoned_datetime(jiff::tz::TimeZone::system())
            .strftime("%H:%M:%S")
            .to_string(),
        Err(_) => "-".into(),
    }
}
