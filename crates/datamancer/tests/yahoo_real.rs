//! Real-Yahoo smoke test. Marked `#[ignore]` so it doesn't run in CI; invoke
//! explicitly with
//! `cargo test -p datamancer --features provider-yahoo --test yahoo_real -- --ignored`.
//!
//! Yahoo's chart endpoint is keyless, so no credentials are needed. The test
//! checks the floor the demo provider promises: a latest daily bar and a
//! prior close for an equity, an ETF and a crypto pair, history bars at
//! distinct, increasing source times, and a volume on the equity and ETF bars
//! but none on the crypto ones.

#![cfg(feature = "provider-yahoo")]

use std::time::{SystemTime, UNIX_EPOCH};

use datamancer::providers::yahoo::PROVIDER_ID;
use datamancer::providers::{YahooProvider, YahooProviderConfig};
use datamancer::{
    Adjustment, AssetClass, BarInterval, EventKind, HistoryRequest, Instrument, MarketEvent,
    Provider, ProviderId, Quantity, Timestamp,
};

const DAILY: EventKind = EventKind::Bar(BarInterval::OneDay);

#[tokio::test]
#[ignore = "hits real Yahoo Finance"]
async fn yahoo_serves_the_floor() {
    let provider = YahooProvider::new(YahooProviderConfig::default());
    let now_nanos = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    let ten_days = 10 * 24 * 60 * 60 * 1_000_000_000_i64;

    for (class, symbol) in [
        (AssetClass::Equity, "AAPL"),
        (AssetClass::Etf, "SPY"),
        (AssetClass::Crypto, "BTC-USD"),
    ] {
        let instrument = Instrument::new(ProviderId::from_static(PROVIDER_ID), class, symbol);

        let latest = provider
            .latest(&instrument, DAILY)
            .await
            .unwrap_or_else(|e| panic!("{symbol}: latest failed: {e}"));
        match latest {
            Some(MarketEvent::Bar(bar)) => {
                eprintln!("{symbol}: latest daily bar {bar:?}");
                assert_eq!(bar.interval, BarInterval::OneDay);
                assert!(bar.close.0 > 0, "{symbol}: close must be positive");
                if class == AssetClass::Crypto {
                    assert_eq!(
                        bar.volume,
                        Quantity::ZERO,
                        "{symbol}: crypto carries no volume"
                    );
                } else {
                    assert!(
                        bar.volume > Quantity::ZERO,
                        "{symbol}: volume must be positive"
                    );
                }
            }
            other => panic!("{symbol}: expected a latest daily bar, got {other:?}"),
        }

        let request = HistoryRequest {
            instrument: instrument.clone(),
            kind: DAILY,
            from: Timestamp(now_nanos - ten_days),
            to: Timestamp(now_nanos),
            adjustment: Adjustment::Split,
        };
        let (sink, mut events) = tokio::sync::mpsc::channel(256);
        provider
            .fetch_history(request, sink)
            .await
            .unwrap_or_else(|e| panic!("{symbol}: fetch_history failed: {e}"));
        let mut starts = Vec::new();
        while let Some(ev) = events.recv().await {
            match ev {
                MarketEvent::Bar(bar) => {
                    assert_eq!(bar.instrument.symbol(), symbol);
                    assert!(bar.close.0 > 0, "{symbol}: history close must be positive");
                    if class == AssetClass::Crypto {
                        assert_eq!(
                            bar.volume,
                            Quantity::ZERO,
                            "{symbol}: crypto history carries no volume"
                        );
                    }
                    starts.push(bar.source_ts);
                }
                other => panic!("{symbol}: expected only bars, got {other:?}"),
            }
        }
        eprintln!("{symbol}: {} daily bars over ten days", starts.len());
        assert!(
            starts.len() >= 2,
            "{symbol}: need at least two bars for a prior close, got {}",
            starts.len()
        );
        assert!(
            starts.windows(2).all(|pair| pair[0] < pair[1]),
            "{symbol}: history bars must have distinct, increasing source times: {starts:?}"
        );
    }
}
