//! Decoding of one Yahoo chart answer (`/v8/finance/chart/{symbol}`).

use std::fmt;

use datamancer_core::{AssetClass, Price, Quantity, Timestamp};

pub(super) const NANOS_PER_SECOND: i64 = 1_000_000_000;
const NOT_FOUND_CODE: &str = "Not Found";

/// One symbol's chart: what Yahoo says about the instrument and its daily
/// bars, oldest first.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Chart {
    pub symbol: String,
    /// `None` when Yahoo's instrument type is not one datamancer serves.
    pub class: Option<AssetClass>,
    /// Yahoo's time of its latest regular-market price.
    pub market_time: Timestamp,
    /// Start and end of the current regular trading session.
    pub regular_session: (Timestamp, Timestamp),
    pub bars: Vec<DailyBar>,
}

/// One daily bar, `start` being the session start Yahoo stamps it with.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DailyBar {
    pub start: Timestamp,
    pub open: Price,
    pub high: Price,
    pub low: Price,
    pub close: Price,
    pub volume: Quantity,
}

/// Why a chart answer gave no chart.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ChartError {
    /// Yahoo does not know the symbol, in its own words.
    NotFound { code: String, description: String },
    /// Yahoo refused for any other reason, in its own words.
    Refused { code: String, description: String },
    /// The body is not a chart answer.
    Malformed(String),
}

impl ChartError {
    /// Whether Yahoo refused in its own words, rather than sending a body
    /// that is not a chart answer.
    pub(crate) fn is_refusal(&self) -> bool {
        matches!(self, Self::NotFound { .. } | Self::Refused { .. })
    }
}

impl fmt::Display for ChartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound { code, description } | Self::Refused { code, description } => {
                write!(f, "{code}: {description}")
            }
            Self::Malformed(why) => write!(f, "malformed chart answer: {why}"),
        }
    }
}

impl std::error::Error for ChartError {}

/// Decode one chart answer. A row becomes a bar only when its open, high,
/// low and close are all positive [`Price`]s, neither rounded to zero nor
/// saturated, and, but for crypto, its volume is a whole number of units that
/// fits a [`Quantity`]; any other row is skipped. Yahoo leaves a row's values
/// `null` when it has none for that day. The bars come in increasing `start`
/// order, whatever order Yahoo sent the rows in.
///
/// A crypto answer's bars carry [`Quantity::ZERO`] volume and its volumes
/// are never read: Yahoo reports crypto volume in US dollars, not coins, so
/// it is not what a bar's volume means.
///
/// `now` is the time of asking; it bounds how long a last row Yahoo has not
/// yet split from the day before is left out.
pub(crate) fn parse_chart(body: &[u8], now: Timestamp) -> Result<Chart, ChartError> {
    let answer: wire::Answer =
        serde_json::from_slice(body).map_err(|e| ChartError::Malformed(e.to_string()))?;
    if let Some(wire::Refusal { code, description }) = answer.chart.error {
        return Err(if code == NOT_FOUND_CODE {
            ChartError::NotFound { code, description }
        } else {
            ChartError::Refused { code, description }
        });
    }
    let Some(result) = answer.chart.result.and_then(|r| r.into_iter().next()) else {
        return Err(ChartError::Malformed("no result and no error".to_string()));
    };
    let meta = result.meta;
    let class = asset_class(&meta.instrument_type);
    let regular = meta.current_trading_period.regular;
    let quote = result
        .indicators
        .quote
        .into_iter()
        .next()
        .ok_or_else(|| ChartError::Malformed("no quote indicator".to_string()))?;
    let rows = result.timestamp.len();
    let crypto = class == Some(AssetClass::Crypto);
    if [
        quote.open.len(),
        quote.high.len(),
        quote.low.len(),
        quote.close.len(),
    ]
    .iter()
    .any(|&len| len != rows)
        || (!crypto && quote.volume.len() != rows)
    {
        return Err(ChartError::Malformed(
            "quote arrays differ in length from the timestamps".to_string(),
        ));
    }
    let mut bars = Vec::with_capacity(rows);
    for (i, &start) in result.timestamp.iter().enumerate() {
        let (Some(open), Some(high), Some(low), Some(close)) =
            (quote.open[i], quote.high[i], quote.low[i], quote.close[i])
        else {
            continue;
        };
        let [open, high, low, close] = [open, high, low, close].map(price);
        if ![open, high, low, close]
            .iter()
            .all(|price| 0 < price.raw() && price.raw() < i64::MAX)
        {
            continue;
        }
        let volume = if crypto {
            Quantity::ZERO
        } else {
            let Some(volume) = quote.volume[i].as_ref().and_then(quantity) else {
                continue;
            };
            volume
        };
        bars.push(DailyBar {
            start: seconds(start)?,
            open,
            high,
            low,
            close,
            volume,
        });
    }
    bars.sort_by_key(|bar| bar.start);
    let latest = meta.regular_market_time.max(now.0 / NANOS_PER_SECOND);
    if let Some(unsplit) = unsplit_day(&result.timestamp, &quote, latest) {
        bars.retain(|bar| bar.start.0 / NANOS_PER_SECOND != unsplit);
    }
    Ok(Chart {
        symbol: meta.symbol,
        class,
        market_time: seconds(meta.regular_market_time)?,
        regular_session: (seconds(regular.start)?, seconds(regular.end)?),
        bars,
    })
}

/// How long after a day begins Yahoo may still show the day before under it.
/// Seven minutes were seen; past this the last row is taken as its own day's.
const UNSPLIT_WINDOW_SECS: i64 = 30 * 60;

/// The start of the last row when it is not yet a bar of its own day.
///
/// For a while after a day begins, Yahoo leaves the day before as a row of
/// nulls and shows that day's values under the new one. Until it has split
/// the two, the last row is neither day's bar. So the last row is left out
/// when the row before it is all null and `latest`, the later of Yahoo's
/// market time and the time of asking, is less than [`UNSPLIT_WINDOW_SECS`]
/// past the last row's start, or still before it: a row that starts after
/// Yahoo's latest price holds none of its own day's. Later than that, or in
/// an answer for a past range, a null row is a day Yahoo has no values for.
/// The time of asking counts because Yahoo's market time stands still while
/// nothing trades.
fn unsplit_day(timestamps: &[i64], quote: &wire::Quote, latest: i64) -> Option<i64> {
    let mut rows: Vec<usize> = (0..timestamps.len()).collect();
    rows.sort_by_key(|&row| timestamps[row]);
    let [.., before, last] = rows.as_slice() else {
        return None;
    };
    let null = |row: usize| {
        [&quote.open, &quote.high, &quote.low, &quote.close]
            .iter()
            .all(|column| column[row].is_none())
    };
    let begun = latest.checked_sub(timestamps[*last])?;
    (begun < UNSPLIT_WINDOW_SECS && null(*before) && !null(*last)).then_some(timestamps[*last])
}

/// The asset class of a Yahoo `instrumentType`, for the classes datamancer
/// serves from Yahoo.
fn asset_class(instrument_type: &str) -> Option<AssetClass> {
    match instrument_type {
        "EQUITY" => Some(AssetClass::Equity),
        "ETF" => Some(AssetClass::Etf),
        "CRYPTOCURRENCY" => Some(AssetClass::Crypto),
        _ => None,
    }
}

/// A Yahoo time (whole seconds since the epoch) as a [`Timestamp`].
fn seconds(secs: i64) -> Result<Timestamp, ChartError> {
    secs.checked_mul(NANOS_PER_SECOND)
        .map(Timestamp)
        .ok_or_else(|| ChartError::Malformed(format!("time {secs} out of range")))
}

/// A Yahoo volume as a [`Quantity`]: `None` unless it is a whole,
/// non-negative number of units that fits, so nothing is rounded or
/// saturated.
fn quantity(units: &serde_json::Number) -> Option<Quantity> {
    const TWO_TO_THE_64: f64 = 18_446_744_073_709_551_616.0;
    let whole = units.as_u64().or_else(|| {
        let value = units.as_f64()?;
        if value.fract() != 0.0 || !(0.0..TWO_TO_THE_64).contains(&value) {
            return None;
        }
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "the value is whole and within u64's range"
        )]
        Some(value as u64)
    })?;
    whole.checked_mul(Quantity::SCALE).map(Quantity)
}

/// A Yahoo bar price as a [`Price`].
///
/// Yahoo serves bar prices as single-precision floats widened to double, so
/// `345.32` arrives as `345.32000732421875`. When a value is exactly such a
/// widened `f32`, the shortest decimal that names that `f32` is the price Yahoo
/// meant; any other value is taken as it stands.
fn price(value: f64) -> Price {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "narrowing is checked: the value is used only when it widens back unchanged"
    )]
    let narrow = value as f32;
    if f64::from(narrow).to_bits() == value.to_bits()
        && let Ok(decimal) = narrow.to_string().parse::<f64>()
    {
        return Price::from_f64_round(decimal);
    }
    Price::from_f64_round(value)
}

/// The parts of Yahoo's chart answer the decoder reads.
mod wire {
    use serde::Deserialize;

    #[derive(Deserialize)]
    pub(super) struct Answer {
        pub chart: Body,
    }

    #[derive(Deserialize)]
    pub(super) struct Body {
        pub result: Option<Vec<ChartResult>>,
        pub error: Option<Refusal>,
    }

    #[derive(Deserialize)]
    pub(super) struct Refusal {
        pub code: String,
        pub description: String,
    }

    #[derive(Deserialize)]
    pub(super) struct ChartResult {
        pub meta: Meta,
        #[serde(default)]
        pub timestamp: Vec<i64>,
        pub indicators: Indicators,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub(super) struct Meta {
        pub symbol: String,
        pub instrument_type: String,
        pub regular_market_time: i64,
        pub current_trading_period: TradingPeriods,
    }

    #[derive(Deserialize)]
    pub(super) struct TradingPeriods {
        pub regular: Period,
    }

    #[derive(Deserialize)]
    pub(super) struct Period {
        pub start: i64,
        pub end: i64,
    }

    #[derive(Deserialize)]
    pub(super) struct Indicators {
        pub quote: Vec<Quote>,
    }

    #[derive(Deserialize)]
    pub(super) struct Quote {
        #[serde(default)]
        pub open: Vec<Option<f64>>,
        #[serde(default)]
        pub high: Vec<Option<f64>>,
        #[serde(default)]
        pub low: Vec<Option<f64>>,
        #[serde(default)]
        pub close: Vec<Option<f64>>,
        #[serde(default)]
        pub volume: Vec<Option<serde_json::Number>>,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const AAPL: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/aapl_5d.json");
    const SPY: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/spy_5d.json");
    const BTC_USD: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/btc_usd_5d.json");
    const NOT_FOUND: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/not_found.json");
    const NULL_ROW: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/null_row.json");
    const EMPTY_RANGE: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/empty_range.json");
    const ROLLOVER: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/btc_usd_rollover.json");

    /// The fixture's single result, read independently of the decoder.
    fn raw_result(body: &[u8]) -> serde_json::Value {
        let mut v: serde_json::Value = serde_json::from_slice(body).unwrap();
        v["chart"]["result"][0].take()
    }

    /// Decodes `body` as asked at the Unix epoch, so that Yahoo's market
    /// time alone says how far the last row's day has begun.
    fn parse_chart(body: &[u8]) -> Result<Chart, ChartError> {
        super::parse_chart(body, Timestamp(0))
    }

    fn secs(v: &serde_json::Value) -> Timestamp {
        Timestamp(v.as_i64().unwrap() * NANOS_PER_SECOND)
    }

    #[test]
    fn parses_equity_meta() {
        let raw = raw_result(AAPL);
        let meta = &raw["meta"];
        let chart = parse_chart(AAPL).unwrap();
        assert_eq!(chart.symbol, "AAPL");
        assert_eq!(chart.class, Some(AssetClass::Equity));
        assert_eq!(chart.market_time, secs(&meta["regularMarketTime"]));
        let regular = &meta["currentTradingPeriod"]["regular"];
        assert_eq!(
            chart.regular_session,
            (secs(&regular["start"]), secs(&regular["end"]))
        );
    }

    #[test]
    fn parses_etf_and_crypto_classes() {
        assert_eq!(parse_chart(SPY).unwrap().class, Some(AssetClass::Etf));
        assert_eq!(
            parse_chart(BTC_USD).unwrap().class,
            Some(AssetClass::Crypto)
        );
    }

    #[test]
    fn bars_are_in_timestamp_order_with_all_rows() {
        let raw = raw_result(AAPL);
        let chart = parse_chart(AAPL).unwrap();
        assert_eq!(chart.bars.len(), raw["timestamp"].as_array().unwrap().len());
        assert!(chart.bars.windows(2).all(|w| w[0].start < w[1].start));
        let last_price = raw["meta"]["regularMarketPrice"].as_f64().unwrap();
        assert_eq!(
            chart.bars.last().unwrap().close,
            Price::from_f64_round(last_price)
        );
    }

    #[test]
    fn a_widened_single_precision_price_reads_as_its_decimal() {
        assert_eq!(price(f64::from(345.32_f32)), Price::from_f64_round(345.32));
        // Not an exact f32: taken as it stands.
        assert_eq!(price(0.123_456_789), Price::from_raw(123_456_789));
    }

    /// Yahoo answers a range holding no trading day with a result that has
    /// no `timestamp` and empty `quote` and `adjclose` objects, not an error.
    #[test]
    fn a_range_with_no_trading_day_decodes_to_no_bars() {
        let raw = raw_result(EMPTY_RANGE);
        assert!(raw.get("timestamp").is_none());
        let chart = parse_chart(EMPTY_RANGE).unwrap();
        assert_eq!(chart.symbol, "AAPL");
        assert!(chart.bars.is_empty());
    }

    /// A real answer from five minutes after 00:00 UTC: the finished day's
    /// row is all null and the new day's row holds the finished day's open,
    /// high and low. That last row is not a bar of the new day yet.
    #[test]
    fn a_last_row_after_a_null_day_is_held_back() {
        let raw = raw_result(ROLLOVER);
        let stamps = raw["timestamp"].as_array().unwrap();
        let quote = &raw["indicators"]["quote"][0];
        assert!(quote["open"][stamps.len() - 2].is_null());
        assert!(!quote["open"][stamps.len() - 1].is_null());
        let chart = parse_chart(ROLLOVER).unwrap();
        assert_eq!(chart.bars.len(), stamps.len() - 2);
        assert_eq!(
            chart.bars.last().unwrap().start,
            secs(&stamps[stamps.len() - 3])
        );
    }

    /// Yahoo's market time stands still while nothing trades, so the time
    /// of asking ends the hold as well: half an hour into the last row's
    /// day, the row is its own bar whatever the market time says.
    #[test]
    fn a_last_row_after_a_null_day_is_kept_when_asked_after_its_first_half_hour() {
        let stamps = raw_result(ROLLOVER)["timestamp"].take();
        let last = stamps.as_array().unwrap().last().unwrap().as_i64().unwrap();
        let asked = |secs: i64| super::parse_chart(ROLLOVER, seconds(secs).unwrap()).unwrap();
        assert_ne!(
            asked(last + UNSPLIT_WINDOW_SECS - 1)
                .bars
                .last()
                .unwrap()
                .start,
            seconds(last).unwrap()
        );
        assert_eq!(
            asked(last + UNSPLIT_WINDOW_SECS).bars.last().unwrap().start,
            seconds(last).unwrap()
        );
    }

    /// Past the first half hour of the last row's day, a null row before it
    /// is a day Yahoo has no values for, and the last row is its own bar.
    #[test]
    fn a_last_row_after_a_null_day_is_kept_once_its_day_is_well_begun() {
        let mut json: serde_json::Value = serde_json::from_slice(ROLLOVER).unwrap();
        let result = &mut json["chart"]["result"][0];
        let stamps = result["timestamp"].as_array().unwrap();
        let last = stamps.last().unwrap().as_i64().unwrap();
        result["meta"]["regularMarketTime"] = (last + UNSPLIT_WINDOW_SECS).into();
        let chart = parse_chart(json.to_string().as_bytes()).unwrap();
        assert_eq!(chart.bars.last().unwrap().start, seconds(last).unwrap());
    }

    /// `parse_chart`: a row whose price is not a positive `Price` "is
    /// skipped", and a skipped row's time is never read. A last row with a
    /// zero close and a time too large for a `Timestamp` was skipped before;
    /// after a null row it now fails the whole answer.
    #[test]
    fn a_skipped_last_row_with_an_unrepresentable_time_does_not_fail_the_answer() {
        let mut json: serde_json::Value = serde_json::from_slice(ROLLOVER).unwrap();
        let result = &mut json["chart"]["result"][0];
        let rows = result["timestamp"].as_array().unwrap().len();
        result["timestamp"][rows - 1] = i64::MAX.into();
        result["indicators"]["quote"][0]["close"][rows - 1] = 0.into();
        let chart = parse_chart(json.to_string().as_bytes());
        assert_eq!(chart.map(|chart| chart.bars.len()), Ok(rows - 2));
    }

    /// `unsplit_day`: "or still before it: a row that starts after Yahoo's
    /// latest price holds none of its own day's". Neither Yahoo's market time
    /// nor the time of asking has reached the last row's start here.
    #[test]
    fn a_last_row_after_a_null_day_is_held_back_while_its_day_has_not_begun() {
        let mut json: serde_json::Value = serde_json::from_slice(ROLLOVER).unwrap();
        let result = &mut json["chart"]["result"][0];
        let stamps = result["timestamp"].as_array().unwrap();
        let last = stamps.last().unwrap().as_i64().unwrap();
        result["meta"]["regularMarketTime"] = (last - 20).into();
        let body = json.to_string();
        let chart = super::parse_chart(body.as_bytes(), seconds(last - 10).unwrap()).unwrap();
        assert_ne!(chart.bars.last().unwrap().start, seconds(last).unwrap());
    }

    #[test]
    fn a_null_row_is_skipped() {
        let nulled = secs(&raw_result(NULL_ROW)["timestamp"][2]);
        let full = parse_chart(AAPL).unwrap();
        let chart = parse_chart(NULL_ROW).unwrap();
        assert_eq!(chart.bars.len(), full.bars.len() - 1);
        assert!(chart.bars.iter().all(|b| b.start != nulled));
    }

    #[test]
    fn yahoo_error_keeps_its_own_words() {
        let err = parse_chart(NOT_FOUND).unwrap_err();
        assert_eq!(
            err,
            ChartError::NotFound {
                code: "Not Found".to_string(),
                description: "No data found, symbol may be delisted".to_string(),
            }
        );
        assert_eq!(
            err.to_string(),
            "Not Found: No data found, symbol may be delisted"
        );
    }

    #[test]
    fn an_html_body_is_malformed() {
        assert!(matches!(
            parse_chart(b"<html>Too Many Requests</html>"),
            Err(ChartError::Malformed(_))
        ));
    }

    #[test]
    fn crypto_bars_carry_no_volume() {
        let raw = raw_result(BTC_USD);
        let chart = parse_chart(BTC_USD).unwrap();
        assert_eq!(chart.bars.len(), raw["timestamp"].as_array().unwrap().len());
        assert!(chart.bars.iter().all(|b| b.volume == Quantity::ZERO));
    }

    #[test]
    fn equity_volume_is_kept_in_whole_units() {
        let raw = raw_result(AAPL);
        let first = raw["indicators"]["quote"][0]["volume"][0].as_u64().unwrap();
        let chart = parse_chart(AAPL).unwrap();
        assert_eq!(chart.bars[0].volume, Quantity(first * Quantity::SCALE));
    }

    /// `body` with the first value of its `key` array set to `value`.
    fn with_first(body: &[u8], key: &str, value: &str) -> String {
        let text = std::str::from_utf8(body).unwrap();
        let open = format!(r#""{key}":["#);
        let start = text.find(&open).unwrap() + open.len();
        let len = text[start..].find(',').unwrap();
        format!("{}{value}{}", &text[..start], &text[start + len..])
    }

    /// Whether `body` decodes with its first row skipped and the rest kept.
    fn first_row_skipped(body: &str, full: &[u8]) -> bool {
        let first = secs(&raw_result(full)["timestamp"][0]);
        let full = parse_chart(full).unwrap();
        let chart = parse_chart(body.as_bytes()).unwrap();
        chart.bars.len() == full.bars.len() - 1 && chart.bars.iter().all(|b| b.start != first)
    }

    #[test]
    fn a_half_built_row_is_skipped() {
        for key in ["open", "high", "low", "close", "volume"] {
            let body = with_first(AAPL, key, "null");
            assert!(first_row_skipped(&body, AAPL), "null {key}");
        }
    }

    #[test]
    fn a_volume_that_is_not_a_whole_quantity_skips_its_row() {
        let too_large = u64::MAX / Quantity::SCALE + 1;
        for volume in [
            too_large.to_string(),
            "-1".to_string(),
            "1.5".to_string(),
            "1e300".to_string(),
        ] {
            let body = with_first(AAPL, "volume", &volume);
            assert!(first_row_skipped(&body, AAPL), "volume {volume}");
        }
        // The largest volume that fits still decodes, and so does a whole
        // number written as a float.
        for (volume, units) in [
            ((too_large - 1).to_string(), too_large - 1),
            ("1.0e7".to_string(), 10_000_000),
        ] {
            let body = with_first(AAPL, "volume", &volume);
            assert_eq!(
                parse_chart(body.as_bytes()).unwrap().bars[0].volume,
                Quantity(units * Quantity::SCALE),
                "volume {volume}"
            );
        }
    }

    #[test]
    fn crypto_never_reads_the_volume() {
        let full = parse_chart(BTC_USD).unwrap().bars.len();
        for volume in ["null", "-1", "1.5"] {
            let body = with_first(BTC_USD, "volume", volume);
            assert_eq!(
                parse_chart(body.as_bytes()).unwrap().bars.len(),
                full,
                "volume {volume}"
            );
        }
    }

    #[test]
    fn a_crypto_answer_with_a_missing_or_short_volume_column_keeps_its_bars() {
        let full = parse_chart(BTC_USD).unwrap().bars.len();
        let with_quote = |edit: fn(&mut serde_json::Value)| {
            let mut json: serde_json::Value = serde_json::from_slice(BTC_USD).unwrap();
            edit(&mut json["chart"]["result"][0]["indicators"]["quote"][0]);
            json.to_string()
        };
        for (what, body) in [
            (
                "missing",
                with_quote(|quote| {
                    quote.as_object_mut().unwrap().remove("volume");
                }),
            ),
            (
                "short",
                with_quote(|quote| {
                    quote["volume"].as_array_mut().unwrap().pop();
                }),
            ),
        ] {
            let chart = parse_chart(body.as_bytes());
            assert_eq!(chart.map(|chart| chart.bars.len()), Ok(full), "{what}");
        }
    }

    #[test]
    fn a_price_that_is_not_positive_skips_its_row() {
        for key in ["open", "high", "low", "close"] {
            for value in ["0", "0.0", "-1.5"] {
                let body = with_first(AAPL, key, value);
                assert!(first_row_skipped(&body, AAPL), "{key} {value}");
            }
        }
    }

    #[test]
    fn a_price_too_small_for_price_skips_its_row() {
        for key in ["open", "high", "low", "close"] {
            let body = with_first(AAPL, key, "1.0e-10");
            assert!(first_row_skipped(&body, AAPL), "{key}");
        }
    }

    #[test]
    fn a_price_too_large_for_price_skips_its_row() {
        for key in ["open", "high", "low", "close"] {
            let body = with_first(AAPL, key, "2.5e10");
            assert!(first_row_skipped(&body, AAPL), "{key}");
        }
    }

    #[test]
    fn the_crypto_close_is_yahoos_price() {
        let raw = raw_result(BTC_USD);
        let last_price = raw["meta"]["regularMarketPrice"].as_f64().unwrap();
        assert_eq!(
            parse_chart(BTC_USD).unwrap().bars.last().unwrap().close,
            Price::from_f64_round(last_price)
        );
    }

    #[test]
    fn an_unknown_instrument_type_has_no_class() {
        let body = std::str::from_utf8(AAPL).unwrap().replace(
            r#""instrumentType":"EQUITY""#,
            r#""instrumentType":"MUTUALFUND""#,
        );
        assert_ne!(body.as_bytes(), AAPL, "fixture carries the instrument type");
        assert_eq!(parse_chart(body.as_bytes()).unwrap().class, None);
    }
}
