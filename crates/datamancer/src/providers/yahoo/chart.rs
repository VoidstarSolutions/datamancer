//! Decoding of one Yahoo chart answer (`/v8/finance/chart/{symbol}`).

use std::fmt;

use datamancer_core::{AssetClass, Price, Quantity, Timestamp};

pub(super) const NANOS_PER_SECOND: i64 = 1_000_000_000;
const NOT_FOUND_CODE: &str = "Not Found";

/// One symbol's chart: what Yahoo says about the instrument and its daily
/// bars, oldest first.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Chart {
    /// `None` when Yahoo's instrument type is not one datamancer serves.
    pub class: Option<AssetClass>,
    /// Yahoo's own name for the instrument's type, such as `EQUITY` or
    /// `MUTUALFUND`.
    pub instrument_type: String,
    /// Yahoo's time of its latest regular-market price.
    pub market_time: Timestamp,
    /// Start and end of the current regular trading session.
    pub regular_session: (Timestamp, Timestamp),
    /// Every row that is a bar, whether or not Yahoo has split it from the
    /// day before; [`Chart::live_bars`] gives the ones live polling and
    /// history send.
    pub bars: Vec<DailyBar>,
    /// The last day's start, when the day before it is an all-null row: the
    /// one row [`hold_back`] may leave out of the live bars.
    pub unsplit: Option<Timestamp>,
}

impl Chart {
    /// The bars live polling, [`Provider::latest`](datamancer_core::Provider::latest)
    /// and stock and ETF history send at `now`: [`Chart::bars`] less the last
    /// row while [`hold_back`] says Yahoo may not yet have split it from the
    /// day before.
    pub(crate) fn live_bars(&self, now: Timestamp) -> Vec<DailyBar> {
        let mut bars = self.bars.clone();
        if let Some(unsplit) = self.unsplit {
            hold_back(&mut bars, unsplit, self.market_time, now);
        }
        bars
    }
}

/// How long after a day begins Yahoo may still show the day before under it.
/// Seven minutes were seen; past this the last row is taken as its own day's.
const UNSPLIT_WINDOW_SECS: i64 = 30 * 60;

/// Leave out of `bars` the bar that starts at `unsplit`, the last day's row
/// in an answer whose day before it is all null, while that row is not yet
/// a bar of its own day.
///
/// For a while after a day begins, Yahoo leaves the day before as a row
/// of nulls and shows that day's values under the new one. Until it has
/// split the two, the last row is neither day's bar. So the last row is
/// left out when the day before it is all null and the later of Yahoo's
/// market time and `now` is less than [`UNSPLIT_WINDOW_SECS`] past the
/// last row's start, or still before it: a row that starts after Yahoo's
/// latest price holds none of its own day's. Later than that, or in an
/// answer for a past range, a null row is a day Yahoo has no values for.
/// `now` counts because Yahoo's market time stands still while nothing
/// trades; a clock that runs fast therefore shortens the wait by as much
/// as it is ahead. A range that begins at the new day holds no day before
/// it to tell by, and its row stands as Yahoo gives it. Which rows are the
/// last day's and the day before's is [`unsplit_candidate`]'s to say.
///
/// History goes by this rule too. Whether a crypto history request fails
/// as unsettled is the clock's alone to say, see [`unsettled_days`].
fn hold_back(bars: &mut Vec<DailyBar>, unsplit: Timestamp, market_time: Timestamp, now: Timestamp) {
    let latest = market_time.max(now);
    let window = UNSPLIT_WINDOW_SECS * NANOS_PER_SECOND;
    if latest.0.saturating_sub(unsplit.0) < window {
        bars.retain(|bar| bar.start != unsplit);
    }
}

pub(super) const SECS_PER_DAY: i64 = 86_400;

/// The two days of a crypto symbol's daily history not yet settled at
/// Yahoo, by their starts.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Unsettled {
    /// The start of the day just finished.
    pub finished: Timestamp,
    /// The start of the new day, 00:00 UTC.
    pub new_day: Timestamp,
    /// Whole seconds, rounded up, until the days are settled.
    pub secs_left: i64,
}

/// The days not yet settled at `now`, if any: inside the first
/// [`UNSPLIT_WINDOW_SECS`] of a UTC day, the day just finished and the new
/// day both, whatever rows Yahoo's answer holds. Yahoo may show the
/// finished day's values under the new day for that long, and an answer's
/// shape does not tell reliably whether it has split them, so the clock
/// decides. Crypto's days begin at 00:00 UTC; this is a crypto rule.
pub(crate) fn unsettled_days(now: Timestamp) -> Option<Unsettled> {
    let day = SECS_PER_DAY * NANOS_PER_SECOND;
    let window = UNSPLIT_WINDOW_SECS * NANOS_PER_SECOND;
    let into_day = now.0.rem_euclid(day);
    if window <= into_day {
        return None;
    }
    // Near the start of `Timestamp`'s range the day began before it: no
    // day there to call unsettled.
    let day_start = now.0.checked_sub(into_day)?;
    let left = window - into_day;
    Some(Unsettled {
        finished: Timestamp(day_start.saturating_sub(day)),
        new_day: Timestamp(day_start),
        secs_left: left.saturating_add(NANOS_PER_SECOND - 1) / NANOS_PER_SECOND,
    })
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
    /// Yahoo refused, in its own words.
    Refused { code: String, description: String },
    /// The body is not a chart answer.
    Malformed(String),
}

impl ChartError {
    /// Whether Yahoo refused in its own words, rather than sending a body
    /// that is not a chart answer.
    pub(crate) fn is_refusal(&self) -> bool {
        matches!(self, Self::Refused { .. })
    }

    /// Whether the refusal says Yahoo does not know the symbol.
    pub(crate) fn is_not_found(&self) -> bool {
        matches!(self, Self::Refused { code, .. } if code == NOT_FOUND_CODE)
    }
}

impl fmt::Display for ChartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused { code, description } => write!(f, "{code}: {description}"),
            Self::Malformed(why) => write!(f, "malformed chart answer: {why}"),
        }
    }
}

impl std::error::Error for ChartError {}

/// Decode one chart answer. A row becomes a bar only when its open, high,
/// low and close are all positive [`Price`]s, neither rounded to zero nor
/// saturated, and, but for crypto, its volume is a whole number of units that
/// fits a [`Quantity`]; any other row is skipped. Yahoo leaves a row's values
/// `null` when it has none for that day. A number the JSON reader cannot
/// hold, such as `1e400`, is not a row to skip: the whole answer is
/// [`ChartError::Malformed`]. The bars come in increasing `start`
/// order, whatever order Yahoo sent the rows in, one to a `start`: of rows
/// with the same timestamp the last one stands, and it alone is read, so a
/// day whose last row is skipped has no bar, whatever its earlier rows hold.
///
/// A crypto answer's bars carry [`Quantity::ZERO`] volume and its volumes
/// are never read: Yahoo reports crypto volume in US dollars, not coins, so
/// it is not what a bar's volume means.
///
/// The decoding reads no clock and leaves no bar out for the rollover: a
/// last row Yahoo may not yet have split from the day before is in `bars`
/// and named in [`Chart::unsplit`].
pub(crate) fn parse_chart(body: &[u8]) -> Result<Chart, ChartError> {
    let answer: wire::Answer =
        serde_json::from_slice(body).map_err(|e| ChartError::Malformed(e.to_string()))?;
    if let Some(wire::Refusal { code, description }) = answer.chart.error {
        return Err(ChartError::Refused { code, description });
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
    let days = one_to_a_start(&result.timestamp);
    let mut bars = Vec::with_capacity(days.len());
    for &i in &days {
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
            start: seconds(result.timestamp[i])?,
            open,
            high,
            low,
            close,
            volume,
        });
    }
    let market_time = seconds(meta.regular_market_time)?;
    // A start no `Timestamp` holds belongs to no bar, so holds none back.
    let unsplit = unsplit_candidate(&days, &result.timestamp, &quote)
        .and_then(|unsplit| seconds(unsplit).ok());
    Ok(Chart {
        class,
        instrument_type: meta.instrument_type,
        market_time,
        regular_session: (seconds(regular.start)?, seconds(regular.end)?),
        bars,
        unsplit,
    })
}

/// The start of the last day, when the day before it is an all-null row and
/// the last is not: the one row [`hold_back`] may leave out. `days` are the rows [`parse_chart`] reads,
/// [`one_to_a_start`]'s, so the day counted empty here is a day without a
/// bar there.
fn unsplit_candidate(days: &[usize], timestamps: &[i64], quote: &wire::Quote) -> Option<i64> {
    let [.., before, last] = days else {
        return None;
    };
    let null = |row: usize| {
        [&quote.open, &quote.high, &quote.low, &quote.close]
            .iter()
            .all(|column| column[row].is_none())
    };
    (null(*before) && !null(*last)).then_some(timestamps[*last])
}

/// The rows of an answer that stand for its days, as indices into
/// `timestamps`, in increasing order of timestamp and one to a timestamp: of
/// rows with the same timestamp, the last in the order sent stands.
fn one_to_a_start(timestamps: &[i64]) -> Vec<usize> {
    let mut rows: Vec<usize> = (0..timestamps.len()).collect();
    // The sort is stable, so rows with one timestamp stay in the order sent.
    rows.sort_by_key(|&row| timestamps[row]);
    rows.dedup_by(|later, earlier| {
        let same_start = timestamps[*later] == timestamps[*earlier];
        if same_start {
            std::mem::swap(later, earlier);
        }
        same_start
    });
    rows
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
        #[expect(
            dead_code,
            reason = "decoded so an answer that names no symbol is refused"
        )]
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
    use super::super::test_support::{AAPL, BTC, NOT_FOUND, ROLLOVER, SPY};
    use super::*;

    const NULL_ROW: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/null_row.json");
    const EMPTY_RANGE: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/empty_range.json");

    /// The fixture's single result, read independently of the decoder.
    fn raw_result(body: &[u8]) -> serde_json::Value {
        let mut v: serde_json::Value = serde_json::from_slice(body).unwrap();
        v["chart"]["result"][0].take()
    }

    /// Decodes `body` with its bars as live polling sends them at the Unix
    /// epoch, so that Yahoo's market time alone says how far the last row's
    /// day has begun.
    fn parse_chart(body: &[u8]) -> Result<Chart, ChartError> {
        asked_at(body, Timestamp(0))
    }

    /// Decodes `body` with its bars as live polling sends them at `now`.
    fn asked_at(body: &[u8], now: Timestamp) -> Result<Chart, ChartError> {
        super::parse_chart(body).map(|mut chart| {
            chart.bars = chart.live_bars(now);
            chart
        })
    }

    fn secs(v: &serde_json::Value) -> Timestamp {
        Timestamp(v.as_i64().unwrap() * NANOS_PER_SECOND)
    }

    #[test]
    fn parses_equity_meta() {
        let raw = raw_result(AAPL);
        let meta = &raw["meta"];
        let chart = parse_chart(AAPL).unwrap();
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
        assert_eq!(parse_chart(BTC).unwrap().class, Some(AssetClass::Crypto));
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
        let asked = |secs: i64| asked_at(ROLLOVER, seconds(secs).unwrap()).unwrap();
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
    /// skipped", and a skipped row's time is never read, after a null row
    /// as anywhere else: a last row with a zero close and a time too large
    /// for a `Timestamp` is skipped, and the answer still decodes.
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

    /// [`hold_back`]: "or still before it: a row that starts after Yahoo's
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
        let chart = asked_at(body.as_bytes(), seconds(last - 10).unwrap()).unwrap();
        assert_ne!(chart.bars.last().unwrap().start, seconds(last).unwrap());
    }

    /// [`one_to_a_start`]: "of rows with the same timestamp, the last in the
    /// order sent stands", whatever order the timestamps come in.
    #[test]
    fn of_two_rows_with_one_timestamp_the_last_sent_stands() {
        assert_eq!(one_to_a_start(&[20, 10, 10]), [2, 0]);
    }

    /// [`Unsettled::secs_left`] is whole seconds, rounded up: half a second
    /// into the day, all of the window's seconds are still to wait.
    #[test]
    fn the_seconds_left_of_the_unsettled_days_round_a_part_second_up() {
        let asked = Timestamp(SECS_PER_DAY * NANOS_PER_SECOND + NANOS_PER_SECOND / 2);
        let unsettled = unsettled_days(asked).map(|u| u.secs_left);
        assert_eq!(unsettled, Some(UNSPLIT_WINDOW_SECS));
    }

    /// A clock at either end of `Timestamp`'s range does not panic: near the
    /// start of the range the day's start would lie before it.
    #[test]
    fn the_unsettled_days_at_the_ends_of_the_clocks_range_do_not_panic() {
        assert_eq!(unsettled_days(Timestamp(i64::MIN)), None);
        let _ = unsettled_days(Timestamp(i64::MAX));
    }

    /// [`unsettled_days`]: inside the first half hour of a UTC day, the
    /// finished day and the new day; from the half hour on, none.
    #[test]
    fn the_unsettled_days_are_the_finished_and_the_new_day_for_the_first_half_hour() {
        let day = SECS_PER_DAY * NANOS_PER_SECOND;
        let at = |secs: i64| unsettled_days(Timestamp(5 * day + secs * NANOS_PER_SECOND));
        let unsettled = at(0).unwrap();
        assert_eq!(
            (unsettled.finished, unsettled.new_day),
            (Timestamp(4 * day), Timestamp(5 * day))
        );
        assert_eq!(at(UNSPLIT_WINDOW_SECS - 1).map(|u| u.secs_left), Some(1));
        assert_eq!(at(UNSPLIT_WINDOW_SECS), None);
        assert_eq!(at(-1), None, "the end of the day before is settled");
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
            ChartError::Refused {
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
        let raw = raw_result(BTC);
        let chart = parse_chart(BTC).unwrap();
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
        let full = parse_chart(BTC).unwrap().bars.len();
        for volume in ["null", "-1", "1.5"] {
            let body = with_first(BTC, "volume", volume);
            assert_eq!(
                parse_chart(body.as_bytes()).unwrap().bars.len(),
                full,
                "volume {volume}"
            );
        }
    }

    #[test]
    fn a_crypto_answer_with_a_missing_or_short_volume_column_keeps_its_bars() {
        let full = parse_chart(BTC).unwrap().bars.len();
        let with_quote = |edit: fn(&mut serde_json::Value)| {
            let mut json: serde_json::Value = serde_json::from_slice(BTC).unwrap();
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
    fn a_price_no_f64_holds_makes_the_answer_malformed() {
        let body = with_first(AAPL, "open", "1e400");
        assert!(matches!(
            parse_chart(body.as_bytes()),
            Err(ChartError::Malformed(_))
        ));
    }

    #[test]
    fn the_crypto_close_is_yahoos_price() {
        let raw = raw_result(BTC);
        let last_price = raw["meta"]["regularMarketPrice"].as_f64().unwrap();
        assert_eq!(
            parse_chart(BTC).unwrap().bars.last().unwrap().close,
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
        let chart = parse_chart(body.as_bytes()).unwrap();
        assert_eq!(chart.class, None);
        assert_eq!(chart.instrument_type, "MUTUALFUND");
    }

    /// `parse_chart`: "one to a `start`: of rows with the same timestamp the
    /// last one stands". The last day sent as a full row and then an empty
    /// one is, by that rule, an empty day: no bar.
    #[test]
    fn of_a_full_row_and_then_an_empty_row_with_one_timestamp_the_empty_one_stands() {
        let mut json: serde_json::Value = serde_json::from_slice(AAPL).unwrap();
        let result = &mut json["chart"]["result"][0];
        let stamps = result["timestamp"].as_array_mut().unwrap();
        let last = stamps.last().unwrap().clone();
        stamps.push(last.clone());
        for key in ["open", "high", "low", "close", "volume"] {
            result["indicators"]["quote"][0][key]
                .as_array_mut()
                .unwrap()
                .push(serde_json::Value::Null);
        }
        let chart = parse_chart(json.to_string().as_bytes()).unwrap();
        assert!(
            chart.bars.iter().all(|bar| bar.start != secs(&last)),
            "the earlier row with that timestamp stood: {:?}",
            chart.bars.last()
        );
    }

    /// The same rule inside the hold: the day before the last is a full row
    /// and then an empty one. The empty one stands for the hold, which
    /// leaves the last day out as unsplit, and for the bars alike, so the
    /// day counted as unsettled has no bar.
    #[test]
    fn a_day_before_counted_empty_for_the_hold_is_not_also_served_as_a_bar() {
        let mut json: serde_json::Value = serde_json::from_slice(ROLLOVER).unwrap();
        let result = &mut json["chart"]["result"][0];
        let stamps = result["timestamp"].as_array_mut().unwrap();
        let rows = stamps.len();
        let (before, last) = (stamps[rows - 2].clone(), stamps[rows - 1].clone());
        // Rows: .., before (full), before (empty), last (full).
        stamps.insert(rows - 2, before.clone());
        for key in ["open", "high", "low", "close", "volume"] {
            let column = result["indicators"]["quote"][0][key]
                .as_array_mut()
                .unwrap();
            let full = column[rows - 1].clone();
            column.insert(rows - 2, full);
        }
        let asked = Timestamp(secs(&last).0 + 300 * NANOS_PER_SECOND);
        let chart = asked_at(json.to_string().as_bytes(), asked).unwrap();
        assert!(
            chart.bars.iter().all(|bar| bar.start != secs(&last)),
            "the last day is not held back"
        );
        assert!(
            chart.bars.iter().all(|bar| bar.start != secs(&before)),
            "the day before is both empty (so the last day is held) and a bar: {:?}",
            chart.bars.last()
        );
    }
}
