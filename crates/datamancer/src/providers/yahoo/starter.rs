//! The bundled starter catalog. Yahoo has no instrument list, so the catalog
//! serves a fixed list of well-known symbols; any other symbol can still be
//! subscribed, and Yahoo answers for it.

use datamancer_core::{AssetClass, InstrumentEntry};

use super::yahoo_instrument;

/// One `SYMBOL,class` row per line; blank lines and `#` lines are skipped.
const STARTER_SYMBOLS: &str = include_str!("starter_symbols.txt");

/// The rows of the starter list that are not blank or comments, each parsed
/// or, when it does not parse, the row itself.
fn rows() -> impl Iterator<Item = Result<(&'static str, AssetClass), &'static str>> {
    STARTER_SYMBOLS
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| parse_row(line).ok_or(line))
}

fn parse_row(line: &str) -> Option<(&str, AssetClass)> {
    let (symbol, class) = line.split_once(',')?;
    let class = match class.trim() {
        "equity" => AssetClass::Equity,
        "etf" => AssetClass::Etf,
        "crypto" => AssetClass::Crypto,
        _ => return None,
    };
    let symbol = symbol.trim();
    (!symbol.is_empty()).then_some((symbol, class))
}

/// The starter list as catalog entries under the `yahoo` provider. A row
/// that does not parse is left out; a test keeps every row parsing.
pub(super) fn starter_entries() -> Vec<InstrumentEntry> {
    rows()
        .filter_map(Result::ok)
        .map(|(symbol, class)| InstrumentEntry::bare(yahoo_instrument(class, symbol)))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn every_row_parses_and_no_symbol_repeats() {
        let mut seen = BTreeSet::new();
        for row in rows() {
            let (symbol, _) = row.unwrap_or_else(|line| panic!("row does not parse: {line:?}"));
            assert!(seen.insert(symbol), "{symbol} is listed twice");
        }
        assert!(seen.len() >= 200, "a few hundred rows, got {}", seen.len());
    }

    #[test]
    fn a_row_needs_a_symbol_and_a_known_class() {
        assert_eq!(parse_row("AAPL,equity"), Some(("AAPL", AssetClass::Equity)));
        assert_eq!(
            parse_row("BTC-USD,crypto"),
            Some(("BTC-USD", AssetClass::Crypto))
        );
        assert_eq!(parse_row("AAPL"), None);
        assert_eq!(parse_row(",etf"), None);
        assert_eq!(parse_row("ES,future"), None);
    }
}
