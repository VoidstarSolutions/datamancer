//! View and symbol-set bookkeeping.

mod common;

use std::time::Duration;

use common::{crypto, equity};
use datamancer_board::{
    Board, BrokerageFilter, ColumnSpec, Filter, FilterOp, SortKey, View, ViewFile, wire_row,
};
use datamancer_core::{Instrument, Timestamp};
use datamancer_desktop_core::session::{
    Arrangement, DEFAULT_COLUMNS, DEFAULT_VIEW, Session, SessionError,
};

fn view(name: &str, symbols: Vec<Instrument>) -> View {
    View {
        name: name.into(),
        columns: vec![ColumnSpec {
            id: "symbol".into(),
            visible: true,
            width: None,
        }],
        sort: vec![],
        filters: vec![],
        brokerages: BrokerageFilter::All,
        symbols,
    }
}

fn two_views() -> Session {
    Session::open(ViewFile {
        active: Some("A".into()),
        views: vec![
            view("A", vec![equity("AAPL"), equity("MSFT")]),
            view("B", vec![equity("MSFT"), crypto("BTC/USD")]),
        ],
    })
}

#[test]
fn an_empty_file_opens_main() {
    let s = Session::open(ViewFile {
        active: None,
        views: vec![],
    });
    assert_eq!(s.names(), ["Main"]);
    assert_eq!(DEFAULT_VIEW, "Main");
    assert!(s.active().symbols.is_empty());
    let shown: Vec<&str> = s
        .active()
        .columns
        .iter()
        .filter(|c| c.visible)
        .map(|c| c.id.as_str())
        .collect();
    let expected: Vec<&str> = DEFAULT_COLUMNS
        .iter()
        .filter(|(_, visible)| *visible)
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(shown, expected);
    assert_eq!(s.active().columns.len(), DEFAULT_COLUMNS.len());
    assert_eq!(s.active().brokerages, BrokerageFilter::All);
    assert!(s.active().sort.is_empty() && s.active().filters.is_empty());
}

#[test]
fn the_saved_active_view_is_restored() {
    let mut f = two_views().file();
    f.active = Some("B".into());
    assert_eq!(Session::open(f).active().name, "B");
}

#[test]
fn an_active_name_that_names_nothing_falls_back_to_the_first() {
    let mut f = two_views().file();
    f.active = Some("Gone".into());
    let s = Session::open(f);
    assert_eq!(s.active().name, "A");
    assert_eq!(s.file().active.as_deref(), Some("A"));
}

#[test]
fn adding_twice_is_refused_and_removing_works() {
    let mut s = two_views();
    assert_eq!(
        s.add_symbol(equity("NVDA")).unwrap().subscribe,
        [equity("NVDA")]
    );
    assert_eq!(
        s.add_symbol(equity("NVDA")).unwrap_err().to_string(),
        "NVDA on alpaca is already on this view"
    );
    assert_eq!(s.active().symbols.len(), 3);
    assert_eq!(
        s.remove_symbol(&equity("NVDA")).unsubscribe,
        [equity("NVDA")]
    );
    assert!(s.remove_symbol(&equity("NVDA")).unsubscribe.is_empty());
    assert_eq!(s.active().symbols, [equity("AAPL"), equity("MSFT")]);
}

#[test]
fn switching_returns_what_to_subscribe() {
    let mut s = two_views();
    let change = s.switch("B").unwrap();
    assert_eq!(change.subscribe, [crypto("BTC/USD")]);
    assert_eq!(change.unsubscribe, [equity("AAPL")]);
    assert_eq!(s.active().name, "B");
    assert_eq!(
        s.switch("C").unwrap_err(),
        SessionError::NoSuchView("C".into())
    );
    assert_eq!(s.active().name, "B");
}

#[test]
fn create_copies_the_active_view() {
    let mut s = two_views();
    let change = s.create(" Morning ").unwrap();
    assert!(change.subscribe.is_empty() && change.unsubscribe.is_empty());
    assert_eq!(s.active().name, "Morning");
    assert_eq!(s.active().symbols, [equity("AAPL"), equity("MSFT")]);
    assert_eq!(s.names(), ["A", "B", "Morning"]);
    assert_eq!(
        s.create("Morning").unwrap_err(),
        SessionError::NameTaken("Morning".into())
    );
    assert_eq!(s.create("  ").unwrap_err(), SessionError::EmptyName);
}

#[test]
fn rename_rules() {
    let mut s = two_views();
    assert_eq!(
        s.rename("A", "B").unwrap_err(),
        SessionError::NameTaken("B".into())
    );
    assert_eq!(
        s.rename("Z", "Y").unwrap_err(),
        SessionError::NoSuchView("Z".into())
    );
    assert_eq!(s.rename("A", " ").unwrap_err(), SessionError::EmptyName);
    s.rename("A", "Alpha").unwrap();
    assert_eq!(s.active().name, "Alpha");
    assert_eq!(s.file().active.as_deref(), Some("Alpha"));
    assert_eq!(s.names(), ["Alpha", "B"]);
}

#[test]
fn delete_rules() {
    let mut only = Session::open(ViewFile {
        active: None,
        views: vec![],
    });
    assert_eq!(only.delete("Main").unwrap_err(), SessionError::LastView);

    let mut s = two_views();
    assert_eq!(
        s.delete("Z").unwrap_err(),
        SessionError::NoSuchView("Z".into())
    );
    let other = s.delete("B").unwrap();
    assert!(other.subscribe.is_empty() && other.unsubscribe.is_empty());
    assert_eq!(s.names(), ["A"]);

    let mut s = two_views();
    let change = s.delete("A").unwrap();
    assert_eq!(s.active().name, "B");
    assert_eq!(change.subscribe, [crypto("BTC/USD")]);
    assert_eq!(change.unsubscribe, [equity("AAPL")]);
    assert_eq!(s.names(), ["B"]);
}

#[test]
fn deleting_a_view_before_the_active_one_keeps_the_active_view() {
    let mut s = two_views();
    s.switch("B").unwrap();
    let change = s.delete("A").unwrap();
    assert!(change.subscribe.is_empty() && change.unsubscribe.is_empty());
    assert_eq!(s.active().name, "B");
}

#[test]
fn arrangement_round_trips() {
    let mut s = two_views();
    let a = Arrangement {
        columns: vec![ColumnSpec {
            id: "last".into(),
            visible: false,
            width: Some(90),
        }],
        sort: vec![SortKey {
            column: "last".into(),
            descending: true,
        }],
        filters: vec![Filter {
            column: "symbol".into(),
            op: FilterOp::Contains,
            value: "A".into(),
        }],
        brokerages: BrokerageFilter::Only(vec!["alpaca".into()]),
    };
    s.set_arrangement(a.clone());
    assert_eq!(s.arrangement(), a);
    assert_eq!(s.active().symbols, [equity("AAPL"), equity("MSFT")]);
}

#[test]
fn an_arrangement_is_camel_case_on_the_wire() {
    let a = Arrangement {
        columns: vec![],
        sort: vec![],
        filters: vec![],
        brokerages: BrokerageFilter::All,
    };
    let json = serde_json::to_value(&a).unwrap();
    assert_eq!(
        json,
        serde_json::json!({"columns": [], "sort": [], "filters": [], "brokerages": "all"})
    );
    assert_eq!(serde_json::from_value::<Arrangement>(json).unwrap(), a);
}

#[test]
fn default_columns_name_wire_row_fields() {
    let mut board = Board::new(Duration::from_secs(30));
    assert!(board.add(equity("AAPL")));
    let rows = board.snapshot(Timestamp(0));
    let row = serde_json::to_value(wire_row(&rows[0])).expect("serialise the row");
    let fields = row.as_object().expect("the row is an object");
    let missing: Vec<&str> = DEFAULT_COLUMNS
        .iter()
        .map(|(id, _)| *id)
        .filter(|id| !["fresh", "data"].contains(id) && !fields.contains_key(*id))
        .collect();
    assert!(missing.is_empty(), "not wire row fields: {missing:?}");
}

#[test]
fn renaming_a_view_to_its_own_name_changes_nothing_with_a_twin_in_the_file() {
    let mut s = Session::open(ViewFile {
        active: Some("A".into()),
        views: vec![view("A", vec![equity("AAPL")]), view("A", vec![])],
    });
    assert_eq!(s.rename("A", "A"), Ok(()));
}

#[test]
fn a_symbol_listed_twice_in_the_file_is_kept_once() {
    let s = Session::open(ViewFile {
        active: None,
        views: vec![view(
            "A",
            vec![equity("AAPL"), equity("MSFT"), equity("AAPL")],
        )],
    });
    assert_eq!(s.active().symbols, vec![equity("AAPL"), equity("MSFT")]);
}

#[test]
fn renaming_a_view_with_a_padded_name_to_its_own_name_changes_nothing() {
    let mut s = Session::open(ViewFile {
        active: None,
        views: vec![view(" A", vec![]), view("A", vec![])],
    });
    assert_eq!(s.rename(" A", " A"), Ok(()));
    assert_eq!(s.names(), [" A", "A"]);
}
