//! `Datamancer::instrument_catalog`: per-instrument kind derivation from
//! `list_instruments` + `supports`, with an optional provider filter.

use async_trait::async_trait;
use datamancer::Surface;
use datamancer::{
    AssetClass, BarInterval, DataNote, Datamancer, Error, EventKind, Instrument, InstrumentEntry,
    InstrumentInfo, InstrumentMetadata, LiveHandle, MarketEvent, Provider, ProviderId,
};
use datamancer_core::HistoryRequest;
use tokio::sync::mpsc;

/// Fake provider whose kind support varies **by instrument and by surface** —
/// guards the per-instrument catalog shape (a provider-wide kinds list would
/// collapse the first distinction, a single `kinds` field the second).
///
/// The two symbols model the two real asymmetries, in opposite directions:
/// `BTC/USD` streams ticks it cannot backfill, `IDX` backfills a finer bar than
/// it streams (which is what Alpaca equities actually do).
struct VaryingFake {
    id: &'static str,
}

#[async_trait]
impl Provider for VaryingFake {
    fn id(&self) -> ProviderId {
        ProviderId::from_static(self.id)
    }

    fn supports(&self, instrument: &Instrument, kind: EventKind, surface: Surface) -> bool {
        match (instrument.symbol(), surface) {
            // Full-service live symbol, but only its daily bar is backfillable.
            ("BTC/USD", Surface::Live) => matches!(
                kind,
                EventKind::Trade | EventKind::Quote | EventKind::Bar(BarInterval::OneDay)
            ),
            ("BTC/USD", Surface::History) => {
                matches!(kind, EventKind::Bar(BarInterval::OneDay))
            }
            // Bars-only symbol whose history reaches an interval it never streams.
            ("IDX", Surface::Live) => matches!(kind, EventKind::Bar(BarInterval::OneDay)),
            ("IDX", Surface::History) => matches!(
                kind,
                EventKind::Bar(BarInterval::OneMinute | BarInterval::OneDay)
            ),
            _ => false,
        }
    }

    async fn start_live(
        &self,
        _sink: mpsc::Sender<MarketEvent>,
    ) -> datamancer::Result<Box<dyn LiveHandle>> {
        Err(Error::Provider {
            provider: ProviderId::from_static(self.id),
            message: "not live-capable".to_string(),
        })
    }

    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<MarketEvent>,
    ) -> datamancer::Result<()> {
        Ok(())
    }

    async fn list_instruments(&self) -> datamancer::Result<Vec<(String, InstrumentMetadata)>> {
        let mut btc = InstrumentMetadata::default().with_asset_class(AssetClass::Crypto);
        if self.id == "fake" {
            let mut caps = datamancer::InstrumentCapabilities::default();
            caps.fractionable = Some(true);
            btc = btc.with_capabilities(caps);
        }
        Ok(vec![
            ("BTC/USD".to_string(), btc),
            ("IDX".to_string(), InstrumentMetadata::default()),
        ])
    }

    fn data_notes(&self) -> Vec<DataNote> {
        if self.id == "noted-twice" {
            let note = |text| {
                DataNote::new(
                    Some(AssetClass::Crypto),
                    EventKind::Trade,
                    Surface::Live,
                    text,
                )
            };
            return vec![note("first"), note("second")];
        }
        if self.id != "noted" {
            return Vec::new();
        }
        // A note on a kind the rows list (live trade) and on kinds they do
        // not (live minute bar, history quote): all reach the catalog.
        let minute = EventKind::Bar(BarInterval::OneMinute);
        vec![
            DataNote::new(
                Some(AssetClass::Crypto),
                EventKind::Trade,
                Surface::Live,
                "live trade",
            ),
            DataNote::new(
                Some(AssetClass::Crypto),
                minute,
                Surface::Live,
                "live minute",
            ),
            DataNote::new(
                Some(AssetClass::Crypto),
                EventKind::Quote,
                Surface::History,
                "history quote",
            ),
        ]
    }

    async fn capabilities(
        &self,
        instrument: &Instrument,
    ) -> datamancer::Result<Option<InstrumentMetadata>> {
        // `BTCUSD` is the ask whose spelling differs from the listing's
        // `BTC/USD`: the reply is metadata, so it cannot name another
        // instrument.
        if self.id == "fake" && matches!(instrument.symbol(), "BTC/USD" | "BTCUSD") {
            // The provider knows the class and carries it as metadata.
            let mut caps = datamancer::InstrumentCapabilities::default();
            caps.fractionable = Some(true);
            caps.supports_notional_orders = Some(true);
            Ok(Some(
                InstrumentMetadata::default()
                    .with_asset_class(AssetClass::Crypto)
                    .with_capabilities(caps),
            ))
        } else {
            Ok(None)
        }
    }
}

fn dm() -> Datamancer {
    Datamancer::builder()
        .provider(Box::new(VaryingFake { id: "fake-a" }))
        .provider(Box::new(VaryingFake { id: "fake-b" }))
        .build()
        .expect("build")
}

#[tokio::test]
async fn catalog_derives_kinds_per_instrument() {
    let catalog = dm()
        .instrument_catalog(Some(&ProviderId::from_static("fake-a")))
        .await
        .expect("catalog");
    let mut btc = InstrumentInfo::new(
        InstrumentEntry::bare(Instrument::from_static(
            ProviderId::from_static("fake-a"),
            "BTC/USD",
        )),
        vec![
            EventKind::Trade,
            EventKind::Quote,
            EventKind::Bar(BarInterval::OneDay),
        ],
        vec![EventKind::Bar(BarInterval::OneDay)],
    );
    btc.entry.metadata.asset_class = Some(AssetClass::Crypto);
    assert_eq!(
        catalog.instruments,
        vec![
            btc,
            InstrumentInfo::new(
                InstrumentEntry::bare(Instrument::from_static(
                    ProviderId::from_static("fake-a"),
                    "IDX"
                )),
                vec![EventKind::Bar(BarInterval::OneDay)],
                // In `EventKind::enumerate` order, so the minute bar precedes
                // the daily one.
                vec![
                    EventKind::Bar(BarInterval::OneMinute),
                    EventKind::Bar(BarInterval::OneDay),
                ],
            ),
        ]
    );
}

#[tokio::test]
async fn catalog_without_filter_fans_over_all_providers() {
    let catalog = dm().instrument_catalog(None).await.expect("catalog");
    // Two providers x two instruments each.
    assert_eq!(catalog.instruments.len(), 4);
    assert!(
        catalog
            .instruments
            .iter()
            .any(|i| i.entry.instrument.provider().as_str() == "fake-a")
    );
    assert!(
        catalog
            .instruments
            .iter()
            .any(|i| i.entry.instrument.provider().as_str() == "fake-b")
    );
}

#[tokio::test]
async fn unknown_provider_filter_is_an_error() {
    let err = dm()
        .instrument_catalog(Some(&ProviderId::from_static("nope")))
        .await
        .expect_err("unknown provider");
    assert!(matches!(err, Error::UnknownProvider(p) if p.as_str() == "nope"));
}

#[tokio::test]
async fn catalog_carries_capabilities_and_enrichment_works() {
    let dm = Datamancer::builder()
        .provider(Box::new(VaryingFake { id: "fake" }))
        .build()
        .expect("build");
    let pid = ProviderId::from_static("fake");

    let catalog = dm.instrument_catalog(Some(&pid)).await.unwrap();
    let btc = catalog
        .instruments
        .iter()
        .find(|i| i.entry.instrument.symbol() == "BTC/USD")
        .unwrap();
    assert_eq!(
        btc.entry
            .metadata
            .capabilities
            .as_ref()
            .unwrap()
            .fractionable,
        Some(true)
    );
    let idx = catalog
        .instruments
        .iter()
        .find(|i| i.entry.instrument.symbol() == "IDX")
        .unwrap();
    assert!(idx.entry.metadata.capabilities.is_none());

    // A resolved symbol comes back with its class as metadata; an unresolved
    // one comes back as asked, with no class.
    let want = vec![
        Instrument::from_static(ProviderId::from_static("fake"), "BTC/USD"),
        Instrument::from_static(ProviderId::from_static("fake"), "IDX"),
    ];
    let enriched = dm.instrument_capabilities(&want).await.unwrap();
    assert_eq!(enriched.len(), 2);
    // BTC/USD resolved: the provider supplied its class and caps.
    assert_eq!(enriched[0].metadata.asset_class, Some(AssetClass::Crypto));
    assert_eq!(
        enriched[0]
            .metadata
            .capabilities
            .as_ref()
            .unwrap()
            .supports_notional_orders,
        Some(true)
    );
    // IDX unresolved (provider returned None): the input is echoed back
    // unchanged, with no class.
    assert_eq!(enriched[1].metadata.asset_class, None);
    assert!(enriched[1].metadata.capabilities.is_none());
}

#[tokio::test]
async fn an_entry_carries_the_asked_instrument_whatever_the_provider_spells() {
    let dm = Datamancer::builder()
        .provider(Box::new(VaryingFake { id: "fake" }))
        .build()
        .expect("build");
    let pid = ProviderId::from_static("fake");
    let asked = Instrument::from_static(pid.clone(), "BTCUSD");
    let entries = dm
        .instrument_capabilities(std::slice::from_ref(&asked))
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].instrument, asked);
    assert_eq!(entries[0].metadata.asset_class, Some(AssetClass::Crypto));
}

/// Fake that is parked (`enabled() == false`, like a daemon provider with
/// `Watch(None)` settings — the #64 Bug A shape) and/or cannot answer
/// `list_instruments` (like an enabled provider with no credentials).
struct GatedFake {
    id: &'static str,
    enabled: bool,
    fails: bool,
}

#[async_trait]
impl Provider for GatedFake {
    fn id(&self) -> ProviderId {
        ProviderId::from_static(self.id)
    }

    fn enabled(&self) -> bool {
        self.enabled
    }

    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        false
    }

    async fn start_live(
        &self,
        _sink: mpsc::Sender<MarketEvent>,
    ) -> datamancer::Result<Box<dyn LiveHandle>> {
        Err(Error::Provider {
            provider: ProviderId::from_static(self.id),
            message: "not live-capable".to_string(),
        })
    }

    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<MarketEvent>,
    ) -> datamancer::Result<()> {
        Ok(())
    }

    async fn list_instruments(&self) -> datamancer::Result<Vec<(String, InstrumentMetadata)>> {
        if self.fails {
            return Err(Error::Provider {
                provider: ProviderId::from_static(self.id),
                message: "Trading client not initialized".to_string(),
            });
        }
        Ok(vec![("GATED".to_string(), InstrumentMetadata::default())])
    }
    async fn capabilities(
        &self,
        _instrument: &Instrument,
    ) -> datamancer::Result<Option<InstrumentMetadata>> {
        if self.fails {
            return Err(Error::Provider {
                provider: ProviderId::from_static(self.id),
                message: "Trading client not initialized".to_string(),
            });
        }
        Ok(None)
    }
}

fn dm_with(gated: GatedFake) -> Datamancer {
    Datamancer::builder()
        .provider(Box::new(VaryingFake { id: "fake-a" }))
        .provider(Box::new(gated))
        .build()
        .expect("build")
}

#[tokio::test]
async fn unfiltered_catalog_omits_disabled_providers() {
    let catalog = dm_with(GatedFake {
        id: "parked",
        enabled: false,
        fails: false,
    })
    .instrument_catalog(None)
    .await
    .expect("catalog");
    assert_eq!(catalog.instruments.len(), 2);
    assert!(
        catalog
            .instruments
            .iter()
            .all(|i| i.entry.instrument.provider().as_str() == "fake-a")
    );
}

#[tokio::test]
async fn unfiltered_catalog_propagates_an_enabled_providers_error() {
    // Only parked providers are omitted. An enabled provider that cannot
    // answer (e.g. no credentials) still fails the op, per the daemon's
    // documented "fail provider-unavailable" contract.
    let err = dm_with(GatedFake {
        id: "broken",
        enabled: true,
        fails: true,
    })
    .instrument_catalog(None)
    .await
    .expect_err("an enabled provider's error must not be swallowed");
    assert!(matches!(err, Error::Provider { provider, .. } if provider.as_str() == "broken"));
}

#[tokio::test]
async fn filtered_catalog_refuses_a_disabled_provider_without_asking_it() {
    // `fails: true` makes an asked provider answer `Error::Provider`, so a
    // `ProviderDisabled` here shows it was never asked.
    let err = dm_with(GatedFake {
        id: "parked",
        enabled: false,
        fails: true,
    })
    .instrument_catalog(Some(&ProviderId::from_static("parked")))
    .await
    .expect_err("a disabled provider is refused");
    assert!(
        matches!(&err, Error::ProviderDisabled { provider } if provider.as_str() == "parked"),
        "{err:?}"
    );
}

#[tokio::test]
async fn filtered_catalog_propagates_the_named_providers_error() {
    let err = dm_with(GatedFake {
        id: "broken",
        enabled: true,
        fails: true,
    })
    .instrument_catalog(Some(&ProviderId::from_static("broken")))
    .await
    .expect_err("the caller named the failing provider");
    assert!(matches!(err, Error::Provider { provider, .. } if provider.as_str() == "broken"));
}

#[tokio::test]
async fn a_provider_with_nothing_to_disclose_has_no_notes_table() {
    let catalog = dm().instrument_catalog(None).await.expect("catalog");
    assert!(!catalog.instruments.is_empty());
    assert!(catalog.notes.is_empty());
}

/// A provider states its notes once, as one table beside the rows; no row
/// carries them, and a consumer finds one by the row's instrument, a kind and
/// a surface, whether or not the row lists the kind.
#[tokio::test]
async fn a_providers_notes_reach_the_catalog_once_beside_the_rows() {
    let dm = Datamancer::builder()
        .provider(Box::new(VaryingFake { id: "noted" }))
        .provider(Box::new(VaryingFake { id: "fake-a" }))
        .build()
        .expect("build");
    let catalog = dm.instrument_catalog(None).await.expect("catalog");
    let noted = ProviderId::from_static("noted");
    assert_eq!(catalog.notes.len(), 1, "fake-a has nothing to disclose");
    assert_eq!(catalog.notes[0].provider, noted);
    assert_eq!(catalog.notes[0].notes.len(), 3);
    for info in &catalog.instruments {
        let row = serde_json::to_value(info).unwrap();
        assert!(!row.as_object().unwrap().contains_key("notes"), "{row}");
    }
    let btc = catalog
        .instruments
        .iter()
        .find(|i| {
            i.entry.instrument.provider() == &noted && i.entry.instrument.symbol() == "BTC/USD"
        })
        .unwrap();
    let minute = EventKind::Bar(BarInterval::OneMinute);
    assert!(!btc.live_kinds.contains(&minute));
    assert_eq!(
        catalog.note(btc, minute, Surface::Live),
        Some("live minute")
    );
    assert_eq!(
        catalog.note(btc, EventKind::Quote, Surface::History),
        Some("history quote")
    );
    assert_eq!(catalog.note(btc, EventKind::Quote, Surface::Live), None);
    let other = catalog
        .instruments
        .iter()
        .find(|i| i.entry.instrument.provider().as_str() == "fake-a")
        .unwrap();
    assert_eq!(catalog.note(other, EventKind::Trade, Surface::Live), None);
}

/// A provider that lists two notes for one asset class, kind and surface
/// reaches the catalog with the first only, so a direct reader of the table
/// and `InstrumentCatalog::note` agree.
#[tokio::test]
async fn the_catalog_keeps_the_first_note_for_a_repeated_key() {
    let dm = Datamancer::builder()
        .provider(Box::new(VaryingFake { id: "noted-twice" }))
        .build()
        .expect("build");
    let catalog = dm.instrument_catalog(None).await.expect("catalog");
    assert_eq!(catalog.notes.len(), 1);
    let texts: Vec<&str> = catalog.notes[0]
        .notes
        .iter()
        .map(|n| n.text.as_str())
        .collect();
    assert_eq!(texts, ["first"]);
    let btc = &catalog.instruments[0];
    assert_eq!(
        btc.entry.metadata.asset_class,
        Some(AssetClass::Crypto),
        "the row carries its entry's class"
    );
    assert_eq!(
        catalog.note(btc, EventKind::Trade, Surface::Live),
        Some("first")
    );
}

#[tokio::test]
async fn capabilities_ask_each_instrument_of_its_own_provider_in_input_order() {
    let dm = Datamancer::builder()
        .provider(Box::new(VaryingFake { id: "fake" }))
        .provider(Box::new(VaryingFake { id: "fake-b" }))
        .build()
        .expect("build");
    let asked = vec![
        Instrument::from_static(ProviderId::from_static("fake-b"), "BTC/USD"),
        Instrument::from_static(ProviderId::from_static("fake"), "BTC/USD"),
        Instrument::from_static(ProviderId::from_static("fake-b"), "IDX"),
        Instrument::from_static(ProviderId::from_static("fake"), "IDX"),
    ];
    let entries = dm.instrument_capabilities(&asked).await.unwrap();
    let instruments: Vec<_> = entries.iter().map(|e| e.instrument.clone()).collect();
    assert_eq!(instruments, asked);
    // Only `fake` answers for BTC/USD: each instrument reached its own
    // provider, not its neighbour's.
    let classes: Vec<_> = entries.iter().map(|e| e.metadata.asset_class).collect();
    assert_eq!(classes, vec![None, Some(AssetClass::Crypto), None, None]);
}

#[tokio::test]
async fn an_unknown_provider_anywhere_in_a_capabilities_request_wins_over_a_lookup_error() {
    let dm = dm_with(GatedFake {
        id: "broken",
        enabled: true,
        fails: true,
    });
    let asked = vec![
        Instrument::from_static(ProviderId::from_static("broken"), "GATED"),
        Instrument::from_static(ProviderId::from_static("nope"), "X"),
    ];
    let err = dm
        .instrument_capabilities(&asked)
        .await
        .expect_err("unknown");
    assert!(
        matches!(&err, Error::UnknownProvider(p) if p.as_str() == "nope"),
        "{err:?}"
    );

    // With every provider known, the first lookup error in input order
    // fails the request.
    let err = dm
        .instrument_capabilities(&asked[..1])
        .await
        .expect_err("lookup error");
    assert!(
        matches!(&err, Error::InstrumentLookup { instrument, source }
            if *instrument == asked[0]
                && matches!(&**source, Error::Provider { provider, .. } if provider.as_str() == "broken")),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_disabled_provider_fails_a_capabilities_request_without_being_asked() {
    // `fails` would answer a lookup error if the provider were asked.
    let dm = dm_with(GatedFake {
        id: "parked",
        enabled: false,
        fails: true,
    });
    let asked = vec![Instrument::from_static(
        ProviderId::from_static("parked"),
        "GATED",
    )];
    let err = dm
        .instrument_capabilities(&asked)
        .await
        .expect_err("a disabled provider answered");
    assert!(
        matches!(&err, Error::ProviderDisabled { provider } if provider.as_str() == "parked"),
        "{err:?}"
    );
}

#[tokio::test]
async fn in_a_capabilities_request_an_unknown_provider_wins_over_a_disabled_one() {
    let dm = dm_with(GatedFake {
        id: "parked",
        enabled: false,
        fails: false,
    });
    let asked = vec![
        Instrument::from_static(ProviderId::from_static("parked"), "GATED"),
        Instrument::from_static(ProviderId::from_static("nope"), "X"),
    ];
    let err = dm
        .instrument_capabilities(&asked)
        .await
        .expect_err("unknown");
    assert!(
        matches!(&err, Error::UnknownProvider(p) if p.as_str() == "nope"),
        "{err:?}"
    );
}

#[tokio::test]
async fn in_a_capabilities_request_a_disabled_provider_wins_over_a_lookup_error() {
    let dm = Datamancer::builder()
        .provider(Box::new(GatedFake {
            id: "broken",
            enabled: true,
            fails: true,
        }))
        .provider(Box::new(GatedFake {
            id: "parked",
            enabled: false,
            fails: false,
        }))
        .build()
        .expect("build");
    let asked = vec![
        Instrument::from_static(ProviderId::from_static("broken"), "GATED"),
        Instrument::from_static(ProviderId::from_static("parked"), "GATED"),
    ];
    let err = dm
        .instrument_capabilities(&asked)
        .await
        .expect_err("disabled");
    assert!(
        matches!(&err, Error::ProviderDisabled { provider } if provider.as_str() == "parked"),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_capabilities_lookup_error_names_the_instrument_and_keeps_the_provider_error() {
    let dm = dm_with(GatedFake {
        id: "broken",
        enabled: true,
        fails: true,
    });
    let asked = vec![
        Instrument::from_static(ProviderId::from_static("fake-a"), "BTC/USD"),
        Instrument::from_static(ProviderId::from_static("broken"), "GATED"),
    ];
    let err = dm.instrument_capabilities(&asked).await.expect_err("fails");
    assert!(
        err.to_string().contains("broken:GATED"),
        "no instrument in: {err}"
    );
    let source = std::error::Error::source(&err).expect("the provider error is the source");
    assert_eq!(
        source.to_string(),
        "provider broken: Trading client not initialized"
    );
}

/// Fake that lists bare symbols, one of them malformed: the library, not the
/// provider, names each row's instrument.
struct ListsSymbols;

#[async_trait]
impl Provider for ListsSymbols {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("lister")
    }

    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        false
    }

    async fn start_live(
        &self,
        _sink: mpsc::Sender<MarketEvent>,
    ) -> datamancer::Result<Box<dyn LiveHandle>> {
        Err(Error::Provider {
            provider: self.id(),
            message: "not live-capable".to_string(),
        })
    }

    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<MarketEvent>,
    ) -> datamancer::Result<()> {
        Ok(())
    }

    async fn list_instruments(&self) -> datamancer::Result<Vec<(String, InstrumentMetadata)>> {
        Ok(vec![
            (
                "AAPL".to_string(),
                InstrumentMetadata::default().with_asset_class(AssetClass::Equity),
            ),
            ("MSFT ".to_string(), InstrumentMetadata::default()),
            ("SPY".to_string(), InstrumentMetadata::default()),
        ])
    }
}

#[tokio::test]
async fn a_catalog_row_names_the_listing_provider_and_a_malformed_symbol_is_skipped() {
    let dm = Datamancer::builder()
        .provider(Box::new(ListsSymbols))
        .provider(Box::new(VaryingFake { id: "fake-a" }))
        .build()
        .expect("build");
    let catalog = dm.instrument_catalog(None).await.expect("catalog");
    let keys: Vec<String> = catalog
        .instruments
        .iter()
        .map(|row| row.entry.instrument.key())
        .collect();
    assert_eq!(
        keys,
        ["lister:AAPL", "lister:SPY", "fake-a:BTC/USD", "fake-a:IDX"]
    );
    assert_eq!(
        catalog.instruments[0].entry.metadata.asset_class,
        Some(AssetClass::Equity)
    );
}
