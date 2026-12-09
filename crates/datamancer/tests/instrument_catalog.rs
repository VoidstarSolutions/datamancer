//! `Datamancer::instrument_catalog`: per-instrument kind derivation from
//! `list_instruments` + `supports`, with an optional provider filter.

use async_trait::async_trait;
use datamancer::Surface;
use datamancer::{
    AssetClass, BarInterval, DataNote, Datamancer, Error, EventKind, Instrument, InstrumentEntry,
    InstrumentInfo, LiveHandle, MarketEvent, Provider, ProviderId,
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
            provider: self.id.to_string(),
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

    async fn list_instruments(&self) -> datamancer::Result<Vec<InstrumentEntry>> {
        let mut btc = InstrumentEntry::bare(Instrument::new(
            ProviderId::from_static(self.id),
            AssetClass::Crypto,
            "BTC/USD",
        ));
        if self.id == "fake" {
            let mut caps = datamancer::InstrumentCapabilities::default();
            caps.fractionable = Some(true);
            btc.capabilities = Some(caps);
        }
        Ok(vec![
            btc,
            InstrumentEntry::bare(Instrument::new(
                ProviderId::from_static(self.id),
                AssetClass::Crypto,
                "IDX",
            )),
        ])
    }

    fn data_notes(&self) -> Vec<DataNote> {
        if self.id == "noted-twice" {
            let note =
                |text| DataNote::new(AssetClass::Crypto, EventKind::Trade, Surface::Live, text);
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
                AssetClass::Crypto,
                EventKind::Trade,
                Surface::Live,
                "live trade",
            ),
            DataNote::new(AssetClass::Crypto, minute, Surface::Live, "live minute"),
            DataNote::new(
                AssetClass::Crypto,
                EventKind::Quote,
                Surface::History,
                "history quote",
            ),
        ]
    }

    async fn capabilities(
        &self,
        instrument: &Instrument,
    ) -> datamancer::Result<Option<InstrumentEntry>> {
        if self.id == "fake" && instrument.symbol() == "BTC/USD" {
            // Return the provider's authoritative instrument (Crypto), NOT the
            // caller's — this is where a daemon placeholder class gets corrected.
            let mut entry = InstrumentEntry::bare(Instrument::new(
                ProviderId::from_static(self.id),
                AssetClass::Crypto,
                instrument.symbol().to_string(),
            ));
            let mut caps = datamancer::InstrumentCapabilities::default();
            caps.fractionable = Some(true);
            caps.supports_notional_orders = Some(true);
            entry.capabilities = Some(caps);
            Ok(Some(entry))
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
    assert_eq!(
        catalog.instruments,
        vec![
            InstrumentInfo::new(
                Instrument::new(
                    ProviderId::from_static("fake-a"),
                    AssetClass::Crypto,
                    "BTC/USD"
                ),
                vec![
                    EventKind::Trade,
                    EventKind::Quote,
                    EventKind::Bar(BarInterval::OneDay),
                ],
                vec![EventKind::Bar(BarInterval::OneDay)],
            ),
            InstrumentInfo::new(
                Instrument::new(ProviderId::from_static("fake-a"), AssetClass::Crypto, "IDX"),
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
            .any(|i| i.instrument.provider().as_str() == "fake-a")
    );
    assert!(
        catalog
            .instruments
            .iter()
            .any(|i| i.instrument.provider().as_str() == "fake-b")
    );
}

#[tokio::test]
async fn unknown_provider_filter_is_an_error() {
    let err = dm()
        .instrument_catalog(Some(&ProviderId::from_static("nope")))
        .await
        .expect_err("unknown provider");
    assert!(matches!(err, Error::UnknownProvider(p) if p == "nope"));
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
        .find(|i| i.instrument.symbol() == "BTC/USD")
        .unwrap();
    assert_eq!(btc.capabilities.as_ref().unwrap().fractionable, Some(true));
    let idx = catalog
        .instruments
        .iter()
        .find(|i| i.instrument.symbol() == "IDX")
        .unwrap();
    assert!(idx.capabilities.is_none());

    // The daemon builds lookups with a placeholder class; the provider must
    // correct it on the returned entry (#1). Pass a deliberately-wrong Equity
    // placeholder for both and assert what happens to each.
    let want = vec![
        Instrument::new(
            ProviderId::from_static("fake"),
            AssetClass::Equity, // wrong on purpose — a daemon-style placeholder
            "BTC/USD",
        ),
        Instrument::new(ProviderId::from_static("fake"), AssetClass::Equity, "IDX"),
    ];
    let enriched = dm.instrument_capabilities(&pid, &want).await.unwrap();
    assert_eq!(enriched.len(), 2);
    // BTC/USD resolved: provider stamped the authoritative Crypto class and caps.
    assert_eq!(enriched[0].instrument.asset_class(), AssetClass::Crypto);
    assert_eq!(
        enriched[0]
            .capabilities
            .as_ref()
            .unwrap()
            .supports_notional_orders,
        Some(true)
    );
    // IDX unresolved (provider returned None): the input is echoed back
    // unchanged — placeholder class and all — since no authority can correct it.
    assert_eq!(enriched[1].instrument.asset_class(), AssetClass::Equity);
    assert!(enriched[1].capabilities.is_none());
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
            provider: self.id.to_string(),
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

    async fn list_instruments(&self) -> datamancer::Result<Vec<InstrumentEntry>> {
        if self.fails {
            return Err(Error::Provider {
                provider: self.id.to_string(),
                message: "Trading client not initialized".to_string(),
            });
        }
        Ok(vec![InstrumentEntry::bare(Instrument::new(
            ProviderId::from_static(self.id),
            AssetClass::Crypto,
            "GATED",
        ))])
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
            .all(|i| i.instrument.provider().as_str() == "fake-a")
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
    assert!(matches!(err, Error::Provider { provider, .. } if provider == "broken"));
}

#[tokio::test]
async fn filtered_catalog_still_asks_a_disabled_provider() {
    // The caller named it, so the enabled() filter does not apply.
    let catalog = dm_with(GatedFake {
        id: "parked",
        enabled: false,
        fails: false,
    })
    .instrument_catalog(Some(&ProviderId::from_static("parked")))
    .await
    .expect("catalog");
    assert_eq!(catalog.instruments.len(), 1);
    assert_eq!(
        catalog.instruments[0].instrument.provider().as_str(),
        "parked"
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
    assert!(matches!(err, Error::Provider { provider, .. } if provider == "broken"));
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
        .find(|i| i.instrument.provider() == &noted && i.instrument.symbol() == "BTC/USD")
        .unwrap();
    let minute = EventKind::Bar(BarInterval::OneMinute);
    assert!(!btc.live_kinds.contains(&minute));
    assert_eq!(
        catalog.note(&btc.instrument, minute, Surface::Live),
        Some("live minute")
    );
    assert_eq!(
        catalog.note(&btc.instrument, EventKind::Quote, Surface::History),
        Some("history quote")
    );
    assert_eq!(
        catalog.note(&btc.instrument, EventKind::Quote, Surface::Live),
        None
    );
    let other = catalog
        .instruments
        .iter()
        .find(|i| i.instrument.provider().as_str() == "fake-a")
        .unwrap();
    assert_eq!(
        catalog.note(&other.instrument, EventKind::Trade, Surface::Live),
        None
    );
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
    let btc = &catalog.instruments[0].instrument;
    assert_eq!(
        catalog.note(btc, EventKind::Trade, Surface::Live),
        Some("first")
    );
}
