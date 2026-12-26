# datamancer

Subscription and replay layer for market data. Providers send `ProviderEvent`s and `ProviderData`, never a `MarketEvent`; the session stamps `seq` and builds the canonical `MarketEvent`s, and presents them through a multiplexed client-session stream.

- A `Session` is live. A bounded range of history is a `Query` (`Datamancer::query`), whose stream yields results: data, ending after the last event or after the one `Err` that stopped it.
- All provider-specific concerns are confined here. Once an event leaves `datamancer`, it must be source-agnostic.
- Ordering and determinism is **per `(instrument, kind)` pair**: each subscription of a pair is a total order (source-stamped `seq`, started over by a later subscription) and reproducible from inputs; one instrument's trades and quotes are not ordered against each other, and across pairs the multiplex is arrival-order only (no global order). If a provider emits out-of-order or duplicate messages, normalize at the edge.
