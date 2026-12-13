# datamancer-provider

The types a launcher and the daemon share when the launcher gives the daemon a
data provider's keys. Both sides read and write them as JSON, and this crate is
the definition of that wire they share. It does no I/O, and the only
other datamancer crate it depends on is `datamancer-core`.

| Type | On the wire |
| --- | --- |
| `ProviderId` | A plain string. Core's own type, re-exported, so its rule is core's: see `datamancer_core::ProviderId`. |
| `Mode` | `"paper"` or `"live"`. |
| `Secret` | A plain string. Redacted, cleared and compared as its type documentation says. |
