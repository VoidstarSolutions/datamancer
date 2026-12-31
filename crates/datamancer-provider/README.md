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
| `ProviderCredentials` | `{"type":"api_key_pair","key_id":"AKID","secret":"s3cret"}`, `{"type":"api_key","key":"db-s3cret"}` or `{"type":"gateway","host":"127.0.0.1","port":4001,"client_id":7}`. |

## Reading credentials

Write `type` first. A reader takes the fields in any order and skips the ones it
does not know, so a newer launcher can add fields without breaking an older
daemon. No message `Secret` or `ProviderCredentials` writes quotes a value it
refused, but a format may add its own context (TOML's error shows the source
line), so log only the errors of a format that adds none, such as JSON. The
full reading rules are on `ProviderCredentials` and `Secret` in the type
documentation.

`ProviderCredentials` is datamancer's one credential type: the credential
store, the daemon's `set-credentials` and `check-credentials`, and
`datamancer-client` all use it.

A provider takes one shape. No shipped provider takes an `api_key`: the Alpaca
providers take an `api_key_pair`.
