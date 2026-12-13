//! The `/config` settings page: a server-rendered shell whose inline JS
//! fetches `GET /api/config`, renders a structured form (typed inputs per
//! section, repeatable startup-session rows), and submits the assembled
//! config back via `PUT /api/config`. Validation is entirely server-side —
//! the form never re-implements the `Config` schema rules; it renders what
//! the API returns and displays what the API rejects.
//!
//! A successful save applies its provider changes live and writes the rest
//! for the next start; the restart banner says when that rest is owed.

use maud::{DOCTYPE, Markup, html};

/// `GET /config` — the settings shell.
pub(crate) async fn page() -> Markup {
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                title { "datamancerd — settings" }
                style { (CSS) }
            }
            body {
                header {
                    h1 { a href="/" { "datamancerd" } " / settings" }
                    p.sub { "edits the config file; provider changes apply now, the rest on restart" }
                    div #banner hidden { "Configuration changed on disk — restart datamancerd to apply." }
                    div #error hidden {}
                }
                main {
                    div #settings { "loading…" }
                    p {
                        button #save disabled { "Save config" }
                        span #path.note {}
                    }
                }
                script { (maud::PreEscaped(JS)) }
            }
        }
    }
}

const CSS: &str = r"
:root { color-scheme: light dark; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
body { margin: 0; padding: 1rem 1.25rem; line-height: 1.5; max-width: 60rem; }
header h1 { margin: 0; font-size: 1.4rem; } header h1 a { color: inherit; }
.sub { margin: .15rem 0 1rem; opacity: .7; }
.note { font-size: .8rem; opacity: .6; margin-left: 1rem; }
#banner { background: #b45309; color: #fff; padding: .4rem .6rem; border-radius: 4px; margin: .4rem 0; }
#error { background: #b91c1c; color: #fff; padding: .4rem .6rem; border-radius: 4px; margin: .4rem 0; white-space: pre-wrap; }
fieldset { border: 1px solid rgba(127,127,127,.4); border-radius: 4px; margin: 0 0 1rem; }
legend { font-weight: 600; padding: 0 .4rem; }
label { display: inline-block; margin: .2rem 1rem .2rem 0; }
input[type=text], input[type=number] { font: inherit; width: 14rem; }
input[type=number] { width: 8rem; }
select { font: inherit; }
button { font: inherit; padding: .3rem .8rem; }
.session-row { border-bottom: 1px dashed rgba(127,127,127,.4); padding: .4rem 0; }
";

pub(crate) const JS: &str = r#"
const $ = (id) => document.getElementById(id);
let current = null;
// The ETag of the config `current` came from: a save names it in If-Match,
// so a save made from a config that has changed since is refused, not applied.
let etag = null;

// An integer a JavaScript number cannot hold exactly is kept as its JSON
// text (JSON.rawJSON), so the page shows and saves it as sent or typed
// rather than rounded. A browser without rawJSON reads numbers as before.
const EXACT = typeof JSON.rawJSON === 'function';
// Number text that is an integer, as JSON writes that integer: no leading
// zeros, fraction or exponent (`0900.0` and `9e2` are `900`). Null when the
// text is not an integer.
const integerText = (text) => {
  const m = /^(-?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(text);
  if (!m) return null;
  const fraction = m[3] ?? '';
  let digits = m[2] + fraction;
  if (digits === '') return null;
  // Zero is zero whatever its exponent.
  if (/^0+$/.test(digits)) return '0';
  const shift = Number(m[4] ?? 0) - fraction.length;
  if (shift >= 0) {
    if (shift > 400) return null;
    digits += '0'.repeat(shift);
  } else {
    const cut = Math.max(digits.length + shift, 0);
    if (!/^0*$/.test(digits.slice(cut))) return null;
    digits = digits.slice(0, cut);
  }
  return m[1] + digits.replace(/^0+/, '');
};
const exact = (text) => {
  const integer = EXACT ? integerText(text) : null;
  return integer && !Number.isSafeInteger(Number(integer)) ? JSON.rawJSON(integer) : Number(text);
};
const parseExact = (text) =>
  JSON.parse(text, (_, v, ctx) => (typeof v === 'number' && ctx ? exact(ctx.source) : v));
const readJson = async (r) => parseExact(await r.text());
// A value as text: a kept integer's JSON text, else the value.
const shown = (v) => (EXACT && JSON.isRawJSON(v) ? v.rawJSON : v);

const esc = (v) => String(shown(v) ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));

const SEL = (name, options, value) =>
  `<select name="${esc(name)}">` + options.map(o => `<option value="${esc(o)}"${o===value?' selected':''}>${esc(o)}</option>`).join('') + `</select>`;
const TXT = (name, value, ph) => `<input type="text" name="${esc(name)}" value="${esc(value)}" placeholder="${esc(ph)}">`;
const NUM = (name, value) => `<input type="number" name="${esc(name)}" value="${esc(value)}">`;
const CHK = (name, value) => `<input type="checkbox" name="${name}"${value?' checked':''}>`;
const L = (text, control) => `<label>${text} ${control}</label>`;

const KINDS = ['trade','quote','bar1s','bar1m','bar5m','bar15m','bar1h','bar1d'];
const PERSIST = ['none','cached','cached_with_tap','read_only','refresh','tap_only'];

function sessionRow(s, i) {
  s = s || {provider:'alpaca-crypto', symbol:'', kind:'trade',
            scope:'live', persistence:'none', always_on:false};
  return `<div class="session-row" data-i="${esc(i)}">`
    + L('provider', TXT(`ss-provider-${i}`, s.provider))
    + L('symbol', TXT(`ss-symbol-${i}`, s.symbol))
    + L('kind', SEL(`ss-kind-${i}`, KINDS, s.kind))
    + L('scope', SEL(`ss-scope-${i}`, ['live','live_backfill'], s.scope))
    + L('backfill_from', TXT(`ss-backfill-${i}`, s.backfill_from, 'RFC3339, for live_backfill'))
    + L('persistence', SEL(`ss-persist-${i}`, PERSIST, s.persistence))
    + L('always_on', CHK(`ss-always-${i}`, s.always_on))
    + `<button type="button" data-remove="${i}">remove</button></div>`;
}

function storageFields(key, cfg) {
  const on = cfg != null;
  return `<fieldset><legend>${key}</legend>`
    + L('enabled', CHK(`${key}-on`, on))
    + L('backend', SEL(`${key}-backend`, ['embedded','memory'], on ? cfg.backend : 'embedded'))
    + L('path', TXT(`${key}-path`, on ? cfg.path : ''))
    + `</fieldset>`;
}

function render(cfg) {
  const p = cfg.provider || {};
  const w = cfg.web_ui || {enabled:false, bind:'127.0.0.1', port:8080,
                           live_state_cadence_ms:1000, cache_catalog_cadence_ms:30000};
  $('settings').innerHTML =
    `<fieldset><legend>provider.alpaca (equities)</legend>`
      + L('enabled', CHK('alpaca-on', !!p.alpaca))
      + L('account_type', SEL('alpaca-account', ['paper','live'], p.alpaca?.account_type ?? 'paper'))
      + L('history_feed', SEL('alpaca-history', ['auto','iex','sip'], p.alpaca?.history_feed ?? 'auto'))
    + `</fieldset>`
    + `<fieldset><legend>provider.alpaca_crypto</legend>`
      + L('enabled', CHK('crypto-on', !!p.alpaca_crypto))
      + L('account_type', SEL('crypto-account', ['paper','live'], p.alpaca_crypto?.account_type ?? 'paper'))
      + L('venue', SEL('crypto-venue', ['us','us_kraken','eu_kraken'], p.alpaca_crypto?.venue ?? 'us'))
    + `</fieldset>`
    + storageFields('cache', cfg.cache)
    + storageFields('tap_log', cfg.tap_log)
    + `<fieldset><legend>session</legend>`
      + L('resume_buffer_events', NUM('sess-buffer', cfg.session.resume_buffer_events))
      + L('adjustment', SEL('sess-adjust', ['raw','split','dividend','spinoff','all'], cfg.session.adjustment))
      + L('query_persistence', SEL('sess-query', ['none','cached','cached_with_tap','read_only','refresh','tap_only'], cfg.session.query_persistence))
      + L('max_backfill_days', NUM('sess-backfill', cfg.session.max_backfill_days))
    + `</fieldset>`
    + `<fieldset><legend>server</legend>`
      + L('admin_socket', TXT('srv-socket', cfg.server.admin_socket))
      + L('service_prefix', TXT('srv-prefix', cfg.server.service_prefix))
      + L('shutdown_timeout_secs', NUM('srv-timeout', cfg.server.shutdown_timeout_secs))
      + L('max_concurrent_backfills', NUM('srv-backfills', cfg.server.max_concurrent_backfills))
    + `</fieldset>`
    + `<fieldset><legend>diagnostics</legend>`
      + L('publish_interval_ms', NUM('diag-live', cfg.diagnostics.publish_interval_ms))
      + L('cache_catalog_interval_ms', NUM('diag-catalog', cfg.diagnostics.cache_catalog_interval_ms))
    + `</fieldset>`
    + `<fieldset><legend>iceoryx2</legend>`
      + L('max_clients', NUM('iox-clients', cfg.iceoryx2.max_clients))
    + `</fieldset>`
    + `<fieldset><legend>web_ui</legend>`
      + L('enabled', CHK('web-on', w.enabled))
      + L('bind', TXT('web-bind', w.bind))
      + L('port', NUM('web-port', w.port))
      + L('assets_dir', TXT('web-assets', w.assets_dir, 'optional'))
      + L('live_state_cadence_ms', NUM('web-live', w.live_state_cadence_ms))
      + L('cache_catalog_cadence_ms', NUM('web-catalog', w.cache_catalog_cadence_ms))
    + `</fieldset>`
    + `<fieldset><legend>startup sessions</legend><div id="sessions">`
      + (cfg.startup_session || []).map(sessionRow).join('')
    + `</div><button type="button" id="add-session">add session</button></fieldset>`;
  $('save').disabled = false;
}

const val = (n) => document.getElementsByName(n)[0].value;
// A number field's value, a whole number. A field that is empty (a number
// input also reads text it cannot parse as empty) or not a whole number
// (`1e-400` would read as 0) stops the save: it would save a port or a
// cadence nobody typed.
const num = (n) => {
  const text = val(n).trim();
  if (integerText(text) === null) {
    const label = document.getElementsByName(n)[0].closest?.('label')?.firstChild?.textContent?.trim();
    throw new Error(`${label || n} (${n}) is empty or not a whole number: nothing was saved.`);
  }
  return exact(text);
};
const chk = (n) => document.getElementsByName(n)[0].checked;
const opt = (v) => (v === '' ? undefined : v);

// Starts from the loaded config, so a section or key the form has no field
// for is saved as loaded.
function collect() {
  const cfg = parseExact(JSON.stringify(current));
  cfg.provider = cfg.provider || {};
  delete cfg.provider.alpaca;
  if (chk('alpaca-on')) {
    cfg.provider.alpaca = { ...current.provider?.alpaca, account_type: val('alpaca-account') };
    // 'auto' = omit the key: the daemon then follows the stream feed.
    const historyFeed = val('alpaca-history');
    if (historyFeed === 'auto') delete cfg.provider.alpaca.history_feed;
    else cfg.provider.alpaca.history_feed = historyFeed;
  }
  delete cfg.provider.alpaca_crypto;
  if (chk('crypto-on')) cfg.provider.alpaca_crypto = { ...current.provider?.alpaca_crypto,
    account_type: val('crypto-account'), venue: val('crypto-venue') };
  for (const key of ['cache','tap_log']) {
    delete cfg[key];
    if (chk(`${key}-on`)) cfg[key] = { ...current[key], backend: val(`${key}-backend`), path: opt(val(`${key}-path`)) };
  }
  cfg.session = { ...cfg.session, resume_buffer_events: num('sess-buffer'), adjustment: val('sess-adjust'),
    query_persistence: val('sess-query'), max_backfill_days: num('sess-backfill') };
  cfg.server = { ...cfg.server, admin_socket: val('srv-socket'), service_prefix: val('srv-prefix'), shutdown_timeout_secs: num('srv-timeout'),
    max_concurrent_backfills: num('srv-backfills') };
  cfg.diagnostics = { ...cfg.diagnostics, publish_interval_ms: num('diag-live'), cache_catalog_interval_ms: num('diag-catalog') };
  cfg.iceoryx2 = { ...cfg.iceoryx2, max_clients: num('iox-clients') };
  cfg.web_ui = { ...cfg.web_ui, enabled: chk('web-on'), bind: val('web-bind'), port: num('web-port'),
                 assets_dir: opt(val('web-assets')),
                 live_state_cadence_ms: num('web-live'), cache_catalog_cadence_ms: num('web-catalog') };
  // A loaded row keeps its keys the form has no field for; `seed` only while
  // the row stays under live.
  cfg.startup_session = [...document.querySelectorAll('.session-row')].map(row => {
    const i = row.dataset.i;
    const saved = { ...current.startup_session?.[i],
             provider: val(`ss-provider-${i}`),
             symbol: val(`ss-symbol-${i}`), kind: val(`ss-kind-${i}`),
             scope: val(`ss-scope-${i}`), backfill_from: opt(val(`ss-backfill-${i}`)),
             persistence: val(`ss-persist-${i}`), always_on: chk(`ss-always-${i}`) };
    if (saved.scope !== 'live') delete saved.seed;
    return saved;
  });
  return cfg;
}

function show(data) {
  current = data.config;
  $('banner').hidden = !data.restart_required;
  $('path').textContent = data.path;
  render(current);
}

function fail(msg) { const e = $('error'); e.hidden = false; e.textContent = msg; }
// What the daemon said in refusing a request, else its status.
const refusal = (data, what, status) => (data ? `${data.code}: ${data.message}` : `${what} failed (${status})`);

let nextI = 0;
document.addEventListener('click', async (ev) => {
  if (ev.target.id === 'add-session') {
    const div = document.createElement('div');
    div.innerHTML = sessionRow(null, `n${nextI++}`);
    $('sessions').appendChild(div.firstChild);
  } else if (ev.target.dataset.remove !== undefined) {
    ev.target.closest('.session-row').remove();
  } else if (ev.target.id === 'save') {
    // One save at a time: a second click would name the same ETag and be
    // refused as 412 after the first was saved.
    if ($('save').disabled) { return; }
    $('error').hidden = true;
    let body;
    try { body = JSON.stringify(collect()); } catch (e) { fail(e.message); return; }
    $('save').disabled = true;
    const headers = { 'content-type': 'application/json' };
    if (etag !== null) { headers['if-match'] = etag; }
    let resp;
    try {
      resp = await fetch('/api/config', { method: 'PUT', headers, body });
    } catch (e) {
      // No answer: the save may have landed. Reload, so the page shows the
      // config as it is and names its current ETag.
      fail(`No answer from the daemon (${e}). The config has been reloaded: check whether your change is there.`);
      load();
      return;
    }
    // A save answers no ETag (what was saved is not the body sent), so the
    // page reads the config it saved, and the revision its next save names,
    // with a GET.
    if (resp.ok) {
      await load();
      // A reload that failed leaves its own error: the save still landed.
      if (etag === null) { fail(`Your change was saved, but reading it back failed: ${$('error').textContent}`); }
      return;
    }
    const data = await readJson(resp).catch(() => null);
    if (resp.status === 412) {
      fail('The config changed since this page loaded it, so nothing was saved. It has been reloaded: make your change again.');
      load();
    }
    else {
      $('save').disabled = false;
      fail(refusal(data, 'save', resp.status));
    }
  }
});

// A load that fails leaves Save disabled: there is no config to save from.
function unloaded(msg) { etag = null; $('save').disabled = true; fail(msg); }

function load() {
  return fetch('/api/config')
    .then(async r => {
      const data = await readJson(r).catch(() => null);
      if (!r.ok || !data) {
        unloaded(refusal(data, 'load', r.status));
        return;
      }
      etag = r.headers.get('etag');
      show(data);
    })
    .catch(e => unloaded(String(e)));
}
load();
"#;

#[cfg(test)]
mod tests {
    use super::JS;

    /// One argument to a harness: text as it is, or text written to a file
    /// whose path is passed.
    enum Arg<'a> {
        Text(&'a str),
        File(&'a str),
    }

    /// Run `harness` under node as `node harness.js settings.js <args>`,
    /// with the page's script as `settings.js`, and return what it printed,
    /// as JSON. `None` when node is missing.
    fn run_under_node(harness: &str, args: &[Arg]) -> Option<serde_json::Value> {
        let dir = tempfile::tempdir().expect("tempdir");
        let harness_path = dir.path().join("harness.js");
        let script = dir.path().join("settings.js");
        std::fs::write(&harness_path, harness).expect("write harness");
        std::fs::write(&script, JS).expect("write script");
        let mut node = std::process::Command::new("node");
        node.arg(&harness_path).arg(&script);
        for (i, arg) in args.iter().enumerate() {
            match arg {
                Arg::Text(text) => node.arg(text),
                Arg::File(text) => {
                    let path = dir.path().join(format!("input-{i}.json"));
                    std::fs::write(&path, text).expect("write input");
                    node.arg(path)
                }
            };
        }
        let output = match node.output() {
            Ok(output) => output,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
            Err(e) => panic!("run node: {e}"),
        };
        assert!(
            output.status.success(),
            "node failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Some(serde_json::from_slice(&output.stdout).expect("harness output is JSON"))
    }

    /// For a test whose harness found no node: fails in CI, else skips.
    fn without_node() {
        assert!(
            std::env::var_os("CI").is_none(),
            "node is required for this test in CI"
        );
        eprintln!("node not found; skipping");
    }

    /// `values` with every number field the form has that it does not name
    /// typed as `1`: a save with an empty number field is not sent.
    fn with_typed_numbers(values: &serde_json::Value) -> serde_json::Value {
        const NUMBER_FIELDS: [&str; 10] = [
            "sess-buffer",
            "sess-backfill",
            "srv-timeout",
            "srv-backfills",
            "diag-live",
            "diag-catalog",
            "iox-clients",
            "web-port",
            "web-live",
            "web-catalog",
        ];
        let mut typed: serde_json::Map<_, _> = NUMBER_FIELDS
            .iter()
            .map(|field| ((*field).to_string(), "1".into()))
            .collect();
        typed.extend(values.as_object().expect("values by name").clone());
        serde_json::Value::Object(typed)
    }

    /// Run the page script under node with a stub DOM whose inputs hold
    /// `values` by name (a number field `1`, any other empty, otherwise), all
    /// unchecked, with one row
    /// per loaded startup session; load `config` as the page's current
    /// config, and return what the form's save would send. `None` when node
    /// is missing.
    fn collect_under_node(
        config: &serde_json::Value,
        values: &serde_json::Value,
    ) -> Option<serde_json::Value> {
        const HARNESS: &str = r"
const vm = require('node:vm');
const fs = require('node:fs');
const [script, config] = [fs.readFileSync(process.argv[2], 'utf8'), fs.readFileSync(process.argv[3], 'utf8')];
const values = JSON.parse(fs.readFileSync(process.argv[4], 'utf8'));
const input = (name) => ({ value: values[name] ?? '', checked: false });
const rows = (JSON.parse(config).startup_session || []).map((_, i) => ({ dataset: { i: String(i) } }));
const document = {
  getElementById: () => ({}),
  getElementsByName: (name) => [input(name)],
  querySelectorAll: (selector) => (selector === '.session-row' ? rows : []),
  addEventListener: () => {},
};
const context = vm.createContext({ document, fetch: () => new Promise(() => {}), console });
vm.runInContext(script, context);
process.stdout.write(vm.runInContext(`current = ${config}; JSON.stringify(collect())`, context));
";
        run_under_node(
            HARNESS,
            &[
                Arg::File(&config.to_string()),
                Arg::File(&with_typed_numbers(values).to_string()),
            ],
        )
    }

    /// Run the page under node with a stub DOM and a stub `fetch` whose `GET`
    /// answers a default config with `ETag: "A"` (`"C"` on every later
    /// `GET`), through `scenario`, and
    /// return each request as `[method, if-match]`, the error text shown and
    /// whether Save is disabled. A `PUT` answers `412` but in these
    /// scenarios: `saved_twice` (each `PUT` saved, answered with no `ETag`
    /// as the daemon answers a save; two saves), `refused_twice` (two
    /// saves), `reload_fails` (the reload after the `412` answers `500`),
    /// `saved_reload_fails` (the save is saved, the reload after it answers
    /// `500`) and
    /// `double_click` (two clicks on one save in flight, which is saved).
    /// `None` when node is missing.
    fn page_under_node(scenario: &str) -> Option<serde_json::Value> {
        const HARNESS: &str = r#"
const vm = require('node:vm');
const fs = require('node:fs');
const script = fs.readFileSync(process.argv[2], 'utf8');
const scenario = process.argv[3];
const config = JSON.parse(fs.readFileSync(process.argv[4], 'utf8'));
const elements = {};
const element = (id) => (elements[id] ??= { hidden: true, disabled: true, textContent: '', innerHTML: '', appendChild: () => {} });
let click = null;
const document = {
  getElementById: element,
  getElementsByName: () => [{ value: '1', checked: false }],
  querySelectorAll: () => [],
  createElement: () => ({ innerHTML: '', firstChild: {} }),
  addEventListener: (_, f) => { click = f; },
};
const requests = [];
let gets = 0;
const ok = (tag) => ({ ok: true, status: 200, headers: { get: (h) => (h === 'etag' ? tag : null) },
  text: async () => JSON.stringify({ config, restart_required: false, path: '/x' }) });
const refused = (status, code, message) => ({ ok: false, status, headers: { get: () => null },
  text: async () => JSON.stringify({ code, message }) });
const tick = () => new Promise((r) => setTimeout(r, 10));
const fetch = async (url, init) => {
  const method = (init && init.method) || 'GET';
  requests.push([method, (init && init.headers && init.headers['if-match']) ?? null]);
  if (method === 'GET') {
    gets++;
    if ((scenario === 'reload_fails' || scenario === 'saved_reload_fails') && gets > 1) return refused(500, 'config', 'config file is not TOML at line 3');
    return ok(gets === 1 ? '"A"' : '"C"');
  }
  if (scenario === 'double_click') { await tick(); return ok(null); }
  if (scenario === 'saved_twice' || scenario === 'saved_reload_fails') return ok(null);
  return refused(412, 'config_changed', 'm');
};
const context = vm.createContext({ document, fetch, console });
vm.runInContext(script, context);
const save = { target: { id: 'save', dataset: {} } };
(async () => {
  await tick();
  if (scenario === 'double_click') {
    await Promise.all([click(save), click(save)]);
  } else if (scenario.endsWith('_twice')) {
    await click(save);
    await tick();
    await click(save);
  } else {
    await click(save);
  }
  await tick();
  process.stdout.write(JSON.stringify({ requests,
    error: element('error').hidden ? null : element('error').textContent,
    saveDisabled: element('save').disabled }));
})().catch((e) => { process.stdout.write(JSON.stringify({ thrown: String(e) })); });
"#;
        let config = crate::config::Config::parse("").expect("parse");
        let config = serde_json::to_string(&config).expect("config as JSON");
        run_under_node(HARNESS, &[Arg::Text(scenario), Arg::File(&config)])
    }

    /// When the reload after a `412` fails, the page says what the daemon
    /// answered and leaves Save disabled, rather than a script error and a
    /// Save button that sends nothing.
    #[test]
    fn a_failed_reload_after_a_refused_save_disables_save() {
        let Some(out) = page_under_node("reload_fails") else {
            return without_node();
        };
        assert_eq!(
            out["error"],
            serde_json::json!("config: config file is not TOML at line 3"),
            "{out}"
        );
        assert_eq!(out["saveDisabled"], serde_json::json!(true), "{out}");
    }

    /// When the reload after a save that was saved fails, the page says the
    /// change was saved as well as why the reload failed.
    #[test]
    fn a_failed_reload_after_a_save_says_it_was_saved() {
        let Some(out) = page_under_node("saved_reload_fails") else {
            return without_node();
        };
        assert!(
            out["error"].as_str().is_some_and(
                |e| e.contains("was saved") && e.contains("config file is not TOML at line 3")
            ),
            "{out}"
        );
        assert_eq!(out["saveDisabled"], serde_json::json!(true), "{out}");
    }

    /// A second click on Save while a save is in flight sends nothing, so a
    /// double click is one save rather than a saved config and a `412` that
    /// says nothing was saved.
    #[test]
    fn save_sends_once_while_a_save_is_in_flight() {
        let Some(out) = page_under_node("double_click") else {
            return without_node();
        };
        assert_eq!(
            out["requests"],
            serde_json::json!([["GET", null], ["PUT", "\"A\""], ["GET", null]]),
            "{out}"
        );
        assert_eq!(out["error"], serde_json::Value::Null, "{out}");
        assert_eq!(out["saveDisabled"], serde_json::json!(false), "{out}");
    }

    /// A save names the `ETag` of the config it was made from: the load's,
    /// then that of the reload after the last save (a save answers no
    /// `ETag`). A save refused as `412` says so and reloads,
    /// and the next save names the reloaded config's `ETag` (`"C"`), not the
    /// one refused.
    #[test]
    fn a_save_names_the_etag_of_the_config_it_was_made_from() {
        let (Some(accepted), Some(refused)) = (
            page_under_node("saved_twice"),
            page_under_node("refused_twice"),
        ) else {
            return without_node();
        };
        assert_eq!(
            accepted["requests"],
            serde_json::json!([
                ["GET", null],
                ["PUT", "\"A\""],
                ["GET", null],
                ["PUT", "\"C\""],
                ["GET", null]
            ]),
            "{accepted}"
        );
        assert_eq!(accepted["error"], serde_json::Value::Null, "{accepted}");
        assert_eq!(
            refused["requests"],
            serde_json::json!([
                ["GET", null],
                ["PUT", "\"A\""],
                ["GET", null],
                ["PUT", "\"C\""],
                ["GET", null]
            ]),
            "{refused}"
        );
        assert!(
            refused["error"]
                .as_str()
                .is_some_and(|e| e.contains("changed since this page loaded it")),
            "{refused}"
        );
    }

    /// Saving the form keeps a section it has no field for and still applies
    /// the fields it has: here the unchecked Alpaca box drops `alpaca`.
    #[test]
    fn saving_the_web_form_keeps_sections_it_has_no_field_for() {
        let config = crate::config::Config::parse(
            "[provider.alpaca]\naccount_type = \"paper\"\n\n\
             [log]\nlevel = \"debug\"\nformat = \"json\"\n",
        )
        .expect("parse");
        let loaded = serde_json::to_value(&config).expect("config as JSON");
        let Some(saved) = collect_under_node(&loaded, &serde_json::json!({})) else {
            return without_node();
        };
        assert_eq!(saved["log"], loaded["log"], "{saved}");
        assert!(saved["provider"].get("alpaca").is_none(), "{saved}");
    }

    /// Saving the form keeps a startup session's `seed`, which has no field,
    /// while the row stays under `live`.
    #[test]
    fn saving_the_web_form_keeps_a_startup_session_seed() {
        let config = crate::config::Config::parse(
            "[provider.alpaca_crypto]\naccount_type = \"paper\"\n\n\
             [[startup_session]]\nprovider = \"alpaca-crypto\"\n\
             symbol = \"BTC/USD\"\nkind = \"trade\"\nseed = false\n",
        )
        .expect("parse");
        let loaded = serde_json::to_value(&config).expect("config as JSON");
        let live = serde_json::json!({ "ss-scope-0": "live" });
        let backfill = serde_json::json!({ "ss-scope-0": "live_backfill" });
        let (Some(kept), Some(dropped)) = (
            collect_under_node(&loaded, &live),
            collect_under_node(&loaded, &backfill),
        ) else {
            return without_node();
        };
        assert_eq!(kept["startup_session"][0]["seed"], false, "{kept}");
        assert!(
            dropped["startup_session"][0].get("seed").is_none(),
            "a row moved to live_backfill drops its seed: {dropped}"
        );
    }

    /// Run the page under node with a stub DOM whose inputs hold `values` by
    /// name (a number field `1`, any other empty, otherwise), load the
    /// config `toml` parses to (as JSON text, as the daemon sends it)
    /// through the page's own `GET`, click Save and return the body the
    /// `PUT` sent, or `{"unsent": <the error shown>}` when it sent none.
    /// `None` when node is missing.
    fn saved_body_under_node(toml: &str, values: &serde_json::Value) -> Option<serde_json::Value> {
        const HARNESS: &str = r"
const vm = require('node:vm');
const fs = require('node:fs');
const script = fs.readFileSync(process.argv[2], 'utf8');
const config = fs.readFileSync(process.argv[3], 'utf8');
const values = JSON.parse(fs.readFileSync(process.argv[4], 'utf8'));
const elements = {};
const element = (id) => (elements[id] ??= { hidden: true, disabled: true, textContent: '', innerHTML: '', appendChild: () => {} });
let click = null;
const document = {
  getElementById: element,
  getElementsByName: (name) => [{ value: values[name] ?? '', checked: false }],
  querySelectorAll: () => [],
  addEventListener: (_, f) => { click = f; },
};
const body = `{\x22config\x22:${config},\x22restart_required\x22:false,\x22path\x22:\x22/x\x22}`;
let sent = null;
const fetch = async (url, init) => {
  if (init && init.method === 'PUT') sent = init.body;
  return { ok: true, status: 200, headers: { get: (h) => (h === 'etag' ? '\x22A\x22' : null) },
    text: async () => body };
};
const context = vm.createContext({ document, fetch, console });
vm.runInContext(script, context);
const tick = () => new Promise((r) => setTimeout(r, 10));
(async () => {
  await tick();
  await click({ target: { id: 'save', dataset: {} } });
  process.stdout.write(sent ?? JSON.stringify({ unsent: element('error').textContent }));
})();
";
        let config = crate::config::Config::parse(toml).expect("parse");
        let config = serde_json::to_string(&config).expect("config as JSON");
        run_under_node(
            HARNESS,
            &[
                Arg::File(&config),
                Arg::File(&with_typed_numbers(values).to_string()),
            ],
        )
    }

    /// A number field left empty (or holding text a number input cannot
    /// read, which it reports as empty) stops the save with a message, rather
    /// than saving `0`: a port of `0` or a cadence of `0` ms is a config
    /// nobody typed.
    #[test]
    fn the_page_does_not_save_an_empty_number_field() {
        let typed = serde_json::json!({ "web-port": "  " });
        let Some(saved) = saved_body_under_node("", &typed) else {
            return without_node();
        };
        assert!(
            saved["unsent"]
                .as_str()
                .is_some_and(|e| e.contains("web-port") && e.contains("empty")),
            "{saved}"
        );
    }

    /// A number field holding text that is not a whole number stops the save
    /// too: `1e-400` would otherwise reach the daemon as `0`, a value nobody
    /// typed, and every number field is a whole number.
    #[test]
    fn the_page_does_not_save_a_number_field_that_is_not_whole() {
        for text in ["1e-400", "1.5"] {
            let typed = serde_json::json!({ "web-live": text });
            let Some(saved) = saved_body_under_node("", &typed) else {
                return without_node();
            };
            assert!(
                saved["unsent"]
                    .as_str()
                    .is_some_and(|e| e.contains("web-live")),
                "{text}: {saved}"
            );
        }
    }

    /// A zero written with any exponent is the whole number 0, and saved.
    #[test]
    fn the_page_saves_zero_written_with_a_large_exponent() {
        let typed = serde_json::json!({ "web-port": "0e401" });
        let Some(saved) = saved_body_under_node("", &typed) else {
            return without_node();
        };
        assert_eq!(saved["web_ui"]["port"], serde_json::json!(0), "{saved}");
    }

    /// The page saves an integer past 2^53 as the daemon sent it or as it was
    /// typed, where a JavaScript number would round it, so a config holding
    /// one is saved unchanged rather than refused.
    #[test]
    fn the_page_saves_large_integers_exactly() {
        let typed = serde_json::json!({ "srv-timeout": "9223372036854775807" });
        let Some(saved) =
            saved_body_under_node("[iceoryx2]\nmax_queries = 9007199254740993\n", &typed)
        else {
            return without_node();
        };
        assert_eq!(
            saved["iceoryx2"]["max_queries"],
            serde_json::json!(9_007_199_254_740_993_u64),
            "{saved}"
        );
        assert_eq!(
            saved["server"]["shutdown_timeout_secs"],
            serde_json::json!(9_223_372_036_854_775_807_u64),
            "{saved}"
        );
    }

    /// A large integer typed with a leading zero is saved as the integer it
    /// is, rather than the page failing to send the save.
    #[test]
    fn the_page_saves_a_large_integer_typed_with_a_leading_zero() {
        let typed = serde_json::json!({ "srv-timeout": "09007199254740993" });
        let Some(saved) = saved_body_under_node("", &typed) else {
            return without_node();
        };
        assert_eq!(
            saved["server"]["shutdown_timeout_secs"],
            serde_json::json!(9_007_199_254_740_993_u64),
            "{saved}"
        );
    }

    /// A large integer typed with a zero fraction or an exponent is saved as
    /// the integer it is, not rounded.
    #[test]
    fn the_page_saves_a_large_integer_typed_in_decimal_or_exponent_form() {
        let typed = serde_json::json!({
            "srv-timeout": "9007199254740993.0",
            "srv-backfills": "9.007199254740995e15",
        });
        let Some(saved) = saved_body_under_node("", &typed) else {
            return without_node();
        };
        assert_eq!(
            saved["server"]["shutdown_timeout_secs"],
            serde_json::json!(9_007_199_254_740_993_u64),
            "{saved}"
        );
        assert_eq!(
            saved["server"]["max_concurrent_backfills"],
            serde_json::json!(9_007_199_254_740_995_u64),
            "{saved}"
        );
    }
}
