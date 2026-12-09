//! The server-rendered operator page (`maud`).
//!
//! Read-only and **button-less**: the page renders the shell and a small inline
//! bootstrap that subscribes to `GET /api/stream` (SSE) and repaints per-pair
//! panels from each live-state sample, plus a client-side circular buffer
//! driving a tiny latency sparkline per authoritative unit. No external CDN, no
//! JS build step; operator interactivity (the Phase-5 control surface) is a
//! later additive layer (`hx-post`), not present here.
//!
//! **Determinism in presentation:** every ordered quantity is shown
//! per-`(instrument, kind)`. There is no global cross-pair event count,
//! stream position, or merged ordering; `seq` is labelled per-pair and
//! `latency_ns` is marked observability-only.

use maud::{DOCTYPE, Markup, html};

/// `GET /` — the operator shell.
pub(crate) async fn index() -> Markup {
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                title { "datamancerd — introspection" }
                style { (PAGE_CSS) }
            }
            body {
                header {
                    h1 { "datamancerd" }
                    p.sub { "read-only introspection · same-host · per-pair" }
                    p.status { "stream: " span #conn { "connecting…" } " · " a href="/config" { "settings" } }
                    div #banner hidden { "Configuration changed on disk — restart datamancerd to apply." }
                }
                main {
                    section {
                        h2 { "Providers" }
                        div #providers.cards { "—" }
                    }
                    section {
                        h2 { "Authoritative sessions " span.note { "(per (instrument, kind); seq is per pair)" } }
                        div #authoritative { "—" }
                    }
                    section {
                        h2 { "Client sessions" }
                        div #clients { "—" }
                    }
                    section {
                        h2 { "Cache catalog" }
                        div #cache { "—" }
                    }
                }
                script { (maud::PreEscaped(PAGE_JS)) }
            }
        }
    }
}

const PAGE_CSS: &str = r"
:root { color-scheme: light dark; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
body { margin: 0; padding: 1rem 1.25rem; line-height: 1.4; }
header h1 { margin: 0; font-size: 1.4rem; }
.sub { margin: .15rem 0; opacity: .7; }
.status { margin: .15rem 0 1rem; }
#conn { font-weight: 600; }
#banner { background: #b45309; color: #fff; padding: .4rem .6rem; border-radius: 4px; margin: .4rem 0; }
section { margin-bottom: 1.5rem; }
h2 { font-size: 1.05rem; border-bottom: 1px solid currentColor; padding-bottom: .2rem; }
.note { font-weight: 400; font-size: .8rem; opacity: .6; }
table { border-collapse: collapse; width: 100%; font-size: .85rem; }
th, td { text-align: left; padding: .25rem .5rem; border-bottom: 1px solid rgba(127,127,127,.3); }
th { opacity: .7; font-weight: 600; }
canvas { vertical-align: middle; }
";

// The live bootstrap. EventSource over /api/stream; each message is a full
// SystemSnapshot. Panels are repainted per-pair; a per-unit circular buffer
// (capped) feeds a small latency sparkline (client-side history only — no
// server-side history per the snapshot model).
const PAGE_JS: &str = r"
const conn = document.getElementById('conn');
const CAP = 300; // ~5 min @ 1/s
const hist = new Map(); // key -> [latency_ns,...]
function key(s){ return s.instrument.provider + ':' + s.instrument.symbol + ':' + s.kind; }
function esc(v){ return String(v).replace(/[&<>]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;'}[c])); }
// Format a nanosecond duration as a signed, human-readable value. latency_ns is
// rx_ts - source_ts across two clocks (ours and the provider's), so it can be
// negative when the local clock lags the provider's (clock skew, not an error).
function fmtNs(ns){
  if(ns==null) return '—';
  const a=Math.abs(ns), sign=ns<0?'-':'';
  if(a<1e3) return ns+' ns';
  if(a<1e6) return sign+(a/1e3).toFixed(1)+' µs';
  if(a<1e9) return sign+(a/1e6).toFixed(1)+' ms';
  return sign+(a/1e9).toFixed(2)+' s';
}
function spark(arr){
  const c = document.createElement('canvas'); c.width=120; c.height=24;
  const g = c.getContext('2d'); if(!arr.length) return c;
  const max = Math.max(...arr, 1), min = Math.min(...arr, 0);
  g.beginPath();
  arr.forEach((v,i)=>{ const x=i/(CAP-1)*c.width; const y=c.height-(v-min)/(max-min||1)*c.height; i?g.lineTo(x,y):g.moveTo(x,y); });
  g.strokeStyle='currentColor'; g.stroke(); return c;
}
function table(headers, rows){
  const t = document.createElement('table');
  const thead = t.createTHead().insertRow();
  headers.forEach(h=>{ const th=document.createElement('th'); th.textContent=h; thead.appendChild(th); });
  const tb = t.createTBody();
  rows.forEach(r=>{ const tr=tb.insertRow(); r.forEach(cell=>{ const td=tr.insertCell(); if(cell instanceof Node) td.appendChild(cell); else td.innerHTML=esc(cell); }); });
  return t;
}
function paint(snap){
  const prov = document.getElementById('providers'); prov.replaceChildren(
    table(['provider','connection','history_fetches','live_starts','messages','gaps','last_error'],
      (snap.providers||[]).map(p=>[p.provider, p.connection_state, p.history_fetches, p.live_starts, p.messages, p.gaps_emitted, p.last_error??''])));
  const auth = document.getElementById('authoritative');
  const arows = (snap.authoritative_sessions||[]).map(s=>{
    const k = key(s); const h = hist.get(k) || []; if(s.latency_ns!=null){ h.push(s.latency_ns); if(h.length>CAP) h.shift(); hist.set(k,h); }
    return [s.instrument.provider, s.instrument.symbol, s.kind, s.subscriber_refcount, (s.seq_position?.[0] ?? s.seq_position ?? '—'), fmtNs(s.latency_ns), s.gap_count, spark(h)];
  });
  auth.replaceChildren(table(['provider','symbol','kind','refcount','seq (per-pair)','latency (obs, rx−src)','gaps','latency'], arows));
  const cl = document.getElementById('clients');
  cl.replaceChildren(table(['id','subscriptions','buffer occ/cap','dropped'],
    (snap.client_sessions||[]).map(c=>[c.id?.[0]??c.id, (c.subscriptions||[]).map(x=>x.instrument.provider+':'+x.instrument.symbol).join(', '), (c.resume_buffer.occupancy+'/'+c.resume_buffer.capacity), c.resume_buffer.dropped_events])));
  const cache = document.getElementById('cache');
  cache.replaceChildren(table(['provider','symbol','kind','adjustment','events','est_bytes','segments'],
    ((snap.cache&&snap.cache.entries)||[]).map(e=>[e.instrument.provider, e.instrument.symbol, e.kind, e.adjustment, e.event_count, (e.est_bytes??'—'), (e.segments||[]).length])));
}
const es = new EventSource('/api/stream');
es.onopen = () => { conn.textContent = 'live'; };
es.onerror = () => { conn.textContent = 'reconnecting…'; };
es.onmessage = (ev) => {
  try {
    const d = JSON.parse(ev.data);
    document.getElementById('banner').hidden = !d.restart_required;
    paint(d.snapshot);
  } catch (e) {}
};
// The live-state stream already carries the (slow-cadence) cache catalog; the
// dedicated /api/cache endpoint exists for machine consumers.
";

#[cfg(test)]
mod tests {
    use super::PAGE_JS;
    use crate::web::testdata;

    /// The paths the page's JS reads as `<var>.<path>` inside `region`, as
    /// JSON pointers (`e.instrument.symbol` is `/instrument/symbol`).
    fn fields_read(region: &str, var: &str) -> Vec<String> {
        let prefix = format!("{var}.");
        let mut fields = Vec::new();
        let mut rest = region;
        while let Some(at) = rest.find(&prefix) {
            let before = region.len() - rest.len() + at;
            let starts_token = region[..before]
                .chars()
                .next_back()
                .is_none_or(|c| !(c.is_alphanumeric() || c == '_' || c == '.'));
            let tail = &rest[at + prefix.len()..];
            let name: String = tail
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_' || *c == '.')
                .collect();
            let name = name.trim_end_matches('.');
            if starts_token && !name.is_empty() {
                fields.push(format!("/{}", name.replace('.', "/")));
            }
            rest = tail;
        }
        fields
    }

    #[test]
    fn the_cache_table_reads_only_fields_a_catalog_entry_serializes() {
        let entry = testdata::snapshot().cache.entries.remove(0);
        let serialized = serde_json::to_value(&entry).unwrap();
        let start = PAGE_JS
            .find("snap.cache.entries")
            .expect("the page paints the cache catalog");
        let end = start + PAGE_JS[start..].find('\n').unwrap();
        let fields = fields_read(&PAGE_JS[start..end], "e");
        assert!(!fields.is_empty(), "the cache row reads no fields");
        for field in fields {
            assert!(
                serialized.pointer(&field).is_some(),
                "the cache table reads `e{}`, which a catalog entry does not serialize: \
                 {serialized}",
                field.replace('/', ".")
            );
        }
    }

    #[test]
    fn the_cache_table_prints_text_fields_raw() {
        let entry = testdata::snapshot().cache.entries.remove(0);
        let serialized = serde_json::to_value(&entry).unwrap();
        let start = PAGE_JS.find("snap.cache.entries").unwrap();
        let end = start + PAGE_JS[start..].find('\n').unwrap();
        let line = &PAGE_JS[start..end];
        for field in fields_read(line, "e") {
            if serialized
                .pointer(&field)
                .is_some_and(serde_json::Value::is_string)
            {
                let read = format!("e{}", field.replace('/', "."));
                assert!(
                    !line.contains(&format!("JSON.stringify({read})")),
                    "the cache table prints `{read}` in quotes: {line}"
                );
            }
        }
    }
}
