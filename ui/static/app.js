"use strict";
const $ = (s, r = document) => r.querySelector(s);
const esc = v => String(v ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const fmt = n => (n === null || n === undefined || n === "" ? "—" : Number(n).toLocaleString());
const big = n => { n = Number(n) || 0; return n >= 1e9 ? (n / 1e9).toFixed(2) + " B" : n >= 1e6 ? (n / 1e6).toFixed(1) + " M" : n >= 1e3 ? (n / 1e3).toFixed(1) + " k" : String(n); };
const bytes = n => { n = Number(n) || 0; return n >= 1e12 ? (n / 1e12).toFixed(1) + " TB" : n >= 1e9 ? (n / 1e9).toFixed(1) + " GB" : n >= 1e6 ? (n / 1e6).toFixed(0) + " MB" : n + " B"; };
const LAYERS = ["bronze", "silver", "gold_backup", "gold"], LCOL = { bronze: "--b", silver: "--s", gold_backup: "--gb", gold: "--g" };
let ME = { role: "viewer" }, timer = null;

const NAV = [["overview", "◈", "Command Center"], ["pipeline", "▶", "Pipelines"], ["monitor", "≋", "Live Monitor"], ["promote", "⇶", "Promote & Chain"], ["tables", "▤", "Table Explorer"],
  ["fwd", "✎", "FE Files"], ["models", "⬡", "Data Models"], ["validate", "✔", "Validate & Reconcile"], ["logs", "☰", "Logs & Jobs"], ["settings", "⚙", "Settings & Check"]];

async function api(path, opts) {
  const o = Object.assign({ headers: { "X-Requested-With": "sweep-ui", "Content-Type": "application/json" } }, opts || {});
  const r = await fetch(path, o);
  let body = null; try { body = await r.json(); } catch (e) { /* not json */ }
  if (!r.ok) { const e = new Error((body && body.detail) || r.statusText); e.status = r.status; throw e; }
  return body;
}
const post = (path, data) => api(path, { method: "POST", body: JSON.stringify(data || {}) });
function toast(msg, err) { const t = document.createElement("div"); t.className = "toast" + (err ? " err" : ""); t.textContent = msg; document.body.appendChild(t); setTimeout(() => t.remove(), 6000); }
const pill = (t, c) => `<span class="pill ${c || ""}">${esc(t)}</span>`;
const sc = s => ({ SUCCESS: "ok", APPLIED: "ok", OK: "ok", FINISHED: "ok", RUNNING: "run", FAILED: "err", ERRORED: "err", ERROR: "err", PENDING: "", STOPPED: "warn" }[String(s).toUpperCase()] || "");
const bar = (p, c) => `<div class="bar ${c || ""}"><b style="width:${Math.max(0, Math.min(100, p || 0))}%"></b></div>`;
const err = e => e && e.error ? `<div class="card err">⚠ ${esc(e.error)}</div>` : "";
const can = need => ({ viewer: 0, operator: 1, admin: 2 }[ME.role] >= { viewer: 0, operator: 1, admin: 2 }[need]);

/* ---- run an action, with a confirmation dialog (typed phrase for gold) ---- */
function runAction(kind, params, label, opts = {}) {
  const gold = JSON.stringify(params).includes('"gold"') && !params.dry_run;
  const dry = params.dry_run || opts.readonly;
  const m = document.createElement("div"); m.className = "modal";
  m.innerHTML = `<div class="card"><h3>${esc(label)}</h3>
    <p class="mut" style="margin-bottom:10px">${dry ? "Read-only / dry run: nothing is written." : "This starts a background job."}</p>
    <div class="log" id="cmd">${esc(kind)} ${esc(JSON.stringify(params))}</div>
    ${gold ? `<p class="err" style="margin:12px 0 6px"><b>This touches GOLD, the live database.</b> Admin role required. Type <b>${esc(ME.gold_phrase)}</b> to confirm:</p><input id="conf" style="width:100%" autocomplete="off">` : ""}
    <div style="margin-top:14px;display:flex;gap:8px;justify-content:flex-end"><button class="btn g" id="cx">Cancel</button><button class="btn ${gold ? "d" : ""}" id="go">Run</button></div></div>`;
  document.body.appendChild(m);
  const go = $("#go", m);
  if (gold) { go.disabled = true; $("#conf", m).oninput = e => go.disabled = e.target.value !== ME.gold_phrase || !can("admin"); }
  else if (!dry && !can("operator")) go.disabled = true;
  $("#cx", m).onclick = () => m.remove();
  go.onclick = async () => {
    try {
      const r = await post("/api/action", { kind, params, confirm: gold ? $("#conf", m).value : undefined });
      toast((r.demo ? "[demo] " : "") + "Started: " + r.command); m.remove();
    } catch (e) { toast(e.message, true); }
  };
}
const actBtn = (kind, params, label, cls, text, ro) => { const id = "b" + Math.random().toString(36).slice(2); setTimeout(() => { const el = document.getElementById(id); if (el) el.onclick = () => runAction(kind, params(), label, { readonly: ro }); }, 0); return `<button id="${id}" class="btn ${cls || ""}">${text}</button>`; };

/* ---- views ---- */
const V = {};
V.overview = async () => {
  const d = await api("/api/overview"), k = d.kpi || {};
  const layerBox = (l, i) => `${i ? '<div class="arrow">➜</div>' : ""}<div class="layer" style="border-top-color:var(${LCOL[l.name]})"><div class="nm" style="color:var(${LCOL[l.name]})">${esc(l.name.toUpperCase())}</div>
    <div class="mut" style="font-size:11px">${esc(l.database)}${l.allow_ddl ? "" : " · DDL refused"}</div>
    ${l.error ? `<div class="err" style="margin-top:10px;font-size:12px">${esc(l.error)}</div>` : `<div style="font-size:24px;font-weight:700;margin:10px 0 2px">${big(l.rows)}</div><div class="mut" style="font-size:12px">rows · ${fmt(l.tables)} tables</div>
    <div style="margin-top:8px;font-size:12px"><span class="dot ${l.last_promote ? sc(l.last_promote.status) : ""}"></span>${l.last_promote ? "last promote " + esc(l.last_promote.at) : "no promote yet"}</div>`}</div>`;
  return `<div class="row">
   <div class="card kpi"><h3>Tables migrated</h3><div class="v">${fmt(k.ok_tables)} <span class="mut" style="font-size:14px">/ ${fmt(k.manifest_tables)}</span></div>${bar(k.manifest_tables ? 100 * k.ok_tables / k.manifest_tables : 0, "ok")}<div class="s">${fmt(k.failed_tables)} failed</div></div>
   <div class="card kpi"><h3>Rows loaded</h3><div class="v">${big(k.rows)}</div><div class="s">bronze, from S3</div></div>
   <div class="card kpi"><h3>Rejected rows</h3><div class="v warn">${fmt(k.rejected)}</div><div class="s">see Table Explorer</div></div>
   <div class="card kpi"><h3>Data volume</h3><div class="v">${bytes(k.bytes)}</div><div class="s">S3 → bronze, zero local disk</div></div></div>
   ${err(k)}<div class="card"><h3>Medallion chain <span class="mut" style="text-transform:none">S3 is read once, into bronze only</span></h3><div class="chain">${d.layers.map(layerBox).join("")}</div></div>
   <div class="row"><div class="card" style="flex:1.4"><h3>Active jobs</h3>${jobsTable(d.jobs)}</div>
   <div class="card"><h3>Needs attention</h3>${(d.failed || []).length ? d.failed.map(f => `<div style="margin-bottom:8px"><span class="dot err"></span><b>${esc(f.t)}</b> failed<div class="mut mono">${esc(f.m)}</div></div>`).join("") : '<span class="dot ok"></span>No failed loads'}</div></div>`;
};
function jobsTable(js, stop) {
  if (!js || !js.length) return '<span class="mut">No jobs.</span>';
  return `<table><tr><th>Job</th><th>Started</th><th>Runtime</th><th>Status</th>${stop ? "<th></th>" : ""}</tr>${js.map(j => `<tr><td>${esc(j.name)}</td><td class="mono">${esc((j.started_at || "").replace("T", " ").slice(5, 16))}</td><td class="mono">${esc(j.runtime)}</td><td>${pill(j.status, sc(j.status))}</td>${stop ? `<td>${j.alive && can("operator") ? `<button class="btn d" style="padding:2px 10px" data-stop="${esc(j.name)}">stop</button>` : ""}</td>` : ""}</tr>`).join("")}</table>`;
}

const STEPS = { oracle: ["extract", "inventory", "gate", "gen-ddl", "apply-ddl", "load-data", "load-obj", "validate"], vsam: ["extract", "inventory", "type-gate", "gen-ddl", "apply-ddl", "apply-obj", "load-data", "validate"] };
let PL = { track: "oracle", step: "load-data" };
V.pipeline = async () => {
  const steps = STEPS[PL.track];
  setTimeout(() => {
    document.querySelectorAll("[data-track]").forEach(e => e.onclick = () => { PL = { track: e.dataset.track, step: "load-data" }; render(); });
    document.querySelectorAll("[data-step]").forEach(e => e.onclick = () => { PL.step = e.dataset.step; render(); });
    const p = () => ({ track: PL.track, step: PL.step, layer: $("#pl-layer").value, workers: $("#pl-w").value, tables: $("#pl-t").value, schemas: $("#pl-s").value, company: $("#pl-c").value,
      dry_run: $("#pl-dry").checked, reload: $("#pl-rl").checked, force_truncate: $("#pl-ft").checked, staging: $("#pl-st").value });
    $("#pl-run").onclick = () => runAction("step", p(), `${PL.track} ${PL.step}`);
    $("#pl-all").onclick = () => runAction("run_all", { track: PL.track, layer: $("#pl-layer").value, workers: $("#pl-w").value }, `run-all ${PL.track}`);
  }, 0);
  return `<div class="tabs">${["oracle", "vsam"].map(t => `<div class="${t === PL.track ? "on" : ""}" data-track="${t}">${t.toUpperCase()} track</div>`).join("")}</div>
  <div class="card"><h3>${steps.length} steps <span class="mut" style="text-transform:none">run-all stops at the first failing step</span></h3><div class="steps">${steps.map((s, i) => `<div class="step ${s === PL.step ? "on" : ""}" data-step="${s}"><div class="c">${i + 1}</div><b>${esc(s)}</b></div>`).join("")}</div></div>
  <div class="card"><h3>Run configuration: ${esc(PL.track)} ${esc(PL.step)}</h3><div class="form">
  <span class="mut">Layer</span><select id="pl-layer">${LAYERS.map(l => `<option ${l === "bronze" ? "selected" : ""}>${l}</option>`).join("")}</select>
  <span class="mut">Workers</span><input id="pl-w" type="number" min="1" max="64" value="8" style="width:90px">
  <span class="mut">Tables</span><input id="pl-t" placeholder="schema.table, schema.table"><span class="mut">Schemas</span><input id="pl-s" placeholder="bss01001, bss01104">
  <span class="mut">Company</span><input id="pl-c" placeholder="(all)"><span class="mut">Staging</span><select id="pl-st"><option value="">default (auto)</option><option>auto</option><option>cluster</option><option>temp</option></select>
  <span class="mut">Options</span><div><label class="f"><input type="checkbox" id="pl-dry" checked> --dry-run</label><label class="f"><input type="checkbox" id="pl-rl"> --reload</label><label class="f"><input type="checkbox" id="pl-ft"> --force-truncate (VSAM)</label></div></div>
  <div style="margin-top:14px;display:flex;gap:8px"><button class="btn" id="pl-run">▶ Run step</button><button class="btn g" id="pl-all">Run all steps…</button></div>
  <p class="mut" style="margin-top:10px;font-size:12px">Layer gold / gold_backup refuse DDL steps unless allowed. Dry run is on by default.</p></div>`;
};

V.monitor = async () => {
  timer = setInterval(() => render(true), 3000);
  const d = await api("/api/monitor"), t = x => x && !x.error ? x : { pct: 0, done: 0, total: 0 };
  const o = t(d.oracle), v = t(d.vsam), W = Array.isArray(d.workers) ? d.workers : [], T = Array.isArray(d.top) ? d.top : [];
  const rate = d.rate || [], mx = Math.max(1, ...rate), pts = rate.map((r, i) => `${i ? "L" : "M"}${20 + i * 12.2},${170 - r / mx * 140}`).join(" ");
  const pct = x => x.pct ?? (x.total ? Math.round(100 * x.done / x.total) : 0);
  return `<div class="row"><div class="card kpi"><h3>Oracle track</h3><div class="v">${pct(o)}%</div>${bar(pct(o))}<div class="s">${fmt(o.done)} / ${fmt(o.total)} tables</div></div>
  <div class="card kpi"><h3>VSAM track</h3><div class="v">${pct(v)}%</div>${bar(pct(v), "ok")}<div class="s">${fmt(v.done)} / ${fmt(v.total)} tables</div></div></div>
  ${err(d.oracle)}${err(d.vsam)}
  <div class="row"><div class="card" style="flex:1.5"><h3>Rows per second <span class="ok">● live 3 s</span></h3>${rate.length ? `<svg viewBox="0 0 616 190" width="100%"><path d="${pts} L${20 + (rate.length - 1) * 12.2},170 L20,170Z" fill="var(--run)" opacity=".2"/><path d="${pts}" fill="none" stroke="var(--run)" stroke-width="2.5"/></svg>` : '<span class="mut">No rate history yet.</span>'}</div>
  <div class="card"><h3>Active workers</h3>${W.length ? `<table>${W.map(w => `<tr><td>${esc(w.id)}</td><td class="mono">${esc(w.table)}</td><td>${esc(w.unit)}</td><td class="n">${fmt(w.rate)}/s</td><td style="width:90px">${bar(w.pct)}</td></tr>`).join("")}</table>` : '<span class="mut">No active workers.</span>'}</div></div>
  <div class="card"><h3>Recently completed</h3>${T.length ? `<table><tr><th>Table</th><th class="n">Rows</th><th class="n">Duration</th></tr>${T.map(x => `<tr><td class="mono">${esc(x.table || x.name)}</td><td class="n">${big(x.rows)}</td><td class="n">${esc(x.dur || x.duration || "")}</td></tr>`).join("")}</table>` : '<span class="mut">Nothing completed yet.</span>'}</div>`;
};

V.promote = async () => {
  const m = await api("/api/promote/matrix");
  setTimeout(() => {
    $("#ch-run").onclick = () => runAction("chain", { until: $("#ch-until").value, skip_models: $("#ch-sm").checked, dry_run: $("#ch-dry").checked }, "chain");
    document.querySelectorAll("[data-hop]").forEach(b => b.onclick = () => { const [f, t] = b.dataset.hop.split(">"); runAction("promote", { from: f, to: t, dry_run: b.dataset.dry === "1" }, `promote ${f} → ${t}`); });
  }, 0);
  const cell = c => c ? `<div class="cell ${c.status === "ok" ? "ok" : c.status === "failed" ? "err" : "run"}" title="${esc(c.error || c.at)}">${c.status === "ok" ? "applied" : c.status}</div>` : '<div class="cell">—</div>';
  const fails = [];
  (m.seqs || []).forEach(s => (m.layers || []).forEach(l => { const c = (m.cells[l] || {})[s]; if (c && c.status === "failed") fails.push(`#${s} → ${l}: ${c.error || ""}`); }));
  return `<div class="card"><h3>Chain <span class="mut" style="text-transform:none">strict sequence order · never deletes rows · gold only on an explicit hop</span></h3>
   <div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap"><select id="ch-until">${["bronze", "silver", "models", "gold_backup", "gold"].map(x => `<option ${x === "gold_backup" ? "selected" : ""}>${x}</option>`).join("")}</select>
   <label class="f"><input type="checkbox" id="ch-sm"> --skip-models</label><label class="f"><input type="checkbox" id="ch-dry" checked> --dry-run</label><button class="btn" id="ch-run">▶ Run chain…</button></div>
   <div style="margin-top:14px;display:flex;gap:8px;flex-wrap:wrap">${[["bronze", "silver"], ["silver", "gold_backup"], ["gold_backup", "gold"]].map(([f, t]) => `<button class="btn g" data-hop="${f}>${t}" data-dry="1">dry-run ${f} → ${t}</button><button class="btn ${t === "gold" ? "d" : ""}" data-hop="${f}>${t}">promote ${f} → ${t}</button>`).join("")}</div></div>
  <div class="card"><h3>Delta × layer status matrix</h3>${Object.values(m.cells || {}).some(x => x && x.error) ? err(Object.values(m.cells).find(x => x.error)) : ""}
   <table><tr><th>Delta seq</th>${(m.layers || []).map(l => `<th>${esc(l)}</th>`).join("")}</tr>${(m.seqs || []).map(s => `<tr><td class="mono">#${esc(s)}</td>${m.layers.map(l => `<td>${cell((m.cells[l] || {})[s])}</td>`).join("")}</tr>`).join("")}</table>
   ${fails.map(f => `<div class="err mono" style="margin-top:8px">${esc(f)}</div>`).join("")}</div>`;
};

let TB = { layer: "bronze", q: "", status: "", sel: null, tab: "history" };
V.tables = async () => {
  const rows = await api(`/api/tables?layer=${TB.layer}&q=${encodeURIComponent(TB.q)}&status=${TB.status}`);
  let det = ""; if (TB.sel) { const d = await api(`/api/tables/detail?layer=${TB.layer}&schema=${TB.sel[0]}&table=${TB.sel[1]}`); det = detail(d); }
  setTimeout(() => {
    $("#tb-q").onchange = e => { TB.q = e.target.value; render(); }; $("#tb-l").onchange = e => { TB.layer = e.target.value; TB.sel = null; render(); }; $("#tb-s").onchange = e => { TB.status = e.target.value; render(); };
    document.querySelectorAll("[data-tbl]").forEach(r => r.onclick = () => { TB.sel = r.dataset.tbl.split("."); render(); });
    document.querySelectorAll("[data-tab]").forEach(r => r.onclick = () => { TB.tab = r.dataset.tab; render(); });
  }, 0);
  return `<div class="row"><div class="card" style="flex:1.6"><div style="display:flex;gap:8px;margin-bottom:10px;flex-wrap:wrap"><input id="tb-q" placeholder="search schema.table…" value="${esc(TB.q)}" style="flex:1">
   <select id="tb-l">${LAYERS.map(l => `<option ${l === TB.layer ? "selected" : ""}>${l}</option>`).join("")}</select><select id="tb-s"><option value="">any status</option><option ${TB.status === "FAILED" ? "selected" : ""}>FAILED</option><option ${TB.status === "SUCCESS" ? "selected" : ""}>SUCCESS</option></select></div>
   ${err(rows)}${Array.isArray(rows) ? `<table><tr><th></th><th>Table</th><th>Track</th><th class="n">Rows</th><th class="n">Rejects</th><th>Last load</th></tr>${rows.map(r => `<tr class="click" data-tbl="${esc(r.schema)}.${esc(r.table)}"><td><span class="dot ${sc(r.status)}"></span></td><td class="mono">${esc(r.schema)}.${esc(r.table)}</td><td>${esc(r.track)}</td><td class="n">${fmt(r.rows_inserted || r.rows_read)}</td><td class="n">${fmt(r.rows_rejected)}</td><td class="mono">${esc(r.at)}</td></tr>`).join("")}</table>` : ""}</div>
   <div class="card">${det || '<span class="mut">Select a table to see its load history, columns and rejects.</span>'}</div></div>`;
};
function detail(d) {
  const T = ["history", "columns", "rejects"];
  const body = TB.tab === "history" ? `<table><tr><th>#</th><th>File</th><th class="n">Read</th><th>Result</th></tr>${(d.history || []).map(h => `<tr><td class="mono">${esc(h.id)}</td><td class="mono">${esc((h.uri || "").split("/").pop())}</td><td class="n">${fmt(h.rows_read)}</td><td>${pill(h.status, sc(h.status))}${h.message ? `<div class="mut mono">${esc(h.message)}</div>` : ""}</td></tr>`).join("")}</table>`
    : TB.tab === "columns" ? (Array.isArray(d.columns) ? `<table>${d.columns.map(c => `<tr><td class="mono">${esc(c.name)}</td><td>${esc(c.type)}</td><td>${esc(c.nullable)}</td></tr>`).join("")}</table>` : err(d.columns))
      : (Array.isArray(d.rejects) && d.rejects.length ? `<div class="log">${esc(JSON.stringify(d.rejects, null, 1))}</div>` : '<span class="mut">No rejects recorded.</span>');
  return `<h3>${esc(TB.sel.join("."))}</h3><div class="tabs" style="margin-bottom:12px">${T.map(t => `<div class="${t === TB.tab ? "on" : ""}" data-tab="${t}">${t}</div>`).join("")}</div>${body}`;
}

V.fwd = async () => {
  const d = await api("/api/fwd"); if (d.error) return err(d);
  setTimeout(() => {
    document.querySelectorAll("[data-fe]").forEach(r => r.onclick = async () => { const s = await api("/api/fwd/sql?name=" + encodeURIComponent(r.dataset.fe)); $("#fe-sql").innerHTML = `<h3>${esc(s.file || "")}</h3><div class="log">${esc(s.sql || s.error)}</div>`; });
    $("#fe-check").onclick = () => runAction("fwd", { op: "check" }, "fwd-ddl check", { readonly: true });
    $("#fe-apply").onclick = () => runAction("fwd", { op: "apply", layer: "silver" }, "fwd-ddl apply --layer silver");
    $("#fe-p1").onclick = () => runAction("fwd", { op: "promote", from: "silver", to: "gold_backup" }, "fwd-ddl promote silver → gold_backup");
    $("#fe-p2").onclick = () => runAction("fwd", { op: "promote", from: "gold_backup", to: "gold" }, "fwd-ddl promote gold_backup → gold");
  }, 0);
  const cnt = l => d.files.filter(f => f[l] === "PENDING").length;
  return `<div class="row">${d.layers.map(l => `<div class="card kpi"><h3>${esc(l)}</h3><div class="v">${d.files.filter(f => f[l] === "APPLIED").length} <span class="mut" style="font-size:14px">applied</span></div><div class="s">${cnt(l)} pending · ${d.files.filter(f => f[l] === "FAILED").length} failed</div></div>`).join("")}</div>
  <div class="row"><div class="card" style="flex:1.5"><h3>Files × layers <span class="mut" style="text-transform:none">bronze never receives FE files</span></h3>
  <table><tr><th>File</th>${d.layers.map(l => `<th>${esc(l)}</th>`).join("")}</tr>${d.files.map(f => `<tr class="click" data-fe="${esc(f.file)}"><td class="mono">${esc(f.file)}</td>${d.layers.map(l => `<td><div class="cell ${({ APPLIED: "ok", FAILED: "err", error: "warn" })[f[l]] || ""}">${esc(f[l] === "APPLIED" ? "applied" : String(f[l]).toLowerCase())}</div></td>`).join("")}</tr>`).join("")}</table>
  <div style="margin-top:14px;display:flex;gap:8px;flex-wrap:wrap"><button class="btn g" id="fe-check">Check pending (dry-run)</button><button class="btn" id="fe-apply">Apply to silver</button><button class="btn g" id="fe-p1">Promote → gold_backup</button><button class="btn d" id="fe-p2">Promote → gold</button></div></div>
  <div class="card" id="fe-sql"><span class="mut">Click a file to read its SQL.</span></div></div>`;
};

V.models = async () => {
  const d = await api("/api/models"); if (d.error) return err(d);
  setTimeout(() => {
    $("#dm-run").onclick = () => runAction("models", { op: "run", with_deps: $("#dm-deps").checked, full: $("#dm-full").checked, dry_run: $("#dm-dry").checked }, "models run");
  }, 0);
  const M = d.models, rowH = 56, cols = { in: 10, mod: 270, out: 530 };
  const ins = [...new Set(M.flatMap(m => m.inputs))], outs = [...new Set(M.flatMap(m => m.outputs))];
  const y = (arr, x) => 20 + arr.indexOf(x) * rowH, H = Math.max(ins.length, M.length, outs.length) * rowH + 40;
  const stc = m => m.last ? ({ SUCCESS: "var(--ok)", FAILED: "var(--err)", RUNNING: "var(--run)" })[m.last.status] || "var(--mut)" : "var(--mut)";
  const box = (x, yy, t, s, c) => `<rect x="${x}" y="${yy}" width="190" height="46" rx="8" fill="var(--card2)" stroke="${c}" stroke-width="1.5"/><text x="${x + 10}" y="${yy + 20}" font-size="12" font-weight="600">${esc(t.slice(0, 26))}</text><text x="${x + 10}" y="${yy + 37}" font-size="10" fill="var(--mut)">${esc(s)}</text>`;
  const svg = `<svg viewBox="0 0 740 ${H}" width="100%"><g stroke="var(--line)" stroke-width="1.5" fill="none">${M.map((m, i) => m.inputs.map(x => `<path d="M200,${y(ins, x) + 23} L270,${20 + i * rowH + 23}"/>`).join("") + m.outputs.map(x => `<path d="M460,${20 + i * rowH + 23} L530,${y(outs, x) + 23}"/>`).join("")).join("")}</g>
   ${ins.map(x => box(cols.in, y(ins, x), x, "input", "var(--s)")).join("")}${M.map((m, i) => box(cols.mod, 20 + i * rowH, m.name, m.last ? m.last.status + " · " + (m.last.at || "") : "never run", stc(m))).join("")}${outs.map(x => box(cols.out, y(outs, x), x, "output", "var(--gb)")).join("")}</svg>`;
  return `<div class="row"><div class="card" style="flex:1.6"><h3>Dependency graph <span class="mut" style="text-transform:none">inputs → models → outputs (run in silver)</span></h3>${svg}</div>
  <div class="card"><h3>Models</h3><table><tr><th>Model</th><th>Last run</th></tr>${M.map(m => `<tr><td class="mono">${esc(m.name)}</td><td>${m.last ? pill(m.last.status, sc(m.last.status)) : '<span class="mut">never</span>'}</td></tr>`).join("")}</table>
  <div style="margin-top:14px"><label class="f"><input type="checkbox" id="dm-deps"> --with-deps</label><label class="f"><input type="checkbox" id="dm-full"> --full</label><label class="f"><input type="checkbox" id="dm-dry" checked> --dry-run</label></div>
  <div style="margin-top:10px"><button class="btn" id="dm-run">▶ Run due models</button></div>${d.runs_error ? `<p class="warn" style="margin-top:8px">silver run log unavailable: ${esc(d.runs_error)}</p>` : ""}</div></div>`;
};

V.validate = async () => {
  const rep = await api("/api/reports");
  setTimeout(() => {
    document.querySelectorAll("[data-val]").forEach(b => b.onclick = () => runAction("validate", { layer: b.dataset.val, exact: $("#v-exact").checked }, "validate " + b.dataset.val, { readonly: true }));
    $("#rc-run").onclick = () => { const [f, t] = $("#rc-hop").value.split(">"); runAction("reconcile", { from: f, to: t, exact: $("#v-exact").checked }, `reconcile ${f} → ${t}`, { readonly: true }); };
  }, 0);
  return `<div class="row">${LAYERS.map(l => `<div class="card kpi" style="border-top:3px solid var(${LCOL[l]})"><h3>${esc(l)}</h3><button class="btn g" data-val="${l}">Run validate</button></div>`).join("")}</div>
  <div class="card"><h3>Reconcile (counts + key hash)</h3><div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap"><select id="rc-hop"><option>bronze>silver</option><option>silver>gold_backup</option><option>gold_backup>gold</option></select><label class="f"><input type="checkbox" id="v-exact"> --exact (default: 1% key sample)</label><button class="btn" id="rc-run">Run reconcile</button></div></div>
  <div class="card"><h3>Excel reports</h3>${err(rep)}${Array.isArray(rep) && rep.length ? `<table>${rep.map(r => `<tr><td class="mono">${esc(r.name)}</td><td class="n">${bytes(r.size)}</td><td class="n"><a href="/api/reports/download?name=${encodeURIComponent(r.name)}" style="color:var(--run)">⬇ download</a></td></tr>`).join("")}</table>` : '<span class="mut">No reports yet. Run validate or reconcile; the verdict is in the job log and the Excel report.</span>'}</div>`;
};

let LG = { file: "" };
V.logs = async () => {
  timer = setInterval(() => render(true), 4000);
  const [js, lg] = await Promise.all([api("/api/jobs"), api("/api/logs" + (LG.file ? "?file=" + encodeURIComponent(LG.file) : ""))]);
  setTimeout(() => { document.querySelectorAll("[data-stop]").forEach(b => b.onclick = async () => { if (!confirm("Stop job " + b.dataset.stop + "?")) return; try { await post("/api/stop", { name: b.dataset.stop }); toast("Stop requested"); render(); } catch (e) { toast(e.message, true); } });
    document.querySelectorAll("[data-log]").forEach(r => r.onclick = () => { LG.file = r.dataset.log; render(); }); }, 0);
  return `<div class="card"><h3>Jobs</h3>${Array.isArray(js) ? js.length ? `<table><tr><th>Job</th><th>Started</th><th>Runtime</th><th>Status</th><th></th></tr>${js.map(j => `<tr class="click" data-log="${esc(j.log_file)}"><td>${esc(j.name)}</td><td class="mono">${esc((j.started_at || "").replace("T", " ").slice(5, 16))}</td><td class="mono">${esc(j.runtime)}</td><td>${pill(j.status, sc(j.status))}</td><td>${j.alive && can("operator") ? `<button class="btn d" style="padding:2px 10px" data-stop="${esc(j.name)}">stop</button>` : ""}</td></tr>`).join("")}</table>` : '<span class="mut">No jobs.</span>' : err(js)}</div>
  <div class="card"><h3>${esc(lg.file || "no log yet")}<span class="ok">● tailing</span></h3>${err(lg)}<div class="log">${(lg.lines || []).map(l => `<div class="${/ERROR|Traceback/.test(l) ? "err" : /WARN/.test(l) ? "warn" : ""}">${esc(l)}</div>`).join("")}</div></div>`;
};

V.settings = async () => {
  const d = await api("/api/settings");
  setTimeout(() => $("#pf").onclick = async () => { $("#pf-out").textContent = "running…"; try { const r = await post("/api/preflight"); $("#pf-out").textContent = r.output; } catch (e) { $("#pf-out").textContent = e.message; } }, 0);
  return `<div class="row"><div class="card"><h3>Pre-flight check</h3><button class="btn" id="pf">↻ Run sweep.py check</button><div class="log" id="pf-out" style="margin-top:12px">Not run yet.</div></div>
  <div class="card"><h3>Layer profiles <span class="mut" style="text-transform:none">sweep_layers.json · no secrets</span></h3>${err(d)}<table><tr><th>Layer</th><th>DB</th><th>DDL</th><th>Lock</th><th>Stmt timeout</th></tr>${(d.layers || []).map(l => `<tr><td style="color:var(${LCOL[l.name]})"><b>${esc(l.name)}</b></td><td class="mono">${esc(l.database)}</td><td>${pill(l.allow_ddl ? "allowed" : "refused", l.allow_ddl ? "ok" : "err")}</td><td class="mono">${esc(l.lock_timeout)}</td><td class="mono">${esc(l.statement_timeout)}</td></tr>`).join("")}</table>
  <h3 style="margin-top:18px">Environment (secrets masked)</h3><table>${Object.entries(d.env || {}).map(([k, v]) => `<tr><td class="mono">${esc(k)}</td><td class="mono">${esc(v)}</td></tr>`).join("")}</table></div></div>`;
};

/* ---- shell ---- */
async function render(quiet) {
  if (quiet && (document.querySelector(".modal") || ["INPUT", "SELECT"].includes((document.activeElement || {}).tagName))) return;
  if (timer) { clearInterval(timer); timer = null; }
  const key = (location.hash || "#overview").slice(1).split("?")[0], nav = NAV.find(n => n[0] === key) || NAV[0];
  $("#nav").innerHTML = NAV.map(([k, ic, n]) => `<a class="nav ${k === nav[0] ? "on" : ""}" href="#${k}"><i>${ic}</i>${n}</a>`).join("");
  $("#title").textContent = nav[2];
  try {
    $("#view").innerHTML = await V[nav[0]]();
    $("#view").querySelectorAll("[data-stop]").forEach(b => { if (!b.onclick) b.onclick = async () => { if (!confirm("Stop job " + b.dataset.stop + "?")) return; try { await post("/api/stop", { name: b.dataset.stop }); toast("Stop requested"); render(); } catch (e) { toast(e.message, true); } }; });
  } catch (e) { $("#view").innerHTML = `<div class="card err">⚠ ${esc(e.message)}${e.status === 401 ? "<br>Sign in through the SSO proxy." : ""}</div>`; }
}
function applyTheme(t) { document.documentElement.dataset.theme = t; localStorage.setItem("sweep-theme", t); }
applyTheme(localStorage.getItem("sweep-theme") || (matchMedia("(prefers-color-scheme: light)").matches ? "light" : "dark"));
$("#theme").onclick = () => applyTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
window.addEventListener("hashchange", () => render());
(async () => {
  try { ME = await api("/api/me"); $("#who").innerHTML = `<b>${esc(ME.user)}</b><br><span class="pill ${ME.role === "admin" ? "err" : ME.role === "operator" ? "warn" : ""}">${esc(ME.role)}</span>`; $("#hdr").innerHTML = ME.demo ? pill("DEMO DATA", "warn") : ""; }
  catch (e) { $("#who").textContent = "not signed in"; }
  render();
})();
