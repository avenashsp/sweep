#!/usr/bin/env python3
"""
sweep_ui.py - the SWEEP web UI in ONE file (HTML, CSS, JS and server inside). Python 3.9+ standard library only: nothing to install.

    python3 sweep_ui.py                      # http://<this-host-ip>:8000   (run from the repository root; uses sweep.py and the engine)
    python3 sweep_ui.py --port 9090          # another port
    python3 sweep_ui.py --demo               # sample data, no database, nothing is run
    python3 sweep_ui.py --host 127.0.0.1     # reachable from this host only

No login: whoever can reach the port can use the UI, including starting and stopping jobs. The network (security group / VPC) is the access
control. What stays: a typed confirmation (PROMOTE GOLD) for anything that writes to gold, a command whitelist with validated arguments (no shell,
no free text), a CSRF header, and an audit log of every action with the client IP (logs/ui_audit.jsonl).
Reads: the sweep_ctl tables of each layer (read-only) and the job registry. Actions: `python3 sweep.py ...` started as background jobs.
"""
import argparse
import ast
import json
import math
import os
import random
import re
import subprocess
import sys
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
try:
    from engine.core.sweep_common import BASE_DIR, query_db_dicts, CTL_SCHEMA
    from engine.pipeline.sweep_layers import load_layers, use_layer, manifest_rows
except ImportError:                      # --demo works even when only this file is present
    BASE_DIR, CTL_SCHEMA = ROOT, "sweep_ctl"
    query_db_dicts = load_layers = use_layer = manifest_rows = None



# =====================================================================================================================
# Front end (served as /, /static/style.css, /static/app.js)
# =====================================================================================================================
STYLE_CSS = r'''
:root{--bg:#0d1117;--side:#010409;--card:#161b22;--card2:#12171e;--line:#262d36;--fg:#e6edf3;--mut:#8b949e;--ok:#3fb950;--warn:#d29922;--err:#f85149;--run:#58a6ff;--inp:#0d1117;--code:#010409;--btn:#238636;--hov:#1f2937;
--b:#cd7f32;--s:#9aa4b2;--gb:#e6b800;--g:#ffd24d;--okbg:#12301c;--errbg:#3b1517;--warnbg:#3a2d0c;--runbg:#0f2744}
[data-theme=light]{--bg:#f6f8fa;--side:#fff;--card:#fff;--card2:#f6f8fa;--line:#d0d7de;--fg:#1f2328;--mut:#656d76;--ok:#1a7f37;--warn:#9a6700;--err:#cf222e;--run:#0969da;--inp:#fff;--code:#f6f8fa;--btn:#1f883d;--hov:#eaeef2;
--b:#a15c1a;--s:#6e7781;--gb:#9a7400;--g:#b58900;--okbg:#dafbe1;--errbg:#ffebe9;--warnbg:#fff8c5;--runbg:#ddf4ff}
*{box-sizing:border-box;margin:0;padding:0}
body{font:14px/1.45 Inter,system-ui,Segoe UI,Arial,sans-serif;background:var(--bg);color:var(--fg);display:flex;min-height:100vh}
aside{width:220px;background:var(--side);border-right:1px solid var(--line);padding:16px 10px;flex:none;position:sticky;top:0;height:100vh;overflow:auto}
.logo{font-weight:800;font-size:18px;padding:4px 10px 16px}.logo span{color:var(--gb)}
.nav{display:flex;gap:10px;padding:9px 12px;border-radius:8px;color:var(--mut);margin-bottom:2px;cursor:pointer;text-decoration:none}
.nav:hover{background:var(--hov)}.nav.on{background:var(--hov);color:var(--fg);font-weight:600}.nav i{font-style:normal;width:16px;text-align:center}
main{flex:1;min-width:0}header{height:56px;border-bottom:1px solid var(--line);display:flex;align-items:center;padding:0 24px;gap:12px;position:sticky;top:0;background:var(--bg);z-index:5}
header h1{font-size:18px}.sp{flex:1}.content{padding:20px 24px;display:flex;flex-direction:column;gap:16px}
.pill{padding:2px 10px;border-radius:99px;font-size:12px;font-weight:600;border:1px solid var(--line);background:var(--card);white-space:nowrap}
.ok{color:var(--ok)}.warn{color:var(--warn)}.err{color:var(--err)}.run{color:var(--run)}.mut{color:var(--mut)}
.pill.ok{background:var(--okbg)}.pill.err{background:var(--errbg)}.pill.warn{background:var(--warnbg)}.pill.run{background:var(--runbg)}
.btn{padding:7px 14px;border-radius:7px;background:var(--btn);color:#fff;font-weight:600;border:0;cursor:pointer;font-size:13px}.btn.g{background:var(--card);color:var(--fg);border:1px solid var(--line)}.btn.d{background:#b62324}.btn:disabled{opacity:.45;cursor:not-allowed}
.fgrid{display:grid;gap:10px}.frow{display:grid;grid-template-columns:210px 1fr;gap:12px;align-items:start;padding:6px 0;border-bottom:1px solid var(--line)}
.row{display:flex;gap:16px;flex-wrap:wrap}.row>*{flex:1;min-width:260px}.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px}
.card h3{font-size:12px;text-transform:uppercase;letter-spacing:.8px;color:var(--mut);margin-bottom:12px;font-weight:600;display:flex;justify-content:space-between;gap:8px}
.kpi .v{font-size:28px;font-weight:700}.kpi .s{color:var(--mut);font-size:12px}
table{width:100%;border-collapse:collapse;font-size:13px}th{text-align:left;color:var(--mut);font-size:11px;text-transform:uppercase;letter-spacing:.6px;padding:6px 8px;border-bottom:1px solid var(--line)}
td{padding:7px 8px;border-bottom:1px solid var(--line)}.n{text-align:right;font-variant-numeric:tabular-nums}tr.click{cursor:pointer}tr.click:hover{background:var(--hov)}
.mono{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:12px}
.bar{height:8px;background:var(--line);border-radius:4px;overflow:hidden}.bar>b{display:block;height:100%;background:var(--run)}.bar.ok>b{background:var(--ok)}
.chain{display:flex;align-items:stretch;flex-wrap:wrap;gap:0}.layer{flex:1;min-width:170px;border-radius:10px;padding:14px;border:1px solid var(--line);background:var(--card2);border-top-width:3px}
.layer .nm{font-weight:800}.arrow{width:56px;display:flex;align-items:center;justify-content:center;color:var(--run);font-size:22px}
.dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:6px;background:var(--mut)}.dot.ok{background:var(--ok)}.dot.err{background:var(--err)}.dot.run{background:var(--run)}.dot.warn{background:var(--warn)}
.cell{text-align:center;padding:4px;border-radius:5px;font-size:12px;font-weight:600;background:var(--line);color:var(--mut)}.cell.ok{background:var(--okbg);color:var(--ok)}.cell.run{background:var(--runbg);color:var(--run)}.cell.err{background:var(--errbg);color:var(--err)}.cell.warn{background:var(--warnbg);color:var(--warn)}
.log{background:var(--code);border:1px solid var(--line);border-radius:8px;padding:12px;font:12px/1.6 ui-monospace,Menlo,monospace;white-space:pre-wrap;overflow:auto;max-height:520px}
input,select{background:var(--inp);color:var(--fg);border:1px solid var(--line);border-radius:6px;padding:6px 10px;font-size:13px}
label.f{display:inline-flex;gap:6px;align-items:center;margin:2px 10px 2px 0}.form{display:grid;grid-template-columns:140px 1fr;gap:10px;align-items:center}
.tabs{display:flex;gap:4px;border-bottom:1px solid var(--line)}.tabs div{padding:8px 14px;color:var(--mut);border-bottom:2px solid transparent;cursor:pointer}.tabs .on{color:var(--fg);border-color:var(--run)}
.steps{display:flex;gap:8px;flex-wrap:wrap}.step{flex:1;min-width:90px;text-align:center;padding:10px 4px;border-radius:8px;background:var(--card2);border:1px solid var(--line);font-size:12px;cursor:pointer}.step.on{border-color:var(--run)}
.step .c{width:26px;height:26px;border-radius:50%;margin:0 auto 6px;display:flex;align-items:center;justify-content:center;font-weight:700;background:var(--line)}
.modal{position:fixed;inset:0;background:#0009;display:flex;align-items:center;justify-content:center;z-index:20}.modal .card{width:520px;max-width:92vw}
.toast{position:fixed;right:20px;bottom:20px;background:var(--card);border:1px solid var(--line);border-left:4px solid var(--run);padding:12px 16px;border-radius:8px;z-index:30;max-width:480px}
.toast.err{border-left-color:var(--err)}svg text{fill:var(--fg);font-family:inherit}
@media(max-width:900px){aside{display:none}}
'''

APP_JS = r'''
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
  const pv = params.values || {};
  const dry = params.dry_run || pv["--dry-run"] || opts.readonly;
  const gold = (pv["--layer"] === "gold" || JSON.stringify(params).includes('"gold"')) && !dry;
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

let PL = { track: "oracle", step: "load-data", vals: {}, spec: null, adv: false };
V.pipeline = async () => {
  if (!PL.spec) PL.spec = await api("/api/spec");
  const sp = PL.spec, steps = sp.steps[PL.track], key = `${PL.track} ${PL.step}`, fields = sp.fields[key] || [];
  const vals = PL.vals[key] = PL.vals[key] || { "--layer": "bronze", "--dry-run": true };
  const show = f => !f.when || f.when.includes(vals["--layer"]);
  const field = f => {
    const v = vals[f.flag], id = "ff" + f.flag.replace(/-/g, "_");
    let inp;
    if (f.kind === "flag") inp = `<label class="f"><input type="checkbox" data-flag="${f.flag}" ${v ? "checked" : ""}> <span class="mono">${esc(f.flag)}</span></label>`;
    else if (f.kind === "choice") inp = `<select data-flag="${f.flag}">${f.flag === "--layer" ? "" : '<option value="">(default)</option>'}${f.choices.map(c => `<option ${c === v ? "selected" : ""}>${esc(c)}</option>`).join("")}</select>`;
    else if (f.kind === "int" || f.kind === "float") inp = `<input type="number" min="0" ${f.kind === "float" ? 'step="any"' : ""} data-flag="${f.flag}" value="${esc(v ?? "")}" placeholder="${f.default !== undefined ? esc(f.default) + " (default)" : ""}" style="width:150px">`;
    else inp = `<input data-flag="${f.flag}" value="${esc(v ?? "")}" placeholder="${f.kind === "rows" ? "number or all" : f.flag === "--tables" || f.flag === "--exclude-tables" ? "schema.table, schema.table" : ""}" style="width:100%">`;
    return `<div class="frow" data-when="${f.when ? f.when.join(",") : ""}" style="${show(f) ? "" : "display:none"}"><div><b>${esc(f.label)}</b><div class="mono mut">${f.kind === "flag" ? "" : esc(f.flag)}</div></div><div>${inp}<div class="mut" style="font-size:11px;margin-top:2px">${esc(f.hint)}</div></div></div>`;
  };
  const common = fields.filter(f => !f.adv), adv = fields.filter(f => f.adv);
  const collect = () => {
    const o = {}; document.querySelectorAll("[data-flag]").forEach(el => {
      const fl = el.dataset.flag, row = el.closest(".frow");
      if (row && row.style.display === "none") return;
      const v = el.type === "checkbox" ? el.checked : el.value.trim();
      if (v !== "" && v !== false) o[fl] = v;
    }); return o;
  };
  const preview = () => {
    const o = collect(), parts = ["python3 sweep.py", PL.track, PL.step];
    fields.forEach(f => { if (o[f.flag] === undefined) return; parts.push(f.flag); if (f.kind !== "flag") parts.push(String(o[f.flag]).replace(/\s*,\s*/g, ",")); });
    const el = $("#pl-prev"); if (el) el.textContent = parts.join(" ");
  };
  setTimeout(() => {
    document.querySelectorAll("[data-track]").forEach(e => e.onclick = () => { PL.track = e.dataset.track; PL.step = "load-data"; render(); });
    document.querySelectorAll("[data-step]").forEach(e => e.onclick = () => { PL.step = e.dataset.step; render(); });
    const form = $("#pl-form");
    const sync = () => {
      const le = document.querySelector('[data-flag="--layer"]'), layer = le ? le.value : "";
      document.querySelectorAll(".frow[data-when]").forEach(r => { if (r.dataset.when) r.style.display = r.dataset.when.split(",").includes(layer) ? "" : "none"; });
      PL.vals[key] = collect(); preview();
    };
    form.addEventListener("input", sync); form.addEventListener("change", sync);
    $("#pl-adv").addEventListener("toggle", e => { PL.adv = e.target.open; });
    preview();
    $("#pl-run").onclick = () => runAction("step", { track: PL.track, step: PL.step, values: collect() }, `${PL.track} ${PL.step}`);
    $("#pl-all").onclick = () => {
      const ra = new Set((sp.fields["run-all " + PL.track] || []).map(f => f.flag)), o = {};
      Object.entries(collect()).forEach(([k, v]) => { if (ra.has(k)) o[k] = v; });
      runAction("run_all", { track: PL.track, values: o }, `run-all ${PL.track} (all steps)`);
    };
  }, 0);
  return `<div class="tabs">${["oracle", "vsam"].map(t => `<div class="${t === PL.track ? "on" : ""}" data-track="${t}">${t.toUpperCase()} track</div>`).join("")}</div>
  <div class="card"><h3>${steps.length} steps <span class="mut" style="text-transform:none">run-all stops at the first failing step</span></h3><div class="steps">${steps.map((s, i) => `<div class="step ${s === PL.step ? "on" : ""}" data-step="${s}"><div class="c">${i + 1}</div><b>${esc(s)}</b></div>`).join("")}</div></div>
  <div class="card"><h3>Options for: ${esc(PL.track)} ${esc(PL.step)} <span class="mut" style="text-transform:none">only the flags this step accepts</span></h3>
  <div id="pl-form"><div class="fgrid">${common.map(field).join("")}</div>
  ${adv.length ? `<details id="pl-adv" ${PL.adv ? "open" : ""} style="margin-top:12px"><summary style="cursor:pointer;color:var(--run);font-weight:600">Advanced options (${adv.length})</summary><div class="fgrid" style="margin-top:10px">${adv.map(field).join("")}</div></details>` : '<details id="pl-adv" style="display:none"></details>'}</div>
  <h3 style="margin-top:16px">Command</h3><div class="log" id="pl-prev" style="max-height:none"></div>
  <div style="margin-top:14px;display:flex;gap:8px"><button class="btn" id="pl-run">▶ Run step</button><button class="btn g" id="pl-all">Run all steps…</button></div>
  <p class="mut" style="margin-top:10px;font-size:12px">Dry run is on by default. Jobs run in the background (see Logs &amp; Jobs). A step on gold asks for the typed confirmation.</p></div>`;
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
  } catch (e) { $("#view").innerHTML = `<div class="card err">⚠ ${esc(e.message)}</div>`; }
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
'''

INDEX_HTML = """<!doctype html>
<html lang="en" data-theme="dark"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SWEEP UI</title><link rel="stylesheet" href="/static/style.css"></head>
<body><aside><div class="logo">SWEEP<span>·</span>UI</div><nav id="nav"></nav>
<div class="card" style="margin:16px 4px 0;padding:10px;font-size:12px" id="who">…</div></aside>
<main><header><h1 id="title"></h1><span class="sp"></span><span id="hdr"></span>
<button class="btn g" id="theme" title="Toggle dark / light">☾ / ☀</button></header>
<div class="content" id="view">Loading…</div></main>
<script src="/static/app.js"></script></body></html>
"""


# =====================================================================================================================
# Actions: structured request -> argv of `python3 sweep.py ...` (whitelisted, validated, never a shell string)
# =====================================================================================================================
LAYERS = ("bronze", "silver", "gold_backup", "gold")
GOLD_PHRASE = "PROMOTE GOLD"
# Flags per track and step, copied from the sweep.py parsers (tests/test_ui.py checks every flag still exists there).
# kind: flag | int | float | text | rows | choice; adv = shown under "Advanced"; when = only for these layers.
FLAG_SPEC = json.loads(r'''
{"steps":{"oracle":["extract","inventory","gate","gen-ddl","apply-ddl","load-data","load-obj","validate"],"vsam":["extract","inventory","type-gate","gen-ddl","apply-ddl","apply-obj","load-data","validate"]},"fields":{
"oracle extract":[{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific dump file path","adv":true},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated owners to filter","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"oracle inventory":[{"flag":"--s3","kind":"text","label":"S3 location","hint":"Target S3 prefix","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated owners","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 file (full URI, key suffix or file name)","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 file name (basename)","adv":true}],
"oracle gate":[{"flag":"--rows","kind":"int","label":"Rows per file","hint":"Rows to sample per file","adv":false,"default":1000},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--max-tables","kind":"int","label":"Max tables","hint":"Limit number of tables tested","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 file (full URI, key suffix or file name)","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 file name (basename)","adv":true}],
"oracle gen-ddl":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated owners","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"oracle apply-ddl":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas","adv":false},{"flag":"--skip-meta","kind":"flag","label":"Skip meta","hint":"Skip re-deploying sweep_meta.sql","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated schemas / owners (case-insensitive)","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"oracle load-data":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers","adv":false,"default":4},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Simulate load","adv":false},{"flag":"--reload","kind":"flag","label":"Reload files","hint":"Force reloading/upserting files even if previously loaded","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to exclude","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 URI to load","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 filename/basename to load","adv":true},{"flag":"--gate-pass","kind":"flag","label":"Only gate-passed tables","hint":"Load only passed tables","adv":true},{"flag":"--limit-files","kind":"int","label":"Limit files","hint":"Limit files loaded","adv":true},{"flag":"--max-size-mb","kind":"float","label":"Max file size MB","hint":"Filter files with size <= max_size_mb","adv":true},{"flag":"--min-size-mb","kind":"float","label":"Min file size MB","hint":"Filter files with size >= min_size_mb","adv":true},{"flag":"--max-rejects","kind":"int","label":"Max rejects per file","hint":"Fail a file when this many rows are rejected (default 0 = never fail; N = fail the file at N rejects)","adv":true},{"flag":"--fast-bulk","kind":"flag","label":"Fast bulk COPY","hint":"Direct COPY (no temp staging) into BARE tables (no key, FK, CHECK, index or trigger), empty or not - part files of one table; registered as full copies (no bad-row isolation)","adv":true},{"flag":"--chunk-rows","kind":"int","label":"Rows per chunk","hint":"Records per chunk for staged loads of big files (default 1,000,000; 0 = never chunk)","adv":true},{"flag":"--chunk-min-mb","kind":"float","label":"Chunk from MB","hint":"Only files at least this big (compressed MB) are chunked (default 256)","adv":true},{"flag":"--staging","kind":"choice","label":"Staging","hint":"Where big staging tables live: temp (TEMP tables on the instance's LOCAL disk), cluster (UNLOGGED tables in schema sweep_stage on the cluster volume) or auto = cluster for big work, temp for small \u2026","adv":true,"choices":["auto","cluster","temp"]},{"flag":"--staging-min-mb","kind":"float","label":"Staging min MB","hint":"auto staging uses the cluster volume from this size on: compressed MB of an S3 file (load) / uncompressed MB of the source delta or table (promote). Default 256; env SWEEP_STAGING_MIN_MB","adv":true},{"flag":"--plain-insert","kind":"flag","label":"Plain insert","hint":"Delta batches: INSERT ... ON CONFLICT DO NOTHING per batch (sorted by partition key + primary key); only clashing rows are probed and upserted","adv":true},{"flag":"--skip-batches","kind":"int","label":"Skip batches","hint":"Delta batches: do not load the first N batches (committed by an earlier run)","adv":true},{"flag":"--stop-after-batches","kind":"int","label":"Stop after batches","hint":"Delta batches: stop after batch N (partial load; continue later with --skip-batches N)","adv":true},{"flag":"--full","kind":"flag","label":"Full copy (no delta)","hint":"Do not capture the applied delta: the promote hop copies the whole table","adv":true},{"flag":"--trigger-mode","kind":"choice","label":"Trigger mode","hint":"How triggers are switched off while loading","adv":true,"choices":["auto","replica","disable"]}],
"oracle load-obj":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--stage","kind":"choice","label":"Object stage","hint":"","adv":false,"choices":["all","pk","alter","index","fk","validate","views","triggers"]},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--only-loaded","kind":"flag","label":"Only loaded tables","hint":"Only load objects for tables with loaded data (default: all tables)","adv":true},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated schemas / owners (case-insensitive)","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"oracle validate":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--exact-counts","kind":"flag","label":"Exact counts","hint":"Perform exact count(*) queries","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific master Oracle SQL dump file path","adv":true},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated schemas / owners (case-insensitive)","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"vsam extract":[{"flag":"--copybook","kind":"text","label":"Copybooks","hint":"Comma-separated copybook files (name with or without extension)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false}],
"vsam inventory":[{"flag":"--s3","kind":"text","label":"S3 location","hint":"Target S3 prefix","adv":false},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated companies","adv":false},{"flag":"--tbl-col","kind":"choice","label":"Column names from","hint":"Table column names: S3 file headers (default) or mapped copybook column names","adv":false,"choices":["headers","copybook"]},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--agile-mode","kind":"choice","label":"AGILETIC mode","hint":"AGILETIC source company only. cpy (default): handled like every other company (columns, key and types from the copybook; a file with no copybook follows the normal no-copybook path). infer: the \u2026","adv":false,"choices":["cpy","infer"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 file (full URI, key suffix or file name)","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 file name (basename)","adv":true}],
"vsam type-gate":[{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers","adv":false,"default":4},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated company tokens to filter","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--rows","kind":"rows","label":"Rows per file","hint":"Rows to read per file: a number or 'all' (default: ALL rows; use a number to read fewer)","adv":false},{"flag":"--agile-mode","kind":"choice","label":"AGILETIC mode","hint":"AGILETIC source company only. cpy (default): handled like every other company (columns, key and types from the copybook; a file with no copybook follows the normal no-copybook path). infer: the \u2026","adv":false,"choices":["cpy","infer"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 file (full URI, key suffix or file name)","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 file name (basename)","adv":true}],
"vsam gen-ddl":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated companies","adv":false},{"flag":"--execute","kind":"flag","label":"Execute DDL","hint":"Execute generated pre-load DDL","adv":false},{"flag":"--agile-mode","kind":"choice","label":"AGILETIC mode","hint":"AGILETIC source company only. cpy (default): handled like every other company (columns, key and types from the copybook; a file with no copybook follows the normal no-copybook path). infer: the \u2026","adv":false,"choices":["cpy","infer"]},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"vsam apply-ddl":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--skip-meta","kind":"flag","label":"Skip meta","hint":"Skip sweep_meta.sql","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"vsam apply-obj":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--exclude","kind":"text","label":"Exclude tables (keys)","hint":"Alias of --exclude-tables: tables left keyless","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"vsam load-data":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers","adv":false,"default":4},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated companies","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--force-truncate","kind":"flag","label":"Force truncate","hint":"Allow replacing a table that already has rows and no PK in a PARTIAL run (--company/--tables/--limit-files); full runs replace such tables automatically","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--reload","kind":"flag","label":"Reload files","hint":"Load files again even when their S3 LastModified/ETag/size are unchanged","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--limit-files","kind":"int","label":"Limit files","hint":"Limit files loaded","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 file (full URI, key suffix or file name)","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 file name (basename)","adv":true},{"flag":"--full","kind":"flag","label":"Full copy (no delta)","hint":"Do not capture the applied delta: the promote hop copies the whole table","adv":true},{"flag":"--max-rejects","kind":"int","label":"Max rejects per file","hint":"Fail a file when this many rows are rejected (default 0 = never fail; N = fail the file at N rejects)","adv":true},{"flag":"--staging","kind":"choice","label":"Staging","hint":"Where big staging tables live: temp (TEMP tables on the instance's LOCAL disk), cluster (UNLOGGED tables in schema sweep_stage on the cluster volume) or auto = cluster for big work, temp for small \u2026","adv":true,"choices":["auto","cluster","temp"]},{"flag":"--staging-min-mb","kind":"float","label":"Staging min MB","hint":"auto staging uses the cluster volume from this size on: compressed MB of an S3 file (load) / uncompressed MB of the source delta or table (promote). Default 256; env SWEEP_STAGING_MIN_MB","adv":true}],
"vsam validate":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--exact-counts","kind":"flag","label":"Exact counts","hint":"Exact row count queries","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--schema","kind":"text","label":"Schema","hint":"Validate only this schema","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated company tokens","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"run-all oracle":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers (default: 4)","adv":false,"default":4},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"run-all vsam":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers (default: 4)","adv":false,"default":4},{"flag":"--force-truncate","kind":"flag","label":"Force truncate","hint":"Pass --force-truncate to the VSAM load step","adv":false},{"flag":"--agile-mode","kind":"choice","label":"AGILETIC mode","hint":"AGILETIC source company only. cpy (default): handled like every other company (columns, key and types from the copybook; a file with no copybook follows the normal no-copybook path). infer: the \u2026","adv":false,"choices":["cpy","infer"]},{"flag":"--skip-apply-obj","kind":"flag","label":"Skip keys (apply-obj)","hint":"VSAM: skip Step 06 (primary keys): every VSAM table is loaded keyless","adv":false},{"flag":"--tbl-col","kind":"choice","label":"Column names from","hint":"VSAM table column names: S3 file headers (default) or copybook column names","adv":false,"choices":["headers","copybook"]},{"flag":"--rows","kind":"rows","label":"Rows per file","hint":"Rows per file for the VSAM type gate (Step 03): a number or 'all'","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated company tokens","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"run-all all":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold_backup","gold"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold_backup or gold (required for steps that touch a database)","adv":false},{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers (default: 4)","adv":false,"default":4},{"flag":"--force-truncate","kind":"flag","label":"Force truncate","hint":"Pass --force-truncate to the VSAM load step","adv":false},{"flag":"--agile-mode","kind":"choice","label":"AGILETIC mode","hint":"AGILETIC source company only. cpy (default): handled like every other company (columns, key and types from the copybook; a file with no copybook follows the normal no-copybook path). infer: the \u2026","adv":false,"choices":["cpy","infer"]},{"flag":"--skip-apply-obj","kind":"flag","label":"Skip keys (apply-obj)","hint":"VSAM: skip Step 06 (primary keys): every VSAM table is loaded keyless","adv":false},{"flag":"--tbl-col","kind":"choice","label":"Column names from","hint":"VSAM table column names: S3 file headers (default) or copybook column names","adv":false,"choices":["headers","copybook"]},{"flag":"--rows","kind":"rows","label":"Rows per file","hint":"Rows per file for the VSAM type gate (Step 03): a number or 'all'","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated company tokens","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--allow-ddl","kind":"flag","label":"Allow DDL","hint":"Allow DDL (tables, keys, indexes, views, triggers) on a layer with allow_ddl=false (gold_backup, gold)","adv":false,"when":["gold_backup","gold"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}]
}}''')
_LIST = re.compile(r"^[A-Za-z0-9_.,*-]{1,2000}$")
_NAME = re.compile(r"^[A-Za-z0-9_.-]{1,120}$")
_TEXT = re.compile(r"^[A-Za-z0-9_.,*:/@=+~#%-]{1,2000}$")
_NUM = re.compile(r"^\d{1,9}$")
_FLOAT = re.compile(r"^\d{1,9}(\.\d{1,4})?$")


class ActionError(ValueError):
    pass


def _a_layer(v, field="layer"):
    if v not in LAYERS:
        raise ActionError(f"{field}: must be one of {', '.join(LAYERS)}")
    return v


def _list(v, field):
    if v in (None, ""):
        return None
    if not isinstance(v, str) or not _LIST.match(v):
        raise ActionError(f"{field}: letters, digits, _ . , * - only")
    return v


def _workers(v):
    if v in (None, ""):
        return None
    try:
        n = int(v)
    except (TypeError, ValueError):
        raise ActionError("workers: integer 1-64")
    if not 1 <= n <= 64:
        raise ActionError("workers: integer 1-64")
    return str(n)


def _opt(argv, p, key, flag, kind="flag"):
    v = p.get(key)
    if kind == "flag":
        if v is True:
            argv.append(flag)
    elif kind == "list":
        v = _list(v, key)
        if v:
            argv += [flag, v]
    elif kind == "workers":
        v = _workers(v)
        if v:
            argv += [flag, v]
    elif kind == "choice":
        if v:
            if v not in ("auto", "cluster", "temp"):
                raise ActionError(f"{key}: auto|cluster|temp")
            argv += [flag, v]


def build_flags(key, values, a):
    """Validates `values` ({flag: value}) against FLAG_SPEC['fields'][key] and appends the flags to argv list `a`. Unknown flags are refused."""
    spec = {f["flag"]: f for f in FLAG_SPEC["fields"][key]}
    if not isinstance(values, dict):
        raise ActionError("values: object expected")
    bad = [k for k in values if k not in spec]
    if bad:
        raise ActionError(f"not valid for '{key}': {', '.join(sorted(map(str, bad)))}")
    if "--layer" in spec:
        _a_layer(values.get("--layer"))
    for flag, f in spec.items():
        v = values.get(flag)
        if v in (None, "", False):
            continue
        k = f["kind"]
        if k == "flag":
            if v is not True:
                raise ActionError(f"{flag}: true/false")
            a.append(flag)
            continue
        v = str(v).strip()
        if k == "choice":
            if v not in f["choices"]:
                raise ActionError(f"{flag}: one of {', '.join(f['choices'])}")
        elif k == "int":
            if not _NUM.match(v) or (flag == "--workers" and not 1 <= int(v) <= 64):
                raise ActionError(f"{flag}: whole number" + (" 1-64" if flag == "--workers" else ""))
        elif k == "float":
            if not _FLOAT.match(v):
                raise ActionError(f"{flag}: number")
        elif k == "rows":
            if not (_NUM.match(v) or v.lower() == "all"):
                raise ActionError(f"{flag}: a number or 'all'")
        else:
            v = re.sub(r"\s*,\s*", ",", v)
            if not _TEXT.match(v) or v.startswith("-"):
                raise ActionError(f"{flag}: letters, digits and _ . , * : / @ = + ~ # % - only (not starting with -)")
        a += [flag, v]
    return a


def build(kind, p):
    """Returns (argv_after_sweep_py, touches_gold, mutating, label). Raises ActionError."""
    p = p or {}
    a, gold, mut = [], False, True
    if kind == "step":
        track, step, vals = p.get("track"), p.get("step"), p.get("values") or {}
        key = f"{track} {step}"
        if key not in FLAG_SPEC["fields"]:
            raise ActionError("track/step not allowed")
        a = build_flags(key, vals, [track, step])
        gold = vals.get("--layer") == "gold"
        mut = not vals.get("--dry-run")
        label = f"{track} {step} --layer {vals.get('--layer', '-')}"
    elif kind == "run_all":
        track, vals = p.get("track"), p.get("values") or {}
        if track not in ("oracle", "vsam", "all"):
            raise ActionError("track: oracle|vsam|all")
        a = build_flags(f"run-all {track}", vals, ["run-all", "--track", track])
        gold = vals.get("--layer") == "gold"
        mut = not vals.get("--dry-run")
        label = f"run-all {track}"
    elif kind == "promote":
        frm, to = _a_layer(p.get("from"), "from"), _a_layer(p.get("to"), "to")
        if LAYERS.index(to) != LAYERS.index(frm) + 1:
            raise ActionError("promote moves ONE hop: to must be the layer after from")
        a = ["promote", "--from", frm, "--to", to]
        gold = to == "gold"
        for k, f, t in (("tables", "--tables", "list"), ("schemas", "--schemas", "list"), ("workers", "--workers", "workers"),
                        ("dry_run", "--dry-run", "flag"), ("full", "--full", "flag"), ("allow_ddl", "--allow-ddl", "flag"),
                        ("staging", "--staging", "choice")):
            _opt(a, p, k, f, t)
        mut = not p.get("dry_run")
        label = f"promote {frm}->{to}"
    elif kind == "chain":
        until = p.get("until", "gold_backup")
        if until not in ("bronze", "silver", "models", "gold_backup", "gold"):
            raise ActionError("until: bronze|silver|models|gold_backup|gold")
        a = ["chain", "--until", until]
        gold = until == "gold"
        for k, f, t in (("skip_models", "--skip-models", "flag"), ("skip_load", "--skip-load", "flag"), ("dry_run", "--dry-run", "flag"),
                        ("workers", "--workers", "workers"), ("tables", "--tables", "list"), ("schemas", "--schemas", "list"),
                        ("models", "--models", "list"), ("allow_ddl", "--allow-ddl", "flag"), ("staging", "--staging", "choice")):
            _opt(a, p, k, f, t)
        mut = not p.get("dry_run")
        label = f"chain --until {until}"
    elif kind == "fwd":
        op = p.get("op")
        if op not in ("status", "check", "apply", "promote"):
            raise ActionError("op: status|check|apply|promote")
        a = ["fwd-ddl", op]
        if op == "promote":
            frm, to = _a_layer(p.get("from"), "from"), _a_layer(p.get("to"), "to")
            a += ["--from", frm, "--to", to]
            gold = to == "gold"
        elif p.get("layer"):
            a += ["--layer", _a_layer(p["layer"])]
            gold = p["layer"] == "gold"
        if op in ("apply", "promote") and (gold or p.get("layer") in ("gold_backup",) or p.get("to") == "gold_backup"):
            a.append("--allow-ddl")
        mut = op in ("apply", "promote")
        label = "fwd-ddl " + op
    elif kind == "models":
        op = p.get("op", "run")
        if op == "status":
            a, mut = ["models", "status"], False
        elif op == "run":
            a = ["models", "run"]
            for k, f, t in (("models", "--models", "list"), ("with_deps", "--with-deps", "flag"), ("full", "--full", "flag"),
                            ("force", "--force", "flag"), ("dry_run", "--dry-run", "flag"), ("workers", "--workers", "workers")):
                _opt(a, p, k, f, t)
            mut = not p.get("dry_run")
        else:
            raise ActionError("op: run|status")
        label = "models " + op
    elif kind == "validate":
        a = ["validate", "--layer", _a_layer(p.get("layer"))]
        _opt(a, p, "tables", "--tables", "list")
        _opt(a, p, "exact", "--exact", "flag")
        mut, label = False, f"validate {p.get('layer')}"
    elif kind == "reconcile":
        frm, to = _a_layer(p.get("from"), "from"), _a_layer(p.get("to"), "to")
        a = ["layers", "reconcile", "--from", frm, "--to", to]
        _opt(a, p, "tables", "--tables", "list")
        _opt(a, p, "exact", "--exact", "flag")
        mut, label = False, f"reconcile {frm}->{to}"
    elif kind == "check":
        a, mut, label = ["check"], False, "check"
    else:
        raise ActionError("unknown action")
    return a, gold, mut, label


def stop_args(name=None, kill_db=False):
    a = ["stop"]
    if name:
        if not _NAME.match(name):
            raise ActionError("job name not allowed")
        a += ["--name", name]
    if kill_db:
        a.append("--kill-db")
    return a


def argv(after):
    return [sys.executable, "sweep.py"] + after


# =====================================================================================================================
# Live data (read-only): jobs, logs, sweep_ctl of each layer, FE files, models
# =====================================================================================================================
_IDENT = re.compile(r"^[A-Za-z0-9_$]{1,63}$")


def _lit(v):
    return "'" + str(v).replace("'", "''") + "'"


def _layers():
    return load_layers()


def _find_layer(name):
    for ly in _layers():
        if ly.name == name:
            return ly
    raise ValueError(f"unknown layer {name!r}")


def q(layer_name, sql):
    ly = _find_layer(layer_name)
    with use_layer(ly):
        return query_db_dicts(sql, dbname=ly.database)


def _safe(fn, *a, **k):
    try:
        return fn(*a, **k)
    except Exception as e:      # noqa: BLE001 - the UI shows the message instead of a 500
        return {"error": str(e)[:400]}


def _int(v):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return 0


# ---------------------------------------------------------------- jobs / logs
def jobs():
    from engine.monitor.sweep_jobs import list_jobs
    return sorted(list_jobs(), key=lambda j: j.get("started_at", ""), reverse=True)


def _log_roots():
    from engine.core.sweep_common import ORACLE_LOGS_DIR, VSAM_LOGS_DIR, LOGS_DIR
    return [Path(p).resolve() for p in (ORACLE_LOGS_DIR, VSAM_LOGS_DIR, LOGS_DIR)]


def log_tail(file=None, lines=200):
    """Last lines of a log. `file` must live under one of the logs folders (no path traversal)."""
    lines = max(10, min(int(lines), 2000))
    roots = _log_roots()
    if file:
        p = Path(file).resolve()
        if not any(r == p or r in p.parents for r in roots) or not p.is_file():
            return {"error": "log file not allowed"}
    else:
        cands = [f for r in roots if r.is_dir() for f in r.glob("*.log")]
        if not cands:
            return {"file": None, "lines": []}
        p = max(cands, key=lambda f: f.stat().st_mtime)
    with open(p, "rb") as fh:
        fh.seek(0, 2)
        size = fh.tell()
        fh.seek(max(0, size - 400_000))
        tail = fh.read().decode("utf-8", "replace").splitlines()[-lines:]
    return {"file": str(p), "lines": tail}


# ---------------------------------------------------------------- monitor
def monitor():
    """Track progress, active workers and the last completed loads, normalised to the shape the UI draws."""
    from engine.monitor.sweep_metrics import get_track_metrics, get_active_workers, get_top_completed
    js = jobs()

    def track(name):
        m = _safe(get_track_metrics, name, js)
        if "error" in m:
            return m
        return {"pct": m.get("pct", 0), "done": m.get("files_loaded", 0), "total": m.get("files_planned", 0), "status": m.get("status"),
                "rows_loaded": m.get("rows_loaded", 0), "speed": m.get("speed", 0)}

    w = _safe(get_active_workers)
    t = _safe(get_top_completed, 8)
    workers = w if isinstance(w, dict) else [
        {"id": f"{str(x.get('track', ''))[:1]}{x.get('pid', '')}", "table": x.get("table", ""), "unit": f"{x.get('mb', 0):.0f} MB",
         "rate": round(x.get("rows", 0) / x["seconds"]) if x.get("seconds") else 0, "pct": 0} for x in w]
    top = t if isinstance(t, dict) else [{"table": x.get("filename"), "rows": x.get("rows"), "dur": f"{x.get('time', 0):.0f}s", "rate": x.get("speed")} for x in t]
    return {"oracle": track("oracle"), "vsam": track("vsam"), "workers": workers, "top": top, "rate": []}


# ---------------------------------------------------------------- overview
def _layer_counts(ly):
    rows = q(ly.name, "SELECT count(*) AS tables, COALESCE(sum(n_live_tup),0)::bigint AS rows FROM pg_stat_user_tables "
                      "WHERE schemaname NOT IN ('sweep_ctl','sweep_delta','sweep_stage')")
    last = q(ly.name, f"SELECT run_id, status, finished_at::timestamp(0) AS at FROM {CTL_SCHEMA}.promote_log WHERE target_layer = {_lit(ly.name)} "
                      "ORDER BY id DESC LIMIT 1")
    return {"tables": _int(rows[0]["tables"]), "rows": _int(rows[0]["rows"]), "last_promote": last[0] if last else None}


def overview():
    out = []
    for ly in _layers():
        d = {"name": ly.name, "database": ly.database, "allow_ddl": ly.allow_ddl, "upstream": ly.upstream}
        d.update(_safe(_layer_counts, ly))
        out.append(d)
    js = jobs()
    failed = _safe(lambda: q("bronze", "SELECT target_schema||'.'||target_table AS t, left(message,120) AS m FROM sweep_ctl.load_history "
                                       "WHERE status='FAILED' ORDER BY id DESC LIMIT 5"))
    return {"layers": out, "jobs": js[:8], "failed": failed if isinstance(failed, list) else [],
            "kpi": _safe(_bronze_kpi)}


def _bronze_kpi():
    r = q("bronze", "SELECT count(DISTINCT target_schema||'.'||target_table) FILTER (WHERE status='SUCCESS') AS ok_tables, "
                    "count(DISTINCT target_schema||'.'||target_table) FILTER (WHERE status='FAILED') AS failed_tables, "
                    "COALESCE(sum(rows_inserted+rows_updated),0)::bigint AS rows, COALESCE(sum(rows_rejected),0)::bigint AS rejected, "
                    "COALESCE(sum(s3_size),0)::bigint AS bytes FROM sweep_ctl.load_history WHERE source='s3'")[0]
    total = len(manifest_rows(_find_layer("bronze")))
    return {k: _int(v) for k, v in r.items()} | {"manifest_tables": total}


# ---------------------------------------------------------------- promote matrix
def promote_matrix(limit=12):
    limit = max(1, min(int(limit), 50))
    cells = {}
    for ly in _layers()[1:]:
        rows = _safe(q, ly.name, "SELECT seq, bool_or(status='FAILED') AS failed, bool_and(status IN ('SUCCESS','OK','DONE','APPLIED')) AS ok, "
                                 "max(finished_at)::timestamp(0) AS at, count(*) AS tables, left(max(message) FILTER (WHERE status='FAILED'),160) AS err "
                                 f"FROM {CTL_SCHEMA}.promote_log WHERE target_layer = {_lit(ly.name)} AND seq IS NOT NULL GROUP BY seq ORDER BY seq DESC LIMIT {limit}")
        if isinstance(rows, dict):
            cells[ly.name] = rows
            continue
        for r in rows:
            st = "failed" if r["failed"] in ("t", "true") else ("ok" if r["ok"] in ("t", "true") else "running")
            cells.setdefault(ly.name, {})[r["seq"]] = {"status": st, "at": r["at"], "tables": _int(r["tables"]), "error": r["err"]}
    seqs = sorted({s for v in cells.values() if isinstance(v, dict) and "error" not in v for s in v}, key=_int, reverse=True)[:limit]
    return {"layers": [ly.name for ly in _layers()[1:]], "seqs": seqs, "cells": cells}


# ---------------------------------------------------------------- tables
def tables(layer="bronze", search="", status="", limit=200):
    limit = max(1, min(int(limit), 1000))
    where = "WHERE 1=1"
    if search:
        s = re.sub(r"[^A-Za-z0-9_.%-]", "", search)[:80]
        where += f" AND (target_schema||'.'||target_table) ILIKE {_lit('%' + s + '%')}"
    if status in ("SUCCESS", "FAILED"):
        where += f" AND status = {_lit(status)}"
    return q(layer, "SELECT DISTINCT ON (target_schema, target_table) target_schema AS schema, target_table AS table, track, status, "
                    "rows_read, rows_inserted, rows_rejected, left(message,160) AS message, finished_at::timestamp(0) AS at "
                    f"FROM {CTL_SCHEMA}.load_history {where} ORDER BY target_schema, target_table, id DESC LIMIT {limit}")


def table_detail(layer, schema, table):
    if not (_IDENT.match(schema) and _IDENT.match(table)):
        return {"error": "bad table name"}
    hist = q(layer, "SELECT id, track, source, uri, status, rows_read, rows_inserted, rows_updated, rows_rejected, left(message,300) AS message, "
                    f"finished_at::timestamp(0) AS at FROM {CTL_SCHEMA}.load_history WHERE target_schema={_lit(schema)} AND target_table={_lit(table)} "
                    "ORDER BY id DESC LIMIT 30")
    rej = _safe(q, layer, "SELECT * FROM sweep_ctl.load_rejects WHERE target_schema=" + _lit(schema) + " AND target_table=" + _lit(table) + " LIMIT 50")
    cols = _safe(q, layer, "SELECT column_name AS name, data_type AS type, is_nullable AS nullable FROM information_schema.columns "
                           f"WHERE table_schema={_lit(schema)} AND table_name={_lit(table)} ORDER BY ordinal_position")
    return {"history": hist, "rejects": rej, "columns": cols}


# ---------------------------------------------------------------- FE files
def fwd():
    from engine.evolution.sweep_fwd_ddl import list_files
    files = [f.name for f in list_files()]
    status = {}
    for ly in _layers()[1:]:
        r = _safe(q, ly.name, f"SELECT file_name, status FROM {CTL_SCHEMA}.fwd_ddl_log")
        status[ly.name] = {x["file_name"]: x["status"] for x in r} if isinstance(r, list) else {"__error__": r["error"]}
    out = []
    for f in files:
        row = {"file": f}
        for ly in status:
            st = status[ly]
            row[ly] = "error" if "__error__" in st else st.get(f, "PENDING")
        out.append(row)
    return {"files": out, "layers": [ly.name for ly in _layers()[1:]]}


def fwd_sql(name):
    p = (BASE_DIR / "fwd_ddl" / name)
    if not re.match(r"^FE\d+_[A-Za-z0-9_]+\.sql$", name) or not p.is_file():
        return {"error": "file not found"}
    return {"file": name, "sql": p.read_text(encoding="utf-8", errors="replace")[:20000]}


# ---------------------------------------------------------------- models
def models():
    found = []
    for p in sorted((BASE_DIR / "data_models").glob("*.py")):
        if p.name.startswith("_"):
            continue
        hdr = {}
        try:
            tree = ast.parse(p.read_text(encoding="utf-8"))
            for n in tree.body:
                if isinstance(n, ast.Assign) and any(getattr(t, "id", "") == "SWEEP_MODEL" for t in n.targets):
                    hdr = ast.literal_eval(n.value)
        except (OSError, SyntaxError, ValueError):
            pass
        found.append({"file": p.name, "name": hdr.get("name", p.stem), "inputs": hdr.get("inputs", []), "outputs": hdr.get("outputs", []),
                      "depends_on": hdr.get("depends_on", [])})
    runs = _safe(q, "silver", f"SELECT DISTINCT ON (model) model, status, mode, started_at::timestamp(0) AS at, left(message,160) AS message "
                              f"FROM {CTL_SCHEMA}.model_run_log ORDER BY model, id DESC")
    last = {r["model"]: r for r in runs} if isinstance(runs, list) else {}
    for m in found:
        m["last"] = last.get(m["name"])
    return {"models": found, "runs_error": runs.get("error") if isinstance(runs, dict) else None}


# ---------------------------------------------------------------- validate / reports
def reports(limit=30):
    d = BASE_DIR / "reports"
    files = sorted((f for f in d.rglob("*.xlsx")), key=lambda f: f.stat().st_mtime, reverse=True)[:limit] if d.is_dir() else []
    return [{"name": str(f.relative_to(d)), "size": f.stat().st_size, "mtime": f.stat().st_mtime} for f in files]


def report_path(name):
    d = (BASE_DIR / "reports").resolve()
    p = (d / name).resolve()
    if d not in p.parents or p.suffix != ".xlsx" or not p.is_file():
        return None
    return p


# ---------------------------------------------------------------- settings
def settings():
    prof = [{"name": ly.name, "database": ly.database, "allow_ddl": ly.allow_ddl, "lock_timeout": ly.lock_timeout,
             "statement_timeout": ly.statement_timeout, "upstream": ly.upstream} for ly in _layers()]
    import os
    env = {k: ("••••••••" if re.search(r"PASS|SECRET|TOKEN|KEY", k) else os.environ.get(k, "")) for k in
           ("PGHOST", "PGPORT", "PGUSER", "PGPASSWORD", "SWEEP_STAGING", "SWEEP_STAGING_MIN_MB", "SWEEP_AGILE_MODE") if os.environ.get(k)}
    return {"layers": prof, "env": env}


# =====================================================================================================================
# Demo data (--demo): same shapes as the live data
# =====================================================================================================================
def demo_layers():
    L = [("bronze", "SWEEPB", True, None, 5120, 2_840_000_000, "OK", "07:12"), ("silver", "SWEEPS", True, "bronze", 4980, 2_790_000_000, "RUNNING", "07:24"),
         ("gold_backup", "SWEEPGB", False, "silver", 4975, 2_710_000_000, "OK", "Dec 14"), ("gold", "SWEEPG", False, "gold_backup", 4975, 2_710_000_000, "OK", "Dec 14")]
    return [{"name": n, "database": d, "allow_ddl": a, "upstream": u, "tables": t, "rows": r, "last_promote": {"run_id": "412", "status": s, "at": at}} for n, d, a, u, t, r, s, at in L]


def demo_overview():
    return {"layers": demo_layers(), "kpi": {"ok_tables": 4812, "failed_tables": 14, "rows": 2_840_000_000, "rejected": 18402, "bytes": 3_100_000_000_000, "manifest_tables": 5120},
            "jobs": demo_jobs(), "failed": [{"t": "bss01104.ledger_entry", "m": "count mismatch read=88402771 accounted=88402769"}]}


def demo_jobs():
    return [{"name": "oracle_load_data", "pid": 48211, "alive": True, "status": "RUNNING", "runtime": "2:14:08", "started_at": "2026-12-15T05:28:00", "log_file": ""},
            {"name": "vsam_load_data", "pid": 48230, "alive": True, "status": "RUNNING", "runtime": "1:41:55", "started_at": "2026-12-15T06:00:00", "log_file": ""},
            {"name": "promote_bronze_silver", "pid": 51877, "alive": True, "status": "RUNNING", "runtime": "0:18:20", "started_at": "2026-12-15T07:24:00", "log_file": ""},
            {"name": "models_run", "pid": 0, "alive": False, "status": "FINISHED", "runtime": "0:06:02", "started_at": "2026-12-15T07:30:00", "log_file": ""},
            {"name": "vsam_load_data_prev", "pid": 0, "alive": False, "status": "ERRORED", "runtime": "0:41:10", "started_at": "2026-12-14T21:00:00", "log_file": ""}]


def demo_monitor():
    random.seed(3)
    rate = [round(41000 + 9000 * math.sin(i / 3) + random.random() * 3000) for i in range(48)]
    return {"oracle": {"pct": 78, "done": 3112, "total": 3990}, "vsam": {"pct": 91, "done": 984, "total": 1080}, "rate": rate,
            "workers": [{"id": f"W{i}", "table": t, "unit": u, "rate": r, "pct": p} for i, (t, u, r, p) in enumerate(
                [("bss01001.account_hist", "part 2024_Q3", 6210, 71), ("bss01104.ledger_entry", "part 2025_Q1", 5880, 44), ("bss01112.txn", "file 7/9", 7030, 83),
                 ("bss01001.event", "part 2023_Q4", 4310, 29), ("bss00098.stg_genledger", "file 2/2", 8940, 96), ("bcs.customer_xref", "file 1/1", 3100, 12)], 1)],
            "top": [{"table": "bss01001.account", "rows": 412_800_000, "dur": "38m 12s", "rate": 180000}, {"table": "bss01112.txn", "rows": 301_200_000, "dur": "29m 40s", "rate": 169000},
                    {"table": "bss01104.ledger", "rows": 88_400_000, "dur": "7m 21s", "rate": 200000}]}


def demo_promote_matrix():
    seqs = ["412", "411", "410", "409", "408", "407"]
    ok = lambda: {"status": "ok", "at": "2026-12-14 22:03", "tables": 812, "error": None}  # noqa: E731
    cells = {"silver": {s: ok() for s in seqs[1:]}, "gold_backup": {s: ok() for s in seqs[2:] if s != "409"}, "gold": {s: ok() for s in seqs[2:] if s != "409"}}
    cells["silver"]["412"] = {"status": "running", "at": "07:24", "tables": 500, "error": None}
    cells["gold_backup"]["409"] = {"status": "failed", "at": "2026-12-14 09:40", "tables": 3, "error": "statement_timeout 30min on bss01001.account_hist"}
    return {"layers": ["silver", "gold_backup", "gold"], "seqs": seqs, "cells": cells}


def demo_tables():
    R = [("bss01001", "customer", "oracle", "SUCCESS", 12402118, 0), ("bss01001", "account", "oracle", "SUCCESS", 412803992, 1204), ("bss01104", "ledger_entry", "oracle", "FAILED", 88402771, 0),
         ("bss01112", "txn", "vsam", "SUCCESS", 301220004, 310), ("bcs", "bank", "vsam", "SUCCESS", 4812, 0), ("bss00098", "stg_genledger", "vsam", "SUCCESS", 9884201, 17011)]
    return [{"schema": s, "table": t, "track": tr, "status": st, "rows_read": r, "rows_inserted": r, "rows_rejected": rj, "message": "count mismatch" if st == "FAILED" else "", "at": "2026-12-15 06:58"} for s, t, tr, st, r, rj in R]


def demo_table_detail(layer, schema, table):
    return {"history": [{"id": 3, "track": "oracle", "source": "s3", "uri": "ledger_p2.csv.gz", "status": "FAILED", "rows_read": 88402771, "rows_inserted": 0, "rows_updated": 0, "rows_rejected": 0, "message": "read != inserted+updated+unchanged+rejected+duplicates; rolled back", "at": "07:03"},
                       {"id": 2, "track": "oracle", "source": "s3", "uri": "ledger_p1.csv.gz", "status": "SUCCESS", "rows_read": 41000000, "rows_inserted": 41000000, "rows_updated": 0, "rows_rejected": 0, "message": "", "at": "06:30"}],
            "rejects": [], "columns": [{"name": "ledger_id", "type": "bigint", "nullable": "NO"}, {"name": "amount", "type": "numeric", "nullable": "YES"}]}


def demo_fwd():
    names = ["FE1_create_program_bank_capacity.sql", "FE2_create_program_bank_rate.sql", "FE5_create_ledger_config_all_schemas.sql", "FE12_drop_legacy_code_from_product.sql",
             "FE14_alter_customer_all_schemas.sql", "FE15_alter_account_all_schemas.sql", "FE16_alter_brokeraccountdetail_partitioned.sql", "FE17_alter_schema_exclusive_tables.sql"]
    st = [("APPLIED",) * 3] * 4 + [("APPLIED", "APPLIED", "PENDING"), ("APPLIED", "PENDING", "PENDING"), ("FAILED", "PENDING", "PENDING"), ("PENDING",) * 3]
    return {"layers": ["silver", "gold_backup", "gold"], "files": [{"file": n, "silver": s[0], "gold_backup": s[1], "gold": s[2]} for n, s in zip(names, st)]}


def demo_fwd_sql(name):
    return {"file": name, "sql": "-- demo\nALTER TABLE bcs.brokeraccountdetail\n  ADD COLUMN region varchar(8),\n  ALTER COLUMN name TYPE varchar(120);\n"}


def demo_models():
    M = [("DM01_cusip", [], ["bcs.cusip"], "SUCCESS"), ("DM02_bank", ["bcs.bank_raw"], ["bcs.bank"], "SUCCESS"), ("DM03_waterfall", ["bcs.bank"], ["bcs.waterfall"], "SUCCESS"),
         ("DM04_waterfall_program_bank", ["bcs.waterfall"], ["bcs.waterfall_program_bank"], "FAILED"), ("DM05_waterfall_customer", ["bcs.waterfall"], ["bcs.waterfall_customer"], "SUCCESS"),
         ("DM11_ledger_config", ["bcs.ledger"], ["bcs.ledger_config"], "RUNNING")]
    return {"models": [{"file": n + ".py", "name": n, "inputs": i, "outputs": o, "depends_on": [], "last": {"status": s, "mode": "delta", "at": "04:12", "message": ""}} for n, i, o, s in M], "runs_error": None}


def demo_settings():
    return {"layers": [{"name": n, "database": d, "allow_ddl": a, "lock_timeout": lt, "statement_timeout": st, "upstream": u} for n, d, a, lt, st, u in
                       [("bronze", "SWEEPB", True, "30s", "0", None), ("silver", "SWEEPS", True, "30s", "0", "bronze"), ("gold_backup", "SWEEPGB", False, "5s", "30min", "silver"), ("gold", "SWEEPG", False, "5s", "30min", "gold_backup")]],
            "env": {"PGHOST": "aurora-cluster.xyz.us-east-2.rds.amazonaws.com", "PGUSER": "qardsuser", "PGPASSWORD": "••••••••", "SWEEP_STAGING": "auto"}}


def demo_reports():
    return [{"name": "validate_silver_20261215.xlsx", "size": 48211, "mtime": 1765782000}]


def demo_log_tail(file=None, lines=200):
    return {"file": "demo.log", "lines": ["07:42:11 INFO  oracle_06 bss01001.account_hist part 2024_Q3 -> staging (cluster)", "07:42:29 WARN  bss01112.txn row 4102118 BAD_VALUE col=trade_dt",
                                          "07:42:55 ERROR bss01104.ledger_entry count mismatch read=88402771 accounted=88402769", "07:43:20 OK    DM03 model finished in 6m02s"]}

# =====================================================================================================================
# HTTP server (standard library). No login: whoever can reach the port can use the UI (the host's network controls that).
# =====================================================================================================================
STATE = {"demo": False}
MAX_BODY = 64 * 1024
AUDIT = ROOT / "logs" / "ui_audit.jsonl"


class HttpError(Exception):
    def __init__(self, status, detail):
        super().__init__(detail)
        self.status, self.detail = status, detail


def audit(who, event, **kw):
    try:
        AUDIT.parent.mkdir(parents=True, exist_ok=True)
        with open(AUDIT, "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": datetime.now().isoformat(timespec="seconds"), "client": who, "event": event, **kw}) + "\n")
    except OSError:
        pass


def _read(name, *a, **k):
    if STATE["demo"]:
        return globals()["demo_" + name](*a, **k)
    return _safe(globals()[name], *a, **k)


def _qlayer(q):
    layer = q.get("layer", "bronze")
    if layer not in LAYERS:
        raise HttpError(400, "bad layer")
    return layer


def api_get(path, q, who):
    one = lambda k, d="": q.get(k, d)  # noqa: E731
    if path == "/api/spec":
        return FLAG_SPEC
    if path == "/api/me":
        return {"user": who, "role": "admin", "demo": STATE["demo"], "gold_phrase": GOLD_PHRASE}
    simple = {"/api/overview": "overview", "/api/jobs": "jobs", "/api/monitor": "monitor", "/api/promote/matrix": "promote_matrix",
              "/api/fwd": "fwd", "/api/models": "models", "/api/reports": "reports", "/api/settings": "settings"}
    if path in simple:
        return _read(simple[path])
    if path == "/api/tables":
        layer = _qlayer(q)
        return _read("tables") if STATE["demo"] else _read("tables", layer, one("q"), one("status"))
    if path == "/api/tables/detail":
        return _read("table_detail", _qlayer(q), one("schema"), one("table"))
    if path == "/api/fwd/sql":
        return _read("fwd_sql", one("name"))
    if path == "/api/logs":
        try:
            lines = int(one("lines", "200"))
        except ValueError:
            lines = 200
        return _read("log_tail", one("file") or None, lines)
    return None


def api_post(path, body, who):
    if path == "/api/preflight":
        audit(who, "preflight")
        if STATE["demo"]:
            return {"rc": 0, "output": "[+] Python ... AVAILABLE\n[+] psql ... SUCCESS\n[+] Connection ... SUCCESS (demo)"}
        try:
            r = subprocess.run(argv(["check"]), cwd=ROOT, capture_output=True, text=True, timeout=90)
            return {"rc": r.returncode, "output": (r.stdout + r.stderr)[-20000:]}
        except subprocess.TimeoutExpired:
            return {"rc": 124, "output": "pre-flight check timed out after 90 s"}
    if path == "/api/action":
        try:
            after, gold, mutating, label = build(body.get("kind"), body.get("params"))
        except ActionError as e:
            raise HttpError(400, str(e))
        if gold and mutating and body.get("confirm") != GOLD_PHRASE:
            raise HttpError(412, f"type {GOLD_PHRASE!r} to confirm an action on gold")
        audit(who, "run", action=label, argv=after, gold=gold, dry=not mutating)
        shown = " ".join(["python3", "sweep.py"] + after)
        if STATE["demo"]:
            return {"started": True, "demo": True, "job": "demo_" + str(int(time.time())), "command": shown}
        from engine.monitor.sweep_jobs import start_background_job
        job = f"ui_{label.replace(' ', '_').replace('>', '')}_{int(time.time())}"[:80]
        track = "vsam" if "vsam" in after[0] else ("oracle" if "oracle" in after[0] else None)
        start_background_job(job, argv(after), track=track)
        return {"started": True, "job": job, "command": shown}
    if path == "/api/stop":
        try:
            after = stop_args(body.get("name"), bool(body.get("kill_db")))
        except ActionError as e:
            raise HttpError(400, str(e))
        audit(who, "stop", argv=after)
        if STATE["demo"]:
            return {"stopped": True, "demo": True}
        from engine.monitor.sweep_jobs import stop_jobs
        return {"stopped": stop_jobs(body.get("name") or None, bool(body.get("kill_db")))}
    return None


ASSETS = {"/": (INDEX_HTML, "text/html; charset=utf-8"), "/index.html": (INDEX_HTML, "text/html; charset=utf-8"),
          "/static/style.css": (STYLE_CSS, "text/css; charset=utf-8"), "/static/app.js": (APP_JS, "application/javascript; charset=utf-8")}


class Handler(BaseHTTPRequestHandler):
    server_version = "SweepUI"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def _send(self, status, body=b"", ctype="application/json", extra=None):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json(self, status, obj):
        self._send(status, json.dumps(obj, default=str).encode("utf-8"))

    def _csrf(self):
        if self.headers.get("X-Requested-With") != "sweep-ui":
            raise HttpError(403, "missing X-Requested-With header")
        origin, host = self.headers.get("Origin"), self.headers.get("Host")
        if origin and host and origin.split("://", 1)[-1] != host:
            raise HttpError(403, "cross-origin request refused")

    def _handle(self, method):
        who = self.client_address[0]
        try:
            u = urlsplit(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            if method == "GET" and u.path in ASSETS:
                text, ctype = ASSETS[u.path]
                return self._send(200, text.encode("utf-8"), ctype)
            if not u.path.startswith("/api/"):
                raise HttpError(404, "not found")
            if method == "GET":
                if u.path == "/api/reports/download":
                    p = None if STATE["demo"] else report_path(q.get("name", ""))
                    if not p:
                        raise HttpError(404, "report not found")
                    return self._send(200, p.read_bytes(), "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                                      {"Content-Disposition": f'attachment; filename="{p.name}"'})
                r = api_get(u.path, q, who)
            else:
                self._csrf()
                n = int(self.headers.get("Content-Length") or 0)
                if n > MAX_BODY:
                    raise HttpError(413, "request too large")
                raw = self.rfile.read(n) if n else b"{}"
                try:
                    body = json.loads(raw or b"{}")
                except ValueError:
                    raise HttpError(400, "invalid JSON")
                if not isinstance(body, dict):
                    raise HttpError(400, "JSON object expected")
                r = api_post(u.path, body, who)
            if r is None:
                raise HttpError(404, "not found")
            self._json(200, r)
        except HttpError as e:
            self._json(e.status, {"detail": e.detail})
        except Exception as e:      # noqa: BLE001 - never leak a traceback to the browser
            sys.stderr.write(f"internal error: {e!r}\n")
            self._json(500, {"detail": "internal error"})

    def do_GET(self):
        self._handle("GET")

    def do_POST(self):
        self._handle("POST")


def make_server(host="0.0.0.0", port=8000, demo=False):
    STATE["demo"] = bool(demo)
    srv = ThreadingHTTPServer((host, port), Handler)
    srv.daemon_threads = True
    return srv


def main(argv_=None):
    ap = argparse.ArgumentParser(description="SWEEP UI: one file, Python standard library only, no login")
    ap.add_argument("--host", default="0.0.0.0", help="bind address (default 0.0.0.0 = reachable from other machines; 127.0.0.1 = this host only)")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--demo", action="store_true", help="sample data, no database, nothing is run")
    a = ap.parse_args(argv_)
    os.chdir(ROOT)
    srv = make_server(a.host, a.port, a.demo)
    print(f"SWEEP UI listening on {a.host}:{a.port}  ->  open http://<this-host-ip>:{a.port}   "
          f"({'DEMO data' if a.demo else 'live: jobs and database via sweep.py'}; no login: anyone who can reach the port can start / stop jobs)", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
