"""Read-only data for the UI: jobs, logs, sweep_ctl tables of each layer, FE files, models. Every function returns plain
JSON-able data and never raises (errors come back as {"error": "..."} so one broken layer cannot blank a page)."""
import ast
import re
from pathlib import Path

from engine.core.sweep_common import BASE_DIR, query_db_dicts, CTL_SCHEMA
from engine.pipeline.sweep_layers import load_layers, use_layer, manifest_rows

_IDENT = re.compile(r"^[A-Za-z0-9_$]{1,63}$")


def _lit(v):
    return "'" + str(v).replace("'", "''") + "'"


def _layers():
    return load_layers()


def _layer(name):
    for ly in _layers():
        if ly.name == name:
            return ly
    raise ValueError(f"unknown layer {name!r}")


def q(layer_name, sql):
    ly = _layer(layer_name)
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
    from engine.monitor.sweep_metrics import get_track_metrics, get_active_workers, get_top_completed
    js = jobs()
    out = {"oracle": _safe(get_track_metrics, "oracle", js), "vsam": _safe(get_track_metrics, "vsam", js),
           "workers": _safe(get_active_workers), "top": _safe(get_top_completed, 8)}
    return out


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
    total = len(manifest_rows(_layer("bronze")))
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
