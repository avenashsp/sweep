#!/usr/bin/env python3
"""SWEEP UI server.   python3 -m ui.server [--host 127.0.0.1] [--port 8765]

Env: SWEEP_UI_AUTH_MODE=header|dev, SWEEP_UI_ADMIN_GROUPS / _USERS, SWEEP_UI_OPERATOR_GROUPS / _USERS, SWEEP_UI_DEMO=1 (sample data, no DB, nothing is run).
"""
import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from ui import actions, auth

ROOT = Path(__file__).resolve().parents[1]
STATIC = Path(__file__).resolve().parent / "static"
AUDIT = ROOT / "logs" / "ui_audit.jsonl"
DEMO = os.environ.get("SWEEP_UI_DEMO") == "1"

if DEMO:
    from ui import demo as src
else:
    from ui import data as src

app = FastAPI(title="SWEEP UI", docs_url=None, redoc_url=None)


def audit(user, event, **kw):
    try:
        AUDIT.parent.mkdir(parents=True, exist_ok=True)
        with open(AUDIT, "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": datetime.now().isoformat(timespec="seconds"), "user": user.name, "role": user.role, "event": event, **kw}) + "\n")
    except OSError:
        pass


def need_user(request: Request):
    u = auth.identify(request.headers)
    if not u:
        raise HTTPException(401, "no SSO identity header (is the reverse proxy in front?)")
    return u


def csrf(request: Request):
    if request.headers.get("x-requested-with") != "sweep-ui":
        raise HTTPException(403, "missing X-Requested-With header")
    origin = request.headers.get("origin")
    if origin and request.headers.get("host") and origin.split("://", 1)[-1] != request.headers["host"]:
        raise HTTPException(403, "cross-origin request refused")


@app.get("/api/me")
def me(request: Request):
    u = need_user(request)
    return {"user": u.name, "role": u.role, "demo": DEMO, "gold_phrase": actions.GOLD_PHRASE}


def _get(request, name, *a, **k):
    need_user(request)
    r = getattr(src, name)(*a, **k) if DEMO else src._safe(getattr(src, name), *a, **k)
    return JSONResponse(r)


@app.get("/api/overview")
def overview(request: Request):
    return _get(request, "overview")


@app.get("/api/jobs")
def jobs(request: Request):
    return _get(request, "jobs")


@app.get("/api/monitor")
def monitor(request: Request):
    return _get(request, "monitor")


@app.get("/api/promote/matrix")
def matrix(request: Request):
    return _get(request, "promote_matrix")


@app.get("/api/tables")
def tables(request: Request, layer: str = "bronze", q: str = "", status: str = ""):
    if layer not in actions.LAYERS:
        raise HTTPException(400, "bad layer")
    return _get(request, "tables", layer, q, status) if not DEMO else _get(request, "tables")


@app.get("/api/tables/detail")
def table_detail(request: Request, layer: str, schema: str, table: str):
    if layer not in actions.LAYERS:
        raise HTTPException(400, "bad layer")
    return _get(request, "table_detail", layer, schema, table)


@app.get("/api/fwd")
def fwd(request: Request):
    return _get(request, "fwd")


@app.get("/api/fwd/sql")
def fwd_sql(request: Request, name: str):
    return _get(request, "fwd_sql", name)


@app.get("/api/models")
def models(request: Request):
    return _get(request, "models")


@app.get("/api/reports")
def reports(request: Request):
    return _get(request, "reports")


@app.get("/api/reports/download")
def report_download(request: Request, name: str):
    need_user(request)
    p = None if DEMO else src.report_path(name)
    if not p:
        raise HTTPException(404, "report not found")
    return FileResponse(p, filename=p.name)


@app.get("/api/logs")
def logs(request: Request, file: str = "", lines: int = 200):
    return _get(request, "log_tail", file or None, lines)


@app.get("/api/settings")
def settings(request: Request):
    return _get(request, "settings")


@app.post("/api/preflight")
def preflight(request: Request):
    u = need_user(request)
    csrf(request)
    audit(u, "preflight")
    if DEMO:
        return {"rc": 0, "output": "[+] Python 3.12 ... AVAILABLE\n[+] psql ... SUCCESS\n[+] Connection ... SUCCESS (demo)"}
    try:
        r = subprocess.run(actions.argv(["check"]), cwd=ROOT, capture_output=True, text=True, timeout=90)
        return {"rc": r.returncode, "output": (r.stdout + r.stderr)[-20000:]}
    except subprocess.TimeoutExpired:
        return {"rc": 124, "output": "pre-flight check timed out after 90 s"}


@app.post("/api/action")
async def action(request: Request):
    u = need_user(request)
    csrf(request)
    body = await request.json()
    try:
        after, gold, mutating, label = actions.build(body.get("kind"), body.get("params"))
    except actions.ActionError as e:
        raise HTTPException(400, str(e))
    need = "viewer" if not mutating and body.get("kind") in ("validate", "reconcile", "check") and not gold else "operator"
    if gold and mutating:
        need = "admin"
    if not u.can(need):
        audit(u, "denied", action=label, need=need)
        raise HTTPException(403, f"role '{u.role}' may not run this; '{need}' required")
    if gold and mutating and body.get("confirm") != actions.GOLD_PHRASE:
        raise HTTPException(412, f"type {actions.GOLD_PHRASE!r} to confirm an action on gold")
    cmd = actions.argv(after)
    audit(u, "run", action=label, argv=after, gold=gold, dry=not mutating)
    if DEMO:
        return {"started": True, "demo": True, "job": "demo_" + str(int(time.time())), "command": " ".join(["python3", "sweep.py"] + after)}
    from engine.monitor.sweep_jobs import start_background_job
    job = f"ui_{label.replace(' ', '_').replace('>', '')}_{int(time.time())}"[:80]
    track = "vsam" if "vsam" in after[0] else ("oracle" if "oracle" in after[0] else None)
    start_background_job(job, cmd, track=track)
    return {"started": True, "job": job, "command": " ".join(["python3", "sweep.py"] + after)}


@app.post("/api/stop")
async def stop(request: Request):
    u = need_user(request)
    csrf(request)
    body = await request.json()
    try:
        after = actions.stop_args(body.get("name"), bool(body.get("kill_db")))
    except actions.ActionError as e:
        raise HTTPException(400, str(e))
    if not u.can("operator"):
        raise HTTPException(403, "operator role required")
    audit(u, "stop", argv=after)
    if DEMO:
        return {"stopped": True, "demo": True}
    from engine.monitor.sweep_jobs import stop_jobs
    return {"stopped": stop_jobs(body.get("name") or None, bool(body.get("kill_db")))}


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


app.mount("/static", StaticFiles(directory=STATIC), name="static")


def main(argv=None):
    ap = argparse.ArgumentParser(description="SWEEP UI server")
    ap.add_argument("--host", default="127.0.0.1", help="bind address (keep 127.0.0.1 behind the SSO reverse proxy)")
    ap.add_argument("--port", type=int, default=8765)
    a = ap.parse_args(argv)
    if a.host not in ("127.0.0.1", "localhost", "::1") and auth.auth_mode() != "header":
        sys.exit("refusing to bind a non-loopback address with SWEEP_UI_AUTH_MODE=dev")
    os.chdir(ROOT)
    import uvicorn
    uvicorn.run(app, host=a.host, port=a.port, log_level="info")


if __name__ == "__main__":
    main()
