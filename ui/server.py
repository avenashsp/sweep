#!/usr/bin/env python3
"""SWEEP UI server (Python standard library only: no pip install).   python3 -m ui.server [--host 127.0.0.1] [--port 8000]

Env: SWEEP_UI_AUTH_MODE=header|dev, SWEEP_UI_ADMIN_GROUPS / _USERS, SWEEP_UI_OPERATOR_GROUPS / _USERS, SWEEP_UI_DEMO=1 (sample data, no DB, nothing is run).
"""
import argparse
import json
import mimetypes
import os
import subprocess
import sys
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from ui import actions, auth

ROOT = Path(__file__).resolve().parents[1]
STATIC = Path(__file__).resolve().parent / "static"
AUDIT = ROOT / "logs" / "ui_audit.jsonl"
DEMO = os.environ.get("SWEEP_UI_DEMO") == "1"
MAX_BODY = 64 * 1024

if DEMO:
    from ui import demo as src
else:
    from ui import data as src


class HttpError(Exception):
    def __init__(self, status, detail):
        super().__init__(detail)
        self.status, self.detail = status, detail


def audit(user, event, **kw):
    try:
        AUDIT.parent.mkdir(parents=True, exist_ok=True)
        with open(AUDIT, "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": datetime.now().isoformat(timespec="seconds"), "user": user.name, "role": user.role, "event": event, **kw}) + "\n")
    except OSError:
        pass


# ---------------------------------------------------------------- API (each returns JSON-able data)
def _read(name, *a, **k):
    return getattr(src, name)(*a, **k) if DEMO else src._safe(getattr(src, name), *a, **k)


def _layer(q):
    layer = q.get("layer", "bronze")
    if layer not in actions.LAYERS:
        raise HttpError(400, "bad layer")
    return layer


def api_get(path, q, user):
    one = lambda k, d="": q.get(k, d)  # noqa: E731
    if path == "/api/me":
        return {"user": user.name, "role": user.role, "demo": DEMO, "gold_phrase": actions.GOLD_PHRASE}
    if path == "/api/overview":
        return _read("overview")
    if path == "/api/jobs":
        return _read("jobs")
    if path == "/api/monitor":
        return _read("monitor")
    if path == "/api/promote/matrix":
        return _read("promote_matrix")
    if path == "/api/tables":
        layer = _layer(q)
        return _read("tables") if DEMO else _read("tables", layer, one("q"), one("status"))
    if path == "/api/tables/detail":
        return _read("table_detail", _layer(q), one("schema"), one("table"))
    if path == "/api/fwd":
        return _read("fwd")
    if path == "/api/fwd/sql":
        return _read("fwd_sql", one("name"))
    if path == "/api/models":
        return _read("models")
    if path == "/api/reports":
        return _read("reports")
    if path == "/api/logs":
        try:
            lines = int(one("lines", "200"))
        except ValueError:
            lines = 200
        return _read("log_tail", one("file") or None, lines)
    if path == "/api/settings":
        return _read("settings")
    return None


def api_post(path, body, user):
    if path == "/api/preflight":
        audit(user, "preflight")
        if DEMO:
            return {"rc": 0, "output": "[+] Python 3.9 ... AVAILABLE\n[+] psql ... SUCCESS\n[+] Connection ... SUCCESS (demo)"}
        try:
            r = subprocess.run(actions.argv(["check"]), cwd=ROOT, capture_output=True, text=True, timeout=90)
            return {"rc": r.returncode, "output": (r.stdout + r.stderr)[-20000:]}
        except subprocess.TimeoutExpired:
            return {"rc": 124, "output": "pre-flight check timed out after 90 s"}
    if path == "/api/action":
        try:
            after, gold, mutating, label = actions.build(body.get("kind"), body.get("params"))
        except actions.ActionError as e:
            raise HttpError(400, str(e))
        need = "viewer" if not mutating and body.get("kind") in ("validate", "reconcile", "check") and not gold else "operator"
        if gold and mutating:
            need = "admin"
        if not user.can(need):
            audit(user, "denied", action=label, need=need)
            raise HttpError(403, f"role '{user.role}' may not run this; '{need}' required")
        if gold and mutating and body.get("confirm") != actions.GOLD_PHRASE:
            raise HttpError(412, f"type {actions.GOLD_PHRASE!r} to confirm an action on gold")
        audit(user, "run", action=label, argv=after, gold=gold, dry=not mutating)
        shown = " ".join(["python3", "sweep.py"] + after)
        if DEMO:
            return {"started": True, "demo": True, "job": "demo_" + str(int(time.time())), "command": shown}
        from engine.monitor.sweep_jobs import start_background_job
        job = f"ui_{label.replace(' ', '_').replace('>', '')}_{int(time.time())}"[:80]
        track = "vsam" if "vsam" in after[0] else ("oracle" if "oracle" in after[0] else None)
        start_background_job(job, actions.argv(after), track=track)
        return {"started": True, "job": job, "command": shown}
    if path == "/api/stop":
        try:
            after = actions.stop_args(body.get("name"), bool(body.get("kill_db")))
        except actions.ActionError as e:
            raise HttpError(400, str(e))
        if not user.can("operator"):
            raise HttpError(403, "operator role required")
        audit(user, "stop", argv=after)
        if DEMO:
            return {"stopped": True, "demo": True}
        from engine.monitor.sweep_jobs import stop_jobs
        return {"stopped": stop_jobs(body.get("name") or None, bool(body.get("kill_db")))}
    return None


# ---------------------------------------------------------------- HTTP plumbing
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

    def _user(self):
        u = auth.identify(self.headers)
        if not u:
            raise HttpError(401, "no SSO identity header (is the reverse proxy in front?)")
        return u

    def _csrf(self):
        if self.headers.get("X-Requested-With") != "sweep-ui":
            raise HttpError(403, "missing X-Requested-With header")
        origin, host = self.headers.get("Origin"), self.headers.get("Host")
        if origin and host and origin.split("://", 1)[-1] != host:
            raise HttpError(403, "cross-origin request refused")

    def _static(self, path):
        rel = "index.html" if path in ("/", "/index.html") else path[len("/static/"):]
        p = (STATIC / rel).resolve()
        if STATIC.resolve() not in p.parents or not p.is_file():
            raise HttpError(404, "not found")
        ctype = mimetypes.guess_type(p.name)[0] or "application/octet-stream"
        if ctype.startswith("text/") or ctype in ("application/javascript",):
            ctype += "; charset=utf-8"
        self._send(200, p.read_bytes(), ctype)

    def _handle(self, method):
        try:
            u = urlsplit(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            if method == "GET" and (u.path in ("/", "/index.html") or u.path.startswith("/static/")):
                return self._static(u.path)
            if not u.path.startswith("/api/"):
                raise HttpError(404, "not found")
            user = self._user()
            if method == "GET":
                if u.path == "/api/reports/download":
                    p = None if DEMO else src.report_path(q.get("name", ""))
                    if not p:
                        raise HttpError(404, "report not found")
                    return self._send(200, p.read_bytes(), "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                                      {"Content-Disposition": f'attachment; filename="{p.name}"'})
                r = api_get(u.path, q, user)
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
                r = api_post(u.path, body, user)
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


def make_server(host="127.0.0.1", port=8000):
    if host not in ("127.0.0.1", "localhost", "::1") and auth.auth_mode() != "header":
        raise SystemExit("refusing to bind a non-loopback address with SWEEP_UI_AUTH_MODE=dev")
    srv = ThreadingHTTPServer((host, port), Handler)
    srv.daemon_threads = True
    return srv


def main(argv=None):
    ap = argparse.ArgumentParser(description="SWEEP UI server (standard library only)")
    ap.add_argument("--host", default="127.0.0.1", help="bind address (keep 127.0.0.1 behind the SSO reverse proxy / tunnel)")
    ap.add_argument("--port", type=int, default=8000)
    a = ap.parse_args(argv)
    os.chdir(ROOT)
    srv = make_server(a.host, a.port)
    print(f"SWEEP UI on http://{a.host}:{a.port}  (auth={auth.auth_mode()}{', DEMO data' if DEMO else ''})", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
