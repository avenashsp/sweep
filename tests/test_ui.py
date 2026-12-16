"""UI backend: action whitelist, roles, gold confirmation, CSRF header (demo data, no database)."""
import json
import os
import threading
import urllib.error
import urllib.request

import pytest

os.environ["SWEEP_UI_DEMO"] = "1"
os.environ["SWEEP_UI_AUTH_MODE"] = "header"
os.environ["SWEEP_UI_ADMIN_GROUPS"] = "sweep-admins"
os.environ["SWEEP_UI_OPERATOR_GROUPS"] = "sweep-ops"

from ui import actions  # noqa: E402
from ui.server import make_server  # noqa: E402

H = {"x-requested-with": "sweep-ui"}


@pytest.fixture(scope="module")
def base():
    srv = make_server("127.0.0.1", 0)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()
    srv.server_close()


class Resp:
    def __init__(self, status, raw):
        self.status_code = status
        self.raw = raw

    def json(self):
        return json.loads(self.raw)


def call(base, path, headers=None, data=None):
    req = urllib.request.Request(base + path, headers=headers or {}, data=None if data is None else json.dumps(data).encode(),
                                 method="POST" if data is not None else "GET")
    try:
        with urllib.request.urlopen(req) as r:
            return Resp(r.status, r.read())
    except urllib.error.HTTPError as e:
        return Resp(e.code, e.read())


def hdr(user, groups=""):
    return {**H, "x-auth-request-email": user, "x-auth-request-groups": groups}


def post(base, user, groups, kind, params, **extra):
    return call(base, "/api/action", hdr(user, groups), {"kind": kind, "params": params, **extra})


def test_no_identity_is_401(base):
    assert call(base, "/api/me").status_code == 401


def test_roles_from_groups(base):
    assert call(base, "/api/me", hdr("a@x", "sweep-admins")).json()["role"] == "admin"
    assert call(base, "/api/me", hdr("o@x", "sweep-ops")).json()["role"] == "operator"
    assert call(base, "/api/me", hdr("v@x")).json()["role"] == "viewer"


def test_viewer_cannot_run_but_can_read(base):
    assert call(base, "/api/overview", hdr("v@x")).status_code == 200
    assert post(base, "v@x", "", "promote", {"from": "bronze", "to": "silver"}).status_code == 403


def test_operator_runs_below_gold_and_needs_admin_for_gold(base):
    assert post(base, "o@x", "sweep-ops", "promote", {"from": "bronze", "to": "silver"}).status_code == 200
    assert post(base, "o@x", "sweep-ops", "promote", {"from": "gold_backup", "to": "gold"}, confirm=actions.GOLD_PHRASE).status_code == 403


def test_gold_needs_typed_confirmation(base):
    p = {"from": "gold_backup", "to": "gold"}
    assert post(base, "a@x", "sweep-admins", "promote", p).status_code == 412
    assert post(base, "a@x", "sweep-admins", "promote", p, confirm="yes").status_code == 412
    assert post(base, "a@x", "sweep-admins", "promote", p, confirm=actions.GOLD_PHRASE).status_code == 200
    assert post(base, "a@x", "sweep-admins", "promote", {**p, "dry_run": True}).status_code == 200   # dry run writes nothing


def test_csrf_header_required(base):
    r = call(base, "/api/action", {"x-auth-request-email": "a@x"}, {"kind": "check"})
    assert r.status_code == 403


def test_actions_are_whitelisted_and_validated():
    with pytest.raises(actions.ActionError):
        actions.build("step", {"track": "oracle", "step": "rm -rf", "layer": "bronze"})
    with pytest.raises(actions.ActionError):
        actions.build("promote", {"from": "bronze", "to": "gold_backup"})          # skips a hop
    with pytest.raises(actions.ActionError):
        actions.build("step", {"track": "oracle", "step": "load-data", "layer": "bronze", "tables": "a;rm -rf /"})
    after, gold, mut, _ = actions.build("step", {"track": "vsam", "step": "load-data", "layer": "bronze", "workers": "4", "dry_run": True})
    assert after[:4] == ["vsam", "load-data", "--layer", "bronze"] and "--dry-run" in after and not mut and not gold
    after, *_ = actions.build("step", {"track": "oracle", "step": "load-data", "layer": "bronze", "force_truncate": True})
    assert "--force-truncate" not in after                                           # VSAM-only flag


def test_log_and_report_paths_are_confined():
    from ui import data
    assert data.log_tail("/etc/passwd") == {"error": "log file not allowed"}
    assert data.report_path("../../etc/passwd") is None


def test_static_and_traversal(base):
    assert call(base, "/").status_code == 200
    assert call(base, "/static/app.js").status_code == 200
    assert call(base, "/static/../server.py").status_code == 404
    assert call(base, "/static/%2e%2e/server.py").status_code == 404
    assert call(base, "/api/nope", hdr("v@x")).status_code == 404
