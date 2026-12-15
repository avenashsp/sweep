"""UI backend: action whitelist, roles, gold confirmation, CSRF header (demo data, no database)."""
import os
import pytest

pytest.importorskip("fastapi")
os.environ["SWEEP_UI_DEMO"] = "1"
os.environ["SWEEP_UI_AUTH_MODE"] = "header"
os.environ["SWEEP_UI_ADMIN_GROUPS"] = "sweep-admins"
os.environ["SWEEP_UI_OPERATOR_GROUPS"] = "sweep-ops"

from fastapi.testclient import TestClient  # noqa: E402
from ui import actions  # noqa: E402
from ui.server import app  # noqa: E402

C = TestClient(app)
H = {"x-requested-with": "sweep-ui"}


def hdr(user, groups=""):
    return {**H, "x-auth-request-email": user, "x-auth-request-groups": groups}


def post(user, groups, kind, params, **extra):
    return C.post("/api/action", json={"kind": kind, "params": params, **extra}, headers=hdr(user, groups))


def test_no_identity_is_401():
    assert C.get("/api/me").status_code == 401


def test_roles_from_groups():
    assert C.get("/api/me", headers=hdr("a@x", "sweep-admins")).json()["role"] == "admin"
    assert C.get("/api/me", headers=hdr("o@x", "sweep-ops")).json()["role"] == "operator"
    assert C.get("/api/me", headers=hdr("v@x")).json()["role"] == "viewer"


def test_viewer_cannot_run_but_can_read():
    assert C.get("/api/overview", headers=hdr("v@x")).status_code == 200
    assert post("v@x", "", "promote", {"from": "bronze", "to": "silver"}).status_code == 403


def test_operator_runs_below_gold_and_needs_admin_for_gold():
    assert post("o@x", "sweep-ops", "promote", {"from": "bronze", "to": "silver"}).status_code == 200
    assert post("o@x", "sweep-ops", "promote", {"from": "gold_backup", "to": "gold"}, confirm=actions.GOLD_PHRASE).status_code == 403


def test_gold_needs_typed_confirmation():
    p = {"from": "gold_backup", "to": "gold"}
    assert post("a@x", "sweep-admins", "promote", p).status_code == 412
    assert post("a@x", "sweep-admins", "promote", p, confirm="yes").status_code == 412
    assert post("a@x", "sweep-admins", "promote", p, confirm=actions.GOLD_PHRASE).status_code == 200
    assert post("a@x", "sweep-admins", "promote", {**p, "dry_run": True}).status_code == 200   # dry run writes nothing


def test_csrf_header_required():
    r = C.post("/api/action", json={"kind": "check"}, headers={"x-auth-request-email": "a@x"})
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
