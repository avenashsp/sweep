"""sweep_ui.py (single-file UI, no login): action whitelist, gold confirmation, CSRF header, static assets, path confinement. Demo data, no database."""
import json
import sys
import threading
import urllib.error
import urllib.request

import pytest

import sweep_ui as ui

H = {"x-requested-with": "sweep-ui"}


@pytest.fixture(scope="module")
def base():
    srv = ui.make_server("127.0.0.1", 0, demo=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()
    srv.server_close()


class Resp:
    def __init__(self, status, raw):
        self.status_code, self.raw = status, raw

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


def post(base, kind, params, **extra):
    return call(base, "/api/action", H, {"kind": kind, "params": params, **extra})


def test_no_login_needed(base):
    r = call(base, "/api/me")
    assert r.status_code == 200 and r.json()["gold_phrase"] == ui.GOLD_PHRASE
    for p in ("overview", "monitor", "promote/matrix", "tables", "fwd", "models", "settings", "logs", "jobs", "reports"):
        assert call(base, "/api/" + p).status_code == 200, p


def test_anyone_can_run_and_stop(base):
    assert post(base, "promote", {"from": "bronze", "to": "silver"}).status_code == 200
    assert post(base, "step", {"track": "oracle", "step": "load-data", "values": {"--layer": "bronze", "--dry-run": True}}).status_code == 200
    assert call(base, "/api/stop", H, {"name": "some_job"}).status_code == 200


def test_gold_needs_typed_confirmation(base):
    p = {"from": "gold_backup", "to": "gold"}
    assert post(base, "promote", p).status_code == 412
    assert post(base, "promote", p, confirm="yes").status_code == 412
    assert post(base, "promote", p, confirm=ui.GOLD_PHRASE).status_code == 200
    assert post(base, "promote", {**p, "dry_run": True}).status_code == 200     # a dry run writes nothing
    assert post(base, "chain", {"until": "gold"}).status_code == 412


def test_csrf_header_required(base):
    assert call(base, "/api/action", {}, {"kind": "check"}).status_code == 403


def step(track, name, **values):
    return ui.build("step", {"track": track, "step": name, "values": values})


def test_actions_are_whitelisted_and_validated():
    with pytest.raises(ui.ActionError):
        step("oracle", "rm -rf", **{"--layer": "bronze"})
    with pytest.raises(ui.ActionError):
        ui.build("promote", {"from": "bronze", "to": "gold_backup"})                      # skips a hop
    with pytest.raises(ui.ActionError):
        step("oracle", "load-data", **{"--layer": "bronze", "--tables": "a;rm -rf /"})
    with pytest.raises(ui.ActionError):
        step("oracle", "load-data", **{"--layer": "bronze", "--tables": "-x"})            # looks like an option
    with pytest.raises(ui.ActionError):
        step("oracle", "load-data", **{"--layer": "bronze", "--workers": "99"})
    with pytest.raises(ui.ActionError):
        step("oracle", "load-data", **{"--layer": "bronze", "--staging": "disk"})
    after, gold, mut, _ = step("vsam", "load-data", **{"--layer": "bronze", "--workers": "4", "--dry-run": True, "--company": "AGILETIC, FDIC"})
    assert after[:2] == ["vsam", "load-data"] and "--dry-run" in after and not mut and not gold
    assert after[after.index("--company") + 1] == "AGILETIC,FDIC"
    assert step("vsam", "load-data", **{"--layer": "gold"})[1] is True


def test_only_relevant_flags_per_track_and_step():
    for bad, track, name in (("--force-truncate", "oracle", "load-data"), ("--fast-bulk", "vsam", "load-data"), ("--company", "oracle", "load-data"),
                             ("--layer", "oracle", "gate"), ("--layer", "vsam", "extract"), ("--workers", "oracle", "gen-ddl")):
        with pytest.raises(ui.ActionError):
            step(track, name, **{bad: "1" if bad != "--layer" else "bronze"})
    assert step("oracle", "load-data", **{"--layer": "bronze", "--fast-bulk": True})
    assert step("vsam", "apply-obj", **{"--layer": "bronze", "--exclude": "s.t"})
    assert step("oracle", "gate", **{"--rows": "500"}) and step("vsam", "type-gate", **{"--rows": "all"})
    with pytest.raises(ui.ActionError):
        step("oracle", "load-data")                                                         # layer is required
    flags = {f["flag"] for f in ui.FLAG_SPEC["fields"]["vsam load-data"]}
    assert "--force-truncate" in flags and "--fast-bulk" not in flags and "--bg" not in flags


def test_every_spec_flag_exists_in_the_real_parser():
    import argparse
    import sweep
    cap = {}

    def grab(self, *a, **k):
        cap["p"] = self
        raise SystemExit(0)
    orig, argv = argparse.ArgumentParser.parse_args, sys.argv
    argparse.ArgumentParser.parse_args, sys.argv = grab, ["sweep"]
    try:
        sweep.main()
    except SystemExit:
        pass
    finally:
        argparse.ArgumentParser.parse_args, sys.argv = orig, argv

    def subs(p):
        return next(a.choices for a in p._actions if isinstance(a, argparse._SubParsersAction))
    top = subs(cap["p"])
    for key, fields in ui.FLAG_SPEC["fields"].items():
        parser = top["run-all"] if key.startswith("run-all") else subs(top[key.split()[0]])[key.split()[1]]
        have = {o for a in parser._actions for o in a.option_strings}
        for f in fields:
            assert f["flag"] in have, f"{key}: {f['flag']} is not a flag of the real parser"
            real = next(a for a in parser._actions if f["flag"] in a.option_strings)
            if f["kind"] == "choice" and real.choices:
                assert list(real.choices) == f["choices"], f"{key}: {f['flag']} choices differ"


def test_static_assets_and_traversal(base):
    assert call(base, "/").status_code == 200 and b"/static/app.js" in call(base, "/").raw
    assert call(base, "/static/app.js").status_code == 200 and call(base, "/static/style.css").status_code == 200
    assert call(base, "/static/../sweep_ui.py").status_code == 404
    assert call(base, "/api/nope").status_code == 404


def test_log_and_report_paths_are_confined():
    assert ui.log_tail("/etc/passwd") == {"error": "log file not allowed"}
    assert ui.report_path("../../etc/passwd") is None
