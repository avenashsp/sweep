"""The demo of sweep_ui.py: only real schema and table names in SWEEP's own naming formats; a started job appears in the jobs list. No database."""
import collections
import hashlib
import json
import re
import threading

import pytest

import sweep_ui as ui


@pytest.fixture(autouse=True)
def demo(monkeypatch):
    monkeypatch.setattr(ui, "STATE", {**{k: v for k, v in ui.STATE.items() if not k.startswith("demo_")}, "demo": True, "auth": False})


def _digest(track):
    names = sorted(".".join(k) for k, t in ui._demo_catalog().items() if t == track)
    return len(names), hashlib.sha256("\n".join(names).encode()).hexdigest()[:16]


def test_the_names_are_the_ones_of_the_migration():
    """The three lists of the project (Oracle without the outputs of the data models, VSAM, outputs of the data models), as count and checksum."""
    assert (_digest("oracle"), _digest("vsam"), _digest("model_output")) == ((1017, "844ce403f106b28c"), (600, "c467964121b2f782"), (32, "ace077448c1bee63"))
    outputs = {x for m in ui._demo_model_list() for x in m[3]} - {"bcs.bank"}                          # DM02 writes bcs.bank, which is an Oracle table
    assert outputs == {".".join(k) for k, t in ui._demo_catalog().items() if t == "model_output"}
    assert {x for m in ui._demo_model_list() for x in m[2]} <= {".".join(k) for k in ui._demo_catalog()}
    assert [f"{m[0]}.py" for m in ui._demo_model_list()] == sorted(p.name for p in (ui.ROOT / "data_models").glob("DM*.py"))


def test_every_page_shows_only_those_names():
    known, seen = {".".join(k) for k in ui._demo_catalog()}, {}
    objects = {f"{o['schema']}.{o['name']}" for o in ui._demo_objects()["rows"]}
    for name in ("jobs", "overview", "overview_tables", "monitor", "promote_matrix", "promote_flow", "tables", "models", "fe", "reconcile_last", "layers_check", "names"):
        seen[name] = getattr(ui, "demo_" + name)()
    for ds in ui.DATASETS:
        seen[ds] = ui.demo_data_page({"ds": ds, "_export": "1"})
    for f in seen["fe"]["files"]:
        seen[f["file"]] = [ui.demo_fe_sql(f["file"]), ui.demo_fe_changes(f["file"])]
    for s, t in ui._demo_tables():
        seen[f"page {s}.{t}"] = [ui.demo_table_page({"schema": s, "table": t}), ui.demo_reset_check({"table": f"{s}.{t}"}), ui.demo_objects_map({"table": f"{s}.{t}"})]
    seen["logs"] = [ui._demo_log(j["log_file"]).decode() for j in ui.demo_jobs()]
    for page, d in seen.items():
        for m in re.finditer(r"(?<![\w/])(?:bcs|bss\d{5})(?:_code)?\.([a-z_][a-z0-9_$]*)", json.dumps(d)):
            assert m[0] in known or m[0] in objects or m[1].startswith("ix_"), (page, m[0])


def test_file_run_and_report_names_have_the_formats_of_sweep():
    pytest.importorskip("pandas")
    from track_oracle.oracle_02_inventory import match_table
    from track_vsam.common_copybook import parse_filename
    tables = collections.defaultdict(set)
    for (s, t), track in ui._demo_catalog().items():
        if track == "oracle":
            tables[s.upper()].add(t.upper())
    for k, track in ui._demo_catalog().items():
        uri = ui._demo_uri(k, "2026-12-15", 1)
        name = uri.rsplit("/", 1)[1]
        if track == "vsam":
            company, source, day = parse_filename(name)
            assert (f"stg_{source.lower()}_v", str(day), company) == (k[1], "2026-12-15", ui._DEMO_CO[k[0]])
        elif track == "oracle" and k[1] != "bankdailysummary":
            assert match_table(name, uri, tables) == (k[0].upper(), k[1].upper())
    for r in ui._demo_rows("deltas"):
        assert re.fullmatch(r"\d{8}_\d{6}_\d+", r["run_id"]) and r["delta_table"] == f"sweep_delta.{r['schema']}__{r['table']}"
    for j in ui.demo_jobs():
        assert re.fullmatch(r"(ORACLE|VSAM)_\d\d_[A-Z][a-z]+(_Bronze)?_\d{10}|(LAYERS_\w+|PROMOTE_\w+|MODELS_Run)_\d{10}", j["name"]), j["name"]


def test_the_pages_agree_with_each_other():
    tabs = ui.demo_tables()["tables"]
    for ly in ui.demo_layers():
        n = sum(ly["name"] in x["has"] for x in tabs)
        assert n == ly["tables"] == ui.demo_objects_summary({})["rows"][1]["n"][ly["name"]] == sum(ly["name"] in x for x in ui.demo_overview_tables()["tables"])
    read = {x for m in ui._demo_model_list() for x in m[2]}
    for x in tabs:                                             # VSAM tables are in bronze, the ones a data model reads also in silver; the outputs of the models start in silver
        if x["track"] == "vsam":
            assert x["has"] == list(ui.LAYERS[: 2 if f"{x['schema']}.{x['table']}" in read else 1])
        assert x["track"] != "model_output" or x["has"] == list(ui.LAYERS[1:])
    size = {(x["schema"], x["table"]): x["rows"] for x in tabs}
    assert all(sum(n for _, n, _ in v) < size[k] / 10 for k, v in ui._demo_reject_map().items())          # fewer rejected rows than rows
    o = ui.demo_overview()
    assert o["kpi"]["failed_tables"] == len(o["failed"]) == sum(x["status"] == "FAILED" for x in tabs)


def test_a_started_job_is_in_the_list_and_ends(monkeypatch):
    srv = ui.make_server("127.0.0.1", 0, demo=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        import urllib.request
        base = f"http://127.0.0.1:{srv.server_address[1]}"
        post = lambda path, body: json.load(urllib.request.urlopen(urllib.request.Request(base + path, json.dumps(body).encode(), {"X-Requested-With": "sweep-ui", "Content-Type": "application/json"})))      # noqa: E731
        jobs = lambda: json.load(urllib.request.urlopen(base + "/api/jobs"))      # noqa: E731
        before = {j["name"] for j in jobs()}
        r = post("/api/action", {"kind": "step", "params": {"track": "oracle", "step": "load-data", "values": {}}})
        assert re.fullmatch(r"ORACLE_06_Loaddata_Bronze_\d{10}", r["job"]) and r["command"] == "python3 sweep.py oracle load-data" and r["job"] not in before
        j = jobs()[0]                                          # the newest job is the first one
        assert (j["name"], j["alive"], j["status"], j["command"]) == (r["job"], True, "RUNNING", r["command"]) and len(jobs()) == len(before) + 1
        log = json.load(urllib.request.urlopen(base + "/api/logs?tail=1&file=" + j["log_file"]))["text"]
        assert log.startswith(f"=== [START JOB: {r['job']}]") and "nothing is run" in log and "END JOB" not in log
        ui.STATE["demo_jobs"][0]["start"] -= ui.DEMO_JOB_S + 1
        assert (jobs()[0]["name"], jobs()[0]["alive"], jobs()[0]["status"]) == (r["job"], False, "FINISHED") and "END JOB" in ui._demo_log(j["log_file"]).decode()
        r = post("/api/action", {"kind": "promote", "params": {"from": "bronze", "to": "silver"}})
        post("/api/stop", {"name": r["job"]})
        assert (jobs()[0]["name"], jobs()[0]["status"]) == (r["job"], "STOPPED")
    finally:
        srv.shutdown()
        srv.server_close()


def test_the_message_of_a_new_job_points_to_the_button():
    assert "#jflag::after{" in ui.STYLE_CSS
    assert "jobsFlag(add[0])" in ui.APP_JS and 'pill("new"' not in ui.APP_JS and "#jfab .nw" not in ui.STYLE_CSS      # the message is enough: no red badge, no tag in the list
    css = ui.STYLE_CSS                                         # the short messages: at the bottom, above that message, in the same colours
    rule = lambda s: css.split(s + "{", 1)[1].split("}", 1)[0]      # noqa: E731
    assert "bottom:" in rule("#toasts") and "top:" not in rule("#toasts") and "position" not in rule(".toast")
    assert all(x in rule(".toast") and x in rule("#jflag") for x in ("background:var(--fg)", "color:var(--bg)")) and "--jfh" in css and "--jfh" in ui.APP_JS


def test_one_search_finds_schema_table_and_both_together():
    """Load Log and Load Time have no boxes for schema, table and file any more: the search has to find all of them."""
    n = lambda ds, **p: len(ui.demo_data_page({"ds": ds, "_export": "1", **p})["rows"])      # noqa: E731
    for ds in ("load_log", "attempts"):
        assert [f["k"] for f in ui.datasets_meta()["datasets"][ds]["filters"]] == (["track", "status"] if ds == "load_log" else ["track", "source", "status"])
        assert n(ds, q="bss01104") > n(ds, q="bss01104.investoraccount") == 6 and n(ds, q="investoraccount") > 6 and n(ds, q="FDICSWP_FDIC_MXSOPT") > 0
        w = ui.build_where(ui.DATASETS[ds], {"q": "bcs.ba'nk"})
        assert """("schema" || '.' || "table")::text ILIKE '%bcs.ba''nk%'""" in w and "ILIKE" not in ui.build_where(ui.DATASETS[ds], {"f_schema": "x", "f_table": "y"})
    assert "||" not in ui.build_where(ui.DATASETS["runs"], {"q": "a.b"})                                    # a list without schema and table
    rows = lambda q: {(r["schema"], r["table"]) for r in ui.viewer_get("/api/loadtime", {"by": "table", "size": "500", "q": q}, "v")["rows"]}      # noqa: E731
    assert rows("bss01104.inv") == {("bss01104", "investoraccount")} and {s for s, _ in rows("bss01104")} == {"bss01104"} and not rows("s3://")      # a Viewer: names only, never paths


def test_every_list_has_the_one_bar_and_no_text_filters():
    sets = ui.datasets_meta()["datasets"]
    assert all(f["options"] for d in sets.values() for f in d["filters"]) and [f["k"] for f in sets["deltas"]["filters"]] == ["status"]
    assert ui.APP_JS.count("gbar(") >= 11 and "[data-size]" in ui.APP_JS                      # one builder for all pages
    find = {"ddl_history": ("command_tag", "object_type"), "object_log": ("object_type", "schema_name"), "rejects": ("reason", "table"), "runs": ("step_name",), "model_run_log": ("model",), "deltas": ("schema", "table")}
    assert all(set(cols) <= set(ui.DATASETS[k]["search"]) for k, cols in find.items())         # what had a box is found by the search
    assert not any(kind == "like" for d in ui.DATASETS.values() for kind, _ in d["filters"].values())


def test_the_demo_login_stays_in_the_browser():
    js, me = ui.APP_JS, {"demo": True, "auth": False}
    assert "ME.demo && !ME.auth && DLG[path]" in js and all(f'"{p}": async' in js for p in ("/api/login", "/api/logout", "/api/password"))      # a real login never takes this way
    rules = js.split("const DLG = {", 1)[1].split("\n};", 1)[0]
    assert "api(" not in rules.replace("/api/", "") and "d.new" not in rules.split("dlSet(", 1)[1].split(")", 1)[0]                          # nothing typed is sent or kept
    for bad in ("short", "aaaaaaaaaaaaaaa"):
        with pytest.raises(ValueError) as e:
            ui._check_new_password("admin", bad)
        assert str(e.value).replace(str(ui.MIN_PASSWORD), "${ME.min_password}") in rules, me   # the same texts as the server


def test_a_message_when_a_job_ends():
    js = ui.APP_JS
    assert "function jobsFlag(j, done)" in js and "was.has(jbKey(j)) || fresh.includes(j)" in js and "}, 3000)" in js and 'f.dataset.bad = "1"' in js
    assert "#jflag:not(.end){display:none}" in ui.STYLE_CSS                                   # also on the Dashboard


def test_the_demo_data_is_complete_for_requests_at_the_same_time(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    import sys
    want, old = len(ui._demo_main_objects()["rows"]), sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        for _ in range(4):
            monkeypatch.setattr(ui, "_DEMO_HAS", {})
            with ThreadPoolExecutor(8) as ex:
                got = list(ex.map(lambda _: sum(len(ui._demo_has(k)) for k in ui._demo_catalog()), range(8)))
            assert len(set(got)) == 1 and got[0] > 4000
    finally:
        sys.setswitchinterval(old)
    assert want > 3000
