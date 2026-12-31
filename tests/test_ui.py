"""sweep_ui.py (single-file UI; the demo has no login, see test_ui_login.py): action whitelist, app confirmation, CSRF header, static assets, path confinement. Demo data, no database."""
import json
import os
import re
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


def test_demo_needs_no_login(base):
    r = call(base, "/api/me")
    assert r.status_code == 200 and r.json()["confirm_phrase"] == ui.CONFIRM_PHRASE
    for p in ("overview", "monitor", "promote/matrix", "tables", "fe", "models", "settings", "logs", "jobs", "validation"):
        assert call(base, "/api/" + p).status_code == 200, p


def test_anyone_can_run_and_stop(base):
    assert post(base, "promote", {"from": "bronze", "to": "silver"}).status_code == 200
    assert post(base, "step", {"track": "oracle", "step": "load-data", "values": {"--layer": "bronze", "--dry-run": True}}).status_code == 200
    assert call(base, "/api/stop", H, {"name": "some_job"}).status_code == 200


def test_app_needs_typed_confirmation(base):
    p = {"from": "gold", "to": "diamond"}
    assert post(base, "promote", p).status_code == 412
    assert post(base, "promote", p, confirm="yes").status_code == 412
    assert post(base, "promote", p, confirm=ui.CONFIRM_PHRASE).status_code == 200
    assert post(base, "promote", {**p, "dry_run": True}).status_code == 200     # a dry run writes nothing
    assert post(base, "chain", {"until": "diamond"}).status_code == 412


def test_csrf_header_required(base):
    assert call(base, "/api/action", {}, {"kind": "check"}).status_code == 403


def step(track, name, **values):
    return ui.build("step", {"track": track, "step": name, "values": values})


def test_actions_are_whitelisted_and_validated():
    with pytest.raises(ui.ActionError):
        step("oracle", "rm -rf", **{"--layer": "bronze"})
    with pytest.raises(ui.ActionError):
        ui.build("promote", {"from": "bronze", "to": "gold"})                      # skips a hop
    with pytest.raises(ui.ActionError):
        step("oracle", "load-data", **{"--layer": "bronze", "--tables": "a;rm -rf /"})
    with pytest.raises(ui.ActionError):
        step("oracle", "load-data", **{"--layer": "bronze", "--tables": "-x"})            # looks like an option
    with pytest.raises(ui.ActionError):
        step("oracle", "load-data", **{"--layer": "bronze", "--workers": "99"})
    with pytest.raises(ui.ActionError):
        step("oracle", "load-data", **{"--layer": "bronze", "--staging": "disk"})
    after, app, mut, _ = step("vsam", "load-data", **{"--layer": "bronze", "--workers": "4", "--dry-run": True, "--company": "AGILETIC, FDIC"})
    assert after[:2] == ["vsam", "load-data"] and "--dry-run" in after and not mut and not app
    assert after[after.index("--company") + 1] == "AGILETIC,FDIC"
    assert step("vsam", "load-data")[0] == step("vsam", "load-data", **{"--layer": "bronze"})[0] == ["vsam", "load-data"]        # bronze needs no flag
    for later in ("silver", "diamond"):
        with pytest.raises(ui.ActionError, match="always work on bronze"):
            step("vsam", "load-data", **{"--layer": later})


def test_only_relevant_flags_per_track_and_step():
    for bad, track, name in (("--force-truncate", "oracle", "load-data"), ("--fast-bulk", "vsam", "load-data"), ("--company", "oracle", "load-data"),
                             ("--layer", "oracle", "gate"), ("--layer", "vsam", "extract"), ("--workers", "oracle", "gen-ddl")):
        with pytest.raises(ui.ActionError):
            step(track, name, **{bad: "1" if bad != "--layer" else "bronze"})
    assert step("oracle", "load-data", **{"--layer": "bronze", "--fast-bulk": True})
    assert step("vsam", "load-obj", **{"--layer": "bronze", "--exclude-tables": "s.t"})
    assert step("oracle", "gate", **{"--rows": "500"}) and step("vsam", "type-gate", **{"--rows": "all"})
    assert not {f["flag"] for k, fs in ui.FLAG_SPEC["fields"].items() if not k.startswith("layers ") for f in fs} & {"--layer", "--allow-ddl"}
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
        parser = top["migrate"] if key == "layers migrate" else top["run-all"] if key.startswith("run-all") else subs(top[key.split()[0]])[key.split()[1]]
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
    for name in ("logo", "mark"):
        assert call(base, f"/static/{name}.png").raw.startswith(b"\x89PNG") and f"/static/{name}.png" in ui.INDEX_HTML
    assert call(base, "/api/nope").status_code == 404


def test_log_and_report_paths_are_confined():
    assert ui.log_range({"file": "/etc/passwd"})["error"] == "log file not allowed"
    assert ui.file_path("pre-oracle:../../../etc/passwd") is None and ui.file_path("nope:x.sql") is None and ui.file_path("fe:../sweep.py") is None


# ---------------------------------------------------------------- loads, deltas, data overview
def get(base, path):
    return call(base, path, H)


def test_data_paging_filter_sort(base):
    d = get(base, "/api/data?ds=load_log&layer=bronze&size=25").json()
    assert len(d["rows"]) == 25 and d["has_more"] and d["page"] == 0
    p2 = get(base, "/api/data?ds=load_log&size=25&page=1").json()
    assert p2["rows"] and p2["rows"][0] != d["rows"][0]
    s = get(base, "/api/data?ds=load_log&size=100&sort=seconds&dir=asc").json()["rows"]
    secs = [float(r["seconds"]) for r in s]
    assert secs == sorted(secs)
    q = get(base, "/api/data?ds=load_log&size=500&q=cusip").json()["rows"]
    assert q and all("cusip" in json.dumps(r).lower() for r in q)
    assert get(base, "/api/data?ds=nope").json().get("error")


def test_loadtime_groups(base):
    for by, keys in (("file", {"uri"}), ("table", {"schema", "table"}), ("schema", {"schema"})):
        d = get(base, f"/api/loadtime?by={by}&size=500").json()
        assert keys <= {c["k"] for c in d["cols"]} and d["rows"]
        assert d["totals"] and len(d["chart"]) <= 10
    assert "uri" not in {c["k"] for c in get(base, "/api/loadtime?by=schema").json()["cols"]}


def test_overview_deltas_and_export(base):
    o = get(base, "/api/overview_tables").json()
    assert o["layers"] == list(ui.LAYERS) and any(t.get("diamond") is None for t in o["tables"])
    assert get(base, "/api/count?layer=bronze&schema=bcs&table=bank").json()["count"] > 0
    r = call(base, "/api/export?ds=load_log", H)
    assert r.status_code == 200 and r.raw.decode("utf-8-sig").splitlines()[0].startswith("Track")
    assert get(base, "/api/datasets").json()["datasets"]["object_log"]["cols"]


def test_sql_builder_is_safe():
    ds = ui.DATASETS["load_log"]
    sql, size, _ = ui.build_select(ds, {"q": "o'brien'; DROP TABLE x;--", "sort": "seconds; DROP", "schema": "a'b"})
    assert "o''brien''" in sql and "DROP TABLE x;--" not in sql.replace("o''brien''; DROP TABLE x;--", "") and "seconds; DROP" not in sql
    assert size == 50
    assert ui.table_count({"layer": "bronze", "schema": "a;b", "table": "t"}) == {"error": "bad name"}
    for key, d in ui.DATASETS.items():          # source row values must never be exposed
        assert "row_data" not in json.dumps(d), key
    import inspect
    assert "row_data" not in inspect.getsource(ui.table_detail).split("# never row_data")[0].split("rej = ")[1]


# ---------------------------------------------------------------- pre-flight check; Settings: env file and layer profile editors
def post_json(base, path, data):
    return call(base, path, H, data)


def test_check_is_structured(base):
    r = post_json(base, "/api/preflight", {}).json()
    assert set(r["counts"]) == {"ok", "warn", "err"} and r["groups"]
    states = {i["state"] for g in r["groups"] for i in g["items"]}
    assert {"ok", "warn", "err"} <= states and "output" not in r
    p = ui.parse_check("[+] Module pandas ---------- AVAILABLE\n[+] Connection ------------- FAILED (no credentials)\n[+] VSAM S3 Bucket --------- NOT CONFIGURED (x)\n")
    st = {i["label"]: (i["state"], i["detail"]) for g in p["groups"] for i in g["items"]}
    assert st["Module pandas"][0] == "ok" and st["Connection"] == ("err", "no credentials") and st["VSAM S3 Bucket"] == ("warn", "x")


def test_env_edit_roundtrip_and_validation(base):
    v = get(base, "/api/env").json()
    assert v["file"] == "settings/sweep_settings.env" and any(x["kind"] == "secret" and x["value"] == "" for x in v["vars"])      # secrets never sent
    assert not any("your-db-password" in json.dumps(x) for x in v["vars"])
    bad = [{"PGPORT": "70000"}, {"SWEEP_STAGING": "nope"}, {"ORACLE_S3_BUCKET": "bucket"}, {"LD_PRELOAD": "/x"}, {"ORACLE_WORKERS": "four"}, {"PGPASSWORD": "a\"b'c"}, {"NOT_A_VAR": "1"}, {"PSQL": "/tmp/x"}, {"SWEEP_STAGING": None}]
    for ch in bad:
        assert post_json(base, "/api/env/save", {"mtime": v["mtime"], "changes": ch}).status_code == 400, ch
    ok = post_json(base, "/api/env/save", {"mtime": v["mtime"], "changes": {"PGHOST": "db.example.com", "SWEEP_STAGING": "cluster"}})
    assert ok.status_code == 200
    assert post_json(base, "/api/env/save", {"mtime": v["mtime"], "changes": {"PGHOST": "again"}}).status_code == 409       # stale view
    v2 = get(base, "/api/env").json()
    by = {x["name"]: x for x in v2["vars"]}
    assert by["PGHOST"]["value"] == "db.example.com" and by["SWEEP_STAGING"]["state"] == "file"
    assert post_json(base, "/api/env/save", {"mtime": v2["mtime"], "changes": {"PGDATABASE_1": "a;b"}}).status_code == 400
    r = post_json(base, "/api/env/save", {"mtime": v2["mtime"], "changes": {"PGDATABASE_1": "Same", "PGDATABASE_4": "same"}})
    assert r.status_code == 400 and "every layer needs its own database" in json.dumps(r.json())


def test_the_environment_tab_warns_before_the_first_edit_and_lists_the_changes_before_a_save():
    js = ui.APP_JS
    draw, save, tab = (js[js.index(a):js.index(b)] for a, b in (("function drawEnv()", "function envAsk("), ("async function saveEnv(ch)", "const LPF ="), ("async function environmentTab()", "function formDialog(")))
    assert "if (!EV.ok) { if (!await envUnlock()) return; EV.ok = true;" in draw and draw.count("edit(() => envEdit(") == 1 and "edit(() => saveEnv({})" in draw and js.count("envEdit(") == 2      # its definition and one call
    assert "confirm(" not in save and "await envAsk(" in save and save.index("await envAsk(") < save.index("/api/env/save") and '"will be changed"' in save       # the new password is not shown
    assert '["conn", "dbs", "aws"].includes(' in save and "EV.ok = false" in tab                                                                                # every visit starts locked


def test_env_view_lists_the_offered_variables_in_order(base):
    vs = get(base, "/api/env").json()["vars"]
    assert [v["name"] for v in vs] == [n for _, names in ui.ENV_SECTIONS for n in names] and len(vs) == 45
    assert all(v["desc"] for v in vs) and {v["section"] for v in vs} == {s for s, _ in ui.ENV_SECTIONS}


OLD_ENV = ["# my notes", "export PSQL=/opt/psql", "export SWEEP_MODEL_PGPASSWORD='s3 x'", "export PGHOST=h1", "export PGPASSWORD=a$b\"c", "export VSAM_CHUNK_ROWS=200000",
           "export VSAM_ENABLE_FINTEC=1", "# export SWEEP_STAGING=auto", "ORACLE_WORKERS=8", "export ORACLE_WORKERS=9"]


def test_env_render_fixed_form():
    fill = {"ORACLE_WORKERS": "4", "SWEEP_STAGING": "cluster", "VSAM_DELIM": "|"}
    out = ui.env_render(OLD_ENV, {"PGHOST": "h 2"}, fill)
    cur = {n: e["value"] for n, e in ui.env_parse(out).items()}
    assert cur == {"PGHOST": "h 2", "PGPASSWORD": 'a$b"c', "ORACLE_WORKERS": "8", "VSAM_DELIM": "|", "SWEEP_STAGING": "cluster", "PSQL": "/opt/psql", "SWEEP_MODEL_PGPASSWORD": "s3 x"}
    assert not any(re.match(r"#\s*export", ln) for ln in out) and "VSAM_CHUNK_ROWS" not in "\n".join(out)
    assert "export PGPASSWORD=a$b\"c" in out and "PGDATABASE" not in cur            # unchanged lines stay as written; a database is never guessed
    assert ui.env_render(out, {}, fill) == out                      # stable
    assert "PGHOST" not in ui.env_parse(ui.env_render(out, {"PGHOST": ""}, fill))
    assert ui.env_parse(ui.env_render(out, {"SWEEP_STAGING": ""}, fill))["SWEEP_STAGING"]["value"] == "cluster"


def test_env_save_on_disk(tmp_path, monkeypatch):
    f = tmp_path / "sweep_settings.env"
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setenv("SWEEP_SETTINGS_FILE", str(f))
    before = dict(os.environ)
    monkeypatch.setattr(ui, "audit", lambda who, what, **k: seen.append((what, k)))
    seen = []
    f.write_text("\n".join(OLD_ENV) + "\n")
    f.chmod(0o640)
    try:
        v = ui.env_view()
        by = {x["name"]: x for x in v["vars"]}
        assert v["others"] == ["PSQL", "SWEEP_MODEL_PGPASSWORD"] and v["dropped"] == ["VSAM_CHUNK_ROWS", "VSAM_ENABLE_FINTEC"] and v["commented"] == 1 and not v["tidy"]
        assert by["SWEEP_FILE_RETRIES"]["value"] == "2" and "SWEEP_FILE_RETRIES" in v["missing"] and "PGDATABASE_1" not in v["missing"]      # the default; a database is never guessed
        assert 'a$b' not in json.dumps(v) and "s3 x" not in json.dumps(v)
        r = ui.env_save(v["mtime"], {}, "t")                                  # nothing changed: only tidied up
        assert (tmp_path / r["backup"]).read_text().splitlines() == OLD_ENV and f.stat().st_mode & 0o777 == 0o640
        now = {n: e["value"] for n, e in ui.env_parse(f.read_text().splitlines()).items()}
        assert now["SWEEP_FILE_RETRIES"] == "2" and now["SWEEP_MAX_REJECTS"] == "0" and now["PGHOST"] == "h1" and now["PSQL"] == "/opt/psql"
        v = ui.env_view()
        assert v["tidy"] and not v["missing"] and not v["commented"]
        with pytest.raises(ValueError):
            ui.env_save(v["mtime"], {}, "t")
        assert seen == [("env_edit", {"file": "sweep_settings.env", "names": [], "backup": r["backup"]})]
        ui.env_save(v["mtime"], {"PGDATABASE_2": "db_s"}, "t")                # counts at once, without a restart
        assert ui.load_layers()[1].database == "db_s"
        f.unlink()
        v = ui.env_view()                                                     # a new file starts from the sample
        assert not v["exists"] and v["mtime"] == "0"
        ui.env_save("0", {"PGDATABASE_1": "db_b"}, "t")
        assert f.stat().st_mode & 0o777 == 0o600 and "export PGDATABASE_1=db_b" in f.read_text()
    finally:
        os.environ.clear()
        os.environ.update(before)


def test_layer_profiles_edit(base, tmp_path, monkeypatch):
    real = ui.load_layers
    d = get(base, "/api/settings").json()
    assert [ly["name"] for ly in d["layers"]] == list(ui.LAYERS) and d["layers"][3] == {**d["layers"][0], "name": "diamond", "database": "demo_diamond", "upstream": "gold"}
    save = lambda ch, **k: post_json(base, "/api/layers/save", {"mtime": d["mtime"], "changes": ch, **k})        # noqa: E731
    for bad in ({}, {"nope": {"objects": "apply"}}, {"diamond": {"name": "x"}}, {"diamond": {"env_file": "/etc/passwd"}}, {"diamond": {"database": "x"}},
                {"diamond": {"lock_timeout": "5 parsecs"}}, {"diamond": {"statement_timeout": "10"}}, {"diamond": {"allow_ddl": True}}, {"diamond": {"objects": "drop"}}):
        assert save(bad).status_code == 400, bad
    assert get(base, "/api/settings").json() == d
    f = tmp_path / "sweep_layers.json"
    f.write_text((ui.ROOT / "settings" / "sweep_layers.json").read_text())
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setattr(ui, "LAYERS_FILE", f)
    monkeypatch.setattr(ui, "load_layers", lambda p=None: real(p or f))
    monkeypatch.setattr(ui, "audit", lambda *a, **k: None)
    before = f.read_text()
    s = ui.settings()
    r = ui.layers_save({"mtime": s["mtime"], "changes": {"silver": {"lock_timeout": "1min"}, "diamond": {"statement_timeout": "2h"}}}, "t")
    assert r["saved"] == ["diamond.statement_timeout", "silver.lock_timeout"] and (tmp_path / r["backup"]).read_text() == before
    a, b = before.splitlines(), f.read_text().splitlines()
    assert len(a) == len(b) and sum(x != y for x, y in zip(a, b)) == 2              # only the two values changed, the layout stays
    with pytest.raises(PermissionError):
        ui.layers_save({"mtime": s["mtime"], "changes": {"silver": {"lock_timeout": "2min"}}}, "t")          # stale
    assert sorted(x.name for x in tmp_path.iterdir()) == ["sweep_layers.json", r["backup"]]


def test_models_chain_for_lineage_and_owners_alias(base):
    M = get(base, "/api/models").json()["models"]
    outs = {o for m in M for o in m["outputs"]}
    assert any(i in outs for m in M for i in m["inputs"])          # a model reads another model's output
    assert any(f["flag"] == "--owners" for f in get(base, "/api/spec").json()["fields"]["oracle extract"])      # API still accepts the alias
    t = get(base, "/api/overview_tables").json()["tables"]
    assert {f"{x['schema']}.{x['table']}" for x in t} >= {i for m in M for i in m["inputs"] + m["outputs"]}


# ---------------------------------------------------------------- column lineage + name suggestions
def _model_headers():
    import ast
    out = {}
    for p in sorted((ui.BASE_DIR / "data_models").glob("DM*.py")):
        for n in ast.parse(p.read_text(encoding="utf-8")).body:
            if isinstance(n, ast.Assign) and any(getattr(t, "id", "") == "SWEEP_MODEL" for t in n.targets):
                out[p.stem] = ast.literal_eval(n.value)
    return out


def _tmatch(pat, name):
    import re
    return pat == name or ("<schema>" in pat and re.fullmatch(re.escape(pat).replace("<schema>", "[a-z0-9_]+").replace("\\<schema\\>", "[a-z0-9_]+"), name) is not None)


def test_lineage_files_are_valid_and_match_model_headers():
    maps, problems = ui.lineage_load()
    heads = _model_headers()
    assert problems == [] and set(maps) == set(heads), "every model needs a lineage file"
    for stem, m in maps.items():
        assert m["columns"], stem
        outs = heads[stem]["outputs"]
        for c in m["columns"]:
            assert c["type"] in ui.LINEAGE_TYPES
            t = c["target"].rpartition(".")[0]
            assert any(_tmatch(t, o) or t == o for o in outs), f"{stem}: {c['target']} is not a declared output"
        raw = json.loads((ui.LINEAGE_DIR / f"{stem}.lineage.json").read_text(encoding="utf-8"))
        ins = set(heads[stem]["inputs"]) | set(outs) | set(raw.get("optional_inputs", []))     # optional_inputs: read only when the view exists
        for c in m["columns"]:
            for src in c["sources"]:
                t = src.rpartition(".")[0]
                if t.startswith("hogan_broker_map"):
                    continue
                assert any(_tmatch(t, i) or t == i for i in ins), f"{stem}: source {src} is not a declared input"


def test_lineage_and_names_endpoints(base):
    d = get(base, "/api/lineage").json()
    assert len(d["models"]) == 11 and d["problems"] == []
    dm1 = next(m for m in d["models"] if m["file"] == "DM01_cusip")
    assert {"createdby", "modifieddate"} <= {c["target"].rpartition(".")[2] for c in dm1["columns"] if c["type"] == "audit"}
    n = get(base, "/api/names").json()
    assert any(x["name"] == "bss01104.cusip" and x["src"] == "Oracle" for x in n["tables"])
    assert any(x["name"] == "bss00098" and x["src"] == "VSAM" for x in n["schemas"]) and any(x["name"] == "stg_ftxref_v" and x["src"] == "VSAM" for x in n["tables"])
    c = get(base, "/api/columns?layer=silver&tables=bcs.program_bank_capacity").json()
    assert "bank_capacity" in c["tables"]["bcs.program_bank_capacity"]
    assert call(base, "/api/columns?layer=nope&tables=x.y", H).status_code == 400


def test_columns_info_rejects_unsafe_identifiers(monkeypatch):
    seen = []
    monkeypatch.setattr(ui, "_ro", lambda layer, sql, ms=30000: seen.append(sql) or [])
    ui.columns_info("silver", "bcs.bank,x'; drop table y;--.z,ok.tab")
    assert len(seen) == 1 and "drop" not in seen[0] and "'bcs'" in seen[0] and "'ok'" in seen[0]


def _xlsx(path, sheets):
    import zipfile
    sst, rels, wbs, files = [], [], [], {}
    for i, (name, rows) in enumerate(sheets.items(), 1):
        body = ""
        for r, row in enumerate(rows, 1):
            cells = ""
            for c, v in enumerate(row):
                sst.append(v)
                cells += f'<c r="{chr(65 + c)}{r}" t="s"><v>{len(sst) - 1}</v></c>'
            body += f'<row r="{r}">{cells}</row>'
        files[f"xl/worksheets/sheet{i}.xml"] = f'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>{body}</sheetData></worksheet>'
        wbs.append(f'<sheet name="{name}" sheetId="{i}" r:id="rId{i}"/>')
        rels.append(f'<Relationship Id="rId{i}" Target="worksheets/sheet{i}.xml"/>')
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("xl/workbook.xml", '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets>' + "".join(wbs) + "</sheets></workbook>")
        z.writestr("xl/_rels/workbook.xml.rels", "<Relationships>" + "".join(rels) + "</Relationships>")
        z.writestr("xl/sharedStrings.xml", '<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">' + "".join(f"<si><t>{v}</t></si>" for v in sst) + "</sst>")
        for k, v in files.items():
            z.writestr(k, v)


def test_name_parsers_dump_and_sheet(tmp_path, monkeypatch):
    dump = tmp_path / "dump.sql"
    dump.write_text('-- CONNECT "BSS01001"\nCREATE TABLE BSS01001.ACCOUNT_HIST (A NUMBER);\nCREATE TABLE "BCS"."BANK" (B NUMBER);\nCREATE TABLE LONELY (C NUMBER);\n', encoding="utf-8")
    assert ui._parse_dump(dump) == [("bcs", "bank"), ("bss01001", "account_hist"), ("bss01001", "lonely")]
    x = tmp_path / "m.xlsx"
    _xlsx(x, {"schema_mapping": [["schemaname", "sourcecompany", "status"], ["FINTEC", "F", "active"], ["OLDCO", "O", "inactive"]],
              "copybook_mapping": [["filename", "postgres_tablename"], ["f1", "VS_MASTER"], ["f2", "vs_txn"]]})
    assert ui._parse_sheet(x) == ([("fintec", True), ("oldco", False)], ["vs_master", "vs_txn"])
    monkeypatch.setattr(ui, "_oracle_dump_path", lambda: dump)
    monkeypatch.setattr(ui, "_vsam_sheet_path", lambda: x)
    n = ui.names(refresh=True)
    names = {t["name"]: t for t in n["tables"]}
    assert "bss01001.account_hist" in names and "account_hist" in names and names["oldco.vs_txn"]["active"] is False and names["fintec.vs_master"]["src"] == "VSAM"
    monkeypatch.setattr(ui, "_oracle_dump_path", lambda: None)
    monkeypatch.setattr(ui, "_vsam_sheet_path", lambda: None)
    assert len(ui.names(refresh=True)["notes"]) == 2


# ---------------------------------------------------------------- manifests, unlimited log / file viewing, reports & DDL page
def test_manifest_steps_build_and_have_no_confirm_phrase():
    assert ui.FLAG_SPEC["steps"]["layers"] == ["migrate", "init-manifests", "scan-models", "accept-drafts", "sync-manifests", "schema-obj", "cleanup-stage", "reset-table"]
    a, app, mut, _ = ui.build("step", {"track": "layers", "step": "init-manifests", "values": {"--force": True}})
    assert a == ["layers", "init-manifests", "--force"] and not app
    a, app, _, _ = ui.build("step", {"track": "layers", "step": "sync-manifests", "values": {"--layer": "diamond"}})
    assert a == ["layers", "sync-manifests", "--layer", "diamond"] and not app
    with pytest.raises(ui.ActionError):
        ui.build("step", {"track": "layers", "step": "init-manifests", "values": {"--bogus": True}})


def test_slice_range_has_no_line_limit_and_stitches():
    data = ("h\u00e9llo w\u00f6rld\n" * 50000).encode()          # 750 kB, 50 000 lines
    rd = lambda o, n: data[o:o + n]
    whole = ui._slice_range(rd, len(data), 0, None)
    assert whole["text"] == data.decode() and whole["text"].count("\n") == 50000
    parts, pos = [], 0
    while pos < len(data):
        r = ui._slice_range(rd, len(data), pos, pos + 1000, cap=1000, exact=True)
        parts.append(r["text"])
        pos = r["end"] if r["end"] > pos else pos + 1
    assert "".join(parts) == data.decode()
    back = ui._slice_range(rd, len(data), 100, 5000)            # an unaligned start moves to the next line start
    assert back["text"].startswith("h") and back["start"] >= 100


def test_log_and_file_endpoints_demo(base):
    r = get(base, "/api/logs?tail=1").json()
    assert r["end"] == r["size"] and r["text"].count("\n") >= 4000
    r2 = get(base, "/api/logs?start=1000&end=5000").json()
    assert r2["start"] >= 1000 and r2["end"] == 5000 and r2["text"].startswith("[2026-12-15 05:28:")
    f = get(base, "/api/files?group=pre&layer=silver").json()
    assert f["total"] >= 2 and all(x["group"] == "pre" and x["layer"] == "silver" for x in f["rows"]) and f["counts"]["post"] >= 1
    assert get(base, "/api/files?q=bcs_").json()["total"] >= 1
    s = get(base, "/api/sheet?id=x&offset=500&limit=100").json()
    assert s["offset"] == 500 and len(s["rows"]) == 100 and s["total"] > 1000
    assert call(base, "/api/logs/download").status_code == 200 and call(base, "/api/files/download?id=x").status_code == 200


def test_real_files_listing_and_confinement(tmp_path, monkeypatch):
    root = tmp_path / "pre"
    (root / "silver").mkdir(parents=True)
    (root / "silver" / "a.sql").write_text("CREATE TABLE x.y ();\n" * 3)
    (root / "secret.bin").write_bytes(b"\x00")
    monkeypatch.setattr(ui, "_file_roots", lambda: {"pre-oracle": ("pre", "oracle", root)})
    rows = ui.files_list({})["rows"]
    assert [r["name"] for r in rows] == ["silver/a.sql"] and rows[0]["layer"] == "silver"
    assert ui.file_path("pre-oracle:silver/a.sql") is not None
    assert ui.file_path("pre-oracle:secret.bin") is None and ui.file_path("pre-oracle:../x.sql") is None
    v = ui.file_view({"id": "pre-oracle:silver/a.sql", "tail": "1"})
    assert v["text"].count("CREATE TABLE") == 3 and v["end"] == v["size"]


def test_edited_command_is_parsed_without_a_shell():
    a, app, mut, _ = ui.build("command", {"track": "oracle", "step": "load-data",
                                           "text": "python3 sweep.py oracle load-data --layer bronze --tables 'bcs.bank, bcs.cusip' --workers=8 --dry-run"})
    assert "--layer" not in a and a == ["oracle", "load-data", "--workers", "8", "--tables", "bcs.bank,bcs.cusip", "--dry-run"] or \
        (a[:2] == ["oracle", "load-data"] and "--dry-run" in a and "bcs.bank,bcs.cusip" in a and not app and not mut)
    for bad in ("python3 sweep.py oracle load-data --layer silver; rm -rf /", "python3 sweep.py oracle load-data --tables a.b | cat",
                "python3 sweep.py oracle load-data --bogus", "python3 sweep.py vsam load-data --layer silver", "python3 sweep.py oracle load-data --workers",
                "python3 sweep.py oracle load-data --dry-run=1", "python3 sweep.py oracle load-data --workers 999", "python3 sweep.py oracle load-data --layer 'x y'", "python3 sweep.py oracle load-data --layer silver", "python3 sweep.py oracle load-data --allow-ddl"):
        with pytest.raises(ui.ActionError):
            ui.build("command", {"track": "oracle", "step": "load-data", "text": bad})
    _, app, mut, _ = ui.build("command", {"track": "oracle", "step": "load-data", "text": "oracle load-data"})
    assert not app and mut                                 # only promote / chain into app ask for the typed confirmation


def test_edited_command_needs_no_phrase(base):
    body = {"kind": "command", "params": {"track": "oracle", "step": "load-data", "text": "python3 sweep.py oracle load-data"}}
    assert call(base, "/api/action", H, body).status_code == 200
    ok = call(base, "/api/action", H, {"kind": "command", "params": {"track": "oracle", "step": "load-data", "text": "python3 sweep.py oracle load-data --layer bronze --dry-run"}})
    assert ok.status_code == 200


def test_monitor_eta_samples(monkeypatch):
    monkeypatch.setattr(ui, "MON", {"oracle": [], "vsam": []})
    t = lambda gb: {"oracle": {"gb_loaded": gb, "gb_planned": 100.0}, "vsam": {"error": "x"}}      # noqa: E731
    first, tr = t(10.0), t(20.0)
    ui._mon_eta(first, now=1000.0)
    ui._mon_eta(tr, now=1100.0)
    assert first["oracle"]["eta"] is None and tr["oracle"]["eta"] == "13m 20s"        # 10 GB in 100 s -> 80 GB left
    assert ui._dur(59) == "59s" and ui._dur(125) == "2m 05s" and ui._dur(3 * 3600 + 7 * 60) == "3h 07m" and ui._dur(90000) == "1d 1h"


def test_monitor_demo_has_all_metrics(base):
    d = get(base, "/api/monitor").json()
    for k in ("status", "runtime", "rows_loaded", "gb_loaded", "gb_planned", "speed", "eta", "daemon", "pid", "done", "total", "pct"):
        assert k in d["oracle"], k
    assert len(d["top"]) == 10 and "rate" not in d and d["now"] and all(x["uri"].startswith("s3://") for x in d["top"])
    assert {(w["track"], w["worker"]) for w in d["workers"]} == {("ORACLE", 1), ("ORACLE", 2), ("ORACLE", 3), ("ORACLE", 5), ("VSAM", 1), ("VSAM", 2)}      # worker 4 has nothing to do
    assert all(w["files"][0].endswith(w["file"]) and 0 <= w["pct"] <= 100 and (w["total"] is None or 0 <= w["done"] < w["total"]) for w in d["workers"])


def test_schema_obj_and_cleanup_stage_on_app_need_no_phrase(base):
    a, app, mut, _ = ui.build("step", {"track": "layers", "step": "schema-obj", "values": {"--layer": "silver", "--objects": "bcs.v_one,bcs.v_two", "--dry-run": True}})
    assert a == ["layers", "schema-obj", "--layer", "silver", "--objects", "bcs.v_one,bcs.v_two", "--dry-run"] and not app and not mut
    assert ui.build("step", {"track": "layers", "step": "schema-obj", "values": {"--layer": "diamond"}})[1:3] == (False, True)
    assert ui.build("step", {"track": "layers", "step": "schema-obj", "values": {"--layer": "diamond", "--dry-run": True}})[1:3] == (False, False)
    assert ui.build("step", {"track": "layers", "step": "cleanup-stage", "values": {"--all-layers": True}})[1] is False
    assert ui.build("step", {"track": "layers", "step": "cleanup-stage", "values": {"--layer": "silver", "--lock-timeout": "5s"}})[0] == ["layers", "cleanup-stage", "--layer", "silver", "--lock-timeout", "5s"]
    body = {"kind": "step", "params": {"track": "layers", "step": "schema-obj", "values": {"--layer": "diamond"}}}
    assert call(base, "/api/action", H, body).status_code == 200
    a, app, mut, _ = ui.build("command", {"track": "layers", "step": "schema-obj", "text": "python3 sweep.py layers schema-obj --layer silver --dry-run"})
    assert a[:2] == ["layers", "schema-obj"]


def test_migrate_step_and_job_names():
    a, app, mut, _ = ui.build("step", {"track": "layers", "step": "migrate", "values": {"--layer": "silver", "--dry-run": True}})
    assert a == ["migrate", "--layer", "silver", "--dry-run"] and not app and not mut
    assert ui.build("step", {"track": "layers", "step": "migrate", "values": {"--layer": "diamond"}})[1:3] == (False, True)        # migrate never asks for the phrase
    assert ui.build("step", {"track": "layers", "step": "migrate", "values": {"--all-layers": True}})[:3] == (["migrate", "--all-layers"], False, True)
    a, app, mut, _ = ui.build("command", {"track": "layers", "step": "migrate", "text": "python3 sweep.py migrate --layer silver --dry-run"})
    assert a == ["migrate", "--layer", "silver", "--dry-run"]
    with pytest.raises(ui.ActionError):
        ui.build("command", {"track": "layers", "step": "migrate", "text": "python3 sweep.py layers migrate --layer silver"})
    jn = lambda k, p: ui.job_name(k, p, ui.build(k, p)[0], now=1797860301)
    assert jn("step", {"track": "oracle", "step": "gen-ddl", "values": {}}) == "ORACLE_04_Genddl_Bronze_1797860301"
    assert jn("step", {"track": "vsam", "step": "inventory", "values": {}}) == "VSAM_02_Inventory_1797860301"
    assert jn("step", {"track": "oracle", "step": "extract", "values": {}}) == "ORACLE_01_Extract_1797860301"
    assert jn("step", {"track": "layers", "step": "migrate", "values": {"--all-layers": True}}) == "LAYERS_Migrate_AllLayers_1797860301"
    assert jn("promote", {"from": "bronze", "to": "silver"}) == "PROMOTE_Bronze_Silver_1797860301"
    assert jn("purge", {"layer": "bronze"}) == "PURGE_Bronze_1797860301" and jn("purge", {}) == "PURGE_All_1797860301"
    assert jn("run_all", {"track": "oracle", "values": {}}) == "ORACLE_RunAll_Bronze_1797860301"
    assert ui._NAME.match(jn("chain", {"until": "gold"}))


def test_typed_confirmation_only_for_promoting_into_app(base):
    assert ui.CONFIRM_PHRASE == "CONFIRM PROMOTE"
    assert post(base, "chain", {"until": "diamond"}, confirm="PROMOTE APP").status_code == 412
    assert post(base, "chain", {"until": "diamond"}, confirm=ui.CONFIRM_PHRASE).status_code == 200
    assert post(base, "chain", {"until": "gold"}).status_code == 200
    assert ui.build("run_all", {"track": "oracle", "values": {}})[:2] == (["run-all", "--track", "oracle"], False)


def test_step_states_are_per_layer_and_ignore_dry_runs(tmp_path):
    log = tmp_path / "runall.log"
    log.write_text("=== EXECUTING: py -m track_oracle.oracle_01_extract_mtd ===\n=== EXECUTING: py -m track_oracle.oracle_02_inventory ===\n")

    def job(cmd, **k):
        return {"name": "j", "command": "python3 sweep.py " + cmd, "started_at": "2026-01-01T00:00:00", "alive": False, "exit_code": 0,
                "status": "FINISHED", "log_file": "", **k}

    st = ui.step_states([job("oracle gen-ddl --layer silver"), job("oracle apply-ddl --layer bronze"),
                         job("oracle load-data --layer silver --dry-run"), job("oracle extract")], "oracle", "silver")
    assert {k: v["state"] for k, v in st.items()} == {"gen-ddl": "done", "extract": "done"}
    st = ui.step_states([job("run-all --track oracle --layer silver", alive=True, exit_code=None, status="RUNNING", log_file=str(log))], "oracle", "silver")
    assert {k: v["state"] for k, v in st.items()} == {"extract": "done", "inventory": "running"}
    assert ui.step_states([job("vsam load-obj --layer silver", exit_code=1)], "vsam", "silver")["load-obj"]["state"] == "failed"


def test_step_runs_are_counted(tmp_path):
    log = tmp_path / "runall.log"
    log.write_text("=== EXECUTING: py -m track_oracle.oracle_01_extract_mtd ===\n=== EXECUTING: py -m track_oracle.oracle_02_inventory ===\n")
    n = iter(range(100))

    def job(cmd, **k):
        i = next(n)
        return {"name": f"j{i}", "command": "python3 sweep.py " + cmd, "started_at": f"2026-01-01T00:00:{i:02d}", "alive": False, "exit_code": 0,
                "status": "FINISHED", "log_file": "", **k}

    js = [job("oracle load-data --layer silver"), job("oracle load-data --layer silver", exit_code=1), job("oracle load-data --layer silver", status="STOPPED", exit_code=-15),
          job("oracle load-data --layer silver --dry-run"), job("oracle load-data --layer bronze"), job("oracle load-data --layer silver", alive=True, exit_code=None, status="RUNNING"),
          job("oracle extract"), job("run-all --track oracle --layer silver", exit_code=1, status="ERRORED", log_file=str(log)), job("oracle load-rejects --layer silver")]
    r = ui.step_runs(js, "oracle", "silver")
    assert set(r) == {"load-data", "extract", "inventory"}
    ld = r["load-data"]
    assert (ld["n"], ld["done"], ld["failed"], ld["stopped"], ld["running"], ld["dry"]) == (4, 1, 1, 1, 1, 1)
    assert ld["jobs"] == ["j5", "j2", "j1", "j0"] and ld["at"] == "2026-01-01T00:00:05"
    assert r["extract"]["n"] == 2 and r["extract"]["failed"] == 0 and r["inventory"]["failed"] == 1
    assert ui.step_runs(js, "oracle", "bronze")["load-data"]["n"] == 1
    log.write_text(log.read_text() + "=== EXECUTING: py -m track_oracle.oracle_03_gate ===\n")          # a log that grew is read again
    assert ui.step_runs(js, "oracle", "silver")["gate"]["n"] == 1

    r = ui.step_runs([job("migrate --layer bronze"), job("migrate --all-layers"), job("layers reset-table --tables a.b --layers bronze,silver"), job("layers reconcile --from bronze --to silver")], "layers", "bronze")
    assert set(r) == {"migrate", "reset-table"} and r["migrate"]["n"] == 2 and r["migrate"]["layers"] == {"bronze": 1, "all layers": 1}
    assert r["reset-table"]["n"] == 1 and r["reset-table"]["layers"] == {"bronze": 1, "silver": 1}
    answer = ui._steps_answer([job("oracle gate --dry-run")], "oracle", "bronze")
    assert "state" not in answer["gate"] and answer["gate"]["runs"]["n"] == 0


def test_reset_counters(tmp_path, monkeypatch):
    import engine.monitor.sweep_jobs as sj
    monkeypatch.setattr(sj, "JOBS_METADATA_FILE", tmp_path / ".sweep_bg_jobs.json")
    monkeypatch.setattr(ui, "AUDIT", tmp_path / "audit.jsonl")
    monkeypatch.setitem(ui.STATE, "demo", False)
    assert ui.counters_since() == ""
    job = {"name": "old", "command": "python3 sweep.py oracle extract", "started_at": "2026-01-01T00:00:00", "alive": False, "exit_code": 0, "status": "FINISHED", "log_file": ""}
    layer = {**job, "name": "lay", "command": "python3 sweep.py migrate --layer diamond"}
    since = ui.reset_counters("10.0.0.1")["since"]
    assert ui.counters_since() == since and [p.name for p in tmp_path.iterdir() if "counters" in p.name] == [".sweep_run_counters.json"]
    assert '"reset run counters"' in (tmp_path / "audit.jsonl").read_text()
    a = ui._steps_answer([job], "oracle", "bronze", since)
    assert a["extract"]["state"] == "done" and "runs" not in a["extract"]                     # the status stays, only the counter is gone
    assert ui._steps_answer([layer], "layers", "bronze", since) == {}
    new = {**job, "name": "new", "started_at": "2999-01-01T00:00:00"}
    r = ui._steps_answer([job, new], "oracle", "diamond", since)["extract"]["runs"]
    assert r["n"] == 1 and r["jobs"] == ["new"] and r["counted_since"] == since
    ui._counters_file().write_text("broken")
    assert ui.counters_since() == ""


def test_every_data_card_has_its_own_refresh_key():
    js = ui.APP_JS
    assert 'id="rb-page"' in ui.INDEX_HTML and "↻ Refresh<" not in js
    for key in ("steps", "jobs", "files", "matrix", "models", "graph", "main", "table", "deltas", "rejects", "delta", "prof", "env", "users", "cert", "purge", "flow", "list", "detail"):
        assert f'data-rc="{key}"' in js, key


def test_times_are_converted_to_ist():
    assert ui.to_ist("2026-01-01T00:00:00", 0) == "2026-01-01 05:30:00"
    assert ui.to_ist("2026-01-01 10:00:00.5+00", 19800) == "2026-01-01 15:30:00"
    assert ui.to_ist("2026-01-01 10:00:00", ui.IST) == "2026-01-01 10:00:00"
    assert ui.ist_times({"rows": [{"loaded_at": "2026-01-01 00:00:00", "note": "2026-01-01 00:00:00"}]}, 0) == \
        {"rows": [{"loaded_at": "2026-01-01 05:30:00", "note": "2026-01-01 00:00:00"}]}


def test_exclude_alias_is_gone_from_the_form_and_type_gate_reads_1000():
    assert "--exclude" not in [f["flag"] for f in ui.FLAG_SPEC["fields"]["vsam load-obj"]]
    assert [f for f in ui.FLAG_SPEC["fields"]["vsam type-gate"] if f["flag"] == "--rows"][0]["default"] == 1000


def test_steps_endpoint(base):
    assert get(base, "/api/steps?track=vsam&layer=silver").json()["extract"]["state"] == "done"
    names = {j["name"] for j in get(base, "/api/jobs").json()}
    for track in ("oracle", "vsam", "layers"):
        d = get(base, f"/api/steps?track={track}&layer=bronze").json()
        assert d and all(len(x["runs"]["jobs"]) == x["runs"]["n"] and set(x["runs"]["jobs"]) <= names for x in d.values())


def test_every_pipeline_step_has_a_description():
    steps = {f"{t} {s}" for t, ss in ui.FLAG_SPEC["steps"].items() for s in ss}
    assert set(ui.FLAG_SPEC["help"]) == steps and all(ui.FLAG_SPEC["help"].values())


def test_input_files_and_model_scripts_are_listed_and_confined(tmp_path, monkeypatch):
    for rel in ("ora/dump.sql", "vsam/copybooks/a.cpy", "vsam/run.py", "dm/DM01.py", "dm/x.json", "rep/r.csv"):
        f = tmp_path / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text("x\n")
    monkeypatch.setattr(ui, "_file_roots", lambda: {"in-oracle": ("in-oracle", "oracle", tmp_path / "ora"), "in-vsam": ("in-vsam", "vsam", tmp_path / "vsam"),
                                                    "model": ("model", "", tmp_path / "dm"), "rep-all": ("report", "all", tmp_path / "rep")})
    assert {r["name"] for r in ui.files_list({"scope": "ddl"})["rows"]} == {"dump.sql", "copybooks/a.cpy", "DM01.py"}
    assert [r["name"] for r in ui.files_list({"scope": "report", "group": "report"})["rows"]] == ["r.csv"]
    assert ui.file_path("model:DM01.py") and ui.file_path("in-vsam:copybooks/a.cpy")
    assert ui.file_path("in-vsam:run.py") is None and ui.file_path("model:x.json") is None and ui.file_path("model:../ora/dump.sql") is None


def test_monitor_counts_only_real_load_processes():
    from engine.monitor.sweep_metrics import is_step_process as real
    for ok in ("/usr/bin/python3 -m track_oracle.oracle_06_load_data --layer silver", "python3.9 -u -m track_oracle.oracle_06_load_data",
               "python3 track_oracle/oracle_06_load_data.py --workers 4"):
        assert real(ok, "oracle_06_load_data")
    for bad in ("tail -f logs/oracle_06_load_data.log", "vi track_oracle/oracle_06_load_data.py", "grep oracle_06_load_data", "less oracle_06_load_data.py",
                "python3 sweep.py monitor oracle_06_load_data", 'python3 sweep_bg.py _runner J ["python3", "-m", "track_oracle.oracle_06_load_data"]'):
        assert not real(bad, "oracle_06_load_data")


# ---------------------------------------------------------------- 8.51: delta registry and rejects
def test_delta_board_days_and_one_delta(base):
    d = get(base, "/api/deltas/board").json()
    assert d["kpi"]["missing"] == d["counts"]["missing"] == 1 and d["kpi"]["behind"] == d["counts"]["behind"] > 0 and d["layers"] == list(ui.LAYERS)
    first = d["tables"][0]                                      # problems first
    assert (first["schema"], first["table"], first["missing"]) == ("bss01104", "investoraccount", 1) and 3 not in {x["seq"] for x in first["bars"]}
    b = get(base, "/api/deltas/board?f=behind").json()["tables"]
    assert len(b) == d["kpi"]["behind"] and all(any(v["behind"] for v in x["layers"].values()) for x in b)
    assert {x["table"] for x in get(base, "/api/deltas/board?q=entry").json()["tables"]} == {"dailyaccountentry"}
    assert get(base, "/api/deltas/board?layer=x").json() == {"error": "bad layer"}
    days = get(base, "/api/deltas/days").json()
    assert days["more"] and [x["day"] for x in days["days"]] == sorted({x["day"] for x in days["days"]}, reverse=True)
    assert all(len(x["top"]) <= 8 and x["n"] >= len(x["top"]) and [r["rows"] for r in x["top"]] == sorted((r["rows"] for r in x["top"]), reverse=True) for x in days["days"])
    one = get(base, "/api/deltas/one?schema=bss01104&table=investoraccount&seq=4").json()
    assert one["rows_inserted"] + one["rows_updated"] == one["rows_total"] and [x["name"] for x in one["layers"]] == list(ui.LAYERS)
    assert "error" in get(base, "/api/deltas/one?schema=bss01104&table=investoraccount&seq=3").json()
    assert ui.delta_one({"schema": "a", "table": "b", "seq": "1; DROP"}) == {"error": "bad name"}


def test_a_layer_is_behind_the_layer_it_is_filled_from():
    row = lambda t: {"s": "a", "t": t, "n": 3, "last": 3, "first": 1, "missing": 0, "purged": 0, "failed": 0, "applied_at": ""}      # noqa: E731
    regs = {"bronze": {("a", "t"): 3}, "silver": {("a", "t"): 3, ("a", "model"): 2}, "gold": {("a", "t"): 2, ("a", "model"): 1}, "diamond": None, "copy": {("a", "t"): 2}}
    layers = [("bronze", False), ("silver", False), ("gold", False), ("diamond", False), ("copy", True)]
    d = {x["table"]: x["layers"] for x in ui._delta_board({}, [row("t"), row("model")], regs, {"copy": {("a", "model")}}, layers, lambda show: {})["tables"]}
    assert d["t"] == {"bronze": {"seq": 3, "behind": 0}, "silver": {"seq": 3, "behind": 0}, "gold": {"seq": 2, "behind": 1}, "diamond": "?", "copy": {"seq": 2, "behind": 0}}      # an extra layer follows gold
    assert d["model"] == {"bronze": "", "silver": {"seq": 2, "behind": 0}, "gold": {"seq": 1, "behind": 1}, "diamond": "?", "copy": {"seq": 0, "behind": 1}}                   # a data model starts in silver


def test_delta_overview_card(base):
    d, b = get(base, "/api/deltas/overview").json(), get(base, "/api/deltas/board").json()
    assert {k: d[k] for k in ("deltas", "tables", "missing", "failed")} == {k: b["kpi"][k] for k in ("deltas", "tables", "missing", "failed")}
    assert len(d["days"]) == 14 and [x["day"] for x in d["days"]] == sorted(x["day"] for x in d["days"]) and d["days"][-1]["day"] == d["applied_at"][:10]
    assert [x["name"] for x in d["layers"]] == list(ui.LAYERS) and d["layers"][0]["behind"] == 0
    for x in d["layers"]:                                       # a click on a layer opens exactly the tables it counts
        t = get(base, f"/api/deltas/board?f=behind:{x['name']}").json()
        assert t["counts"][f"behind:{x['name']}"] == t["total"] == x["behind"] and all(y["layers"][x["name"]]["behind"] for y in t["tables"])
    day = d["days"][-2]
    assert len(get(base, f"/api/data?ds=deltas&from={day['day']}&to={day['day']}&f_status=SUCCESS").json()["rows"]) == day["n"]
    js = ui.APP_JS.split("V.overview = async")[1]
    assert js.index('data-rc="chain"') < js.index('data-rc="delta"') < js.index('data-rc="obj"')      # below the medallion chain
    assert "/api/deltas/overview" not in ui.VIEWER_GET


def test_delta_overview_counts_days_and_layers():
    state = [{"n": 2, "missing": 0, "behind": True, "purged": 0, "failed": 0, "layers": {"bronze": {"seq": 2, "behind": 0}, "silver": {"seq": 1, "behind": 1}, "gold": "?", "copy": ""}}]
    d = ui._delta_overview(state, [{"day": "2026-03-02", "n": "2", "rows": "9", "applied_at": "2026-03-02 01:00:00"}, {"day": "2025-01-01", "n": "7", "rows": "1", "applied_at": ""}], "2026-03-05",
                           [("bronze", False), ("silver", False), ("gold", False), ("copy", True)], {"gold": "no connection"})
    assert [x["day"] for x in d["days"]][0::13] == ["2026-02-20", "2026-03-05"] and [(x["day"], x["n"], x["rows"]) for x in d["days"] if x["n"]] == [("2026-03-02", 2, 9)]
    assert d["layers"] == [{"name": "bronze", "ok": 1, "behind": 0}, {"name": "silver", "ok": 0, "behind": 1}, {"name": "gold", "ok": 0, "behind": 0, "error": "no connection"}, {"name": "copy", "ok": 0, "behind": 0}]
    assert ui._delta_overview([], [], "2026-03-05", [("bronze", False)], {})["applied_at"] == ""


def test_date_filters_are_days_in_ist(monkeypatch):
    monkeypatch.setattr(ui, "_db_offset", lambda: 0)
    w = ui.build_where(ui.DATASETS["deltas"], {"from": "2026-12-16", "to": "2026-12-16"})
    assert w == "WHERE \"applied_at\" >= ('2026-12-16'::date + 0 - interval '19800 seconds') AND \"applied_at\" < ('2026-12-16'::date + 1 - interval '19800 seconds')"
    assert ui.build_where(ui.DATASETS["deltas"], {"from": "1; DROP", "to": ""}) == ""


def test_rejects_board_and_the_saved_rows(base, monkeypatch):
    seen = []
    monkeypatch.setattr(ui, "audit", lambda who, event, **kw: seen.append((event, kw)))
    d = get(base, "/api/rejects/board").json()["tables"]
    assert [x["rows"] for x in d] == sorted((x["rows"] for x in d), reverse=True) and "row_data" not in json.dumps(d) and not seen
    t = next(x for x in d if x["track"] == "oracle" and {"BAD_VALUE", "DUP_IN_FILE"} <= {y["reason"] for y in x["reasons"]})
    assert t["again"] == sum(x["rows"] for x in t["reasons"] if x["again"]) < t["rows"]
    url = f"/api/rejects/rows?schema={t['schema']}&table={t['table']}&reason=BAD_VALUE"
    r = get(base, url).json()
    n = next(x["rows"] for x in t["reasons"] if x["reason"] == "BAD_VALUE")
    assert r["total"] == n and len(r["rows"]) == 50 and r["pages"] == -(-n // 50) and [r["cols"][i]["name"] for i in r["rows"][0]["bad"]] == ["tradedate"]
    assert all(len(x["v"]) == len(r["cols"]) for x in r["rows"])
    f = get(base, url + "&q=N/A").json()
    assert 0 < f["total"] < n and all("N/A" in x["v"] for x in f["rows"])
    assert seen == [("rejects_view", {"layer": "bronze", "table": f"{t['schema']}.{t['table']}", "reason": "BAD_VALUE", "page": 1})] * 2                   # who, which table and reason; never a value or the search text
    assert get(base, "/api/rejects/rows?schema=x&table=y&reason=BAD_VALUE").json()["error"]
    for bad in ({"schema": "a;b"}, {"table": "t'"}, {"reason": "x' OR 1"}, {"layer": "nope"}):
        assert ui.reject_rows({"schema": "a", "table": "t", "reason": "CHECK", **bad}, "x") == {"error": "bad name"}
    assert b"row_data" not in call(base, "/api/export?ds=rejects", H).raw and b"N/A" not in call(base, "/api/export?ds=rejects", H).raw      # the CSV has no values


def test_the_request_log_never_has_the_searched_text(capsys):
    h = ui.Handler.__new__(ui.Handler)
    h.client_address = ("10.0.0.1", 1)
    h.log_message('"%s" %s %s', "GET /api/rejects/rows?schema=a&q=4111-1111 HTTP/1.1", "200", "-")
    h.log_message('"%s" %s %s', "GET /api/data?q=ledger HTTP/1.1", "200", "-")
    err = capsys.readouterr().err
    assert "4111" not in err and '"GET /api/rejects/rows HTTP/1.1" 200' in err and "q=ledger" in err


@pytest.mark.parametrize("detail, wrong", [
    ("code, n", "code n"), ("code = 'it''s id'; trade_dt = 'n (id)'", "code trade_dt"), ("n", "n"), ("fk_acc -> s.parent(id)", "acc"), ("ck_code", "code n"), ("ck_unknown", ""), (None, ""),
    ("PK column id is NULL / empty / blank", "id"), ("key pk_t (id,seq)", "id seq"), ("key ak (code) is used by another row", "code"), ("already in the table: (id, seq)", "id seq"),
    ("createdby has 44 characters, the limit is 40 (never truncated)", "createdby")])
def test_the_refused_columns_are_read_from_the_detail(detail, wrong):
    names = {"code", "trade_dt", "id", "n", "seq", "acc", "key", "is", "createdby"}
    assert ui._wrong_columns(detail, names, {"fk_acc": ["acc"], "ck_code": ["code", "n"]}) == set(wrong.split())


def test_saved_rows_keep_every_value_as_it_is():
    rows = [{"row_no": "7", "uri": "f", "detail": "n", "rejected_at": "2026-12-01 23:00:00", "row_data": '{"zz": "x", "created_at": "2026-12-01 23:00:00", "n": 12345678901234567890.10, "Id": null, "j": {"a": 1}}'},
            {"row_no": "8", "uri": "f", "detail": "key k (id)", "rejected_at": "", "row_data": None}]
    d = ui._reject_table(rows, [{"name": "Id", "type": "integer"}, {"name": "n", "type": "numeric"}, {"name": "created_at", "type": "timestamp"}, {"name": "gone", "type": "text"}], {}, 1, 2, 1)
    assert [c["name"] for c in d["cols"]] == ["Id", "n", "created_at", "zz", "j"]                # the order of the table, then the columns only the file has
    assert d["rows"][0]["v"][:4] == [None, "12345678901234567890.10", "2026-12-01 23:00:00", "x"] and d["rows"][0]["bad"] == [1] and d["rows"][1]["v"] is None
    out = ui.ist_times(d, 0)
    assert out["rows"][0]["v"] == d["rows"][0]["v"] and out["rows"][0]["rejected_at"] == "2026-12-02 04:30:00"      # only the time of the reject is shown in IST
    assert ui._reject_table([{**rows[0], "row_data": json.dumps({"n": "y" * 5000})}], [], {}, 1, 1, 0)["rows"][0]["v"][0].endswith("(5,000 characters)")


def test_loads_page_has_the_new_views():
    js = ui.APP_JS
    names = js.split("const RJN = {")[1].split("};")[0]
    from engine.core.sweep_audit import REJECT_TOO_LONG
    from engine.pipeline.sweep_rejects import NOT_RETRIED
    assert all(f"{r}: [" in names for r in {*sum(NOT_RETRIED.values(), ()), REJECT_TOO_LONG, "BAD_VALUE", "NOT_NULL", "CHECK", "FK_MISSING", "ALT_KEY_CONFLICT", "KEY_EXISTS", "DUPLICATE_KEY"})
    assert "for Admins only" in js and all(x in js for x in ("By table", "By day", "All deltas", "Overview", "All rows"))
    assert not {p for p in ui.VIEWER_GET if p.startswith(("/api/deltas", "/api/rejects"))}


# ---------------------------------------------------------------- 8.21: load-rejects and reset-table
def test_load_rejects_is_built_for_both_tracks_and_is_not_a_pipeline_step(base):
    for track in ("oracle", "vsam"):
        assert ui.build("load_rejects", {"track": track, "table": "bss.account", "reason": "BAD_VALUE,NOT_NULL", "dry_run": True}) == (
            [track, "load-rejects", "--layer", "bronze", "--tables", "bss.account", "--reason", "BAD_VALUE,NOT_NULL", "--dry-run"], False, False, f"{track} load-rejects bss.account")
        assert "load-rejects" not in ui.FLAG_SPEC["steps"][track]
    for bad in ({"track": "x", "table": "a.b"}, {"track": "oracle", "table": "account"}, {"track": "oracle", "table": "a.b;c"}, {"track": "oracle"}):
        with pytest.raises(ui.ActionError):
            ui.build("load_rejects", bad)
    assert post(base, "load_rejects", {"track": "vsam", "table": "bcs.x"}).status_code == 200


def test_reset_table_needs_the_table_name_and_never_touches_app(base, monkeypatch):
    v = {"--tables": "bss.account", "--layers": "bronze,silver", "--reload": True}
    p = {"track": "layers", "step": "reset-table", "values": v}
    assert post(base, "step", p).status_code == 412 and post(base, "step", p, confirm="account").status_code == 412
    r = post(base, "step", p, confirm="bss.account")
    assert r.status_code == 200 and r.json()["command"].endswith("--layers bronze,silver --reload")
    assert post(base, "step", {**p, "values": {**v, "--dry-run": True}}).status_code == 200
    cmd = {"track": "layers", "step": "reset-table", "text": "python3 sweep.py layers reset-table --tables a.b"}
    assert post(base, "command", cmd).status_code == 412 and post(base, "command", cmd, confirm="a.b").status_code == 200
    for bad in ({"--layers": "diamond"}, {"--layers": "bronze, app"}, {"--layers": "x"}, {"--tables": "a.b,a.c"}, {"--tables": "account"}, {"--allow-diamond": True}, {"--confirm": "x"}):
        assert post(base, "step", {**p, "values": {**v, **bad}}, confirm="bss.account").status_code == 400, bad
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setattr(ui, "jobs", lambda: [{"name": "ORACLE_06_Loaddata_1", "alive": True}, {"name": "CHECK_1", "alive": True}])
    r = post(base, "step", p, confirm="bss.account")
    assert r.status_code == 409


def test_reject_and_gap_queries_run(pg_db):
    import engine.core.sweep_common as c
    c.run_psql(c.SWEEP_META_SQL, is_file=True)
    src = open(ui.__file__, encoding="utf-8").read()
    assert "source_row" not in src
    c.run_psql("INSERT INTO sweep_ctl.delta_registry (run_id, seq, target_schema, target_table, status) VALUES ('r', 1, 'a', 't', 'SUCCESS'), ('r', 7, 'a', 't', 'RESET'), ('r', 8, 'a', 't', 'SUCCESS'),"
               "('r', 1, 'a', 'u', 'SUCCESS'), ('r', 3, 'a', 'u', 'SUCCESS'); INSERT INTO sweep_ctl.load_rejects (uri, target_schema, target_table, row_no, reason) VALUES ('f', 'a', 't', 4, 'BAD_VALUE')")
    seen = {}
    orig = ui._ro
    try:
        ui._ro = lambda layer, sql, *a: seen.setdefault("rows", c.query_db_dicts(sql))
        assert {r["t"]: (r["n"], r["first"], r["last"], r["missing"]) for r in ui._ro("bronze", ui._BOARD_SQL)} == {"t": ("2", "7", "8", "0"), "u": ("2", "1", "3", "1")}      # after a reset the numbers before it do not count
    finally:
        ui._ro = orig


def test_layers_check_is_structured(base):
    r = post_json(base, "/api/layers_check", {}).json()
    assert [g["title"].split(" ")[0] for g in r["groups"]] == ["bronze", "silver", "gold", "diamond"]
    assert r["counts"]["ok"] and r["counts"]["warn"] == 1 and r["counts"]["err"] == 1
    hint = [next(i["detail"] for i in g["items"] if i["label"] == "sweep_ctl migrated") for g in r["groups"]]
    assert "run:" not in hint[0] and "run: python3 sweep.py migrate --layer diamond" in hint[3]


def test_layers_check_reads_the_text_of_the_engine(monkeypatch, capsys):
    import engine.checks.sweep_reconcile as rc
    monkeypatch.setattr(rc, "_check_layer", lambda lay: [("database reachable", "OK", lay.database), ("PostgreSQL >= 16", "FAIL", "server: 15"), ("objects", "WARN", "not compared: a\nsecond line")])
    assert rc.check_cmd("silver") == 1
    p = ui.parse_layers_check(capsys.readouterr().out)
    assert len(p["groups"]) == 1 and p["counts"] == {"ok": 1, "warn": 1, "err": 1}
    assert [(i["label"], i["state"], i["detail"]) for i in p["groups"][0]["items"]][1:] == [("PostgreSQL >= 16", "err", "server: 15"), ("objects", "warn", "not compared: a second line")]


def test_layers_check_that_stops_half_way_is_not_shown_as_passed(monkeypatch):
    class R:
        returncode, stdout, stderr = 1, "== bronze (B) ==\n  [OK  ] database reachable: B\n", "Traceback\nValueError: boom"
    monkeypatch.setattr(ui.subprocess, "run", lambda *a, **k: R)
    p = ui.run_layers_check()
    assert p["counts"]["err"] == 1 and "boom" in p["groups"][-1]["items"][0]["detail"]


def test_purge_action_and_overview(base):
    assert ui.build("purge", {"layer": "bronze", "dry_run": True})[:3] == (["promote", "--purge", "--layer", "bronze", "--dry-run"], False, False)
    assert ui.build("purge", {})[:3] == (["promote", "--purge"], False, True)
    for bad in ("diamond", "bronze;x", "--all", ["bronze"]):
        with pytest.raises(ui.ActionError):
            ui.build("purge", {"layer": bad})
    assert post(base, "purge", {"layer": "gold"}).json()["command"] == "python3 sweep.py promote --purge --layer gold"      # nothing to type
    d = call(base, "/api/purge").json()
    assert [x["name"] for x in d["layers"]] == ["bronze", "silver", "gold"] and all(x["saved"] == x["ready"] + x["needed"] + x["new"] for x in d["layers"])
    assert '["promote", "⇶", "Promote & Purge"]' in ui.APP_JS


def test_purge_state_sorts_the_deltas():
    from datetime import datetime, timezone
    from engine.pipeline.sweep_promote import format_purge, purge_state
    row = lambda at="", st="SUCCESS", table="x", purged="": {"delta_table": table, "purged_at": purged, "status": st, "applied_at": at}  # noqa: E731
    now = datetime(2026, 1, 20, 12, tzinfo=timezone.utc)
    src = {("s", "t", n): row() for n in range(1, 6)} | {("s", "t", 6): row(purged="2026-01-01"), ("s", "t", 7): row(table="")}
    a = {("s", "t", n): row("2026-01-01 00:00:00+00") for n in range(1, 8)}
    b = {**a, ("s", "t", 2): row("2026-01-06 12:00:01+00"), ("s", "t", 3): row("2026-01-06 12:00:00+00"), ("s", "t", 4): row("2026-01-01 00:00:00+00", st="RESET")}
    del b[("s", "t", 5)]
    r = purge_state(src, [a, b], 14, now)
    assert [k[2] for k, _ in r["ready"]] == [1, 3] and [k[2] for k in r["new"]] == [2] and [k[2] for k in r["needed"]] == [4, 5]
    text = format_purge([("bronze", "s", "t", 3), ("bronze", "s", "t", 1), ("gold", "s", "u", 1)], dry_run=True)
    assert "bronze: 2 delta(s) in 1 table(s)\n  s.t: delta 1, 3\ngold: 1 delta(s)" in text and text.endswith("3 delta(s) would be purged (dry run: nothing was deleted)")


def test_a_database_without_control_tables_is_not_an_error(monkeypatch):
    class Layer:
        name, database, extra = "bronze", "db", False
    text = {"t": ""}

    def fail(*a, **k):
        raise RuntimeError(text["t"])
    monkeypatch.setattr(ui, "_find_layer", lambda n: Layer)
    monkeypatch.setattr(ui, "use_layer", lambda ly: __import__("contextlib").nullcontext())
    monkeypatch.setattr(ui, "has_db_auth", lambda: True)
    monkeypatch.setattr(ui, "run_subprocess_checked", fail)
    for t in ('ERROR:  relation "sweep_ctl.load_history" does not exist', 'ERROR:  schema "sweep_ctl" does not exist'):
        text["t"] = t
        assert ui._safe(ui.q, "bronze", "SELECT 1") == {"error": ui.NOT_SET_UP}
    for t in ('ERROR:  relation "bss01001.account" does not exist', 'FATAL:  password authentication failed for user "sweep_x"', 'FATAL:  database "sweep_bronze" does not exist'):
        text["t"] = t                                                           # real problems stay visible
        assert ui._safe(ui.q, "bronze", "SELECT 1") == {"error": t}
    Layer.extra = True
    text["t"] = 'ERROR:  relation "sweep_ctl.load_history" does not exist'
    assert ui._safe(ui.q, "bronze", "SELECT 1") == {"error": ui.NOT_FILLED}
    assert ui._v_err("bronze: " + ui.NOT_SET_UP) == ui.NOT_SET_UP and ui._v_err("connection to 10.0.0.1 failed") == ui.NA
    assert "/not set up yet/" in ui.APP_JS and ui.NOT_SET_UP.startswith("not set up yet")       # the page recognizes it by these words


def test_chain_graph_and_browser_icon(base):
    d = call(base, "/api/promote/flow").json()
    assert [x["name"] for x in d["layers"]] == list(ui.LAYERS) and set(d["waiting"]) == {"bronze>silver", "silver>gold", "gold>diamond"}
    r = call(base, "/static/icon.png")
    assert r.status_code == 200 and ui.ICON_PNG[:8] == b"\x89PNG\r\n\x1a\n" and 'rel="icon"' in ui.INDEX_HTML and "/static/icon.png" in ui.INDEX_HTML
    assert ui.build("chain", {"until": "models", "skip_load": True, "dry_run": True})[0] == ["chain", "--until", "models", "--skip-load", "--dry-run"]
    assert d["last"]["rows"][2][0] == "err" and d["fe"]["waiting"] == 2 and d["new_tables"] and call(base, "/api/monitor").json()["copy"]["pct"] == 64
    assert {x["table"] for x in call(base, "/api/tables").json()["tables"] if x["fresh"]} == {"customer_account_interest_override", "customer_account_interest_override_a"}
    # the arrow to an empty main layer starts a copy; into diamond with the typed confirmation, never with --replace
    assert ui.build("copy", {"from": "bronze", "to": "silver"}) == (["layers", "copy", "--from", "bronze", "--to", "silver"], False, True, "copy bronze->silver")
    assert ui.build("copy", {"from": "gold", "to": "diamond"})[1:3] == (True, True) and ui.build("copy", {"from": "gold", "to": "diamond", "dry_run": True})[1:3] == (False, False)
    for bad in ({"from": "bronze", "to": "gold"}, {"from": "diamond", "to": "gold"}, {"from": "gold", "to": "gold"}, {"from": "silver", "to": "gold", "replace": True}):
        with pytest.raises(ui.ActionError):
            ui.build("copy", bad)
    assert post(base, "copy", {"from": "gold", "to": "diamond"}).status_code in (403, 412)
    assert "--x:" in ui.STYLE_CSS and "--x1" not in ui.STYLE_CSS + ui.APP_JS                    # one colour for all extra layers


def test_reset_action_of_the_table_explorer(base, monkeypatch):
    p = {"table": "bss.account", "linked": ["bss.kid"], "layers": ["silver", "bronze"], "reload": True}
    assert ui.build("reset", {**p, "dry_run": True}) == (["layers", "reset-table", "--tables", "bss.account,bss.kid", "--layers", "bronze,silver", "--reload", "--dry-run"], False, False, "layers reset-table bss.account")
    for bad in ({"table": "account"}, {"table": None}, {"table": "a.b;c"}, {"linked": ["x"]}, {"linked": ["bss.account"]}, {"linked": [1]}, {"layers": []}, {"layers": "bronze"}, {"layers": ["diamond"]}, {"layers": ["bronze", "x"]}, {"layers": ["silver"]}):
        with pytest.raises(ui.ActionError):
            ui.build("reset", {**p, **bad})
    assert post(base, "reset", p).status_code == 412 and post(base, "reset", p, confirm="bss.kid").status_code == 412 and post(base, "reset", {**p, "dry_run": True}).status_code == 200
    r = post(base, "reset", p, confirm="BSS.account")
    assert r.status_code == 200 and r.json()["command"].endswith("--tables bss.account,bss.kid --layers bronze,silver --reload")
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setattr(ui, "jobs", lambda: [{"name": "ORACLE_06_Loaddata_1", "alive": True}])
    assert post(base, "reset", {**p, "linked": []}, confirm="bss.account").status_code == 409


def test_table_explorer_demo_and_labels(base):
    d = call(base, "/api/tables").json()
    assert d["errors"] == {} and {"FAILED", "MODEL", "", "SUCCESS"} == {x["status"] for x in d["tables"]}
    for x in d["tables"]:
        p = call(base, f"/api/tables/page?schema={x['schema']}&table={x['table']}").json()
        c = call(base, f"/api/reset_check?table={x['schema']}.{x['table']}").json()
        assert "error" not in p and "error" not in c and [n["name"] for n in c["layers"]] == list(ui.LAYERS)
    assert "row_data" not in json.dumps(call(base, "/api/rejects?schema=bss01104&table=dailyaccountentry").json())
    assert "<th>Nullability</th>" in ui.APP_JS
    from engine.pipeline.sweep_rejects import NOT_RETRIED
    how = ui.APP_JS.split("const HOW = {")[1].split("};")[0]
    assert all(f"{r}: " in how for r in NOT_RETRIED["vsam"] + ("BAD_VALUE", "NOT_NULL", "CHECK", "FK_MISSING", "ALT_KEY_CONFLICT", "KEY_EXISTS", "DUPLICATE_KEY"))      # a hint for every reason
    g = {i["label"]: x["title"] for x in ui.parse_check("[+] pg_dump check ------ SUCCESS (/usr/bin/pg_dump)\n[+] Workstation Dirs ----- /x\n")["groups"] for i in x["items"]}
    assert g == {"pg_dump check": "Database", "Workstation Dirs": "Input files & folders"}


def test_light_mode_is_the_default_and_only_a_choice_is_remembered():
    assert 'data-theme="light"' in ui.INDEX_HTML.split("<head>")[0]
    assert 'localStorage.getItem("sweep.theme") === "dark" ? "dark" : "light"' in ui.APP_JS
    assert ui.APP_JS.count('localStorage.setItem("sweep.theme"') == 1 and "prefers-color-scheme" not in ui.APP_JS and 'Item("sweep-theme"' not in ui.APP_JS


def test_names_and_links_of_8_46():
    js = ui.APP_JS
    assert '"inserts"' in js and '"updates"' in js and '"unchanged"' in js and "same as before" not in js
    assert '<a class="logo" href="#overview"' in ui.INDEX_HTML
    homes = re.findall(r'"(x-[a-z-]+)": \[', js[js.index("const HOME = {"):].split("\n")[0])
    assert set(homes) == set(ui.explorer_tree()["roots"])                    # every main folder has its tile ...
    page = js[js.index("V.files = async"):]
    assert page.index("${roots.map(r =>") < page.index('data-dir="trash"')    # ... and the Trash is the last one
    assert "function xpTree" not in js


def test_demo_models_and_fe_files_have_every_state(monkeypatch):
    monkeypatch.setitem(ui.STATE, "demo", True)
    m = ui.demo_models()["models"]
    names = {x["name"] for x in m}
    assert {(x["last"] or {}).get("status") for x in m} >= {"SUCCESS", "FAILED", "SKIPPED", "RUNNING"} and all(set(x["depends_on"]) <= names for x in m)
    f = ui.demo_fe()
    assert {x["silver"] for x in f["files"]} == {"APPLIED", "PARTLY", "CHANGED", "PENDING"} and all(sum(1 for b in v) for v in f["failed"].values()) and set(f["info"]) <= {x["file"] for x in f["files"]}


def test_objects_explorer_has_one_view_and_the_table_explorer_names_its_layer():
    js = ui.APP_JS
    assert "V.objects = () => OB.map ? obMapPage() : obTypes();" in js and "By schema & table" not in js
    assert 'class="shw">showing <b' in js
    names = js[js.index("const OBT = {"):js.index("const obMis =")]
    assert set(re.findall(r"(\w+): \[", names)) == set(ui.OBJ_TYPES)              # every type has its words


def test_the_menu_names_the_mode_it_switches_to_and_the_name_list_shows_ten_rows():
    js = ui.APP_JS
    assert '<button class="mi" id="theme"></button>' in ui.INDEX_HTML and 'Switch to ${dark ? "Light" : "Dark"} Mode' in js and "Dark mode<" not in ui.INDEX_HTML
    place = js[js.index("function sgPlace()"):js.index('document.addEventListener("focusin", e => { if (sgKind')]
    assert "Math.min(10," in place and "high > low" in place and ".slice(0, 12)" not in js      # ten rows, above the field when there is no room below


def _style_clashes(css, html):
    """Class names that a table shares with other elements, or that give a table its own layout: 8.47 shrank a table of the Settings that way."""
    css = re.sub(r"/\*.*?\*/", "", css, flags=re.S)
    layout = {m.group(1) for m in re.finditer(r"(?:^|[},])\s*\.([A-Za-z][\w-]*)\s*\{[^{}]*\bdisplay:", css)}
    tags = {}
    for m in re.finditer(r'<([a-z][a-z0-9]*)\b[^<>]*?class="([^"]*)"', html):
        for c in re.findall(r"[A-Za-z][\w-]*", re.sub(r"\$\{[^}]*\}", " ", m.group(2))):
            tags.setdefault(c, set()).add(m.group(1))
    return sorted(c for c, t in tags.items() if "table" in t and (c in layout or t != {"table"}))


def test_no_table_shares_its_style_name_with_something_else():
    assert _style_clashes(".lpt{display:flex}", '<table class="lpt"><div class="lpt">') == ["lpt"]
    assert _style_clashes(ui.STYLE_CSS, ui.APP_JS + ui.INDEX_HTML) == []


def test_databases_and_layer_profiles_are_one_tab_and_a_database_is_added_there_only():
    js = ui.APP_JS
    assert 'const STABS = [["dbs", "Databases"], ["env", "Environment"], ["users", "Users"], ["https", "Security"], ["ddl", "Query Tracker"], ["about", "About"]];' in js and "Promise.all([databasesTab(), profilesTab()])" in js
    assert js.count("+ Add database") == 1 and js.index("+ Add database") > js.index("function drawDbs(")
    extra = js[js.index("async function drawExtra()"):js.index("async function databasesTab()")]
    assert 'href="#settings"' in extra and "addDatabase" not in extra


def test_every_setting_has_a_topic_and_a_readable_name():
    js = ui.APP_JS
    names = js[js.index("const EVM = {"):js.index("const evM = v =>")]
    named = dict(re.findall(r'(\w+): \["(\w+)", "[^"]+"', names))
    offered = {n for _, l in ui.ENV_SECTIONS for n in l if not n.startswith("PGDATABASE_")}
    assert set(named) == offered                                                  # a new variable of the settings file needs its name here
    topics = re.findall(r'\["(\w+)", "', js[js.index("const EVG = ["):js.index("/* variable: [topic")])
    assert topics == ["conn", "dbs", "aws", "load", "vsam", "time", "prom", "more"] and set(named.values()) <= set(topics)
    zero = set(re.findall(r'(\w+): \["\w+", "[^"]+", "[^"]+", "', names))              # "no limit" ... only where the description says what 0 means
    desc = {v["name"]: v["desc"] for v in ui.env_catalog().values()}
    assert {n for n in zero if "0 = " not in desc[n]} <= {"SWEEP_CONNECT_RETRIES"}


def test_the_password_never_reaches_the_new_page_and_a_save_is_confirmed():
    js = ui.APP_JS
    edit = js[js.index("function envField(v)"):js.index("/* layer profiles: values")]
    assert '${v.kind === "secret" ? "will be changed" : `' in edit and "if (!await envAsk(" in edit and '"/api/env/save", { mtime: d.mtime, changes: ch }' in edit
    assert 'if (v.kind === "secret") return v.set ? "••••••••" : "not set"' in js


def test_tab_names_of_data_models():
    assert '["graph", "Models"], ["lineage", "Table lineage"], ["columns", "Column lineage"]' in ui.APP_JS


def test_fe_files_that_change_rows_need_a_confirmation_for_diamond_only(base, monkeypatch):
    build = lambda **p: ui.build("fe", p)  # noqa: E731
    monkeypatch.setitem(ui.STATE, "demo", True)
    into = {"op": "apply", "layer": "diamond"}
    d = ui.demo_fe()
    assert any(f["file"] in d["data"] and f["diamond"] == "PENDING" for f in d["files"])
    assert build(op="apply", layer="silver")[:3] == (["fe-ddl", "apply", "--layer", "silver"], False, True)
    assert build(op="apply", layer="gold")[:3] == (["fe-ddl", "apply", "--layer", "gold"], False, True)
    assert build(**into)[:3] == (["fe-ddl", "apply", "--layer", "diamond"], True, True)
    assert build(**into, dry_run=True)[:3] == (["fe-ddl", "apply", "--layer", "diamond", "--dry-run"], False, False)
    assert build(op="check")[:3] == (["fe-ddl", "check"], False, False) and build(op="status")[0] == ["fe-ddl", "status"]
    r = post(base, "fe", into)
    assert r.status_code == 412 and b"changing data in diamond" in r.raw
    assert post(base, "fe", into, confirm=ui.CONFIRM_PHRASE).status_code == 200 and post(base, "fe", {**into, "dry_run": True}).status_code == 200
    assert post(base, "fe", {"op": "apply", "layer": "gold"}).status_code == 200
    monkeypatch.setattr(ui, "demo_fe", lambda: {**d, "data": []})                                   # structure only: no phrase
    assert build(**into)[1] is False and post(base, "fe", into).status_code == 200


def test_fe_window_offers_a_dry_run_and_has_no_switch():
    js = ui.APP_JS
    win = js[js.index("function feRun(d, to, from, dry)"):js.index("function feAgain(")]
    assert "data-flag" not in win and "allow" not in win and "--dry-run" in win and "data-dry" not in win and "nd > 0 && live && !dry" in win and "ME.confirm_phrase" in win
    again = js[js.index("function feAgain(f, d, lay)"):js.index("V.fe = async")]
    assert "ME.confirm_phrase" in again and "--again" in again and 'runAction("fe"' in js      # the failed statements of one file run after a look at the command
