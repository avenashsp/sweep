"""8.64: Validate & Reconcile, the last run of a step, the Stop window and the tabs of the Table Explorer."""
import json
import re
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

import engine.checks.sweep_results as res
import engine.core.sweep_common as c
import sweep_ui as ui
from engine.core.sweep_common import format_summary

SUM = "[2026-12-15 10:00:00 IST] [INFO] [x] " + format_summary("oracle_07_load_objects.py", [("total objects evaluated", 3020), ("objects applied (created)", 3012), ("  - foreign keys", 4), ("objects skipped (exists)", 0), ("objects failed", 8)])


@pytest.fixture
def reports(tmp_path, monkeypatch):
    d = tmp_path / "track_oracle" / "reports"
    d.mkdir(parents=True)
    monkeypatch.setattr(c, "ORACLE_REPORTS_DIR", d)
    monkeypatch.setattr(ui, "BASE_DIR", tmp_path)
    monkeypatch.setitem(ui.STATE, "demo", False)
    return d


# ---------------------------------------------------------------- results
def test_bronze_is_the_sum_of_both_tracks(reports):
    assert res.validate_last("bronze") is None
    res.save("validate_last_bronze_oracle", {"report": "o.xlsx", "exact": False, "checks": [res.check("files", "Files loaded", 5, 8, "warn"), res.count("ledger", "L", 2), res.check("keys", "K", 4, 4)], "rows": [{"k": "ledger", "table": "a.b", "name": "", "text": "x"}]})
    d = res.validate_last("bronze")
    assert set(d["parts"]) == {"oracle"} and d["open"] == 2 and d["state"] == "err"
    res.save("validate_last_bronze_vsam", {"report": "v.xlsx", "checks": [res.check("files", "Files loaded", 7, 7), res.count("ledger", "L", 2)], "rows": [{"k": "ledger", "table": "a.b", "name": "", "text": "x"}]})
    res.save("validate_last_bronze", {"checks": [res.count("objects", "O", 0)], "report": "b.xlsx"})
    d = res.validate_last("bronze")
    files, ledger, keys, objects = d["checks"]
    assert (files["have"], files["want"], files["open"], files["state"]) == (12, 15, 3, "warn") and files["tracks"]["vsam"]["open"] == 0
    assert ledger["open"] == 2 and [r["table"] for r in d["rows"]] == ["a.b"]                 # both tracks read the same load history
    assert keys["state"] == objects["state"] == "ok" and d["parts"]["vsam"]["report"] == "v.xlsx"


def test_long_lists_are_cut_and_a_full_disk_never_breaks_a_validation(reports, monkeypatch):
    res.save("validate_last_gold", {"checks": [], "rows": [{"k": "rows", "table": str(i), "name": "", "text": ""} for i in range(500)]})
    d = res.validate_last("gold")
    assert len(d["rows"]) == res.MAX_ROWS and d["listed"] == 500 and d["state"] == "ok"

    def full(*a):
        raise OSError("no space")
    monkeypatch.setattr(res, "atomic_write_json", full)
    res.save("validate_last_gold", {"checks": []})


def test_the_page_gets_every_layer_and_pair_with_its_report(reports, monkeypatch):
    lay = [SimpleNamespace(name=n, extra=n == "archive") for n in (*ui.LAYERS, "archive")]
    monkeypatch.setattr(ui, "_layers", lambda: lay)
    (reports / "g_layers_reconcile_bronze_to_silver_1.xlsx").write_bytes(b"x")
    res.save("reconcile_last_bronze_to_silver", {"from": "bronze", "to": "silver", "tables": 2, "equal": 1, "bad": 0, "warn": 1, "report": "g_layers_reconcile_bronze_to_silver_1.xlsx", "rows": []})
    (reports / "layers_reconcile_last.json").write_text(json.dumps({"from": "silver", "to": "gold", "at": "2026-12-01 10:00", "tables": 1, "equal": 0, "report": "gone.xlsx", "rows": [{"state": "err"}], "listed": 1}))
    d = ui.validation()
    assert [(p["from"], p["to"]) for p in d["pairs"]] == [("bronze", "silver"), ("silver", "gold"), ("gold", "diamond"), ("gold", "archive")] and set(d["layers"]) == {*ui.LAYERS, "archive"}
    one, old, none, _ = (p["result"] for p in d["pairs"])
    assert one["state"] == "warn" and one["file"] == "rep-oracle:g_layers_reconcile_bronze_to_silver_1.xlsx" and ui.file_path(one["file"])
    assert old["state"] == "err" and old["file"] == "" and none is None                        # written before 8.64, its report was deleted
    assert [r["name"] for r in ui.files_list({"scope": "report", "only": "validation"})["rows"]] == ["g_layers_reconcile_bronze_to_silver_1.xlsx"]
    assert not any(r["name"].endswith(".json") for r in ui.files_list({"scope": "report"})["rows"])


@pytest.mark.integration
def test_the_oracle_validation_saves_its_numbers(pg_db, reports, monkeypatch):
    import track_oracle.oracle_08_validate as s8
    c.run_psql("CREATE SCHEMA v1; CREATE TABLE v1.a (id bigint PRIMARY KEY, name varchar(20)); CREATE TABLE v1.b (id bigint)")
    col = lambda t, i, n, ty, **k: {"owner": "V1", "table_name": t, "column_id": str(i), "column_name": n, "data_type": ty, "data_length": "", "data_precision": "", "data_scale": "", "nullable": "Y", **k}      # noqa: E731
    meta = {"tables": [col("A", 1, "ID", "NUMBER", data_precision="18", nullable="N"), col("A", 2, "NAME", "VARCHAR2", data_length="20"), col("B", 1, "ID", "NUMBER", data_precision="18", nullable="N"), col("C", 1, "ID", "NUMBER", data_precision="18")],
            "constraints": [{"owner": "V1", "table_name": t, "constraint_name": f"PK_{t}", "ctype": "P", "columns": "ID", "ref_owner": "", "ref_table": "", "ref_columns": "", "check_condition": ""} for t in "AB"],
            "indexes": [], "partitions": [], "table_stats": [], "sequences": [], "objects": []}
    monkeypatch.setattr(s8, "load_or_extract_metadata", lambda **k: meta)
    monkeypatch.setattr(s8, "ORACLE_REPORTS_DIR", reports)
    monkeypatch.setattr(s8, "ORACLE_OUTPUTS_DIR", reports / "none")
    monkeypatch.setattr(s8, "views_left_out", set)
    assert s8.run_full_parity_audit() is False
    d = res.validate_last("bronze")
    k = {x["k"]: x for x in d["checks"]}
    assert (k["tables"]["have"], k["tables"]["want"]) == (2, 3) and k["keys"]["open"] >= 1 and k["files"]["state"] == "ok" and d["state"] == "err"
    assert ("tables", "v1.c") in {(r["k"], r["table"]) for r in d["rows"]} and any(r["k"] == "keys" and r["table"] == "v1.b" and r["text"].startswith("missing: ") for r in d["rows"])
    assert (reports / d["parts"]["oracle"]["report"]).is_file()
    at = (reports / "validate_last_bronze_oracle.json").read_text()
    s8.run_full_parity_audit(schemas_filter={"V1"})
    assert (reports / "validate_last_bronze_oracle.json").read_text() == at                     # one schema says nothing about the layer


# ---------------------------------------------------------------- last run of a step
def test_numbers_and_first_error_come_from_the_log():
    log = f"start\n[t] [ERROR] [x] pk_a: the table has rows with the same key\n{SUM}\n[t] [ERROR] [x] later\n"
    assert ui.run_numbers(log, "oracle load-obj") == [["Created", "3,012"], ["Already there", "0"], ["Failed", "8"], ["Total", "3,020"]]
    assert ui.run_error(log) == "pk_a: the table has rows with the same key"
    assert ui.run_numbers("nothing", "oracle load-obj") == [] and ui.run_error("all fine\n") == ""
    assert ui.run_error("Traceback (most recent call last):\n  File x\nRuntimeError: no space left\n") == "RuntimeError: no space left"


def test_every_number_is_a_label_of_the_step_summary():
    """The labels of _RUN_NUMBERS must exist in the log_summary calls of the step modules."""
    mods = {t: sorted((ui.ROOT / f"track_{t}").glob(f"{t}_0*.py")) for t in ("oracle", "vsam")}
    for key, labels in ui._RUN_NUMBERS.items():
        track, step = key.split()
        no = ui.FLAG_SPEC["steps"][track].index(step) + 1
        src = "".join(p.read_text(encoding="utf-8") for p in mods[track] if p.name.startswith(f"{track}_0{no}_"))
        for label in labels:
            assert re.search(rf"[\"'] *{re.escape(label)}[\"']", src), (key, label)


def test_last_run_of_a_step_also_from_a_run_all_log(tmp_path, monkeypatch, reports):
    import engine.monitor.sweep_jobs as sj
    log = tmp_path / "all.log"
    log.write_text("=== EXECUTING: python3 -m track_oracle.oracle_01_extract_mtd ===\n" + SUM.replace("total objects evaluated", "tables extracted") +
                   "\n=== EXECUTING: python3 -m track_oracle.oracle_07_load_objects ===\n" + SUM + "\n[t] [ERROR] [x] boom\n")
    at = datetime.now() - timedelta(minutes=5)
    job = {"name": "ALL", "alive": False, "status": "ERRORED", "runtime": "0:05:00", "started_at": at.isoformat(), "ended_at": datetime.now().isoformat(), "log_file": str(log)}
    dry = {**job, "name": "DRY", "started_at": datetime.now().isoformat()}
    monkeypatch.setattr(sj, "list_jobs", lambda: [dict(job), dict(dry)])
    monkeypatch.setattr(sj, "_load_jobs_registry", lambda: {"ALL": {"command": "python3 sweep.py run-all --track oracle", "exit_code": 1}, "DRY": {"command": "python3 sweep.py oracle load-obj --dry-run", "exit_code": 0}})
    (reports / "db_oracle_07_load_objects_report_1.xlsx").write_bytes(b"x")
    r = ui.step_run("oracle", "load-obj")
    assert (r["job"], r["state"], r["why"]) == ("ALL", "failed", "boom") and ["Failed", "8"] in r["numbers"] and r["report"]["name"] == "db_oracle_07_load_objects_report_1.xlsx"
    first = ui.step_run("oracle", "extract")
    assert first["state"] == "done" and first["numbers"] == [["Tables", "3,020"]] and first["report"] is None
    assert ui.step_run("vsam", "extract") == {}
    with pytest.raises(ui.HttpError):
        ui.step_run("oracle", "nope")


def test_what_is_lost_when_a_job_is_stopped():
    w = [{"track": "ORACLE", "mode": "insert", "done": 3}, {"track": "ORACLE", "mode": "chunks", "done": 3}, {"track": "VSAM", "mode": "one", "done": None}]
    k = lambda cmd: tuple(ui._stop_kind("/usr/bin/python3 /x/sweep.py " + cmd, w).values())      # noqa: E731
    assert k("oracle load-data --layer bronze") == ("load", 2, 1) and k("vsam load-data") == ("load", 1, 0) and k("run-all --track all") == ("load", 3, 1)      # chunks: one transaction, nothing of it stays
    assert k("oracle load-data --dry-run")[0] == k("layers reconcile --from bronze --to silver")[0] == k("validate --layer gold")[0] == "read"
    assert (k("chain --until gold")[0], k("layers copy --from gold --to x")[0], k("models run")[0]) == ("promote", "copy", "other")


# ---------------------------------------------------------------- Table Explorer
def test_create_missing_objects_is_one_whitelisted_command():
    p = {"track": "oracle", "table": "a.b", "layer": "gold", "stage": "pk"}
    a, live, mut, _ = ui.build("table_objects", p)
    assert a == ["oracle", "load-obj", "--layer", "gold", "--stage", "pk", "--tables", "a.b"] and not live and mut
    assert ui.build("table_objects", {**p, "stage": "", "dry_run": True})[0] == ["oracle", "load-obj", "--layer", "gold", "--tables", "a.b", "--dry-run"]
    assert ui.build("table_objects", {"track": "vsam", "table": "a.b", "layer": "silver"})[0][:2] == ["vsam", "load-obj"]
    for bad in ({"table": "a.b;x"}, {"table": "a"}, {"table": "a.b,c.d"}, {"layer": "x"}, {"stage": "views; rm"}, {"track": "all"}, {"track": "vsam"}):
        with pytest.raises(ui.ActionError):
            ui.build("table_objects", {**p, **bad})


def test_partition_bounds_and_defaults_are_readable():
    assert ui._bound("FOR VALUES FROM ('2024-01-01 00:00:00') TO ('2025-01-01 00:00:00')") == ("2024-01-01", "2025-01-01")
    assert ui._bound("FOR VALUES FROM (MINVALUE) TO (10)") == ("MINVALUE", "10") and ui._bound("DEFAULT") == ("all other values", "") and ui._bound("FOR VALUES IN ('A', 'B')") == ("A, B", "")
    assert [ui._default(x) for x in ("'A'::bpchar", "0::numeric", "'x''y'::character varying(20)", "now()", "nextval('a.b'::regclass)", "")] == ["'A'", "0", "'x''y'", "now()", "nextval('a.b'::regclass)", ""]
    rows = [{"name": n, "bound": b, "key": "RANGE (id)", "rows": "", "size": "8"} for n, b in (("d", "DEFAULT"), ("p10", "FOR VALUES FROM (100) TO (200)"), ("p9", "FOR VALUES FROM (20) TO (100)"), ("p0", "FOR VALUES FROM (MINVALUE) TO (20)"))]
    assert [r["name"] for r in ui._partitions(rows)["rows"]] == ["p0", "p9", "p10", "d"] and ui._partitions(rows)["rows"][0]["rows"] is None


def test_source_types_of_both_tracks(tmp_path, monkeypatch):
    ui._NAMES_CACHE.clear()
    (tmp_path / "m.csv").write_text("owner,table_name,column_name,data_type,data_length,data_precision,data_scale\nBSS,T,ID,NUMBER,,18,0\nBSS,T,AMT,NUMBER,,18,2\nBSS,T,NM,VARCHAR2,20,,\nBSS,T,D,DATE,7,,\nBSS,T,X,NUMBER,22,,\n")
    (tmp_path / "vsam_02_load_matrix.csv").write_text("target_schema,target_table,copybook_map\nbcs,stg_a_v,ACH.cpy\n")
    (tmp_path / "vsam_01_copybook_extracts.csv").write_text("copybook_file,col_name,pic,usage\nACH.cpy,amt,S9(13)V99,COMP-3\nACH.cpy,korg,X(3),DISPLAY\n")
    monkeypatch.setattr(c, "META_TABLES_CSV", tmp_path / "m.csv")
    monkeypatch.setattr(c, "VSAM_OUTPUTS_DIR", tmp_path)
    assert ui.source_types("bss", "t", "oracle") == {"id": "NUMBER(18)", "amt": "NUMBER(18,2)", "nm": "VARCHAR2(20)", "d": "DATE", "x": "NUMBER"}
    assert ui.source_types("bss01104", "stg_a_v", "vsam") == {"amt": "PIC S9(13)V99 COMP-3", "korg": "PIC X(3)"}
    assert ui.source_types("bss", "t", "model_output") == {} and ui.source_types("no", "no", "oracle") == {}
    ui._NAMES_CACHE.clear()


@pytest.mark.integration
def test_one_table_of_a_real_database(pg_db, monkeypatch, reports):
    c.run_psql("""CREATE SCHEMA tx; CREATE TABLE tx.p (id bigint GENERATED BY DEFAULT AS IDENTITY, d date NOT NULL, st char(1) DEFAULT 'A', n int DEFAULT 0, createdby varchar(40) DEFAULT CURRENT_USER) PARTITION BY RANGE (d);
      CREATE TABLE tx.p24 PARTITION OF tx.p FOR VALUES FROM ('2024-01-01') TO ('2025-01-01'); CREATE TABLE tx.p25 PARTITION OF tx.p FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
      CREATE TABLE tx.pd PARTITION OF tx.p DEFAULT; INSERT INTO tx.p (d) SELECT '2024-05-01'::date FROM generate_series(1, 30); ANALYZE tx.p; ANALYZE tx.p24; CREATE TABLE tx.k (id int primary key)""")
    lay = [SimpleNamespace(name=n, extra=False, database=pg_db) for n in ui.LAYERS]
    monkeypatch.setattr(ui, "_layers", lambda: lay)
    monkeypatch.setattr(ui, "_ro", lambda layer, sql, ms=0: c.query_db_dicts(sql))
    monkeypatch.setattr(ui, "_manifest_tracks", lambda ly: {("tx", "p"): "oracle", ("tx", "k"): "oracle"})
    monkeypatch.setattr(ui, "source_types", lambda *a: {"id": "NUMBER(18)"})
    d = ui.table_page({"schema": "tx", "table": "p"})
    assert d["partitions"]["key"] == "RANGE (d)" and [(p["name"], p["from"], p["to"]) for p in d["partitions"]["rows"]] == [("p24", "2024-01-01", "2025-01-01"), ("p25", "2025-01-01", "2026-01-01"), ("pd", "all other values", "")]
    assert d["partitions"]["rows"][0]["rows"] == 30 and d["partitions"]["rows"][0]["size"] > 0
    assert {x["name"]: (x["default"], x["source"], x["added"]) for x in d["columns"]} == {"id": ("identity", "NUMBER(18)", False), "d": ("", "", False), "st": ("'A'", "", False), "n": ("0", "", False), "createdby": ("CURRENT_USER", "", True)}
    assert d["rejects"] == {"total": 0} and ui.table_page({"schema": "tx", "table": "k"})["partitions"] == {"key": "", "rows": []}
    assert {(r["s"], r["t"]) for r in c.query_db_dicts(ui._NO_KEY_SQL) if r["s"] == "tx"} == {("tx", "p")}


# ---------------------------------------------------------------- the page code
def test_page_rules_of_8_64():
    js, css = ui.APP_JS, ui.STYLE_CSS
    assert "underline" not in css and "underline" not in js
    assert '"Copied: " + f.dataset.s3' in js and "a{text-decoration:none}" in css
    assert "Rows per second" not in js and "Active workers" not in js and "Get Exact Count" in js
    assert '[["main", "Validation"], ["reports", "Reports"]]' in js
    tabs = js[js.index('const tabs = [["columns"'):][:400]
    assert tabs.index('"columns"') < tabs.index('"keys"') < tabs.index('"parts"') < tabs.index('"loads"') and '"rejects"' not in tabs
    assert 'confirm("Stop job' not in js and js.count("stopDialog(") == 3
    keys = re.findall(r"(\w+): n =>", js[js.index("const vlOpen = {"):].split("};")[0])
    d = ui.demo_validation()
    assert {x["k"] for l in d["layers"].values() if l for x in l["checks"]} == set(keys)


# ---------------------------------------------------------------- 8.65
def test_the_load_log_has_loaded_files_and_the_history_every_attempt():
    rows = lambda ds, **p: ui.demo_data_page({"ds": ds, "_export": "1", **p})["rows"]      # noqa: E731
    assert {r["status"] for r in rows("load_log")} == {"SUCCESS"} and {r["status"] for r in rows("attempts")} == {"SUCCESS", "FAILED"}
    assert {r["source"] for r in rows("attempts")} == {"S3"} and {r["source"] for r in rows("attempts", layer="gold")} == {"silver"}
    assert all(r["uri"].startswith("promote://bronze/") for r in rows("attempts", layer="silver")) and rows("load_log", layer="silver") == [] and ui.demo_loadtime({"layer": "gold"})["rows"] == []
    assert [k for k in ui.DATASETS["load_log"]["filters"]] == ["track", "name"] and "status" in {x["k"] for x in ui.DATASETS["load_log"]["cols"]} and "source" not in ui.DATASETS["attempts"]["filters"]
    assert "failed" not in {x["k"] for x in ui.demo_loadtime({})["cols"]}


@pytest.mark.integration
def test_logs_of_a_real_database(pg_db, monkeypatch):
    c.run_psql("""INSERT INTO sweep_ctl.vsam_load_log (uri, target_schema, target_table, loaded_rows, seconds, status) VALUES ('s3://b/a', 'bcs', 't', 5, 1, 'SUCCESS'), ('s3://b/x', 'bcs', 't', 0, 9, 'FAILED');
      INSERT INTO sweep_ctl.load_history (run_id, track, layer, source, uri, target_schema, target_table, status) VALUES ('r', 'vsam', 'bronze', 's3', 's3://b/a', 'bcs', 't', 'SUCCESS'), ('r', 'vsam', 'silver', 'promote', 'promote://bronze/bcs.t#3', 'bcs', 't', 'FAILED')""")
    monkeypatch.setattr(ui, "layer_names", lambda: ui.LAYERS)
    monkeypatch.setattr(ui, "_ro", lambda layer, sql, ms=0: c.query_db_dicts(sql))
    page = lambda ds: ui.data_page({"ds": ds, "layer": "bronze"})["rows"]      # noqa: E731
    assert [(r["uri"], r["status"]) for r in page("load_log")] == [("s3://b/a", "SUCCESS")] and {(r["source"], r["status"]) for r in page("attempts")} == {("S3", "SUCCESS"), ("bronze", "FAILED")}
    t = ui.loadtime({"by": "table", "layer": "bronze"})
    assert [(r["files"], float(r["seconds"])) for r in t["rows"]] == [("1", 1.0)] and t["totals"]["files"] == "1"


def test_page_rules_of_8_65():
    js, css = ui.APP_JS, ui.STYLE_CSS
    assert "zoom-in" not in css and "dm-q" not in js and "DMX.q" not in js
    assert js.count("[data-s3]") >= 3 and '"no staging"' in js and '"staging: " + w.staging' in js
    assert {w["staging"] for w in ui._demo_workers()} == {"cluster", "temp", "none"}
