"""layers reconcile / check, `sweep.py migrate`, the promote CLI and the app DDL safeguards (needs PostgreSQL)."""
import json
import argparse
import subprocess
import sys

import pytest

import sweep
import engine.core.sweep_common as c
import engine.pipeline.sweep_layers as sl
import engine.checks.sweep_reconcile as rc
from engine.checks.sweep_results import validate_last
from chain_support import DELTA1, LAYERS, day1, psql, rows

pytestmark = pytest.mark.integration


def test_reconcile_matches_when_layers_agree_and_flags_a_difference(chain_env, capsys):
    env = chain_env
    day1(env)
    assert rc.reconcile_cmd("bronze", "silver") == 0 and rc.reconcile_cmd("bronze", "silver", exact=True) == 0
    assert "MATCH" in capsys.readouterr().out
    psql(env.dbs["silver"], "UPDATE app.customer SET name = 'changed' WHERE id = 2")
    assert rc.reconcile_cmd("bronze", "silver", exact=True) == 1                       # exact comparison sees a changed value
    out = capsys.readouterr().out
    assert "MISMATCH" in out
    psql(env.dbs["silver"], "UPDATE app.customer SET name = 'b' WHERE id = 2; DELETE FROM app.customer WHERE id = 3")
    assert rc.reconcile_cmd("bronze", "silver") == 1                                   # row counts differ
    with pytest.raises(sl.LayerError, match="unknown table"):
        rc.reconcile_cmd("bronze", "silver", tables=["app.nosuch"])


def test_app_is_a_superset_check_application_changes_pass_and_a_removed_key_fails(chain_env, capsys, monkeypatch):
    env = chain_env
    monkeypatch.setattr(rc, "ORACLE_REPORTS_DIR", env.tmp / "reports")
    day1(env)
    psql(env.dbs["diamond"], "UPDATE app.customer SET name = 'application change' WHERE id = 1; INSERT INTO app.customer VALUES (9, 'app', 1)")
    assert rc.reconcile_cmd("gold", "diamond", exact=True) == 0                 # changed values and extra rows are fine
    capsys.readouterr()
    psql(env.dbs["diamond"], "DELETE FROM app.customer WHERE id = 2")
    assert rc.reconcile_cmd("gold", "diamond", exact=True) == 1                 # a key of gold is gone (and one row fewer is masked by the extra row)
    out = capsys.readouterr().out
    assert "MISMATCH" in out and "key(s) of gold missing in diamond" in out
    psql(env.dbs["silver"], "ALTER TABLE app.customer ADD COLUMN createddate_m timestamp DEFAULT now()")
    assert rc.reconcile_cmd("bronze", "silver", exact=True) == 0                    # tool audit columns are not compared
    assert len(list((env.tmp / "reports").glob("*layers_reconcile*.xlsx"))) >= 2     # an Excel report per run


def test_reconcile_compares_only_same_type_columns_and_reports_type_differences(chain_env, capsys, monkeypatch):
    env = chain_env
    monkeypatch.setattr(rc, "ORACLE_REPORTS_DIR", env.tmp / "reports")
    day1(env)
    psql(env.dbs["silver"], "ALTER TABLE app.customer ALTER COLUMN qty TYPE bigint")
    assert rc.reconcile_cmd("bronze", "silver", exact=True) == 1                    # not hidden: unexplained type difference
    out = capsys.readouterr().out
    assert "TYPE_DIFFERENCE" in out and "qty" in out
    # an applied FE file that changed the column explains it: FE_CHANGED counts as PASS and is listed in FE_Changes
    psql(env.dbs["silver"], "INSERT INTO sweep_ctl.fe_ddl_changes (file_name, kind, action, schema_name, object_name) "
                            "VALUES ('FE5_qty.sql', 'column', 'changed', 'app', 'customer.qty')")
    assert rc.reconcile_cmd("bronze", "silver", exact=True) == 0
    assert "FE_CHANGED" in capsys.readouterr().out
    import openpyxl
    wb = openpyxl.load_workbook(sorted((env.tmp / "reports").glob("*layers_reconcile_bronze_to_silver*.xlsx"))[-1])
    assert "FE_Changes" in wb.sheetnames
    sheet = [[c.value for c in r] for r in wb["FE_Changes"].iter_rows()]
    assert any("FE5_qty.sql" in r for r in sheet)


def test_reconcile_a_table_dropped_by_an_fe_file_is_fe_dropped_not_an_error(chain_env, capsys, monkeypatch):
    env = chain_env
    monkeypatch.setattr(rc, "ORACLE_REPORTS_DIR", env.tmp / "reports")
    day1(env)
    psql(env.dbs["silver"], "DROP TABLE app.customer")
    assert rc.reconcile_cmd("bronze", "silver") == 1
    assert "ERROR" in capsys.readouterr().out
    psql(env.dbs["silver"], "INSERT INTO sweep_ctl.fe_ddl_changes (file_name, kind, action, schema_name, object_name) "
                            "VALUES ('FE6_drop.sql', 'table', 'dropped', 'app', 'customer')")
    assert rc.reconcile_cmd("bronze", "silver") == 0
    assert "FE_DROPPED" in capsys.readouterr().out


def test_vsam_tables_are_enforced_in_silver_and_informational_in_gold(chain_env, capsys, monkeypatch):
    env = chain_env
    monkeypatch.setattr(rc, "ORACLE_REPORTS_DIR", env.tmp / "reports")
    env.everywhere("CREATE SCHEMA bcs; CREATE TABLE bcs.v (a int PRIMARY KEY);")
    for l in ("bronze", "silver", "gold"):
        env.manifest(l, [{"schema": "bcs", "table": "v", "track": "vsam"}])
    psql(env.dbs["bronze"], "INSERT INTO bcs.v VALUES (1), (2)")
    assert rc.reconcile_cmd("bronze", "silver", exact=True) == 1                    # silver must equal bronze
    psql(env.dbs["silver"], "INSERT INTO bcs.v VALUES (1)")
    assert rc.reconcile_cmd("silver", "gold", exact=True) == 0               # informational there
    assert "informational" in capsys.readouterr().out


def test_layers_check_reports_every_layer_and_fails_when_a_layer_is_not_migrated(chain_env, capsys):
    env = chain_env
    day1(env)
    assert rc.check_cmd() == 0
    out = capsys.readouterr().out
    assert out.count("[OK  ] database reachable") == 4 and "All checks passed." in out
    psql(env.dbs["diamond"], "DROP TABLE sweep_ctl.schema_version")
    assert rc.check_cmd("diamond") == 1
    assert "[FAIL] sweep_ctl migrated" in capsys.readouterr().out
    psql(env.dbs["silver"], "ALTER TABLE app.customer DROP COLUMN qty")
    assert rc.check_cmd("silver") == 0                                                              # drift is a WARN, not a failure
    assert "[WARN] schema drift vs bronze" in capsys.readouterr().out


def test_layers_check_sequence_status(chain_env, capsys):
    env = chain_env
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.ident (id int GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v text); "
                   "INSERT INTO app.ident (id, v) VALUES (50, 'x')")
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "ident"}])
    assert rc.check_cmd("silver") == 0
    assert "[WARN] sequences: 1 behind max(column)" in capsys.readouterr().out


def test_layers_check_sequences_survives_an_integer_column_with_a_plain_default_and_no_sequence(chain_env, capsys):
    env = chain_env
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.plain (id int PRIMARY KEY, use_daily_rate integer NOT NULL DEFAULT 0, v text); "
                   "INSERT INTO app.plain (id) VALUES (1)")                     # pg_get_serial_sequence(use_daily_rate) is NULL: no sequence
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "plain"}])
    assert rc.check_cmd("silver") == 0                                          # used to end with an IndexError
    out = capsys.readouterr().out
    assert "[OK  ] sequences: all sequences are at or beyond max(column)" in out and "Traceback" not in out


def test_layers_check_sequences_survives_an_empty_table_with_a_sequence_and_still_warns_when_behind(chain_env, capsys):
    env = chain_env
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.empty_t (id int GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v text); "
                   "CREATE TABLE app.ident (id int GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v text)")     # max(id) of the empty table is NULL
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "empty_t"}, {"schema": "app", "table": "ident"}])
    assert rc.check_cmd("silver") == 0
    assert "[OK  ] sequences:" in capsys.readouterr().out                       # used to end with an IndexError
    psql(env.dbs["silver"], "INSERT INTO app.ident (id, v) VALUES (50, 'x')")  # a real sequence behind max(column): the real check still reports it
    assert rc.check_cmd("silver") == 0
    assert "[WARN] sequences: 1 behind max(column): app.ident.id" in capsys.readouterr().out


def test_migrate_command_runs_layers_in_chain_order_and_is_idempotent(chain_env, capsys):
    env = chain_env
    assert sweep.cmd_migrate(argparse.Namespace(layer=None, all_layers=True, dry_run=False)) == 0
    out = capsys.readouterr().out.splitlines()
    assert [l.split(" ")[0] for l in out] == ["bronze", "silver", "gold", "diamond"] and all(l.endswith("up to date") for l in out)
    psql(env.dbs["diamond"], "DELETE FROM sweep_ctl.schema_version")
    assert sweep.cmd_migrate(argparse.Namespace(layer="diamond", all_layers=False, dry_run=True)) == 0
    assert "would apply 1" in capsys.readouterr().out
    assert psql(env.dbs["diamond"], "SELECT count(*) FROM sweep_ctl.schema_version") == "0"           # dry run changed nothing
    assert sweep.cmd_migrate(argparse.Namespace(layer="diamond", all_layers=False, dry_run=False)) == 0
    assert sweep.cmd_migrate(argparse.Namespace(layer=None, all_layers=False, dry_run=False)) == 2   # a layer is required


def test_promote_cli_status_and_errors(chain_env, capsys):
    env = chain_env
    day1(env)
    env.bronze_load("id,name,qty\n2,b2,20\n")
    ns = dict(from_layer="bronze", to_layer="silver", tables=None, schemas=None, full=False, dry_run=False, workers=2, transport="program", status=False,
              purge=False, layer=None, limit=10)
    assert sweep.cmd_promote(argparse.Namespace(**ns)) == 0
    assert "SUCCESS" in capsys.readouterr().out
    assert sweep.cmd_promote(argparse.Namespace(**{**ns, "status": True})) == 0
    out = capsys.readouterr().out
    assert "app.customer" in out and "SUCCESS" in out and "PENDING" in out
    assert sweep.cmd_promote(argparse.Namespace(**{**ns, "from_layer": None})) == 2                # --from / --to are required
    assert sweep.cmd_promote(argparse.Namespace(**{**ns, "from_layer": "bronze", "to_layer": "diamond"})) == 2
    capsys.readouterr()
    assert sweep.cmd_promote(argparse.Namespace(**{**ns, "layer": "bronze"})) == 2                 # --layer only with --purge
    assert sweep.cmd_promote(argparse.Namespace(**{**ns, "purge": True, "layer": "diamond"})) == 2
    assert "no deltas to purge" in capsys.readouterr().err
    assert sweep.cmd_promote(argparse.Namespace(**{**ns, "purge": True, "layer": "bronze", "dry_run": True})) == 0
    assert "0 delta(s) would be purged" in capsys.readouterr().out


def test_chain_stops_at_the_first_failure_and_until_stops_early(chain_env):
    env = chain_env
    day1(env)
    env.bronze_load("id,name,qty\n2,b2,20\n")
    import engine.pipeline.sweep_promote as sp
    assert sp.run_chain(until="gold", transport="program") == 0
    assert rows(env, "gold") == "1:a:10,2:b2:20,3:c:30" and rows(env, "diamond") == "1:a:10,2:b:20,3:c:30"     # reviewed at gold
    psql(env.dbs["diamond"], "ALTER TABLE app.customer DROP COLUMN qty")
    assert sp.run_chain(transport="program") == 1                                                    # app drift: the chain reports the failure
    with pytest.raises(sl.LayerError, match="unknown --until"):
        sp.run_chain(until="platinum")


def test_a_later_layer_takes_ddl_steps_but_no_files_from_s3(chain_env, tmp_path):
    env = chain_env
    day1(env)
    import os
    envvars = {**os.environ, "SWEEP_LAYERS_FILE": str(sl.LAYERS_FILE), "PGDATABASE": env.dbs["diamond"]}
    r = subprocess.run([sys.executable, "-m", "track_oracle.oracle_05_apply_ddl", "--layer", "diamond", "--allow-ddl", "--dry-run"], cwd=c.BASE_DIR, env=envvars, capture_output=True, text=True)
    assert r.returncode != 2 and "allow_ddl=false" not in (r.stdout + r.stderr), (r.stdout[-300:], r.stderr[-300:])        # the old flag is accepted and not needed
    r = subprocess.run([sys.executable, "-m", "track_oracle.oracle_06_load_data", "--layer", "diamond"], cwd=c.BASE_DIR, env=envvars, capture_output=True, text=True)
    assert r.returncode == 2 and "promote --from gold --to diamond" in (r.stdout + r.stderr)    # S3 is read into bronze only
    r = subprocess.run([sys.executable, "-m", "track_oracle.oracle_08_validate", "--layer", "diamond", "--dry-run"], cwd=c.BASE_DIR, env=envvars,
                       capture_output=True, text=True)
    assert r.returncode != 3                                                                       # the guard accepts the right database
    r = subprocess.run([sys.executable, "-m", "track_oracle.oracle_08_validate", "--dry-run"], cwd=c.BASE_DIR, env=envvars, capture_output=True, text=True)
    assert r.returncode == 2 and "--layer is required" in (r.stdout + r.stderr)


def test_validate_gives_one_report_and_a_verdict_per_layer_with_fe_differences_explained(chain_env, capsys, monkeypatch):
    env = chain_env
    monkeypatch.setattr(rc, "ORACLE_REPORTS_DIR", env.tmp / "reports")
    day1(env)
    assert rc.validate_layer_cmd("silver") == 0
    out = capsys.readouterr().out
    assert "VERDICT silver" in out and "PASS" in out and "schema comparison with bronze" in out
    good = validate_last("silver")                                                 # what the web UI shows
    assert good["state"] == "ok" and good["open"] == 0 and {x["k"] for x in good["checks"]} == {"rows", "columns", "partitions", "ledger", "objects"} and good["report"].endswith(".xlsx")
    assert rc.validate_layer_cmd("silver", tables=["app.customer"]) == 0 and validate_last("silver")["at"] == good["at"] and validate_last("silver")["report"] == good["report"]      # single tables: not the layer
    assert validate_last("gold") is None
    psql(env.dbs["silver"], "ALTER TABLE app.customer DROP COLUMN qty")
    assert rc.validate_layer_cmd("silver") == 1                                    # column missing: not explained
    bad = validate_last("silver")
    assert bad["state"] == "err" and next(x for x in bad["checks"] if x["k"] == "columns")["open"] == 1 and [(x["table"], x["name"]) for x in bad["rows"] if x["k"] == "columns"] == [("app.customer", "qty")]
    assert "FAIL" in capsys.readouterr().out
    psql(env.dbs["silver"], "INSERT INTO sweep_ctl.fe_ddl_changes (file_name, kind, action, schema_name, object_name) "
                            "VALUES ('FE7_qty.sql', 'column', 'dropped', 'app', 'customer.qty')")
    assert rc.validate_layer_cmd("silver") == 0                                    # explained by an applied FE file
    reports = sorted((env.tmp / "reports").glob("*_validate_silver_*.xlsx"))
    import openpyxl
    wb = openpyxl.load_workbook(reports[-1])
    assert {"Summary", "Reconcile", "Schema", "Ledger", "FE_Changes"} <= set(wb.sheetnames)
    assert any("FE7_qty.sql" in [c.value for c in r] for r in wb["FE_Changes"].iter_rows())
    assert rc.validate_layer_cmd("diamond") == 0                                      # superset check for app


def test_monitor_header_has_the_layer_database_last_promote_and_pending_fe_files(chain_env):
    from engine.monitor.sweep_dashboard import render_dashboard
    env = chain_env
    day1(env)
    assert "last promote: none" in render_dashboard(use_color=False, layer=sl.get_layer("silver"))
    env.bronze_load(DELTA1)
    assert env.promote("bronze", "silver")[1] == 0
    text = render_dashboard(use_color=False, layer=sl.get_layer("silver"))
    assert f"LAYER: silver    DATABASE: {env.dbs['silver']}" in text
    assert "last promote: bronze>silver" in text and "1 table(s)  +1 inserted  ~1 updated  0 failed" in text
    assert "pending FE files: 0" in text
    assert "LAYER:" not in render_dashboard(use_color=False)                       # without --layer the dashboard is unchanged


def test_layers_check_does_not_call_an_fe_dropped_column_drift(chain_env, capsys):
    env = chain_env
    day1(env)
    psql(env.dbs["silver"], "ALTER TABLE app.customer DROP COLUMN qty")
    rc.check_cmd("silver")
    assert "lack source columns" in capsys.readouterr().out
    psql(env.dbs["silver"], "INSERT INTO sweep_ctl.fe_ddl_changes (file_name, kind, action, schema_name, object_name) "
                            "VALUES ('FE7_qty.sql', 'column', 'dropped', 'app', 'customer.qty')")
    rc.check_cmd("silver")
    out = capsys.readouterr().out
    assert "schema drift vs bronze: none" in out


# ================================================================ 7.0.0: objects manifest, schema-obj, sync-manifests
def _obj(name, reads, otype="view", schema="app", source="manual", enabled=True):
    return {"object_type": otype, "schema": schema, "name": name, "reads": reads, "source": source, "enabled": enabled, "note": ""}


def _ddl(row, sql):
    import engine.pipeline.sweep_objects as so
    p = so.ddl_path(row)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(sql)


def _objects_env(env, extra_ddl=""):
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.t (id int PRIMARY KEY, v text); INSERT INTO app.t VALUES (1, 'a');" + extra_ddl)
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "t"}])


def _report_only(layer):
    """"objects": "report" for one layer of the test profile (the default is apply everywhere since 8.52)."""
    data = json.loads(sl.LAYERS_FILE.read_text())
    next(l for l in data["layers"] if l["name"] == layer)["objects"] = "report"
    sl.LAYERS_FILE.write_text(json.dumps(data))


def _run_objects(layer, **kw):
    import engine.pipeline.sweep_objects as so
    with sl.use_layer(layer):
        return {f"{r['schema']}.{r['name']}": r for r in so.apply_objects(sl.get_layer(layer), **kw)}


def test_apply_objects_creates_eligible_views_in_dependency_order_and_reports_why_the_rest_is_not(chain_env):
    import engine.pipeline.sweep_objects as so
    env = chain_env
    _objects_env(env)
    env.manifest("silver", [{"schema": "app", "table": "t"}, {"schema": "app", "table": "later"}])           # `later` is in the manifest but does not exist yet
    rows = [_obj("v2", ["app.v1"]), _obj("v1", ["app.t"]), _obj("v3", ["app.other"]), _obj("v4", ["app.later"]), _obj("seq1", [], otype="sequence"),
            _obj("v5", ["app.v3"])]
    for r in rows:
        _ddl(r, {"view": f"CREATE OR REPLACE VIEW app.{r['name']} AS SELECT 1 AS x FROM app.t", "sequence": "CREATE SEQUENCE IF NOT EXISTS app.seq1"}[r["object_type"]])
    sl.write_objects("silver", rows)
    res = _run_objects("silver")
    assert (res["app.v1"]["status"], res["app.v2"]["status"], res["app.seq1"]["status"]) == ("APPLIED", "APPLIED", "APPLIED"), res
    assert res["app.v3"]["status"] == "NOT_ELIGIBLE" and res["app.v3"]["message"] == "not eligible: table app.other is not in the silver manifest"
    assert res["app.v4"]["message"] == "not eligible: table app.later does not exist yet in silver"
    assert res["app.v5"]["status"] == "NOT_ELIGIBLE" and "view app.v3 is itself not eligible" in res["app.v5"]["message"]
    order = psql(env.dbs["silver"], "SELECT string_agg(name, ',' ORDER BY id) FROM sweep_ctl.object_log WHERE status = 'APPLIED'")
    assert order.split(",")[0] == "seq1" and order.index("v1") < order.index("v2")                                  # sequences first, then views in dependency order
    assert psql(env.dbs["silver"], "SELECT count(*) FROM pg_views WHERE schemaname = 'app'") == "2"
    assert psql(env.dbs["bronze"], "SELECT count(*) FROM pg_views WHERE schemaname = 'app'") == "0"                 # one layer's run never touches another
    assert psql(env.dbs["silver"], "SELECT string_agg(name || ':' || status, ',' ORDER BY name) FROM sweep_ctl.object_log") == \
        "seq1:APPLIED,v1:APPLIED,v2:APPLIED,v3:NOT_ELIGIBLE,v4:NOT_ELIGIBLE,v5:NOT_ELIGIBLE"                         # 7.5.0: skipped objects get a row too
    assert psql(env.dbs["silver"], "SELECT string_agg(DISTINCT track || '/' || stage, ',') FROM sweep_ctl.object_log") == "layer/schema"
    again = _run_objects("silver")                                                                                  # a re-run is a no-op
    assert again["app.v1"]["status"] == "UP_TO_DATE" and again["app.v2"]["status"] == "UP_TO_DATE"
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.object_log WHERE status = 'UP_TO_DATE'") == "3"
    only = _run_objects("silver", only="app.v1")
    assert set(only) == {"app.v1"}                                                                                  # --objects narrows the run
    assert so.summary_line(list(only.values())) == "1 UP_TO_DATE"


def test_apply_objects_reports_a_cycle_a_partition_child_and_a_fe_view(chain_env):
    env = chain_env
    _objects_env(env, "CREATE TABLE app.p (id int, d int, PRIMARY KEY (id, d)) PARTITION BY RANGE (d); CREATE TABLE app.p1 PARTITION OF app.p FOR VALUES FROM (0) TO (10);"
                      "CREATE VIEW app.fe_present AS SELECT 1 AS x;")
    env.manifest("silver", [{"schema": "app", "table": "t"}, {"schema": "app", "table": "p", "kind": "partitioned"},
                            {"schema": "app", "table": "p1", "kind": "partition", "parent": "app.p"}])
    rows = [_obj("va", ["app.vb"]), _obj("vb", ["app.va"]), _obj("vchild", ["app.p1"]), _obj("vparent", ["app.p"]),
            _obj("fe_present", [], source="fe"), _obj("fe_absent", [], source="fe")]
    for r in rows:
        if r["source"] != "fe":
            _ddl(r, f"CREATE OR REPLACE VIEW app.{r['name']} AS SELECT 1 AS x FROM app.t")
    sl.write_objects("silver", rows)
    res = _run_objects("silver")
    assert res["app.va"]["status"] == res["app.vb"]["status"] == "NOT_ELIGIBLE" and "cycle between views" in res["app.va"]["message"]
    assert res["app.vchild"]["status"] == "NOT_ELIGIBLE" and "partition child, not a valid reads target" in res["app.vchild"]["message"]
    assert res["app.vparent"]["status"] == "APPLIED"                                                                # the parent is the valid target
    assert (res["app.fe_present"]["status"], res["app.fe_absent"]["status"]) == ("FE_PRESENT", "FE_MISSING")        # FE views are only checked, never executed


def test_apply_objects_dry_run_is_a_rolled_back_trial_and_a_failure_does_not_stop_the_others(chain_env):
    env = chain_env
    _objects_env(env)
    rows = [_obj("good", ["app.t"]), _obj("broken", ["app.t"]), _obj("fine", ["app.t"])]
    _ddl(rows[0], "CREATE OR REPLACE VIEW app.good AS SELECT id FROM app.t")
    _ddl(rows[1], "CREATE OR REPLACE VIEW app.broken AS SELECT nope FROM app.t")
    _ddl(rows[2], "CREATE OR REPLACE VIEW app.fine AS SELECT v FROM app.t")
    sl.write_objects("silver", rows)
    trial = _run_objects("silver", dry_run=True)
    assert trial["app.good"]["status"] == "TRIAL_OK" and trial["app.broken"]["status"] == "FAILED" and trial["app.fine"]["status"] == "TRIAL_OK"
    assert psql(env.dbs["silver"], "SELECT count(*) FROM pg_views WHERE schemaname = 'app'") == "0"                 # rolled back
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.object_log") == "0"                              # a dry run logs nothing
    real = _run_objects("silver")
    assert (real["app.good"]["status"], real["app.broken"]["status"], real["app.fine"]["status"]) == ("APPLIED", "FAILED", "APPLIED")
    assert psql(env.dbs["silver"], "SELECT string_agg(name || ':' || status, ',' ORDER BY name) FROM sweep_ctl.object_log") == "broken:FAILED,fine:APPLIED,good:APPLIED"


def test_apply_objects_dry_run_tries_a_view_on_a_view_with_its_base_view_and_rolls_everything_back(chain_env):
    env = chain_env
    _objects_env(env)
    rows = [_obj("top", ["app.mid"]), _obj("mid", ["app.base"]), _obj("base", ["app.t"])]            # listed top-first: the order comes from the reads
    _ddl(rows[0], "CREATE OR REPLACE VIEW app.top AS SELECT id FROM app.mid")
    _ddl(rows[1], "CREATE OR REPLACE VIEW app.mid AS SELECT id FROM app.base")
    _ddl(rows[2], "CREATE OR REPLACE VIEW app.base AS SELECT id FROM app.t")
    sl.write_objects("silver", rows)
    trial = _run_objects("silver", dry_run=True)
    assert {k: v["status"] for k, v in trial.items()} == {"app.base": "TRIAL_OK", "app.mid": "TRIAL_OK", "app.top": "TRIAL_OK"}, trial
    assert psql(env.dbs["silver"], "SELECT count(*) FROM pg_views WHERE schemaname = 'app'") == "0"                 # nothing was kept
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.object_log") == "0"


def test_apply_objects_dry_run_does_not_try_what_reads_a_view_that_failed(chain_env):
    env = chain_env
    _objects_env(env)
    rows = [_obj("broken", ["app.t"]), _obj("child", ["app.broken"]), _obj("other", ["app.t"])]
    _ddl(rows[0], "CREATE OR REPLACE VIEW app.broken AS SELECT nope FROM app.t")
    _ddl(rows[1], "CREATE OR REPLACE VIEW app.child AS SELECT id FROM app.broken")
    _ddl(rows[2], "CREATE OR REPLACE VIEW app.other AS SELECT id FROM app.t")
    sl.write_objects("silver", rows)
    trial = _run_objects("silver", dry_run=True)
    assert trial["app.broken"]["status"] == "FAILED" and trial["app.other"]["status"] == "TRIAL_OK"
    assert trial["app.child"]["status"] == "TRIAL_SKIPPED" and "app.broken" in trial["app.child"]["message"]


def test_a_report_only_layer_creates_nothing_and_lists_missing_and_extra_objects(chain_env):
    env = chain_env
    _objects_env(env, "CREATE VIEW app.app_made AS SELECT 1 AS x;")
    rows = [_obj("wanted", ["app.t"])]
    _ddl(rows[0], "CREATE OR REPLACE VIEW app.wanted AS SELECT id FROM app.t")
    _report_only("diamond")
    sl.write_objects("diamond", rows)
    res = _run_objects("diamond")
    assert res["app.wanted"]["status"] == "MISSING" and res["app.app_made"]["status"] == "EXTRA"
    assert psql(env.dbs["diamond"], "SELECT count(*) FROM pg_views WHERE schemaname = 'app' AND viewname = 'wanted'") == "0"      # no DDL ran in app


def test_sync_manifests_writes_additions_files_and_never_edits_a_manifest(chain_env):
    import engine.pipeline.sweep_objects as so
    env = chain_env
    _objects_env(env, "CREATE TABLE app.p (id int, d int, PRIMARY KEY (id, d)) PARTITION BY RANGE (d); CREATE TABLE app.p1 PARTITION OF app.p FOR VALUES FROM (0) TO (10);"
                      "CREATE TABLE app.p2 PARTITION OF app.p FOR VALUES FROM (10) TO (20) PARTITION BY RANGE (id); CREATE TABLE app.p2a PARTITION OF app.p2 DEFAULT;"
                      "CREATE VIEW app.unlisted AS SELECT id FROM app.t;")
    env.manifest("silver", [{"schema": "app", "table": "t"}, {"schema": "app", "table": "p", "kind": "partitioned"},
                            {"schema": "app", "table": "p1", "kind": "partition", "parent": "app.p"}])
    lay = sl.get_layer("silver")
    before = lay.manifest_path.read_bytes()
    with sl.use_layer(lay):
        tpath, opath, nt, no = so.sync_manifests(lay)
    assert lay.manifest_path.read_bytes() == before                                                              # the reviewed manifest is untouched
    assert tpath.name == "silver_tables.additions.csv" and opath.name == "silver_objects.additions.csv"
    added = {(r["table"], r["parent"]) for r in rows_of(tpath)}
    assert added == {("p2", "app.p"), ("p2a", "app.p2")}                                                         # any depth; its direct parent; p1 is already listed
    assert nt == 2 and any(r["name"] == "unlisted" and r["reads"] == "app.t" and r["object_type"] == "view" for r in rows_of(opath))
    assert not any(r["name"] == "t" for r in rows_of(opath))
    sl.write_objects("silver", [_obj("unlisted", ["app.t"])])                                                     # once listed it is not offered again
    with sl.use_layer(lay):
        _, opath2, _, no2 = so.sync_manifests(lay)
    assert no2 == 0 and opath2 is None, rows_of(tmp_additions) if (tmp_additions := lay.objects_path.with_name('silver_objects.additions.csv')).exists() else no2


def rows_of(path):
    import csv as _csv
    with open(path, newline="") as fh:
        return list(_csv.DictReader(fh))


def test_the_chain_objects_stage_applies_and_never_fails_the_chain(chain_env):
    import engine.pipeline.sweep_promote as sp
    env = chain_env
    _objects_env(env)
    good, bad = _obj("ok", ["app.t"]), _obj("bad", ["app.t"])
    _ddl(good, "CREATE OR REPLACE VIEW app.ok AS SELECT id FROM app.t")
    _ddl(bad, "CREATE OR REPLACE VIEW app.bad AS SELECT nope FROM app.t")
    sl.write_objects("silver", [good, bad])
    said = []
    assert sp._objects_stage(lambda *a: said.append(a), sl.get_layer("silver"), False) is None      # a failed object is reported, nothing is raised
    assert said[0][:3] == ("warn", "Views in silver", "1 view(s) and sequence(s) created or changed: app.ok, 1 could not be created: app.bad")
    assert psql(env.dbs["silver"], "SELECT count(*) FROM pg_views WHERE schemaname = 'app' AND viewname = 'ok'") == "1", \
        str([(l, psql(env.dbs[l], "SELECT count(*) FROM pg_views WHERE viewname = 'ok'"), env.dbs[l]) for l in LAYERS]) + " " + \
        psql(env.dbs["silver"], "SELECT coalesce(string_agg(name || ':' || status || ':' || coalesce(message, ''), ';'), 'no log') FROM sweep_ctl.object_log")
    import inspect
    assert "skip_objects" in inspect.signature(sp.run_chain).parameters


# ================================================================ 7.0.0: Partitions sheet, completeness, objects, post-promote verification
import engine.checks.sweep_validate as sv  # noqa: E402

PART = ("CREATE SCHEMA app; CREATE TABLE app.part (id int, d int, v text, PRIMARY KEY (id, d)) PARTITION BY RANGE (d); "
        "CREATE TABLE app.part1 PARTITION OF app.part FOR VALUES FROM (0) TO (10); CREATE TABLE app.part2 PARTITION OF app.part FOR VALUES FROM (10) TO (20);")
KIDS = [("app.part", ("app", "part1")), ("app.part", ("app", "part2"))]


def _part_env(env, track="oracle"):
    env.everywhere(PART)
    rows = [{"schema": "app", "table": "part", "kind": "partitioned", "track": track}] + \
           [{"schema": "app", "table": ch, "kind": "partition", "parent": "app.part", "track": track} for ch in ("part1", "part2")]
    for l in LAYERS:
        env.manifest(l, rows)
    env.everywhere("INSERT INTO app.part VALUES (1, 5, 'a'), (2, 15, 'b'), (3, 6, 'c')")


def _prow(env, src="bronze", tgt="silver", kids=KIDS, **kw):
    return {r["partition"]: r for r in sv.partition_comparison(env.dbs[src], env.dbs[tgt], kids, {"app.part"}, **kw)}


def test_partitions_sheet_ok_rowcount_missing_extra_index_and_default_partition_statuses(chain_env):
    env = chain_env
    _part_env(env)
    got = _prow(env)
    assert {k: v["status"] for k, v in got.items()} == {"app.part1": "OK", "app.part2": "OK"}
    assert (got["app.part1"]["rows_source"], got["app.part1"]["rows_target"], got["app.part1"]["indexes_source"], got["app.part1"]["indexes_target"]) == (2, 2, 1, 1)
    psql(env.dbs["silver"], "INSERT INTO app.part VALUES (4, 7, 'x')")                                                    # one more row in silver part1
    assert _prow(env)["app.part1"]["status"] == "ROWCOUNT_MISMATCH" and "rows 2 -> 3" in _prow(env)["app.part1"]["note"]
    psql(env.dbs["silver"], "DELETE FROM app.part WHERE id = 4")
    psql(env.dbs["bronze"], "CREATE INDEX ix_part1_v ON app.part1 (v)")                                                   # an index only the upstream partition has
    st = _prow(env)["app.part1"]
    assert st["status"] == "INDEX_MISMATCH" and "missing in target: ix_part1_v" in st["note"]
    psql(env.dbs["silver"], "DROP TABLE app.part2")
    assert _prow(env)["app.part2"]["status"] == "MISSING_IN_TARGET"
    psql(env.dbs["silver"], "CREATE TABLE app.part3 PARTITION OF app.part FOR VALUES FROM (20) TO (30)")
    both = _prow(env, kids=KIDS + [("app.part", ("app", "part3"))])
    assert both["app.part3"]["status"] == "EXTRA_IN_TARGET"
    for l in ("bronze", "silver"):                                                                                         # rows in a DEFAULT partition mean a missing child
        psql(env.dbs[l], "CREATE TABLE IF NOT EXISTS app.part_def PARTITION OF app.part DEFAULT; INSERT INTO app.part VALUES (50, 99, 'out of range')")
    assert _prow(env, kids=KIDS + [("app.part", ("app", "part_def"))])["app.part_def"]["status"] == "DEFAULT_PARTITION_ROWS"
    assert "DEFAULT partition" in _prow(env, kids=KIDS + [("app.part", ("app", "part_def"))])["app.part_def"]["note"]


def test_the_parent_count_must_equal_the_sum_of_its_children(chain_env, monkeypatch):
    env = chain_env
    _part_env(env)
    real = sv.exact_counts
    monkeypatch.setattr(sv, "exact_counts", lambda pairs, dbname=None, chunk=40: {k: (v + 1 if k == ("app", "part") else v) for k, v in real(pairs, dbname).items()})
    bad = [r for r in sv.partition_comparison(env.dbs["bronze"], env.dbs["silver"], KIDS, {"app.part"}) if r["partition"] == "(sum of children)"]
    assert bad and all(r["status"] == "ROWCOUNT_MISMATCH" and "its partitions" in r["note"] for r in bad)


def test_inventory_lists_separate_totals_and_views_are_never_row_counted(chain_env):
    env = chain_env
    _part_env(env)
    psql(env.dbs["silver"], "CREATE VIEW app.v AS SELECT id FROM app.part; CREATE SEQUENCE app.s1")
    inv = sv.inventory(env.dbs["silver"])
    assert inv == {"tables": 0, "partitioned parents": 1, "partitions": 2, "views": 1, "other objects": 1}


def _sheets(path):
    import openpyxl
    wb = openpyxl.load_workbook(path)
    return {n: [[c.value for c in row] for row in wb[n].iter_rows()] for n in wb.sheetnames}


def _latest_report(pattern):
    reports = sorted(rc.ORACLE_REPORTS_DIR.glob(pattern))
    return reports[-1]


def test_reconcile_report_has_a_partitions_sheet_totals_and_a_partition_failure_is_enforced_for_oracle_only(chain_env, capsys, monkeypatch):
    env = chain_env
    monkeypatch.setattr(rc, "ORACLE_REPORTS_DIR", env.tmp / "reports")
    _part_env(env)
    assert rc.reconcile_cmd("bronze", "silver", exact=True) == 0
    sheets = _sheets(_latest_report("*_layers_reconcile_bronze_to_silver_*.xlsx"))
    assert "Partitions" in sheets, list(sheets)
    assert [r[6] for r in sheets["Partitions"][1:]] == ["OK", "OK"], sheets["Partitions"]
    summary = {r[0]: r[1] for r in sheets["Summary"][1:]}
    assert summary["Partitions compared"] == 2 and summary["Target partitioned parents"] == 1 and summary["Target partitions"] == 2 and "Target views" in summary
    psql(env.dbs["bronze"], "CREATE INDEX ix_part1_v ON app.part1 (v)")                                                   # a partition-only gap: same rows
    assert rc.reconcile_cmd("bronze", "silver", exact=True) == 1                                                          # enforced (oracle track)
    assert "INDEX_MISMATCH" in capsys.readouterr().out


def test_a_partition_gap_is_informational_for_vsam_in_gold_and_for_app(chain_env, capsys):
    env = chain_env
    _part_env(env, track="vsam")
    psql(env.dbs["silver"], "CREATE INDEX ix_part1_v ON app.part1 (v)")                                                   # same rows, one index only upstream
    assert rc.reconcile_cmd("silver", "gold", exact=True) == 0                                                     # VSAM is informational outside silver
    assert "INDEX_MISMATCH (informational)" in capsys.readouterr().out
    psql(env.dbs["bronze"], "CREATE INDEX ix_part1_v ON app.part1 (v)")
    assert rc.reconcile_cmd("bronze", "silver", exact=True) == 0 and "INDEX_MISMATCH" not in capsys.readouterr().out      # now equal
    psql(env.dbs["bronze"], "CREATE INDEX ix_part2_v ON app.part2 (v)")
    assert rc.reconcile_cmd("bronze", "silver", exact=True) == 1                                                          # VSAM is enforced in silver
    capsys.readouterr()
    _part_env_oracle = [{"schema": "app", "table": "part", "kind": "partitioned"}] + \
                       [{"schema": "app", "table": ch, "kind": "partition", "parent": "app.part"} for ch in ("part1", "part2")]
    for l in ("gold", "diamond"):
        env.manifest(l, _part_env_oracle)
    psql(env.dbs["gold"], "CREATE INDEX ix_part2_v ON app.part2 (v)")
    assert rc.reconcile_cmd("gold", "diamond", exact=True) == 0 and "(informational)" in capsys.readouterr().out    # app: the application owns it


def test_validate_has_a_partitions_component_and_the_objects_totals(chain_env, capsys, monkeypatch):
    env = chain_env
    monkeypatch.setattr(rc, "ORACLE_REPORTS_DIR", env.tmp / "reports")
    _part_env(env)
    assert rc.validate_layer_cmd("silver", None, True, ("oracle",)) == 0
    out = capsys.readouterr().out
    assert "partitions vs bronze" in out and "objects vs manifest" in out and "totals" in out
    sheets = _sheets(_latest_report("*_validate_silver_*.xlsx"))
    assert "Partitions" in sheets and "Objects" in sheets


def _complete(layer):
    with sl.use_layer(layer):
        return rc.manifest_completeness(sl.get_layer(layer))


def test_manifest_completeness_a_b_c_and_chain_warns(chain_env, capsys, grab):
    env = chain_env
    _part_env(env)
    assert _complete("silver") == []
    # (a) an enabled upstream row missing in the next layer's manifest (omission, not enabled=false)
    env.everywhere("CREATE TABLE app.extra_t (id int PRIMARY KEY)")
    rows = [{"schema": "app", "table": "part", "kind": "partitioned"}] + [{"schema": "app", "table": ch, "kind": "partition", "parent": "app.part"} for ch in ("part1", "part2")]
    env.manifest("bronze", rows + [{"schema": "app", "table": "extra_t"}])
    problems = _complete("silver")
    assert len(problems) == 1 and problems[0].startswith("(a) table app.extra_t is enabled in the bronze manifest but not in the silver manifest")
    assert rc.check_cmd("silver") == 1 and "[FAIL] manifest completeness" in capsys.readouterr().out
    import engine.pipeline.sweep_promote as sp
    said = grab(sp.logger)
    assert sp.run_chain(until="silver", transport="program") == 0                                                        # a warning, the hop still runs
    assert any("chain: Table list of silver: 1 difference(s) to bronze: (a) table app.extra_t" in x for x in said)
    env.manifest("silver", rows + [{"schema": "app", "table": "extra_t", "enabled": "false"}])                           # a deliberate exclusion is written, not omitted
    assert _complete("silver") == []
    # (b) a manifest table that does not exist in the layer's database
    env.manifest("silver", rows + [{"schema": "app", "table": "extra_t", "enabled": "false"}, {"schema": "app", "table": "ghost"}])
    assert [p for p in _complete("silver") if p.startswith("(b)")] == ["(b) table app.ghost is in the silver manifest but does not exist in " + env.dbs["silver"]]
    # (c) a partitioned parent whose manifest children are not all in the database
    env.manifest("silver", rows + [{"schema": "app", "table": "part3", "kind": "partition", "parent": "app.part"}, {"schema": "app", "table": "extra_t", "enabled": "false"}])
    c_probs = [p for p in _complete("silver") if p.startswith("(c)")]
    assert len(c_probs) == 1 and "app.part lacks 1 manifest partition(s)" in c_probs[0] and "app.part3" in c_probs[0]
    for p in _complete("silver"):
        assert p[:3] in ("(a)", "(b)", "(c)")


def test_objects_warnings_missing_not_in_manifest_and_created_although_a_dependency_is_not_listed(chain_env, capsys):
    import engine.pipeline.sweep_objects as so
    env = chain_env
    _objects_env(env, "CREATE VIEW app.unlisted AS SELECT id FROM app.t; CREATE TABLE app.other (id int); CREATE VIEW app.undue AS SELECT id FROM app.other;")
    rows = [_obj("wanted", ["app.t"]), _obj("undue", ["app.other"])]
    _ddl(rows[0], "CREATE OR REPLACE VIEW app.wanted AS SELECT id FROM app.t")
    sl.write_objects("silver", rows)
    with sl.use_layer("silver"):
        miss, extra, undue = so.objects_status(sl.get_layer("silver"))
    assert miss == ["app.wanted (view)"] and extra == ["app.unlisted (view)"] and undue == ["app.undue (view)"]
    assert rc.check_cmd("silver") == 0                                                                                    # warnings, never a failure
    out = capsys.readouterr().out
    assert "[WARN] objects:" in out and "eligible but missing: app.wanted (view)" in out and "not in the manifest: app.unlisted (view)" in out
    assert "created although a dependency is not in the manifest: app.undue (view)" in out
    _report_only("diamond")
    sl.write_objects("diamond", rows[:1])                                                                                    # a report-only layer says so
    assert rc.check_cmd("diamond") == 0 and "layer objects=report: nothing is created here" in capsys.readouterr().out
