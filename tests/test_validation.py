"""load_history (I1), the ledger check (I2) and the FE overlay classes (I3)."""
import csv
import gzip

import pytest

import engine.core.sweep_common as c
from track_oracle import oracle_06_load_data as o6
from track_oracle import oracle_06_order as order
from engine.evolution.sweep_fe_ddl import FeIndex
from engine.pipeline.sweep_s3meta import head_object
from engine.checks.sweep_validate import FeLog, ledger_check

pytestmark = pytest.mark.integration


@pytest.fixture()
def load(pg_db, tmp_path, monkeypatch):
    (tmp_path / "reports").mkdir()
    monkeypatch.setattr(o6, "ORACLE_REPORTS_DIR", tmp_path / "reports")
    monkeypatch.setattr(order, "live_edges", lambda: {})
    monkeypatch.setattr(order, "extracted_edges", lambda *a: {})
    c.run_psql("CREATE SCHEMA oo;")

    def run(table, text, **kw):
        path = tmp_path / f"{table}_{abs(hash(text)) % 99999}.csv.gz"
        path.write_bytes(gzip.compress(text.encode()))
        m = head_object(str(path))
        out = tmp_path / "outputs"
        out.mkdir(exist_ok=True)
        cols = ["load_order_rank", "owner", "table_name", "target_schema", "target_table", "file_format", "size_bytes", "size_mb", "uri",
                "filename", "s3_last_modified", "s3_etag", "s3_size"]
        with open(out / "oracle_02_s3_file_map.csv", "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=cols)
            w.writeheader()
            w.writerow({"load_order_rank": 1, "owner": "OO", "table_name": table.upper(), "target_schema": "oo", "target_table": table,
                        "file_format": "gzip", "size_bytes": path.stat().st_size, "size_mb": 0.01, "uri": str(path), "filename": path.name,
                        "s3_last_modified": m["last_modified"], "s3_etag": m["etag"], "s3_size": m["size"]})
        monkeypatch.setattr(o6, "ORACLE_OUTPUTS_DIR", out)
        return o6.run_stream_load(workers=1, reload=True, **kw)

    return run


def q1(sql):
    return c.run_psql(sql, tuples_only=True, unaligned=True)



def _fe_row(kind, action, schema, obj, file="FE3_x.sql"):
    c.run_psql(f"INSERT INTO sweep_ctl.fe_ddl_changes (file_name, kind, action, schema_name, object_name) "
               f"VALUES ('{file}', '{kind}', '{action}', '{schema}', '{obj}')")


def test_every_load_attempt_is_a_history_row_with_the_baseline_on_the_first(load):
    c.run_psql("CREATE TABLE oo.t (id int PRIMARY KEY, v text); INSERT INTO oo.t VALUES (100, 'pre'), (101, 'pre');")
    assert load("t", "id,v\n1,a\n2,b\n100,changed\n") is True
    assert load("t", "id,v\n3,c\n") is True
    rows = q1("SELECT string_agg(status || ':' || source || ':' || rows_read || '/' || rows_inserted || '/' || rows_updated || '/' || "
              "coalesce(rows_before::text, '-'), ' ' ORDER BY id) FROM sweep_ctl.load_history WHERE target_table = 't'")
    assert rows == "SUCCESS:s3:3/2/1/2 SUCCESS:s3:1/1/0/-"          # baseline = the 2 rows the table already held
    assert q1("SELECT count(DISTINCT run_id) || ',' || min(track) || ',' || min(layer) FROM sweep_ctl.load_history") == "1,oracle,bronze"


def test_a_failed_load_leaves_a_failed_history_row_and_no_data(load):
    c.run_psql("CREATE TABLE oo.t (id int PRIMARY KEY, v text)")
    assert load("t", "id,v,unknown\n1,a,x\n") is False
    # rejected before any transaction (plan problem): no data, and the ledger is still consistent
    assert q1("SELECT count(*) FROM oo.t") == "0"
    assert ledger_check() == []


def test_ledger_matches_after_loads_and_flags_a_row_removed_outside_the_loaders(load):
    c.run_psql("CREATE TABLE oo.t (id int PRIMARY KEY, v text)")
    assert load("t", "id,v\n1,a\n2,b\n3,c\n") is True
    rows = ledger_check()
    assert [(r["target_table"], r["ledger_rows"], r["actual_rows"], r["ledger_status"]) for r in rows] == [("t", 3, 3, "LEDGER_MATCH")]
    c.run_psql("DELETE FROM oo.t WHERE id = 3")
    r = ledger_check()[0]
    assert r["ledger_status"] == "LEDGER_MISMATCH" and "-1 row(s)" in r["note"]


def test_ledger_reports_an_fe_dropped_table_instead_of_a_mismatch(load):
    c.run_psql("CREATE TABLE oo.t (id int PRIMARY KEY)")
    assert load("t", "id\n1\n") is True
    c.run_psql("DROP TABLE oo.t")
    assert ledger_check()[0]["ledger_status"] == "LEDGER_MISMATCH"                        # nothing explains it yet
    from engine.evolution.sweep_fe_ddl import load_fe_changes
    _fe_row("table", "dropped", "oo", "t")
    r = ledger_check(fe=load_fe_changes())[0]
    assert r["ledger_status"] == "FE_DROPPED" and "FE3_x.sql" in r["note"]


def test_a_keyless_vsam_table_ledger_is_the_latest_snapshot(pg_db):
    c.run_psql("CREATE SCHEMA bcs; CREATE TABLE bcs.k (a text)")
    ins = lambda run, n, before: c.run_psql(
        f"INSERT INTO bcs.k SELECT 'x' FROM generate_series(1, {n}); "
        f"INSERT INTO sweep_ctl.load_history (run_id, track, source, uri, target_schema, target_table, status, rows_inserted, rows_before) "
        f"VALUES ('{run}', 'vsam', 's3', 'u', 'bcs', 'k', 'SUCCESS', {n}, {before})")
    ins("r1", 5, 0)
    c.run_psql("TRUNCATE bcs.k")
    ins("r2", 3, 0)                                   # the second run replaced the snapshot
    r = ledger_check()[0]
    assert (r["ledger_rule"], r["ledger_rows"], r["actual_rows"], r["ledger_status"]) == ("latest snapshot", 3, 3, "LEDGER_MATCH")


def test_fe_overlay_classifies_only_what_an_applied_file_explains():
    fe = FeIndex(dropped_tables={("s", "gone"): "FE2_a.sql"}, added_tables={("s", "new"): "FE3_b.sql"},
                 dropped_columns={("s", "t"): {"old": "FE4_c.sql"}}, added_columns={("s", "t"): {"extra": "FE5_d.sql"}},
                 changed_columns={("s", "t"): {"wide": "FE6_e.sql"}})
    log = FeLog(fe)
    assert log.table("s", "gone", "MISSING_IN_PG") == "FE_DROPPED"
    assert log.table("s", "new", "EXTRA_IN_PG") == "FE_ADDED"
    assert log.table("s", "other", "MISSING_IN_PG") == ""                                  # not explained: stays a difference
    assert log.column("s", "t", "old", "MISSING_IN_PG") == "FE_DROPPED"
    assert log.column("s", "gone", "anything", "MISSING_IN_PG") == "FE_DROPPED"            # its table was dropped
    assert log.column("s", "t", "extra", "EXTRA_IN_PG") == "FE_ADDED"
    assert log.column("s", "t", "wide", "TYPE_MISMATCH") == "FE_CHANGED"
    assert log.column("s", "t", "unknown", "MISSING_IN_PG") == ""
    assert log.column("s", "t", "wide", "MISSING_IN_PG") == ""                             # changed is not dropped
    assert log.counts() == {"FE_DROPPED": 3, "FE_ADDED": 2, "FE_CHANGED": 1}
    assert {r["fe_file"] for r in log.sheet()} == {"FE2_a.sql", "FE3_b.sql", "FE4_c.sql", "FE5_d.sql", "FE6_e.sql"}
    assert FeLog(FeIndex()).sheet()[0]["fe_status"] == "NONE"


# ---------------------------------------------------------------- 7.0.0: AUDIT_NAME_CLASH is informational
def test_a_type_difference_on_an_audit_named_column_is_audit_name_clash_and_counts_as_pass():
    import engine.core.sweep_audit as au
    from engine.checks.sweep_validate import FE_STATUSES
    from track_vsam import vsam_08_validate as v7
    assert au.AUDIT_NAME_CLASH == "AUDIT_NAME_CLASH"
    assert set(v7.AUDIT_REQUIRED) == set(au.AUDIT_NAMES)
    rows = [{"match": "OK"}, {"match": "AUDIT_NAME_CLASH"}, {"match": "MISMATCH"}]
    assert sum(1 for r in rows if r["match"] not in ("OK", "AUDIT_NAME_CLASH") + tuple(FE_STATUSES)) == 1          # only the real mismatch is a failure


def test_oracle_step_08_treats_audit_name_clash_as_a_pass_status():
    import inspect
    from track_oracle import oracle_08_validate, oracle_08_audit
    assert '"AUDIT_NAME_CLASH"' in inspect.getsource(oracle_08_validate)
    assert "sweep_audit.AUDIT_NAME_CLASH" in inspect.getsource(oracle_08_audit)
    assert oracle_08_audit.AUDIT_COLUMNS == {"createdby", "createddate", "modifiedby", "modifieddate", "createddate_m", "createdby_m"}


@pytest.mark.integration
def test_reconcile_and_schema_comparison_list_an_audit_name_clash_without_failing(chain_env):
    import engine.core.sweep_audit as au
    from chain_support import psql as p
    import engine.checks.sweep_reconcile as rc
    env = chain_env
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.t (id int PRIMARY KEY, v text);" + au.add_columns_sql("app", "t"))
    p(env.dbs["bronze"], "ALTER TABLE app.t ALTER COLUMN createdby TYPE varchar(100)")                      # an upstream source type that differs
    for l in ("bronze", "silver"):
        env.manifest(l, [{"schema": "app", "table": "t"}])
    import engine.pipeline.sweep_layers as sl
    rows = rc.schema_comparison(sl.get_layer("bronze"), sl.get_layer("silver"), None, rc.FeLog(rc.load_fe_changes(env.dbs["silver"])))
    clash = [r for r in rows if r["status"] == "AUDIT_NAME_CLASH"]
    assert [(r["column_name"], r["source_type"], r["target_type"]) for r in clash] == [("createdby", "character varying(100)", "character varying(40)")]
    assert not [r for r in rows if r["status"] in ("TYPE_DIFFERENCE", "MISSING_IN_TARGET")]


# ---------------------------------------------------------------- 7.0.0: Oracle step 08 Partitions sheet (focused unit tests, no database)
def _pg_tables(*children, parent=("s", "events")):
    return {"tables": [{"table_schema": s, "table_name": t, "is_partition_child": True, "parent_schema": parent[0], "parent_table": parent[1],
                        "is_default_partition": t.endswith("_pdefault")} for s, t in children]}


def test_step_08_compares_the_child_set_with_the_metadata_and_flags_oracle_only_postgres_only_and_default_rows():
    from track_oracle.oracle_08_audit import compare_partitions
    from engine.core.sweep_common import partition_child_names
    meta = {"partitions": [{"owner": "S", "table_name": "EVENTS", "partition_name": "P1", "bound": "TO_DATE('2024-01-01','YYYY-MM-DD')", "method": "RANGE", "key_columns": "D"},
                           {"owner": "S", "table_name": "EVENTS", "partition_name": "P2", "bound": "TO_DATE('2025-01-01','YYYY-MM-DD')", "method": "RANGE", "key_columns": "D"}]}
    names = partition_child_names("events", meta["partitions"])                    # events_p1, events_p2, events_pdefault
    cat = _pg_tables(("s", names[0]), ("s", names[2]), ("s", "events_stray"))      # p2 was not created, a stray child exists
    disc = []
    rows = compare_partitions(True, disc, meta, cat, count_fn=lambda pairs: {p: (7 if p[1].endswith("pdefault") else 3) for p in pairs} | {("s", "events"): 3 + 7 + 3},
                              index_fn=lambda pairs: {p: {"pk": "x"} for p in pairs})
    by = {r["partition"]: r["status"] for r in rows}
    assert by == {"s.events_p1": "OK", "s.events_p2": "MISSING_IN_TARGET", "s.events_pdefault": "DEFAULT_PARTITION_ROWS", "s.events_stray": "EXTRA_IN_TARGET"}
    assert {d["Discrepancy_Type"] for d in disc} == {"MISSING_IN_TARGET", "EXTRA_IN_TARGET"}                              # the default-partition rows are only a warning
    assert [r for r in rows if r["partition"] == "s.events_p1"][0]["rows_target"] == 3


def test_step_08_fails_when_the_parent_holds_more_than_its_children_and_is_quiet_when_offline():
    from track_oracle.oracle_08_audit import compare_partitions
    meta = {"partitions": [{"owner": "S", "table_name": "EVENTS", "partition_name": "P1", "bound": "MAXVALUE", "method": "RANGE", "key_columns": "D"}]}
    cat = _pg_tables(("s", "events_p1"))
    disc = []
    rows = compare_partitions(True, disc, meta, cat, count_fn=lambda pairs: {p: (5 if p == ("s", "events") else 3) for p in pairs}, index_fn=lambda pairs: {})
    assert [r["status"] for r in rows] == ["OK", "ROWCOUNT_MISMATCH"] and rows[1]["partition"] == "(sum of children)"
    assert disc and disc[0]["Discrepancy_Type"] == "ROWCOUNT_MISMATCH"
    off = compare_partitions(False, [], meta, cat)
    assert [r["status"] for r in off] == ["DB_UNREACHABLE"]


def test_the_validators_and_catalog_lists_ignore_sweep_stage(load):
    import engine.checks.sweep_validate as sv
    import engine.pipeline.sweep_objects as so
    import engine.evolution.sweep_fe_ddl as fd
    c.run_psql("CREATE UNLOGGED TABLE sweep_stage._stg_val0001 (a int); CREATE VIEW sweep_stage.v_val0001 AS SELECT 1 AS x;")
    assert "sweep_stage" in sv._NOT_USER_SCHEMAS and "sweep_stage" in so.SYSTEM_SCHEMAS and "sweep_stage" in fd.SYSTEM_SCHEMAS
    assert not any(o[1] == "sweep_stage" for o in so.db_objects())
    c.run_psql("DROP VIEW sweep_stage.v_val0001; DROP TABLE sweep_stage._stg_val0001")


# =============================================================== 8.68: day 2 updates rows
def _row_audit(exact=True):
    """The row count part of Oracle step 08, with the catalogs of the test database."""
    from track_oracle.oracle_08_audit import reconcile_row_counts
    from track_oracle.oracle_08_catalog import fetch_target_postgres_catalogs
    cat = fetch_target_postgres_catalogs(exact_counts=exact)
    loaded = {(r["target_schema"], r["target_table"]): {"files": int(r["s3_files_loaded"]), "rows": int(r["s3_loaded_rows"]), "bytes": 0, "seconds": 0.0} for r in cat["load_log"]}
    bad = []
    rows = reconcile_row_counts(True, bad, exact, {"table_stats": []}, {("oo", "t"): 1}, cat, {}, loaded, {}, None, None, ledger=ledger_check())
    return {r["target_table"]: r for r in rows}["t"], bad


@pytest.mark.parametrize("exact", [True, False])
def test_step_08_counts_a_row_that_day_2_updates_once_and_still_finds_a_real_gap(load, exact):
    c.run_psql("CREATE TABLE oo.t (id int PRIMARY KEY, v text);")
    load("t", "ID,V\n1,a\n2,b\n")
    load("t", "ID,V\n1,changed\n3,c\n")                                                      # 1 updated, 3 new
    row, bad = _row_audit(exact)
    assert (row["s3_loaded_rows"], row["expected_rows"], row["pg_table_rows"], row["row_difference"], row["parity_status"], bad) == (4, 3, 3, 0, "EXACT_MATCH", [])
    c.run_psql("DELETE FROM oo.t WHERE id = 2")                                                # a real gap: reported with the right number
    row, bad = _row_audit(exact)
    assert (row["row_difference"], row["parity_status"]) == (-1, "MISMATCH")
    assert [(d["Discrepancy_Type"], d["Oracle_Expected"], d["Postgres_Actual"]) for d in bad] == [("ROW_COUNT_DISCREPANCY", "3 rows by the load history", "PG Count: 2 rows (Diff: -1)")]
    c.run_psql("INSERT INTO oo.t VALUES (7, 'x'), (8, 'y')")                                   # 4 rows like the files, but not the right ones: this was a match before
    assert _row_audit(exact)[0]["parity_status"] == "MISMATCH"


def test_step_08_without_a_baseline_compares_with_the_files_as_before(load):
    c.run_psql("CREATE TABLE oo.t (id int PRIMARY KEY, v text);")
    load("t", "ID,V\n1,a\n2,b\n")
    c.run_psql("UPDATE sweep_ctl.load_history SET rows_before = NULL")
    row, bad = _row_audit()
    assert (row["expected_rows"], row["parity_status"], bad) == (2, "EXACT_MATCH", [])
    c.run_psql("DELETE FROM oo.t WHERE id = 2")
    assert [d["Oracle_Expected"] for d in _row_audit()[1]] == ["S3 Streamed: 2 rows"]
