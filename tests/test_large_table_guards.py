"""8.39: CHECK texts survive Step 01, load-obj has no time limit, key / foreign key probes use the index, reset-table looks at the S3 files first."""
import csv
import gzip
import subprocess
import sys
import time

import pytest

import engine.core.sweep_common as c
import engine.pipeline.sweep_layers as sl
import engine.pipeline.sweep_loadpipe as lp
import engine.pipeline.sweep_reset as rs
import track_oracle.oracle_01_extract_mtd as s1
import track_oracle.oracle_04_generate_ddl as s4
import track_oracle.oracle_07_load_objects as lo
import track_oracle.oracle_08_validate as s8
from chain_support import chain_env, psql  # noqa: F401 - fixture
from test_day_loads import env  # noqa: F401 - fixture
from test_vsam_e2e import STEPS, repo, run_steps, write_csv  # noqa: F401 - fixture
from track_oracle import oracle_06_load_data as o6
from track_oracle import oracle_06_pipeline as pl
from track_vsam import common_pk

DUMP = '''CREATE TABLE "HR"."EMP" (
    "ID" NUMBER,
    "NAME" VARCHAR2(20) NOT NULL ENABLE,
    CONSTRAINT "PK_EMP" PRIMARY KEY ("ID")
);
CREATE TABLE "HR"."DEPT" (
    "DID" NUMBER
);
ALTER TABLE "HR"."DEPT" ADD CONSTRAINT "PK_DEPT" PRIMARY KEY ("DID");
ALTER TABLE "HR"."EMP" ADD CONSTRAINT "CK_EMP" CHECK (ID > 0);
'''


# ---------------------------------------------------------------- Step 01 / 04 / 08
def test_a_check_keeps_its_text_when_the_first_constraint_is_a_key_inside_create_table(monkeypatch, tmp_path, grab):
    for name in dir(s1):
        if name.startswith("META_") and name.endswith("_CSV"):
            monkeypatch.setattr(s1, name, tmp_path / getattr(s1, name).name)
    monkeypatch.setattr(s1, "ORACLE_REPORTS_DIR", tmp_path)
    dump = tmp_path / "d.sql"
    dump.write_text(DUMP)
    assert s1.extract_metadata_from_master(str(dump)) is not False
    with open(s1.META_CONSTRAINTS_CSV, newline="") as fh:
        rows = {r["constraint_name"]: r for r in csv.DictReader(fh)}
    assert rows["CK_EMP"]["check_condition"] == "ID > 0" and rows["PK_EMP"]["check_condition"] == ""
    log = grab(s4.logger)
    monkeypatch.setattr(s4, "META_CONSTRAINTS_CSV", s1.META_CONSTRAINTS_CSV)
    assert s4.warn_lost_expressions(s4.load_constraints()) == [] and not log
    # a file written before 8.39: no check_condition column
    with open(s1.META_CONSTRAINTS_CSV, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["owner", "table_name", "constraint_name", "ctype", "columns"], extrasaction="ignore")
        w.writeheader()
        w.writerows(rows.values())
    assert s4.warn_lost_expressions(s4.load_constraints()) == ["HR.EMP.CK_EMP (C)"]
    assert any("NOT generated" in x and "Step 01" in x for x in log)


def test_step_08_takes_the_same_dump_as_the_other_steps(monkeypatch, tmp_path):
    (tmp_path / "a_leftover.sql").write_text("x")
    (tmp_path / "oracle_master_ddl.sql").write_text("y")
    monkeypatch.setattr(c, "ORACLE_INPUTS_DIR", tmp_path)
    for name in dir(s8):
        if name.startswith("META_") and name.endswith("_CSV"):
            monkeypatch.setattr(s8, name, tmp_path / "none.csv")
    seen = []
    monkeypatch.setattr(s1, "extract_metadata_from_master", lambda sql_file_path, owners_filter=None: seen.append(sql_file_path))
    s8.load_or_extract_metadata()
    assert seen == [str(tmp_path / "oracle_master_ddl.sql")]


# ---------------------------------------------------------------- load-obj: no time limit
@pytest.mark.integration
def test_an_object_statement_has_no_time_limit_and_long_ones_are_reported(pg_db, monkeypatch, grab):
    for name in ("DEFAULT_PSQL_TIMEOUT", "LOAD_TIMEOUT"):
        monkeypatch.setattr(c, name, 1)
    monkeypatch.setattr(c, "EXTRA_PGOPTIONS", "-c statement_timeout=500")           # what a layer sets
    monkeypatch.setattr(c, "STALL_WARN_MIN", 1 / 60)
    log = grab(lo.logger)
    with pytest.raises(RuntimeError):
        c.run_psql("SELECT pg_sleep(3)")
    c.run_object_sql("SELECT pg_sleep(3.5)", "PK t", lo.logger)
    assert any("PK t: no progress" in x and "pg_sleep" in x for x in log)
    with pytest.raises(RuntimeError, match="does not exist"):
        c.run_object_sql("ALTER TABLE nope ADD PRIMARY KEY (id)", "PK nope", lo.logger)


@pytest.mark.integration
def test_the_vsam_key_is_created_without_a_time_limit(pg_db, monkeypatch):
    c.run_psql("CREATE TABLE public.v (id int); INSERT INTO public.v VALUES (1), (2);")
    calls, real = [], common_pk.run_object_sql
    monkeypatch.setattr(common_pk, "run_object_sql", lambda sql, what, log, options="": calls.append(what) or real(sql, what, log, options))
    monkeypatch.setattr(common_pk, "table_pk_errors", dict)
    store = type("S", (), {"read": lambda self, s, t, k: "ALTER TABLE public.v ADD CONSTRAINT pk_v PRIMARY KEY (id);"})()
    assert [r["status"] for r in common_pk.apply_primary_keys(store, [("public", "v")])] == ["APPLIED"]
    assert calls == ["primary key of public.v"] and common_pk.existing_primary_keys()[("public", "v")] == ["id"]


# ---------------------------------------------------------------- probes through the index
FK_DDL = ("CREATE SCHEMA g; CREATE TABLE g.p (id int PRIMARY KEY, code char(3) UNIQUE, n int); CREATE UNIQUE INDEX ON g.p (n) WHERE n > 0; "
          "CREATE TABLE g.t (id int PRIMARY KEY, p bigint, code varchar(3), boss int, "
          "CONSTRAINT fk_p FOREIGN KEY (p) REFERENCES g.p(id), CONSTRAINT fk_code FOREIGN KEY (code) REFERENCES g.p(code), "
          "CONSTRAINT fk_boss FOREIGN KEY (boss) REFERENCES g.t(id));")


def _load(path, **kw):
    o6.META_CACHE.clear()
    job = {"uri": str(path), "target_schema": "g", "target_table": "t", "size_bytes": path.stat().st_size, "size_mb": 0.01, "filename": path.name, "file_format": "gzip"}
    return o6.load_single_file(job, worker_id=1, **{"chunk_min_mb": 0, "delta_rows": 0, **kw})


@pytest.mark.integration
def test_a_foreign_key_is_probed_through_the_index_only_when_the_types_allow_it(pg_db):
    c.run_psql(FK_DDL)
    meta = lp.load_table_meta("g", "t")
    # char(3) = varchar(3) is compared as text: the index cannot serve it, so it must not be forced
    assert {f["name"]: f["parent_indexed"] for f in meta["fks"]} == {"fk_p": True, "fk_code": False, "fk_boss": True}
    plan, _ = pl.plan_load(meta, ["id", "p", "code", "boss"])
    sql = pl.staged_validate("g", "t", ["id", "p", "code", "boss"], meta, plan)
    guarded = [part.split("enable_seqscan TO DEFAULT")[0] for part in sql.split("enable_seqscan = off;")[1:]]
    assert len(guarded) == 2 and not any("fk_code" in g for g in guarded) and "_fkmiss" in "".join(guarded)
    assert "FROM _stg p" not in "".join(guarded)                                  # staged rows are never compared with each other inside the guard
    assert sql.count("ANALYZE _stg;") == 1


@pytest.mark.integration
@pytest.mark.parametrize("mode", [{"chunk_rows": 0}, {"chunk_rows": 4}, {"chunk_rows": 4, "delta_rows": 4}])
def test_foreign_keys_self_references_and_updates_give_the_same_result_as_before(pg_db, gz_file, mode):
    pl.ensure_reject_table()
    c.run_psql(FK_DDL + "INSERT INTO g.p VALUES (1, 'a', 1), (2, 'b', 2); INSERT INTO g.t VALUES (1, 1, 'a', NULL), (2, 1, 'a', 1);")
    out = _load(gz_file("a.csv.gz", "id,p,code,boss\n1,2,b,\n10,1,a,1\n11,1,a,10\n12,9,a,\n13,1,z,\n14,1,a,99\n"), **mode)
    assert (out.status, out.inserted, out.updated, out.rejected) == ("SUCCESS", 2, 1, 3), out.error
    q = lambda s: c.run_psql(s, tuples_only=True, unaligned=True)
    assert q("SELECT string_agg(concat_ws(':', id, p, trim(code), boss), ',' ORDER BY id) FROM g.t") == "1:2:b,2:1:a:1,10:1:a:1,11:1:a:10"
    assert q("SELECT string_agg(row_no || split_part(detail, ' ', 1), ',' ORDER BY row_no) FROM sweep_ctl.load_rejects") == "4fk_p,5fk_code,6fk_boss"


@pytest.mark.integration
def test_a_big_first_load_of_a_table_that_references_itself_stays_fast(pg_db, tmp_path):
    pl.ensure_reject_table()
    c.run_psql("CREATE SCHEMA g; CREATE TABLE g.t (id int PRIMARY KEY, boss int REFERENCES g.t(id));")
    p = tmp_path / "a.csv.gz"
    p.write_bytes(gzip.compress(("id,boss\n" + "".join(f"{i},{max(1, i // 2)}\n" for i in range(1, 60001))).encode()))
    t = time.time()
    out = _load(p, chunk_rows=0)
    assert (out.status, out.inserted, out.rejected) == ("SUCCESS", 60000, 0), out.error
    assert time.time() - t < 30                                                     # row by row against each other: 3.6 billion comparisons


@pytest.mark.integration
def test_the_guard_gives_back_the_settings_it_found(pg_db):
    sql = ("BEGIN;\nSET LOCAL temp_file_limit = '5GB';\n" + lp.probe_guard_begin_sql() + "SELECT current_setting('temp_file_limit') || current_setting('enable_seqscan');\n"
           + lp.probe_guard_end_sql() + "SELECT current_setting('temp_file_limit') || current_setting('enable_seqscan') || current_setting('enable_hashjoin');\nCOMMIT;\n")
    assert [x for x in c.run_psql(sql, tuples_only=True, unaligned=True).splitlines() if "GB" in x] == ["100GBoff", "5GBonon"]


@pytest.mark.integration
def test_a_vsam_load_that_waits_on_a_lock_says_so(repo):  # noqa: F811
    repo_dir, data, envv = repo
    write_csv(data / "FDICSWP_SWP_BCSXREF_FLAT_20240101.csv", ["ref_id", "ref_name", "ref_date"], [[i, f"x{i}", "2024-01-01"] for i in range(1, 6)])
    run_steps(repo_dir, envv, STEPS[:6])
    table = c.run_psql("SELECT string_agg(format('%I.%I', table_schema, table_name), ', ') FROM information_schema.tables WHERE table_name LIKE '%xref%' AND table_schema NOT LIKE 'sweep%'",
                       tuples_only=True, unaligned=True)
    lock = subprocess.Popen([c.PSQL_BIN, "-X", "-w", "-h", c.PGHOST, "-p", str(c.PGPORT), "-U", c.PGUSER, "-d", c.PGDATABASE, "-c", f"LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE; SELECT pg_sleep(9)"],
                            env=c.psql_env(), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(0.5)
    r = subprocess.run([sys.executable, "-m", f"track_vsam.{STEPS[6]}"], cwd=repo_dir, env=dict(envv, SWEEP_STALL_WARN_MIN="0.02"), capture_output=True, text=True, timeout=120)
    out = r.stdout + r.stderr
    assert lock.wait(timeout=30) == 0 and r.returncode == 0, out[-3000:]
    assert "no progress for" in out and "Lock:relation" in out, out[-3000:]


# ---------------------------------------------------------------- reset-table --reload
def _reset(**kw):
    return rs.reset_table_cmd("app.t", "bronze", **{"confirm": "app.t", "reload": True, "run": lambda cmd, **k: subprocess.CompletedProcess(cmd, 0), **kw})


@pytest.fixture()
def table(env, monkeypatch):  # noqa: F811
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.t (id int PRIMARY KEY, v text);")
    env.tables({"table": "t"})
    env.load({"t": {"a.csv.gz": "id,v\n1,a\n", "b.csv.gz": "id,v\n2,b\n"}})
    monkeypatch.setattr(rs, "ORACLE_OUTPUTS_DIR", env.tmp / "outputs")
    return env


@pytest.mark.integration
@pytest.mark.parametrize("break_it", [lambda p: p.unlink(), lambda p: p.write_bytes(b"")])
def test_a_missing_or_empty_file_stops_the_reload_before_the_table_is_emptied(table, break_it):
    break_it(table.tmp / "data" / "b.csv.gz")
    with pytest.raises(sl.LayerError, match="b.csv.gz.*Nothing was changed"):
        _reset()
    assert table.b("SELECT count(*) FROM app.t") == "2"


@pytest.mark.integration
def test_the_preview_lists_the_files_and_warns_about_several_files_and_running_work(table, capsys):
    assert _reset(dry_run=True) == 0
    out = capsys.readouterr().out
    assert "Files to load into app.t (2)" in out and "a.csv.gz" in out and "modified 20" in out and "OLD snapshot" in out
    assert "is working right now" not in out
    other = subprocess.Popen([c.PSQL_BIN, "-X", "-w", "-h", c.PGHOST, "-p", str(c.PGPORT), "-U", c.PGUSER, "-d", table.dbs["bronze"], "-c",
                              "SELECT pg_sleep(20) /* a load */"], env=c.psql_env(), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(1.8)
        assert _reset(dry_run=True) == 0
        out = capsys.readouterr().out
        assert "is working right now" in out and "a load" in out
    finally:
        psql(table.dbs["bronze"], "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND query LIKE '%a load%' AND pid <> pg_backend_pid()")
        other.wait(timeout=10)
    assert _reset() == 0 and table.b("SELECT count(*) FROM app.t") == "0"
