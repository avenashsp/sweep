"""Integration tests against a real PostgreSQL (skipped automatically when none is reachable)."""

import pytest

import engine.core.sweep_common as c
from track_oracle import oracle_06_load_data as o6

pytestmark = pytest.mark.integration

WEIRD = "logs it's; $(touch PWNED).csv.gz"


def test_run_psql_and_query_helpers(pg_db):
    assert c.run_psql("SELECT 1", tuples_only=True) == "1"
    assert c.query_db_rows("show standard_conforming_strings") == ["on"]
    # multi-line, trailing '--' comment, embedded newline: all preserved
    rows = c.query_db_dicts("SELECT 1 AS a, E'x\\ny' AS b -- trailing comment\n;")
    assert rows == [{"a": "1", "b": "x\ny"}]


def test_sessions_are_tagged_for_safe_kill_db(pg_db):
    assert c.run_psql("SHOW application_name", tuples_only=True) == c.PSQL_APP_NAME


def test_statement_errors_raise_and_do_not_retry(pg_db):
    with pytest.raises(RuntimeError, match="does_not_exist"):
        c.run_psql("SELECT * FROM does_not_exist")


def test_timeout_raises(pg_db):
    with pytest.raises(RuntimeError, match="timed out"):
        c.run_psql("SELECT pg_sleep(10)", timeout=1)


def test_unreachable_server_fails_fast_when_retries_disabled(monkeypatch):
    monkeypatch.setattr(c, "PGPORT", "1")
    monkeypatch.setattr(c, "CONNECT_RETRIES", 0)
    with pytest.raises(RuntimeError):
        c.run_subprocess_checked(c.psql_base_args("postgres") + ["-c", "select 1"], env=c.psql_env(),
                                 retries=0, timeout=20)


def test_run_psql_script_timeout_kills_the_pipeline(pg_db):
    with pytest.raises(RuntimeError, match="timed out"):
        c.run_psql_script("SELECT pg_sleep(10);", timeout=1)


def _make_table(schema, table, ddl_cols):
    c.run_psql(f'CREATE SCHEMA IF NOT EXISTS "{schema}"; CREATE TABLE "{schema}"."{table}" ({ddl_cols});')


def _job(path, schema, table):
    return {"uri": str(path), "target_schema": schema, "target_table": table, "size_bytes": path.stat().st_size,
            "size_mb": 0.01, "filename": path.name, "file_format": "gzip"}


def test_oracle_load_handles_hostile_filenames_without_executing_them(pg_db, gz_file, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _make_table("s1", "logs", "log_id int, msg text")
    p = gz_file(WEIRD, "log_id,msg\n1,a\n2,b\n")
    out = o6.load_single_file(_job(p, "s1", "logs"), worker_id=1)
    assert (out.status, out.error) == ("SUCCESS", "") and out.rows == 2
    assert not (tmp_path / "PWNED").exists()
    assert c.run_psql("SELECT count(*) FROM s1.logs", tuples_only=True) == "2"
    assert c.run_psql(f"SELECT count(*) FROM {c.ORACLE_LOAD_LOG_TABLE}", tuples_only=True) == "1"


def test_oracle_load_is_atomic_when_stream_is_truncated(pg_db, tmp_path):
    _make_table("s1", "t", "a int, b int")
    bad = tmp_path / "bad.csv.gz"
    import gzip
    good = gzip.compress(("a,b\n" + "".join(f"{i},{i}\n" for i in range(5000))).encode())
    bad.write_bytes(good[: len(good) // 2])                    # truncated gzip -> pipeline fails mid-stream
    out = o6.load_single_file(_job(bad, "s1", "t"), worker_id=1)
    assert out.status == "FAILED" and out.error
    assert c.run_psql("SELECT count(*) FROM s1.t", tuples_only=True) == "0"            # nothing committed
    assert c.run_psql(f"SELECT count(*) FROM {c.ORACLE_LOAD_LOG_TABLE}", tuples_only=True) == "0"


def test_oracle_load_missing_column_fails_cleanly(pg_db, gz_file):
    _make_table("s1", "t2", "a int")
    p = gz_file("x.csv.gz", "a,nope\n1,2\n")
    out = o6.load_single_file(_job(p, "s1", "t2"), worker_id=1)
    assert out.status == "FAILED" and "nope" in out.error


def test_lookup_failures_are_not_mistaken_for_empty_or_pkless(pg_db, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("connection lost")
    monkeypatch.setattr(o6, "run_psql", boom)
    with pytest.raises(RuntimeError):
        o6.is_table_empty("s1", "t")
    o6.PK_CACHE.clear()
    with pytest.raises(RuntimeError):
        o6.get_table_pk_columns("s1", "t")
    assert not o6.PK_CACHE                                       # failure was not cached as "no PK"


def test_vsam_load_log_rows_are_keyed_by_uri_and_schema(pg_db):
    from track_vsam import vsam_07_load_data as v6
    v6.write_load_log("s3://b/f.csv", "bss01104", "t", 10, 5, 0.5, 1)
    v6.write_load_log("s3://b/f.csv", "bcs", "t", 10, 7, 0.5, 1)
    v6.write_load_log("s3://b/f.csv", "bcs", "t", 10, 9, 0.5, 1)          # upsert, not a duplicate
    rows = sorted(c.query_db_rows(f"SELECT uri || '|' || target_schema || '|' || loaded_rows FROM {c.VSAM_LOAD_LOG_TABLE}"))
    assert rows == ["s3://b/f.csv|bcs|9", "s3://b/f.csv|bss01104|5"]      # the real uri, no '#schema' suffix


def test_vsam_failed_log_write_raises(pg_db):
    from track_vsam import vsam_07_load_data as v6
    c.run_psql(f"DROP TABLE {c.VSAM_LOAD_LOG_TABLE}")
    with pytest.raises(RuntimeError):
        v6.write_load_log("s3://b/f.csv", "bcs", "t", 1, 1, 0.1, 1)


def _sleeper(pg_db, label):
    import subprocess
    return subprocess.Popen(
        [c.PSQL_BIN, "-X", "-w", "-h", c.PGHOST, "-p", str(c.PGPORT), "-U", c.PGUSER, "-d", pg_db, "-c", "SELECT pg_sleep(30)"],
        env=dict(c.psql_env(), PGAPPNAME=label), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _wait_sessions(labels):
    import time
    cond = ", ".join(c.lit(x) for x in labels)
    for _ in range(100):
        if c.run_psql(f"SELECT count(*) FROM pg_stat_activity WHERE application_name IN ({cond}) AND query LIKE 'SELECT pg_sleep(30)%'", tuples_only=True) == str(len(labels)):
            return
        time.sleep(0.1)
    raise AssertionError("the test sessions did not start")


@pytest.fixture
def sessions(pg_db, tmp_path, monkeypatch):
    """Sessions of job a, job b, a terminal load and a foreign application + a registry with a, b and a job of an older version."""
    import json
    import engine.monitor.sweep_jobs as sweep_jobs
    reg = tmp_path / "jobs.json"
    monkeypatch.setattr(sweep_jobs, "JOBS_METADATA_FILE", reg)
    job = lambda **k: {"pid": 0, "status": "RUNNING", "started_at": "2026-01-01T00:00:00", **k}      # noqa: E731
    reg.write_text(json.dumps({"a": job(db_label="sweep/0000000a"), "b": job(db_label="sweep/0000000b"), "old": job()}))
    procs = {k: _sleeper(pg_db, v) for k, v in {"a": "sweep/0000000a", "b": "sweep/0000000b", "terminal": "sweep", "foreign": "sweeper_app"}.items()}
    try:
        _wait_sessions(["sweep/0000000a", "sweep/0000000b", "sweep", "sweeper_app"])
        yield procs
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()


def _alive(procs):
    import time
    time.sleep(0.7)
    return sorted(k for k, p in procs.items() if p.poll() is None)


def test_kill_db_with_a_name_ends_only_the_sessions_of_that_job(sessions, capsys):
    from engine.monitor.sweep_jobs import stop_jobs
    stop_jobs("a", kill_pg_backends=True)
    assert _alive(sessions) == ["b", "foreign", "terminal"]
    out = capsys.readouterr().out
    assert "Ended 1 database session(s)." in out and "--all-sessions" in out and "'old'" not in out


def test_kill_db_leaves_terminal_sessions_alone_and_names_jobs_without_a_label(sessions, capsys):
    from engine.monitor.sweep_jobs import stop_jobs
    stop_jobs(kill_pg_backends=True)
    assert _alive(sessions) == ["foreign", "terminal"]
    out = capsys.readouterr().out
    assert "Ended 2 database session(s)." in out and "Job 'old' was started by a version before 8.34" in out


def test_all_sessions_needs_the_typed_confirmation(sessions, capsys, monkeypatch):
    import builtins
    import json
    import sys
    import sweep
    import engine.monitor.sweep_jobs as sweep_jobs

    def no_tty(_):
        raise EOFError
    monkeypatch.setattr(sys, "argv", ["sweep.py", "stop", "--all-sessions"])
    for answer in (no_tty, lambda _: "yes"):
        monkeypatch.setattr(builtins, "input", answer)
        with pytest.raises(SystemExit) as e:
            sweep.main()
        assert e.value.code == 1
    assert _alive(sessions) == ["a", "b", "foreign", "terminal"]
    assert json.loads(sweep_jobs.JOBS_METADATA_FILE.read_text())["a"]["status"] == "RUNNING"      # the jobs were not stopped either
    out = capsys.readouterr().out
    assert "sweep/0000000a" in out and "sweeper_app" not in out
    monkeypatch.setattr(builtins, "input", lambda _: "END ALL SESSIONS")
    sweep.main()
    assert _alive(sessions) == ["foreign"]


def test_a_background_job_and_its_child_processes_carry_the_label_of_the_registry(pg_db, tmp_path, monkeypatch):
    import json
    import sys
    import time
    import engine.monitor.sweep_jobs as sweep_jobs
    name = "label_test_job"
    child = ("import sys; sys.path.insert(0, %r); import engine.core.sweep_common as c; c.PGDATABASE = %r; "
             "print('LABEL=' + c.run_psql('SHOW application_name', tuples_only=True))") % (str(c.BASE_DIR), pg_db)
    # the job starts a second process, as chain and run-all do
    cmd = [sys.executable, "-c", f"import subprocess, sys; sys.exit(subprocess.call([sys.executable, '-c', {child!r}]))"]
    for d in ("ORACLE_LOGS_DIR", "VSAM_LOGS_DIR"):
        monkeypatch.setattr(sweep_jobs, d, tmp_path)
    monkeypatch.setattr(sweep_jobs, "make_symlink", lambda *a: None)
    sweep_jobs.start_background_job(name, cmd)
    try:
        info = json.loads(sweep_jobs.JOBS_METADATA_FILE.read_text())[name]
        for _ in range(150):
            text = c.Path(info["log_file"]).read_text() if c.Path(info["log_file"]).exists() else ""
            if "END JOB" in text:
                break
            time.sleep(0.1)
        time.sleep(0.5)
        assert f"LABEL={info['db_label']}" in text and info["db_label"].startswith("sweep/")
        assert json.loads(sweep_jobs.JOBS_METADATA_FILE.read_text())[name]["db_label"] == info["db_label"]      # kept when the job ends
    finally:
        with sweep_jobs.registry_transaction() as reg:
            reg.pop(name, None)


def test_the_stall_report_also_shows_the_sessions_of_background_jobs(sessions):
    assert sum("pg_sleep(30)" in ln for ln in c.stall_report()) == 3                  # a, b and the terminal; not the foreign one

