import os

import pytest

import engine.core.sweep_common as c


def test_version_is_6_0_0():
    assert c.__version__ == "7.4.4"


@pytest.mark.parametrize("line,expected", [
    ("export A=1", ("A", "1")),
    ("A=1", ("A", "1")),
    ("A = 'x y' ", ("A", "x y")),
    ('A="x y"', ("A", "x y")),
    ("B=1=2", ("B", "1=2")),
    ("  # comment", None),
    ("", None),
    ("novalue", None),
    ("=x", None),
])
def test_parse_env_line(line, expected):
    assert c.parse_env_line(line) == expected


def test_env_file_does_not_override_real_environment(tmp_path, monkeypatch):
    f = tmp_path / "sweep.env"
    f.write_text("export SWEEP_TEST_VAR=from_file\nexport SWEEP_TEST_ONLY_FILE=1\n")
    monkeypatch.setenv("SWEEP_TEST_VAR", "from_shell")
    monkeypatch.delenv("SWEEP_TEST_ONLY_FILE", raising=False)
    c.load_env_file(f)
    assert os.environ["SWEEP_TEST_VAR"] == "from_shell"      # operator export wins
    assert os.environ["SWEEP_TEST_ONLY_FILE"] == "1"         # file fills gaps
    monkeypatch.delenv("SWEEP_TEST_ONLY_FILE", raising=False)


def test_has_db_auth(monkeypatch, tmp_path):
    monkeypatch.setattr(c, "PGPASSWORD", "")
    monkeypatch.delenv("SWEEP_ALLOW_NO_PASSWORD", raising=False)
    monkeypatch.delenv("PGSERVICE", raising=False)
    monkeypatch.setenv("PGPASSFILE", str(tmp_path / "missing"))
    assert c.has_db_auth() is False
    with pytest.raises(RuntimeError):
        c.check_db_credentials()
    (tmp_path / "pgpass").write_text("*:*:*:*:pw\n")
    monkeypatch.setenv("PGPASSFILE", str(tmp_path / "pgpass"))
    assert c.has_db_auth() is True
    monkeypatch.setenv("PGPASSFILE", str(tmp_path / "missing"))
    monkeypatch.setenv("SWEEP_ALLOW_NO_PASSWORD", "1")
    assert c.has_db_auth() is True
    monkeypatch.delenv("SWEEP_ALLOW_NO_PASSWORD")
    monkeypatch.setattr(c, "PGPASSWORD", "secret")
    assert c.has_db_auth() is True


def test_psql_env_merges_options_and_tags_sessions(monkeypatch):
    monkeypatch.delenv("PGOPTIONS", raising=False)
    env = c.psql_env({"PGOPTIONS": "-c statement_timeout=0"}, options="-c synchronous_commit=off")
    assert "standard_conforming_strings=on" in env["PGOPTIONS"]
    assert "synchronous_commit=off" in env["PGOPTIONS"]
    assert "statement_timeout=0" in env["PGOPTIONS"]
    assert env["PGAPPNAME"] == c.PSQL_APP_NAME


def test_quoting_helpers():
    assert c.q('we"ird') == '"we""ird"'
    assert c.lit("it's") == "'it''s'"
    assert c.lit(None) == "NULL"
    assert c.lit("a\\b") == "'a\\b'"             # backslash stays literal (standard_conforming_strings=on)
    assert c.lit("a\x00b") == "'ab'"             # NUL cannot be stored


@pytest.mark.parametrize("args,expected", [
    (("VARCHAR2", 100, "", ""), "varchar(100)"),
    (("CHAR", 3, "", ""), "char(3)"),
    (("NUMBER", "", 4, 0), "smallint"),
    (("NUMBER", "", 9, 0), "integer"),
    (("NUMBER", "", 18, 0), "bigint"),
    (("NUMBER", "", 22, 0), "numeric(22,0)"),
    (("NUMBER", "", 12, 2), "numeric(12,2)"),
    (("NUMBER", "", "", ""), "numeric"),
    (("DATE", "", "", ""), "timestamp(0)"),
    (("TIMESTAMP(6) WITH TIME ZONE", "", "", ""), "timestamptz"),
    (("CLOB", "", "", ""), "text"),
    (("BLOB", "", "", ""), "bytea"),
    (("SOMETHING_ELSE", "", "", ""), "text"),
])
def test_oracle_to_pg(args, expected):
    assert c.oracle_to_pg(*args) == expected


def test_split_bounds_respects_parens_and_quotes():
    assert c.split_bounds("1, 'a,b', f(2,3), 4") == ["1", "'a,b'", "f(2,3)", "4"]


def test_bound_pg():
    assert c.bound_pg("MAXVALUE") == "MAXVALUE"
    assert c.bound_pg("TO_DATE(' 2024-01-01 00:00:00', 'SYYYY-MM-DD HH24:MI:SS')") == "'2024-01-01'"


def test_child_name_is_capped_at_63():
    assert len(c.child_name("t" * 50, "p" * 50)) == 63


def test_exception_groups_are_tuples_of_exception_types():
    for grp in (c.PARSE_ERRORS, c.DB_ERRORS, c.FILE_READ_ERRORS, c.AWS_ERRORS):
        assert all(issubclass(e, Exception) for e in grp)
    assert RuntimeError in c.DB_ERRORS and OSError in c.FILE_READ_ERRORS


def test_postgres_version_check(monkeypatch):
    monkeypatch.setattr(c, "run_psql", lambda *a, **k: "150004\n")
    with pytest.raises(RuntimeError, match="PostgreSQL 15 is too old.*16 or later"):
        c.check_postgres_version()
    monkeypatch.setattr(c, "run_psql", lambda *a, **k: "170002")
    assert c.check_postgres_version() == 17
    monkeypatch.setattr(c, "run_psql", lambda *a, **k: "160000")
    assert c.check_postgres_version() == 16


def test_summary_block_is_one_aligned_record():
    text = c.format_summary("step.py", ["Files", ("planned", 1234), ("  - failed", 0), "Time", ("elapsed (seconds)", 3.5), ("verdict", "PASS")])
    lines = text.splitlines()
    assert lines[0] == "SUMMARY - step.py" and lines[1] == lines[-1] and set(lines[1].strip()) == {"="}
    value_lines = [ln for ln in lines if " . " in ln or ln.rstrip().endswith(("1,234", "0", "3.5", "PASS"))]
    assert len({len(ln) for ln in lines[2:-1] if ln.strip() not in ("Files", "Time")}) == 1        # values line up
    assert any(ln.endswith("1,234") for ln in value_lines)


def test_user_facing_text_says_python3_not_python():
    import re
    from pathlib import Path
    root = Path(c.__file__).resolve().parent
    bad = []
    for f in list(root.glob("*.py")) + list(root.glob("oracle/*.py")) + list(root.glob("vsam/*.py")):
        for n, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
            if re.search(r"""["'`][^"'`]*\bpython (sweep|sweep_bg|-m|oracle|vsam)\b""", line):
                bad.append(f"{f.name}:{n}: {line.strip()}")
    assert not bad, "\n".join(bad)


def test_env_files_are_looked_up_in_env_first_then_the_project_root(tmp_path):
    import engine.core.sweep_common as sc
    (tmp_path / "env").mkdir()
    assert sc.resolve_env_file("sweep.silver.env", tmp_path) == tmp_path / "env" / "sweep.silver.env"        # none exists: where to create it
    (tmp_path / "sweep.silver.env").write_text("x")
    assert sc.resolve_env_file("sweep.silver.env", tmp_path) == tmp_path / "sweep.silver.env"                # an older set-up in the root keeps working
    (tmp_path / "env" / "sweep.silver.env").write_text("y")
    assert sc.resolve_env_file("sweep.silver.env", tmp_path) == tmp_path / "env" / "sweep.silver.env"        # env/ wins


def test_one_shared_list_of_schemas_that_are_out_of_scope():
    import engine.core.sweep_common as sc
    assert set(sc.EXCLUDED_SCHEMAS) == {"pg_catalog", "information_schema", "pg_toast", "public", "sweep_ctl", "sweep_delta", "sweep_meta", "sweep_stage"}
    assert sc.EXCLUDED_SCHEMAS_SQL.startswith("('pg_catalog'") and "'public'" in sc.EXCLUDED_SCHEMAS_SQL
    import engine.pipeline.sweep_objects as so
    import engine.evolution.sweep_fwd_ddl as fd
    assert so.SYSTEM_SCHEMAS == sc.EXCLUDED_SCHEMAS == fd.SYSTEM_SCHEMAS                   # no private copy any more


def test_a_single_file_load_has_no_time_limit_by_default(monkeypatch):
    """7.4.3: SWEEP_LOAD_TIMEOUT defaults to 0 (no limit) and is read from the environment (env/sweep.env)."""
    import engine.core.sweep_common as sc
    monkeypatch.delenv("SWEEP_LOAD_TIMEOUT", raising=False)
    assert int(__import__("os").getenv("SWEEP_LOAD_TIMEOUT", "0") or 0) == 0 and sc.LOAD_TIMEOUT == 0
    assert "SWEEP_LOAD_TIMEOUT" in (sc.BASE_DIR / "env" / "sweep.env.sample").read_text()


def test_file_retry_reloads_on_a_transient_error_only_and_gives_up_after_the_limit():
    """7.4.4: a stream error / lost connection retries the file from the start; a data error never does."""
    from engine.pipeline.sweep_loadpipe import is_transient_error, retry_file_load

    class Log:
        def __init__(self):
            self.lines = []

        def warning(self, m, *a):
            self.lines.append(m)

    for msg in ("data feed failed: source stream failed (exit 1): download failed: s3://b/k to - (\"Connection broken: ConnectionResetError(104, 'Connection reset by peer')\")",
                "psql:<stdin>:2000077: FATAL:  terminating connection due to administrator command\npsql:<stdin>:2000077: SSL connection has been closed unexpectedly",
                "gzip: stdin: unexpected end of file", "connection to server was lost"):
        assert is_transient_error(msg), msg
    for msg in ("", "duplicate key value violates unique constraint", "23 row(s) rejected", "NOT NULL column(s) without a default are absent"):
        assert not is_transient_error(msg), msg

    calls, waits, log = [], [], Log()
    outcomes = iter(["source stream failed: Connection reset by peer", "connection to server was lost", ""])
    res, n = retry_file_load(lambda: calls.append(1) or next(outcomes), "f.csv.gz", lambda r: r, log, retries=2, pause=5, sleep=waits.append)
    assert (res, n, len(calls)) == ("", 3, 3) and waits == [5, 10] and len(log.lines) == 2 and "retry 1/2" in log.lines[0]       # pause doubles
    calls.clear()
    res, n = retry_file_load(lambda: calls.append(1) or "source stream failed", "f", lambda r: r, Log(), retries=2, pause=0, sleep=lambda s: None)
    assert n == 3 and len(calls) == 3 and res == "source stream failed"                                                     # gives up after N retries
    calls.clear()
    res, n = retry_file_load(lambda: calls.append(1) or "3 rows rejected: constraint violation", "f", lambda r: r, Log(), retries=2, pause=0, sleep=lambda s: None)
    assert n == 1 and len(calls) == 1                                                                                          # a data error is never retried
    calls.clear()
    res, n = retry_file_load(lambda: calls.append(1) or "connection reset", "f", lambda r: r, Log(), retries=0, pause=0, sleep=lambda s: None)
    assert n == 1                                                                                                              # SWEEP_FILE_RETRIES=0: no retry


def test_file_retry_settings_come_from_the_environment(monkeypatch):
    from engine.pipeline.sweep_loadpipe import file_retry_settings
    monkeypatch.delenv("SWEEP_FILE_RETRIES", raising=False)
    monkeypatch.delenv("SWEEP_FILE_RETRY_PAUSE", raising=False)
    assert file_retry_settings() == (2, 30.0)
    monkeypatch.setenv("SWEEP_FILE_RETRIES", "5")
    monkeypatch.setenv("SWEEP_FILE_RETRY_PAUSE", "1.5")
    assert file_retry_settings() == (5, 1.5)
    monkeypatch.setenv("SWEEP_FILE_RETRIES", "abc")
    assert file_retry_settings()[0] == 2
