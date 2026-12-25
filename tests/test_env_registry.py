"""The settings file (one for all layers since 8.35): the registry and the code agree, the sample holds the offered variables; `check` lists every variable."""
import ast
import os
import re
import subprocess
import sys
from pathlib import Path


import engine.core.sweep_common as sc

ROOT = Path(__file__).resolve().parent.parent
PREFIXES = ("SWEEP_", "VSAM_", "ORACLE_")
SAMPLE = ROOT / "settings" / "sweep_settings.env.sample"
OFFERED = [n for _, names in sc.ENV_SECTIONS for n in names]


def test_the_sample_holds_exactly_the_offered_variables_in_order():
    assert len(OFFERED) == len(set(OFFERED)) == 44 and list(sc.ENV_SECTIONS[-1][1]) == sorted(sc.ENV_SECTIONS[-1][1])
    reg = {r[1]: r[2] for r in sc.ENV_REGISTRY}
    assert all(n in reg or n.startswith(("PG", "AWS_")) or n in sc.ENV_HIDDEN_NAMES for n in OFFERED)
    text = SAMPLE.read_text()
    got = [sc.parse_env_line(ln) for ln in text.splitlines() if sc.parse_env_line(ln)]
    assert [n for n, _ in got] == OFFERED
    assert not re.search(r"^\s*#\s*(export\s+)?[A-Z][A-Z0-9_]*=", text, re.M)          # no commented-out variables
    assert all(v == reg[n] for n, v in got if n in reg)
    assert all(v == "" for n, v in got if n.startswith("PGDATABASE_"))                  # no database name is ever suggested
    for title, _ in sc.ENV_SECTIONS:
        assert "# " + title in text.splitlines()
    assert not (ROOT / "env").exists() or not list((ROOT / "env").glob("*.sample"))


def test_no_database_name_is_built_in():
    """The names change from one installation to the next: only the settings file has them."""
    old = re.compile("SWEEP" + r"(B|S|GB|G)\b")
    for f in [*ROOT.glob("*.py"), *ROOT.glob("*.json"), *ROOT.glob("*.sql"), *ROOT.glob("engine/**/*.py"), *ROOT.glob("track_*/*.py"), *ROOT.glob("docs/*.md"), ROOT / "README.md"]:
        assert not old.search(f.read_text(encoding="utf-8")), f
    assert "database" not in (ROOT / "sweep_layers.json").read_text().replace("database per layer", "").replace("database names", "")


def test_every_setting_the_code_reads_is_registered():
    known = {r[1] for r in sc.ENV_REGISTRY} | sc.ENV_INTERNAL
    found = {}
    for f in ROOT.rglob("*.py"):
        rel = f.relative_to(ROOT).as_posix()
        if rel.startswith(("tests/", "package/", ".")) or "__pycache__" in rel or "/." in rel:
            continue
        for n in ast.walk(ast.parse(f.read_text())):
            if isinstance(n, ast.Constant) and isinstance(n.value, str) and re.fullmatch(r"[A-Z][A-Z0-9_]+", n.value) and n.value.startswith(PREFIXES):
                found.setdefault(n.value, rel)
    missing = {k: v for k, v in found.items() if k not in known}
    assert not missing, f"read by the code but not in sweep_common.ENV_REGISTRY (add it): {missing}"


def test_the_registry_defaults_match_the_code():
    from track_oracle import oracle_06_load_data as o6
    from track_oracle import oracle_06_delta as d
    from engine.pipeline.sweep_loadpipe import ALT_KEY_TEMP_LIMIT_GB, DEFAULT_STAGING_MIN_MB, file_retry_settings
    reg = {r[1]: r[2] for r in sc.ENV_REGISTRY}
    assert str(o6.DEFAULT_CHUNK_ROWS) == reg["SWEEP_CHUNK_ROWS"] and str(int(o6.DEFAULT_CHUNK_MIN_MB)) == reg["SWEEP_CHUNK_MIN_MB"]
    assert str(o6.DEFAULT_MAX_REJECTS) == reg["SWEEP_MAX_REJECTS"] and o6.DEFAULT_TRIGGER_MODE == reg["SWEEP_TRIGGER_MODE"]
    assert (o6.DEFAULT_FAST_BULK, o6.DEFAULT_PLAIN_INSERT) == (False, False) and reg["SWEEP_FAST_BULK"] == reg["SWEEP_PLAIN_INSERT"] == "0"
    assert str(sc.DEFAULT_PSQL_TIMEOUT) == reg["SWEEP_PSQL_TIMEOUT"] and str(sc.LOAD_TIMEOUT) == reg["SWEEP_LOAD_TIMEOUT"]
    assert str(sc.CONNECT_RETRIES) == reg["SWEEP_CONNECT_RETRIES"] and f"{sc.STALL_WARN_MIN:g}" == reg["SWEEP_STALL_WARN_MIN"]
    assert str(sc.DEFAULT_WORKERS) == reg["ORACLE_WORKERS"]
    assert str(int(DEFAULT_STAGING_MIN_MB)) == reg["SWEEP_STAGING_MIN_MB"] and d.DEFAULT_DELTA_WORK_MEM == reg["SWEEP_DELTA_WORK_MEM"]
    assert str(d.delta_batch_rows({})) == reg["SWEEP_DELTA_BATCH_ROWS"]
    assert str(ALT_KEY_TEMP_LIMIT_GB) == reg["SWEEP_ALT_KEY_TEMP_LIMIT_GB"]
    retries, pause = file_retry_settings()
    assert (str(retries), f"{pause:g}") == (reg["SWEEP_FILE_RETRIES"], reg["SWEEP_FILE_RETRY_PAUSE"]) or os.environ.get("SWEEP_FILE_RETRIES")


def _run(args, **env):
    e = {k: v for k, v in os.environ.items() if not k.startswith(("SWEEP_", "ORACLE_", "VSAM_"))}
    e.update(env, PYTHONPATH=str(ROOT))
    return subprocess.run([sys.executable, *args], cwd=ROOT, env=e, capture_output=True, text=True)


def test_the_flag_defaults_follow_the_env_variables_and_a_bad_value_is_a_clear_message():
    out = _run(["-m", "track_oracle.oracle_06_load_data", "--help"], SWEEP_CHUNK_ROWS="12345", SWEEP_MAX_REJECTS="7").stdout
    assert "12,345" in out and "default 7" in out
    bad = _run(["-m", "track_oracle.oracle_06_load_data", "--help"], SWEEP_TRIGGER_MODE="bogus")
    assert bad.returncode != 0 and "SWEEP_TRIGGER_MODE must be one of auto, replica, disable" in (bad.stderr + bad.stdout)
    bad = _run(["-m", "track_oracle.oracle_06_load_data", "--help"], SWEEP_FAST_BULK="maybe")
    assert bad.returncode != 0 and "SWEEP_FAST_BULK must be 1 or 0" in (bad.stderr + bad.stdout)
    bad = _run(["-m", "track_oracle.oracle_06_load_data", "--help"], SWEEP_CHUNK_ROWS="lots")
    assert bad.returncode != 0 and "SWEEP_CHUNK_ROWS must be a whole number" in (bad.stderr + bad.stdout)
    bad = _run(["sweep.py", "--version"], SWEEP_PSQL_TIMEOUT="abc")
    assert bad.returncode != 0 and "SWEEP_PSQL_TIMEOUT must be a whole number" in (bad.stderr + bad.stdout)


def test_the_flag_beats_the_variable():
    out = _run(["-m", "track_oracle.oracle_06_load_data", "--help"], SWEEP_MAX_REJECTS="7").stdout
    assert "default 7" in out                                    # the help shows the value that a missing flag gets; a flag replaces it (argparse)


def test_the_source_of_a_value_is_default_settings_file_or_shell(tmp_path, monkeypatch):
    f = tmp_path / "sweep.env"
    f.write_text("export SWEEP_STALL_WARN_MIN=5\nexport SWEEP_FILE_RETRIES=7\nexport SWEEP_MODEL_PGPASSWORD=secret\n")
    for n in ("SWEEP_STALL_WARN_MIN", "SWEEP_FILE_RETRIES", "SWEEP_MODEL_PGPASSWORD", "SWEEP_PSQL_TIMEOUT"):
        monkeypatch.delenv(n, raising=False)
    sc.load_env_file(f)                                          # the file fills the environment (shell values win over it)
    monkeypatch.setenv("SWEEP_FILE_RETRIES", "9")                # a shell value that differs from the file
    got = {n: (now, src) for _s, n, now, src, _d in sc.env_registry_values(f)}
    assert got["SWEEP_STALL_WARN_MIN"] == ("5", "settings file")
    assert got["SWEEP_FILE_RETRIES"] == ("9", "shell")
    assert got["SWEEP_PSQL_TIMEOUT"] == ("7200", "default")
    assert got["SWEEP_MODEL_PGPASSWORD"] == ("****", "settings file")  # a secret is never shown
    assert len(got) == len(sc.ENV_REGISTRY)
    for n in ("SWEEP_STALL_WARN_MIN", "SWEEP_MODEL_PGPASSWORD"):
        monkeypatch.delenv(n, raising=False)


def test_check_lists_every_variable_in_the_format_of_its_other_lines():
    out = _run(["sweep.py", "check"], SWEEP_FILE_RETRIES="9").stdout
    for _sec, name, *_ in sc.ENV_REGISTRY:
        assert re.search(rf"^\[\+\] {name} -+ ", out, re.M), name
    assert re.search(r"^\[\+\] SWEEP_FILE_RETRIES -+ 9  \(shell\)", out, re.M)
    assert re.search(r"^\[\+\] SWEEP_PSQL_TIMEOUT -+ 7200  \(default\)", out, re.M)
    assert not re.search(r"^\[\+\] (PG(?!DATABASE_)\w*|AWS_\w+|ORACLE_S3_BUCKET|VSAM_S3_BUCKET) -", out, re.M)


def test_find_oracle_dump_prefers_the_explicit_file_then_the_master_name_then_the_first_file(tmp_path, monkeypatch):
    monkeypatch.setattr(sc, "ORACLE_INPUTS_DIR", tmp_path)
    assert sc.find_oracle_dump() is None
    (tmp_path / "b.txt").write_text("x")
    (tmp_path / "a.sql").write_text("x")
    assert sc.find_oracle_dump().name == "a.sql"                                  # the first *.sql / *.ddl / *.txt, sorted by name
    (tmp_path / "oracle_master_ddl.sql").write_text("x")
    assert sc.find_oracle_dump().name == "oracle_master_ddl.sql"                  # the master name wins
    other = tmp_path / "other.ddl"
    other.write_text("x")
    assert sc.find_oracle_dump(other) == other                                    # --file wins
    assert sc.find_oracle_dump(tmp_path / "missing.sql").name == "oracle_master_ddl.sql"
    monkeypatch.setattr(sc, "ORACLE_INPUTS_DIR", tmp_path / "nope")
    assert sc.find_oracle_dump() is None


def test_the_oracle_steps_use_the_one_finder():
    for rel in ("track_oracle/oracle_01_extract_mtd.py", "track_oracle/oracle_04_generate_ddl.py", "sweep.py"):
        text = (ROOT / rel).read_text()
        assert "find_oracle_dump" in text and 'glob("*.ddl")' not in text, rel


SETTINGS = "export PGHOST=h1\nexport PGPASSWORD=\nexport PGDATABASE_1=db_b\nexport PGDATABASE_4=db_a\nexport ORACLE_WORKERS=9\n"


def _settings_run(tmp_path, args=(), code="", text=SETTINGS, **shell):
    f = tmp_path / "s.env"
    f.write_text(text)
    prog = f"import sys, os, subprocess; sys.path.insert(0, {str(ROOT)!r}); import engine.core.sweep_common as c; {code}"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PG", "SWEEP_", "ORACLE_"))}
    r = subprocess.run([sys.executable, "-c", prog, *args], env={**env, "SWEEP_SETTINGS_FILE": str(f), **shell}, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    return r


SHOW = "print(c.PGHOST, c.PGDATABASE or '-', c.PGPASSWORD or '-', os.environ.get('ORACLE_WORKERS'))"


def test_the_file_wins_for_the_connection_and_the_shell_for_everything_else(tmp_path):
    shell = dict(PGHOST="other", PGDATABASE="other_db", PGPASSWORD="shellpw", ORACLE_WORKERS="4")
    assert _settings_run(tmp_path, code=SHOW).stdout.split() == ["h1", "db_b", "-", "9"]                          # without a layer: bronze
    assert _settings_run(tmp_path, code=SHOW, **shell).stdout.split() == ["h1", "db_b", "shellpw", "4"]           # an empty PGPASSWORD line is not a setting
    assert _settings_run(tmp_path, ("--layer", "diamond"), SHOW, **shell).stdout.split() == ["h1", "db_a", "shellpw", "4"]
    assert _settings_run(tmp_path, ("--layer", "gold"), SHOW, **shell).stdout.split() == ["h1", "-", "shellpw", "4"]        # no name: never the PGDATABASE of the shell


def test_a_missing_database_name_is_named(tmp_path):
    code = "\ntry:\n    c.run_psql('SELECT 1')\nexcept RuntimeError as e:\n    print(e)"
    out = _settings_run(tmp_path, ("--layer", "gold"), code, PGPASSWORD="x").stdout
    assert "PGDATABASE_3 (gold)" in out and "s.env" in out


def test_a_child_process_takes_the_values_of_its_own_layer_and_of_the_changed_file(tmp_path):
    """The UI and chain start steps with their own environment: values that came from the file are read again, a shell value stays."""
    inner = f"import sys, os; sys.path.insert(0, {str(ROOT)!r}); import engine.core.sweep_common as c; {SHOW}"
    code = ("open(os.environ['SWEEP_SETTINGS_FILE'], 'a').close(); p = os.environ['SWEEP_SETTINGS_FILE']; s = open(p).read(); "
            f"open(p, 'w').write(s.replace('WORKERS=9', 'WORKERS=7')); subprocess.run([sys.executable, '-c', {inner!r}, '--layer', 'diamond'])")
    assert _settings_run(tmp_path, code=code).stdout.split() == ["h1", "db_a", "-", "7"]
    assert _settings_run(tmp_path, code=code, ORACLE_WORKERS="5").stdout.split() == ["h1", "db_a", "-", "5"]


def test_shell_values_that_beat_the_file_give_one_warning_without_values(tmp_path):
    twice = "c.warn_shell_overrides(); c.warn_shell_overrides()"
    r = _settings_run(tmp_path, code=twice, PGHOST="other", ORACLE_WORKERS="4", PGPASSWORD="shellpw")
    assert r.stderr.count("WARNING") == 1 and r.stdout == ""
    assert "1 setting from your shell overrides" in r.stderr and "ORACLE_WORKERS" in r.stderr and "PGHOST" not in r.stderr and "shellpw" not in r.stderr
    assert _settings_run(tmp_path, code=twice).stderr == "" and _settings_run(tmp_path, code=twice, ORACLE_WORKERS="9").stderr == ""
    inner = f"import sys; sys.path.insert(0, {str(ROOT)!r}); import engine.core.sweep_common as c; c.warn_shell_overrides()"
    child = f"{twice}; subprocess.run([sys.executable, '-c', {inner!r}])"
    assert _settings_run(tmp_path, code=child, ORACLE_WORKERS="4").stderr.count("WARNING") == 1            # a process started from here does not repeat it


def test_old_env_files_alone_stop_a_job(tmp_path, monkeypatch):
    monkeypatch.setattr(sc, "BASE_DIR", tmp_path)
    monkeypatch.delenv("SWEEP_SETTINGS_FILE")
    assert sc.settings_problem() is None                                                                    # nothing at all: the shell may hold the settings
    (tmp_path / "env").mkdir()
    (tmp_path / "env" / "sweep.silver.env").write_text("export PGDATABASE=x\n")
    text = sc.settings_problem()
    assert "settings/sweep_settings.env does not exist" in text and "env/sweep.silver.env" in text and "sweep_settings.env.sample" in text
    (tmp_path / "settings").mkdir()
    (tmp_path / "settings" / "sweep_settings.env").write_text("")
    assert sc.settings_problem() is None


def test_check_lists_the_database_of_every_layer(tmp_path):
    f = tmp_path / "s.env"
    f.write_text(SETTINGS)
    out = _run(["sweep.py", "check"], SWEEP_SETTINGS_FILE=str(f)).stdout
    assert re.search(r"^\[\+\] PGDATABASE_4 \(diamond\) -+ SUCCESS \(db_a\)", out, re.M)
    assert re.search(r"^\[\+\] PGDATABASE_3 \(gold\) -+ NOT CONFIGURED", out, re.M)


def test_the_ui_shows_the_override_line_of_check_as_a_warning():
    import sweep_ui
    rep = sweep_ui.parse_check("[+] Settings file --------- /x/settings/sweep_settings.env\n[+] PGDATABASE_4 (diamond) ---- SUCCESS (db_a)\n"
                               "[+] Shell overrides ------- WARNING (ORACLE_WORKERS: the shell value is used, not the different one in the settings file)\n")
    items = {i["label"]: i for g in rep["groups"] if g["title"] == "Environment" for i in g["items"]}
    assert items["Shell overrides"]["state"] == "warn" and "ORACLE_WORKERS" in items["Shell overrides"]["detail"] and rep["counts"]["warn"] == 1
    assert items["PGDATABASE_4 (diamond)"]["state"] == "ok"
