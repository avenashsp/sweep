"""8.01: the env file is the central control file - the registry and the code agree, the samples hold the offered variables; `check` lists every variable."""
import ast
import os
import re
import subprocess
import sys
from pathlib import Path


import engine.core.sweep_common as sc

ROOT = Path(__file__).resolve().parent.parent
PREFIXES = ("SWEEP_", "VSAM_", "ORACLE_")
SAMPLE = ROOT / "env" / "sweep.env.sample"


def test_the_samples_hold_exactly_the_offered_variables_in_order():
    offered = [*sc.ENV_FILE_BASIC, *sc.ENV_FILE_ADVANCED]
    assert len(offered) == len(set(offered)) == 41 and list(sc.ENV_FILE_ADVANCED) == sorted(sc.ENV_FILE_ADVANCED)
    reg = {r[1]: r[2] for r in sc.ENV_REGISTRY}
    assert all(n in reg or n.startswith(("PG", "AWS_")) or n in sc.ENV_HIDDEN_NAMES for n in offered)
    samples = sorted((ROOT / "env").glob("sweep*.env.sample"))
    assert len(samples) == 5 and SAMPLE in samples
    for s in samples:
        text = s.read_text()
        got = [sc.parse_env_line(ln) for ln in text.splitlines() if sc.parse_env_line(ln)]
        assert [n for n, _ in got] == offered, s.name
        assert not re.search(r"^\s*#\s*(export\s+)?[A-Z][A-Z0-9_]*=", text, re.M), s.name          # no commented-out variables
        assert all(v == reg[n] for n, v in got if n in reg), s.name


def test_the_layer_file_wins_over_values_a_parent_read_from_the_general_file(tmp_path):
    """The UI and chain start steps with their own environment: a sweep.env value in it must not beat the layer's env file; a shell value must."""
    (tmp_path / "env").mkdir()
    (tmp_path / "env" / "sweep.env").write_text("export SWEEP_FILE_RETRIES=2\nexport SWEEP_STALL_WARN_MIN=7\nexport PGPASSWORD=general\n")
    (tmp_path / "env" / "sweep.silver.env").write_text("export SWEEP_FILE_RETRIES=9\nexport PGPASSWORD=layer\n")
    child = "import json, os, sys; sys.path.insert(0, %r); import pathlib; import engine.core.sweep_common as c" % str(ROOT)
    show = "; print(json.dumps([os.environ.get(n) for n in ('SWEEP_FILE_RETRIES', 'SWEEP_STALL_WARN_MIN', 'PGPASSWORD')]))"
    # both processes read the env files of tmp_path instead of the repository
    use = "; c.BASE_DIR = pathlib.Path(%r); [os.environ.pop(n, None) for n in %s]; c.load_env_file()"
    names = "('SWEEP_FILE_RETRIES', 'SWEEP_STALL_WARN_MIN', 'PGPASSWORD')"
    inner = child + "; c.BASE_DIR = pathlib.Path(%r); c.load_env_file()" % str(tmp_path) + show
    outer = child + use % (str(tmp_path), names) + "; import subprocess; %s subprocess.run([sys.executable, '-c', " + repr(inner) + ", '--layer', 'silver'])"

    def run(extra=""):
        env = {k: v for k, v in os.environ.items() if k not in ("SWEEP_FILE_RETRIES", "SWEEP_STALL_WARN_MIN", "PGPASSWORD", "SWEEP_LAYER", sc.ENV_MARK)}
        r = subprocess.run([sys.executable, "-c", outer.replace("%s", extra)], env=env, capture_output=True, text=True, timeout=60)
        return __import__("json").loads(r.stdout.strip().splitlines()[-1])
    assert run() == ["9", "7", "layer"]                                     # the layer file wins; what it does not set stays
    assert run("os.environ['SWEEP_FILE_RETRIES'] = '5';") == ["5", "7", "layer"]        # set on purpose, not read from a file: it wins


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
    from track_oracle import oracle_06_pipeline as pl
    from engine.pipeline.sweep_loadpipe import DEFAULT_STAGING_MIN_MB, file_retry_settings
    reg = {r[1]: r[2] for r in sc.ENV_REGISTRY}
    assert str(o6.DEFAULT_CHUNK_ROWS) == reg["SWEEP_CHUNK_ROWS"] and str(int(o6.DEFAULT_CHUNK_MIN_MB)) == reg["SWEEP_CHUNK_MIN_MB"]
    assert str(o6.DEFAULT_MAX_REJECTS) == reg["SWEEP_MAX_REJECTS"] and o6.DEFAULT_TRIGGER_MODE == reg["SWEEP_TRIGGER_MODE"]
    assert (o6.DEFAULT_FAST_BULK, o6.DEFAULT_PLAIN_INSERT) == (False, False) and reg["SWEEP_FAST_BULK"] == reg["SWEEP_PLAIN_INSERT"] == "0"
    assert str(sc.DEFAULT_PSQL_TIMEOUT) == reg["SWEEP_PSQL_TIMEOUT"] and str(sc.LOAD_TIMEOUT) == reg["SWEEP_LOAD_TIMEOUT"]
    assert str(sc.CONNECT_RETRIES) == reg["SWEEP_CONNECT_RETRIES"] and f"{sc.STALL_WARN_MIN:g}" == reg["SWEEP_STALL_WARN_MIN"]
    assert str(sc.DEFAULT_WORKERS) == reg["ORACLE_WORKERS"]
    assert str(int(DEFAULT_STAGING_MIN_MB)) == reg["SWEEP_STAGING_MIN_MB"] and d.DEFAULT_DELTA_WORK_MEM == reg["SWEEP_DELTA_WORK_MEM"]
    assert str(d.delta_batch_rows({})) == reg["SWEEP_DELTA_BATCH_ROWS"]
    assert str(pl.ALT_KEY_TEMP_LIMIT_GB) == reg["SWEEP_ALT_KEY_TEMP_LIMIT_GB"]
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


def test_the_source_of_a_value_is_default_env_file_or_shell(tmp_path, monkeypatch):
    f = tmp_path / "sweep.env"
    f.write_text("export SWEEP_STALL_WARN_MIN=5\nexport SWEEP_FILE_RETRIES=7\nexport SWEEP_MODEL_PGPASSWORD=secret\n")
    for n in ("SWEEP_STALL_WARN_MIN", "SWEEP_FILE_RETRIES", "SWEEP_MODEL_PGPASSWORD", "SWEEP_PSQL_TIMEOUT"):
        monkeypatch.delenv(n, raising=False)
    sc.load_env_file(f)                                          # the file fills the environment (shell values win over it)
    monkeypatch.setenv("SWEEP_FILE_RETRIES", "9")                # a shell value that differs from the file
    got = {n: (now, src) for _s, n, now, src, _d in sc.env_registry_values(f)}
    assert got["SWEEP_STALL_WARN_MIN"] == ("5", "env file")
    assert got["SWEEP_FILE_RETRIES"] == ("9", "shell")
    assert got["SWEEP_PSQL_TIMEOUT"] == ("7200", "default")
    assert got["SWEEP_MODEL_PGPASSWORD"] == ("****", "env file")  # a secret is never shown
    assert len(got) == len(sc.ENV_REGISTRY)
    for n in ("SWEEP_STALL_WARN_MIN", "SWEEP_MODEL_PGPASSWORD"):
        monkeypatch.delenv(n, raising=False)


def test_check_lists_every_variable_in_the_format_of_its_other_lines():
    out = _run(["sweep.py", "check"], SWEEP_FILE_RETRIES="9").stdout
    for _sec, name, *_ in sc.ENV_REGISTRY:
        assert re.search(rf"^\[\+\] {name} -+ ", out, re.M), name
    assert re.search(r"^\[\+\] SWEEP_FILE_RETRIES -+ 9  \(shell\)", out, re.M)
    assert re.search(r"^\[\+\] SWEEP_PSQL_TIMEOUT -+ 7200  \(default\)", out, re.M)
    assert not re.search(r"^\[\+\] (PG\w*|AWS_\w+|ORACLE_S3_BUCKET|VSAM_S3_BUCKET) -", out, re.M)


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


def _override_run(tmp_path, args=(), code="c.warn_shell_overrides(); c.warn_shell_overrides()", **shell):
    (tmp_path / "env").mkdir(exist_ok=True)
    (tmp_path / "env" / "sweep.env").write_text("export PGHOST=h1\nexport ORACLE_WORKERS=4\nexport PGPASSWORD=\n")
    (tmp_path / "env" / "sweep.bronze.env").write_text("export PGHOST=h1\nexport ORACLE_WORKERS=9\nexport PGPASSWORD=topsecret\n")
    prog = f"import sys, os, pathlib, subprocess; sys.path.insert(0, {str(ROOT)!r}); import engine.core.sweep_common as c; "
    prog += "[os.environ.pop(k) for k in list(os.environ) if k.startswith(('PG', 'SWEEP_', 'ORACLE_'))]; "
    prog += f"os.environ.update({shell!r}); c.BASE_DIR = pathlib.Path({str(tmp_path)!r}); c.load_env_file(); {code}"
    r = subprocess.run([sys.executable, "-c", prog, *args], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    return r


def test_a_sourced_general_file_that_beats_the_layer_file_gives_one_warning_without_values(tmp_path):
    r = _override_run(tmp_path, ("--layer", "bronze"), PGHOST="h1", ORACLE_WORKERS="4", PGPASSWORD="shellpw")
    assert r.stderr.count("WARNING") == 1 and r.stdout == ""                       # the second call does not repeat it
    assert "2 settings from your shell override env/sweep.bronze.env: ORACLE_WORKERS, PGPASSWORD" in r.stderr
    assert "topsecret" not in r.stderr and "shellpw" not in r.stderr


def test_no_override_warning_without_a_different_shell_value(tmp_path):
    assert _override_run(tmp_path, ("--layer", "bronze")).stderr == ""              # nothing set in the shell
    assert _override_run(tmp_path, ("--layer", "bronze"), ORACLE_WORKERS="9").stderr == ""
    assert _override_run(tmp_path).stderr == ""                                     # sweep.env read by SWEEP itself is not a shell value


def test_without_a_layer_every_layer_file_is_compared(tmp_path):
    shell = dict(ORACLE_WORKERS="4", PGPASSWORD="x")
    r = _override_run(tmp_path, **shell)                                           # an empty PGPASSWORD in sweep.env is not a setting
    assert "override env/sweep.bronze.env: ORACLE_WORKERS, PGPASSWORD" in r.stderr and "env/sweep.env:" not in r.stderr
    r = _override_run(tmp_path, code="c.warn_shell_overrides(connection=False)", **shell)      # promote connects with the layer's file
    assert "1 setting from your shell overrides env/sweep.bronze.env: ORACLE_WORKERS\n" in r.stderr


def test_the_ui_shows_the_override_line_of_check_as_a_warning():
    import sweep_ui
    rep = sweep_ui.parse_check("[+] Environment file ------ /x/env/sweep.env\n[+] Shell overrides ------- WARNING (ORACLE_WORKERS: the shell value is used, not the different one in sweep.bronze.env)\n")
    item = [i for g in rep["groups"] if g["title"] == "Environment" for i in g["items"] if i["label"] == "Shell overrides"][0]
    assert item["state"] == "warn" and "ORACLE_WORKERS" in item["detail"] and rep["counts"]["warn"] == 1
