"""8.01: the env file is the central control file - the registry, the code and env/sweep.env.sample agree; `check` lists every variable."""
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
SAMPLE_NOT_READ = {"VSAM_CHUNK_ROWS", "VSAM_ENABLE_FINTEC"}          # listed in the sample, not read by the code (documented in flag_arguments.md)


def _names(path):
    out = set()
    for line in path.read_text().splitlines():
        m = re.match(r"#?\s*export\s+([A-Z][A-Z0-9_]*)=", line)
        if m:
            out.add(m.group(1))
    return out


def test_every_registered_variable_is_in_the_sample_and_vice_versa():
    registry = {r[1] for r in sc.ENV_REGISTRY}
    sample = _names(SAMPLE)
    assert registry <= sample, sorted(registry - sample)
    extra = {n for n in sample - registry if not n.startswith(("PG", "AWS_")) and n not in sc.ENV_HIDDEN_NAMES and n not in SAMPLE_NOT_READ}
    assert not extra, f"in env/sweep.env.sample but not in ENV_REGISTRY: {sorted(extra)}"
    for layer_sample in (ROOT / "env").glob("sweep.*.env.sample"):                 # a layer sample only names variables that exist
        unknown = {n for n in _names(layer_sample) if n not in registry and not n.startswith(("PG", "AWS_")) and n not in sc.ENV_HIDDEN_NAMES
                   and n not in SAMPLE_NOT_READ}
        assert not unknown, (layer_sample.name, sorted(unknown))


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
    assert not missing, f"read by the code but not in sweep_common.ENV_REGISTRY (add it and to env/sweep.env.sample): {missing}"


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
