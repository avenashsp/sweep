"""VSAM Steps 01-07: targeted runs merge their outputs, selectors are validated up front (end to end, needs PostgreSQL)."""
import csv
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import engine.core.sweep_common as c
from conftest import layer_env, set_pkey

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parent.parent
STEPS = ["vsam_01_extract_copybooks", "vsam_02_inventory", "vsam_03_type_gate", "vsam_04_generate_ddl",
         "vsam_05_apply_ddl", "vsam_06_apply_obj", "vsam_07_load_data", "vsam_08_validate"]
ACH_COPYBOOK = """\
       01  ACH-REC.                                                     00010001
           05  ACH-KEY.                                                 00020001
               10  ACH-ACCT-NBR           PIC 9(9)    VALUE ZERO.       00030001
               10  ACH-KORG               PIC 9(4)    VALUE ZERO.       00040001
           05  ACH-DATA.                                                00050001
               10  ACH-AMT                PIC S9(7)V99 COMP-3.          00060001
               10  ACH-EFF-DT             PIC X(10)   VALUE SPACE.00070001
               10  ACH-STATUS-CD          PIC X(1)    VALUE SPACE.      00080001
"""


def _write_csv(path, header, rows):
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)


@pytest.fixture()
def repo(tmp_path, pg_db):
    dst = tmp_path / "repo"
    shutil.copytree(ROOT, dst, ignore=shutil.ignore_patterns(
        ".git", "__pycache__", "outputs", "reports", "logs", ".pytest_cache", "tests", "inputs", ".sweep_bg_jobs.json*"))
    shutil.copytree(ROOT / "tests" / "data" / "vsam_inputs", dst / "track_vsam" / "inputs")      # the inputs are not in the repository: the test copies come from tests/data
    (dst / "track_vsam" / "inputs" / "copybooks" / "ACHFILE.txt").write_text(ACH_COPYBOOK)
    set_pkey(dst / "track_vsam" / "inputs", "ACHFILE", "ach_acct_nbr, ach_korg")           # the key of the test copybook (Step 06 applies it)
    data = tmp_path / "data" / "batch"
    data.mkdir(parents=True)
    hdr = ["status_code", "b_korg", "amount", "account_number", "effective_date"]
    _write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", hdr,
               [["A", "104" if i % 2 else "112", i * 1.5, 1000 + i, "2024-01-01"] for i in range(1, 11)])
    _write_csv(data / "FDICSWP_SWP_BCSXREF_FLAT_20240101.csv", ["ref_id", "ref_name", "ref_date"],
               [[i, f"x{i}", "2024-01-01"] for i in range(1, 6)])
    env = dict(os.environ, PGDATABASE=pg_db, VSAM_BASE=str(tmp_path / "data"), PYTHONPATH=str(dst), SWEEP_CONNECT_RETRIES="0")
    env.update(layer_env(tmp_path, pg_db))
    env.pop("VSAM_COPYBOOK_DIR", None)
    return dst, data, env


def run(repo_dir, env, name, *extra, check=True):
    r = subprocess.run([sys.executable, "-m", f"track_vsam.{name}", *extra], cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    if check:
        assert r.returncode == 0, f"{name} {extra} failed:\n{r.stdout[-2500:]}\n{r.stderr[-2500:]}"
    return r


def rows(path):
    with open(path, newline="") as fh:
        return list(csv.DictReader(fh))


def lines_with(path, needle):
    return [l for l in Path(path).read_text().splitlines()[1:] if needle in l]


def test_targeted_runs_keep_every_other_entry(repo):
    d, data, env = repo
    out = d / "track_vsam" / "outputs"
    for step in STEPS[:4]:
        run(d, env, step)
    lm = out / "vsam_02_load_matrix.csv"
    inv = out / "vsam_02_inventory.csv"
    cmap = out / "vsam_02_column_map.csv"
    assert {r["target_table"] for r in rows(lm)} == {"stg_achfile_v", "stg_bcsxref_rec_v"}
    bcs_lm = lines_with(lm, "stg_bcsxref_rec_v")
    bcs_inv = lines_with(inv, "BCSXREF")
    bcs_map = [l for l in cmap.read_text().splitlines()[1:] if "BCSXREF" in l.upper()]
    gate_before = json.loads((out / "vsam_03_type_gate.json").read_text())
    assert bcs_lm and bcs_inv and bcs_map and gate_before

    # ---- Step 02 targeted at one table: the other table's rows are untouched (also in the column map)
    run(d, env, "vsam_02_inventory", "--tables", "stg_achfile_v")
    assert lines_with(lm, "stg_bcsxref_rec_v") == bcs_lm
    assert lines_with(inv, "BCSXREF") == bcs_inv
    assert [l for l in cmap.read_text().splitlines()[1:] if "BCSXREF" in l.upper()] == bcs_map
    assert {r["target_table"] for r in rows(lm)} == {"stg_achfile_v", "stg_bcsxref_rec_v"}

    # ---- Step 03 targeted: only the "company|source" keys of the run change; the load matrix keeps all rows
    gate_keys = set(gate_before)
    run(d, env, "vsam_03_type_gate", "--tables", "stg_achfile_v")
    gate_after = json.loads((out / "vsam_03_type_gate.json").read_text())
    assert set(gate_after) == gate_keys
    other = [k for k in gate_keys if "BCSXREF" in k.upper()]
    assert other and all(gate_after[k] == gate_before[k] for k in other)                       # byte-identical entries (incl. _meta)
    ach = [k for k in gate_keys if "ACHFILE" in k.upper() and "|" in k][0]
    assert gate_after[ach]["_meta"]["run_id"]
    assert {r["target_table"] for r in rows(lm)} == {"stg_achfile_v", "stg_bcsxref_rec_v"}
    assert lines_with(lm, "stg_bcsxref_rec_v") == bcs_lm
    assert (out / "vsam_03_type_gate.json.bak").exists()

    # ---- Step 04 targeted: only the selected table's fragments are rewritten, assembled scripts hold everything
    frag = out / "ddl_fragments" / "bronze" / "fragments"
    bcs_frag = (frag / "bcs" / "stg_bcsxref_rec_v.pre.sql").read_bytes()
    run(d, env, "vsam_04_generate_ddl", "--tables", "stg_achfile_v")
    assert (frag / "bcs" / "stg_bcsxref_rec_v.pre.sql").read_bytes() == bcs_frag
    assert "stg_bcsxref_rec_v" in (out / "gen_ddl" / "bronze" / "bcs.sql").read_text()
    assert "stg_achfile_v" in (out / "gen_ddl" / "bronze" / "all_tables.sql").read_text() and "stg_bcsxref_rec_v" in (out / "gen_ddl" / "bronze" / "all_tables.sql").read_text()


def test_bad_selectors_fail_before_anything_runs_with_exit_code_2(repo):
    d, data, env = repo
    for step in STEPS[:3]:
        run(d, env, step)
    out = d / "track_vsam" / "outputs"
    snapshot = {p.name: p.read_bytes() for p in out.glob("*.csv")}
    cases = [("vsam_02_inventory", ["--tables", "no_such_table"]), ("vsam_02_inventory", ["--company", "NOPE"]),
             ("vsam_02_inventory", ["--file", "missing.csv"]), ("vsam_03_type_gate", ["--tables", "no_such_table"]),
             ("vsam_04_generate_ddl", ["--tables", "no_such_table"]), ("vsam_07_load_data", ["--file", "missing.csv"]),
             ("vsam_07_load_data", ["--exclude-tables", "no_such_table"]), ("vsam_08_validate", ["--tables", "no_such_table"]),
             ("vsam_01_extract_copybooks", ["--copybook", "nope"])]
    for step, extra in cases:
        r = run(d, env, step, *extra, check=False)
        assert r.returncode == 2, f"{step} {extra}: {r.returncode}\n{r.stdout[-800:]}\n{r.stderr[-800:]}"
        assert "Invalid selection" in (r.stdout + r.stderr)
    assert {p.name: p.read_bytes() for p in out.glob("*.csv")} == snapshot


def test_dry_run_writes_nothing_in_every_step(repo):
    d, data, env = repo
    for step in STEPS[:3]:
        run(d, env, step)
    out = d / "track_vsam" / "outputs"
    before = {str(p): p.read_bytes() for p in out.rglob("*") if p.is_file() and p.suffix in (".csv", ".json", ".sql")}
    for step in ("vsam_01_extract_copybooks", "vsam_02_inventory", "vsam_03_type_gate", "vsam_04_generate_ddl"):
        run(d, env, step, "--dry-run")
    after = {str(p): p.read_bytes() for p in out.rglob("*") if p.is_file() and p.suffix in (".csv", ".json", ".sql")}
    assert before == after
    run(d, env, "vsam_05_apply_ddl", "--dry-run")
    r6 = run(d, env, "vsam_07_load_data", "--dry-run", check=False)           # Step 05 was only previewed: the tables do not exist -> problems, non-zero (7.3.2)
    assert r6.returncode != 0 and "does not exist: run Step 05" in r6.stdout and "problem(s)" in r6.stdout
    run(d, env, "vsam_08_validate", "--dry-run")
    assert c.run_psql("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'bcs'", tuples_only=True, unaligned=True) == "0"


def test_step06_file_selector_loads_only_that_file_and_copybook_selector_merges_step01(repo):
    d, data, env = repo
    out = d / "track_vsam" / "outputs"
    for step in STEPS[:5]:
        run(d, env, step)
    ext = out / "vsam_01_copybook_extracts.csv"
    all_lines = ext.read_text().splitlines()
    run(d, env, "vsam_01_extract_copybooks", "--copybook", "ACHFILE")
    assert [l for l in ext.read_text().splitlines()[1:] if not l.startswith("ACHFILE")] == [l for l in all_lines[1:] if not l.startswith("ACHFILE")]

    run(d, env, "vsam_07_load_data", "--file", "FDICSWP_SWP_BCSXREF_FLAT_20240101.csv", "--force-truncate")
    assert c.run_psql("SELECT count(*) FROM bcs.stg_bcsxref_rec_v", tuples_only=True, unaligned=True) == "5"
    assert c.run_psql("SELECT count(*) FROM bss01104.stg_achfile_v", tuples_only=True, unaligned=True) == "0"
    assert c.run_psql("SELECT string_agg(target_table, ',') FROM sweep_ctl.vsam_load_log", tuples_only=True, unaligned=True) == "stg_bcsxref_rec_v"


def test_step04_never_applies_a_key_taken_from_the_step03_profile(repo):
    d, data, env = repo
    out = d / "track_vsam" / "outputs"
    for step in STEPS[:3]:
        run(d, env, step)
    gate = json.loads((out / "vsam_03_type_gate.json").read_text())
    for key, entry in gate.items():           # pretend Step 03 had (wrongly) offered a key for the source without a copybook
        if "BCSXREF" in key.upper():
            entry.update({"pk_cols": ["ref_id"], "pk_valid": True})
    (out / "vsam_03_type_gate.json").write_text(json.dumps(gate))
    run(d, env, "vsam_04_generate_ddl")
    pk_sql = (out / "gen_ddl" / "bronze" / "bcs_pk.sql").read_text()
    assert "stg_bcsxref_rec_v" not in pk_sql                  # no copybook / override key -> no primary key, whatever Step 03 says
    assert "stg_achfile_v" in pk_sql and "PRIMARY KEY" in pk_sql   # the copybook key is still applied


def _q(sql):
    return c.run_psql(sql, tuples_only=True, unaligned=True)


def test_vsam_load_registers_full_copies_first_and_captures_deltas_afterwards(repo):
    d, data, env = repo
    for step in STEPS[:7]:
        run(d, env, step)
    reg = _q("SELECT string_agg(target_schema || '.' || target_table || '#' || seq || ':' || full_copy || ':' || rows_total, ',' ORDER BY target_schema, target_table) "
             "FROM sweep_ctl.delta_registry")
    # first load into EMPTY tables: registered as full copies (nothing captured), per destination schema; keyless table too
    assert "bss01104.stg_achfile_v#1:true:5" in reg and "bss01112.stg_achfile_v#1:true:5" in reg and "bcs.stg_bcsxref_rec_v#1:true:5" in reg
    assert _q("SELECT count(*) FROM sweep_delta.bss01104__stg_achfile_v") in ("0", "")

    # a newer snapshot with one changed and one new key: only those two rows are captured, per destination schema
    for f in data.glob("*20240101.csv"):
        f.unlink()
    hdr = ["status_code", "b_korg", "amount", "account_number", "effective_date"]
    rows_ = [["A", "104" if i % 2 else "112", i * 1.5, 1000 + i, "2024-01-01"] for i in range(1, 11)]
    rows_[0][0] = "Z"                                                   # account 1001 changed (korg 104)
    rows_.append(["A", "104", 99.5, 1999, "2024-01-01"])                # account 1999 is new (korg 104)
    _write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240201.csv", hdr, rows_)
    _write_csv(data / "FDICSWP_SWP_BCSXREF_FLAT_20240201.csv", ["ref_id", "ref_name", "ref_date"], [[i, f"y{i}", "2024-01-01"] for i in range(1, 7)])
    for step in ("vsam_02_inventory", "vsam_03_type_gate", "vsam_07_load_data"):
        run(d, env, step)
    assert _q("SELECT seq || ':' || full_copy || ':' || rows_inserted || '/' || rows_updated FROM sweep_ctl.delta_registry "
              "WHERE target_schema = 'bss01104' AND target_table = 'stg_achfile_v' AND seq = 2") == "2:false:1/1"
    assert _q("SELECT string_agg(_op || account_number, ',' ORDER BY account_number) FROM sweep_delta.bss01104__stg_achfile_v WHERE _seq = 2") == "U1001,I1999"
    assert _q("SELECT count(*) FROM sweep_ctl.delta_registry WHERE target_schema = 'bss01112' AND seq = 2") == "0"     # nothing changed there
    # a keyless table is replaced by the snapshot: registered as a full copy again (the promote hop replaces it as a whole)
    assert _q("SELECT seq || ':' || full_copy || ':' || rows_total FROM sweep_ctl.delta_registry WHERE target_table = 'stg_bcsxref_rec_v' AND seq = 2") == "2:true:6"


def test_unchanged_vsam_files_are_reloaded_when_a_table_they_loaded_into_was_truncated(repo):
    d, data, env = repo
    for step in STEPS[:7]:
        run(d, env, step)
    assert _q("SELECT count(*) FROM bss01104.stg_achfile_v") == "5" and _q("SELECT count(*) FROM bcs.stg_bcsxref_rec_v") == "5"
    r = run(d, env, "vsam_07_load_data")                                       # unchanged files, nothing truncated: skipped
    assert "Pending: 0" in r.stdout
    _q("TRUNCATE bss01104.stg_achfile_v")                                      # a keyed table emptied by hand
    r = run(d, env, "vsam_07_load_data")
    assert "is empty" in r.stdout
    assert _q("SELECT count(*) FROM bss01104.stg_achfile_v") == "5" and _q("SELECT count(*) FROM bss01112.stg_achfile_v") == "5"
    _q("TRUNCATE bcs.stg_bcsxref_rec_v")                                       # a keyless table emptied by hand
    run(d, env, "vsam_07_load_data")
    assert _q("SELECT count(*) FROM bcs.stg_bcsxref_rec_v") == "5"


def test_step03_rows_flag_overrides_the_env_default(repo):
    d, data, env = repo
    for step in STEPS[:2]:
        run(d, env, step)
    out = d / "track_vsam" / "outputs"
    import json as _j

    def rows_checked(*extra, **envvars):
        run(d, {**env, **envvars}, "vsam_03_type_gate", *extra)
        gate = _j.loads((out / "vsam_03_type_gate.json").read_text())
        return next(v["rows_total"] for k, v in gate.items() if "ACHFILE" in k.upper() and "|" in k)

    assert rows_checked("--rows", "3") == 3
    assert rows_checked("--rows", "all") == 10
    assert rows_checked(VSAM_ANALYZE_MAX_ROWS="4") == 10                           # the old env variable is no longer used: ALL rows by default
    assert rows_checked() == 10                                                    # default: all rows
    for bad in ("0", "-1", "abc"):
        r = run(d, env, "vsam_03_type_gate", "--rows", bad, check=False)
        assert r.returncode == 2 and "--rows must be" in (r.stdout + r.stderr)


def _fe_sql(sql):
    """FE-style change applied to the table in EVERY schema that has it (the loaders provision the table in all active schemas)."""
    _q("DO $$ DECLARE r record; BEGIN FOR r IN SELECT table_schema AS s FROM information_schema.tables WHERE table_name = 'stg_achfile_v' LOOP "
       "EXECUTE replace($sql$" + sql + "$sql$, '@S@', quote_ident(r.s)); END LOOP; END $$")


def _rule(rule, col=None, new=None, expr=None, table="stg_achfile_v"):
    f = lambda v: "NULL" if v is None else "'" + v.replace("'", "''") + "'"
    _q(f"INSERT INTO sweep_ctl.fwd_ddl_rules (file_name, rule, schema_name, table_name, column_name, new_name, expression) VALUES "
       f"('FE1_t.sql', '{rule}', '*', '{table}', {f(col)}, {f(new)}, {f(expr)})")


def _newer_snapshot(d, data, status="Z"):
    for f in data.glob("*ACHFILE*.csv"):
        f.unlink()
    hdr = ["status_code", "b_korg", "amount", "account_number", "effective_date"]
    _write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240301.csv", hdr,
               [[status if i == 1 else "A", "104" if i % 2 else "112", i * 1.5, 1000 + i, "2024-01-01"] for i in range(1, 11)])
    for step in ("vsam_02_inventory", "vsam_03_type_gate"):
        run(d, env_of(d), step)


def env_of(d):
    return _ENV[str(d)]


_ENV = {}


def test_vsam_bronze_loader_has_no_fe_rules_unknown_column_fails_and_dry_run_says_so(repo):
    d, data, env = repo
    _ENV[str(d)] = env
    for step in STEPS[:7]:
        run(d, env, step)
    # a column the table lost (FE files run in silver, so this only happens by hand) -> the file FAILS, it is not dropped silently
    _fe_sql("ALTER TABLE @S@.stg_achfile_v DROP COLUMN effective_date")
    _newer_snapshot(d, data)
    r = run(d, env, "vsam_07_load_data", check=False)
    assert "not found in table: effective_date" in (r.stdout + r.stderr) and "docs/fwd_ddl.md" in (r.stdout + r.stderr)
    assert _q("SELECT status_code FROM bss01104.stg_achfile_v WHERE account_number = '1001'") == "A"           # nothing changed
    r = run(d, env, "vsam_07_load_data", "--dry-run", check=False)
    assert r.returncode != 0 and "PROBLEM" in r.stdout and "effective_date" in r.stdout
    _rule("ignore-column", "effective_date")                                                                 # a rules row in bronze is never applied
    assert run(d, env, "vsam_07_load_data", "--dry-run", check=False).returncode != 0
    assert run(d, env, "vsam_07_load_data", check=False).returncode != 0


# ================================================================ 7.60: Step 05 tables, Step 06 keys (apply-obj), Step 07 loads, the end-of-log summaries
import re  # noqa: E402

import engine.core.sweep_common as sc  # noqa: E402


def _db(env, sql):
    return sc.run_psql(sql, dbname=env["PGDATABASE"], tuples_only=True, unaligned=True)


def _pks(env, table):
    return int(_db(env, f"SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid WHERE i.indisprimary AND c.relname = '{table}'"))


def _count(env, table):
    schemas = [s for s in _db(env, f"SELECT table_schema FROM information_schema.tables WHERE table_name = '{table}'").split()]
    return sum(int(_db(env, f'SELECT count(*) FROM "{s}"."{table}"')) for s in schemas)


def summary_of(stdout, step):
    """{label: value} of the 'SUMMARY - VSAM step N' block of a step's output."""
    block = stdout.split(f"SUMMARY - VSAM step {step}")[-1]
    out = {}
    for line in block.splitlines()[2:]:
        m = re.match(r"^\s+(.+?) \.{2,} (.+)$", line)
        if m:
            out[m.group(1).strip()] = m.group(2).strip()
        elif line.strip().startswith("=") and out:
            break
    return out


def _ach_with_duplicates(data):
    hdr = ["status_code", "b_korg", "amount", "account_number", "effective_date"]
    rows_ = [["A", "104" if i % 2 else "112", i * 1.5, 1000 + i, "2024-01-01"] for i in range(1, 9)]
    rows_ += [["A", "104", 99.5, 1001, "2024-01-01"], ["A", "112", 98.5, 1002, "2024-01-01"]]          # the keys of row 1 and row 2 again
    _write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", hdr, rows_)


def _steps_to(d, env, last, **extra):
    outs = {}
    for n, step in enumerate(STEPS[:last], 1):
        r = run(d, env, step, *extra.get(step, ()))
        outs[n] = r.stdout
    return outs


def test_step_05_creates_tables_only_step_06_applies_the_pkey_and_step_07_only_loads(repo):
    d, data, env = repo
    outs = _steps_to(d, env, 5)
    assert _pks(env, "stg_achfile_v") == 0                                                       # Step 05 never creates a key
    s5 = summary_of(outs[5], 5)
    assert int(s5["tables applied"]) >= 2 and int(s5["schemas applied"]) >= 1 and not any(k.startswith("PKs") for k in s5)
    r6 = run(d, env, "vsam_06_apply_obj")
    assert _pks(env, "stg_achfile_v") >= 1 and _pks(env, "stg_bcsxref_rec_v") == 0               # the pkey column of copybook_mapping; a source without a key stays keyless
    s6 = summary_of(r6.stdout, 6)
    assert int(s6["keys created"]) >= 1 and s6["keys failed"] == "0"
    again = summary_of(run(d, env, "vsam_06_apply_obj").stdout, 6)
    assert again["keys created"] == "0" and int(again["keys already in place"]) >= 1            # re-running changes nothing
    r = run(d, env, "vsam_07_load_data")
    assert _count(env, "stg_achfile_v") == 10 and _count(env, "stg_bcsxref_rec_v") == 5
    s7 = summary_of(r.stdout, 7)
    assert int(s7["total s3 files"]) == int(s7["loaded"]) + int(s7["failed"]) + int(s7["skipped"]) and s7["loaded"] == "2" and s7["failed"] == "0"
    assert int(s7["total rows"]) == int(s7["inserted"]) + int(s7["updated"]) + int(s7["skipped (unchanged)"]) + int(s7["rejected"]) == 15
    assert s7["inserted"] == "15" and s7["rejected"] == "0"                                  # the summary equals what is in the tables
    assert _db(env, "SELECT count(*) FROM sweep_ctl.object_log WHERE track = 'vsam' AND object_type = 'PK'") != "0"


def test_step_04_writes_the_key_plan_and_apply_obj_takes_schema_as_an_alias_of_schemas(repo):
    d, data, env = repo
    _steps_to(d, env, 5)
    plan = d / "track_vsam" / "outputs" / "gen_ddl" / "pk_plan.csv"
    if not plan.exists():
        plan = next((d / "track_vsam" / "outputs").rglob("pk_plan.csv"))
    rows_ = rows(plan)
    assert list(rows_[0]) == ["schema", "table", "key_columns"]
    assert any(r["table"] == "stg_achfile_v" and r["key_columns"] for r in rows_) and not any(r["table"] == "stg_bcsxref_rec_v" for r in rows_)   # only planned keys
    schema = next(r["schema"] for r in rows_ if r["table"] == "stg_achfile_v")
    r = run(d, env, "vsam_06_apply_obj", "--schema", "no_such_schema_xyz", check=False)
    assert _pks(env, "stg_achfile_v") == 0, r.stdout + r.stderr                                  # another schema selected: nothing is created
    run(d, env, "vsam_06_apply_obj", "--schema", schema)
    assert _pks(env, "stg_achfile_v") >= 1


def test_step_07_never_creates_a_table(repo):
    d, data, env = repo
    _steps_to(d, env, 4)
    r = run(d, env, "vsam_07_load_data", check=False)
    out = r.stdout + r.stderr
    assert r.returncode != 0 and "run Step 05" in out and _db(env, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'stg_achfile_v'") == "0"


def test_skipping_step_06_keeps_every_table_keyless_and_loads_every_record(repo):
    d, data, env = repo
    _ach_with_duplicates(data)
    _steps_to(d, env, 5)                                                                          # Step 06 is skipped
    r = run(d, env, "vsam_07_load_data")
    assert _pks(env, "stg_achfile_v") == 0 and _pks(env, "stg_bcsxref_rec_v") == 0
    assert _count(env, "stg_achfile_v") == 10 and _count(env, "stg_bcsxref_rec_v") == 5          # keyless: every record, the duplicates too
    assert _db(env, "SELECT count(*) FROM sweep_ctl.load_rejects WHERE reason IN ('DUP_IN_FILE', 'PK_BLANK', 'PK_SENTINEL')") == "0"
    assert summary_of(r.stdout, 7)["rejected"] == "0"


def test_a_keyless_load_rejects_only_the_records_that_are_entirely_empty(repo):
    d, data, env = repo
    hdr = ["status_code", "b_korg", "amount", "account_number", "effective_date"]
    rows_ = [["A", "104", i * 1.5, 1000 + i, "2024-01-01"] for i in range(1, 4)] + [["", "", "", "", ""], ["0", "0", "0", "0", ""]]
    _write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", hdr, rows_)
    _steps_to(d, env, 5)
    run(d, env, "vsam_07_load_data")
    assert _count(env, "stg_achfile_v") == 3
    assert _db(env, "SELECT count(*) FROM sweep_ctl.load_rejects WHERE reason = 'ALL_NULL' AND target_table = 'stg_achfile_v'") == "2"


def test_apply_obj_does_not_apply_a_key_the_data_cannot_carry_and_the_table_is_loaded_keyless(repo):
    d, data, env = repo
    _ach_with_duplicates(data)
    _steps_to(d, env, 4)
    run(d, env, "vsam_05_apply_ddl")
    r6 = run(d, env, "vsam_06_apply_obj")
    assert _pks(env, "stg_achfile_v") == 0 and "PK_NOT_APPLIED" in r6.stdout + r6.stderr
    s6 = summary_of(r6.stdout, 6)
    assert any(k.startswith("keys not applied") and v != "0" for k, v in s6.items())
    run(d, env, "vsam_07_load_data")
    assert _count(env, "stg_achfile_v") == 10 and _count(env, "stg_bcsxref_rec_v") == 5


def test_a_keyed_load_loads_only_the_valid_records_and_rejects_the_rest(repo):
    d, data, env = repo
    hdr = ["status_code", "b_korg", "amount", "account_number", "effective_date"]
    rows_ = [["A", "104", i * 1.5, 1000 + i, "2024-01-01"] for i in range(1, 7)]
    _write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", hdr, rows_)
    _steps_to(d, env, 6)                                                                          # the key is applied on the (clean) source
    rows_ += [["A", "104", 99.5, 1001, "2024-01-01"], ["A", "104", 5.5, "", "2024-01-01"], ["", "", "", "", ""]]   # a duplicate key, a blank key, an all-empty record
    _write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", hdr, rows_)
    run(d, env, "vsam_07_load_data", "--reload")
    assert _pks(env, "stg_achfile_v") >= 1 and _count(env, "stg_achfile_v") == 6
    reasons = _db(env, "SELECT string_agg(DISTINCT reason, ',' ORDER BY reason) FROM sweep_ctl.load_rejects WHERE target_table = 'stg_achfile_v'")
    assert "DUP_IN_FILE" in reasons and "PK_BLANK" in reasons and "ALL_NULL" in reasons


def test_apply_obj_tables_and_exclude_and_dry_run(repo):
    d, data, env = repo
    _steps_to(d, env, 5)
    dry = run(d, env, "vsam_06_apply_obj", "--dry-run")
    assert _pks(env, "stg_achfile_v") == 0 and "dry run" in dry.stdout.lower()
    run(d, env, "vsam_06_apply_obj", "--exclude", "stg_achfile_v")
    assert _pks(env, "stg_achfile_v") == 0                                                       # excluded: stays keyless
    run(d, env, "vsam_06_apply_obj", "--tables", "stg_achfile_v")
    assert _pks(env, "stg_achfile_v") >= 1


def test_the_summaries_of_steps_1_to_4_report_the_real_numbers(repo):
    d, data, env = repo
    outs = _steps_to(d, env, 4)
    cbdir = d / "track_vsam" / "inputs" / "copybooks"
    s1 = summary_of(outs[1], 1)
    assert int(s1["copybooks in inputs"]) == len(list(cbdir.glob("*.txt"))) + len(list(cbdir.glob("*.cbl"))) + len(list(cbdir.glob("*.cob")))
    assert int(s1["copybooks with keys"]) == int(s1["single"]) + int(s1["composite"]) >= 1                                           # the ACH copybook has a key
    assert int(s1["copybooks in inputs"]) == int(s1["copybooks with keys"]) + int(s1["copybooks without keys"]) + int(s1.get("copybooks that failed to parse", 0))
    assert int(s1["fields extracted (excluding FILLER)"]) >= 1
    s2 = summary_of(outs[2], 2)
    assert s2["files in S3 (all dated copies)"] == "2" and s2["sources discovered (latest copy of each)"] == "2" and int(s2["files mapped"]) + int(s2["files not mapped"]) == 2 and s2["total file size"].endswith(" MB")
    assert s2["tables to be loaded with data"] == "2"
    assert sum(int(v) for k, v in s2.items() if k not in ("files in S3 (all dated copies)", "sources discovered (latest copy of each)", "total file size", "files mapped", "files not mapped", "tables to be loaded with data")) == 2
    s3 = summary_of(outs[3], 3)
    assert s3["files profiled"] == "2" and int(s3["files with PK"]) == int(s3["candidate"]) + int(s3["copybook"])
    assert int(s3["PK passed files"]) + int(s3["PK failed files"]) == int(s3["copybook"]) and int(s3["copybook"]) >= 1            # a file with no key is neither passed nor failed
    s4 = summary_of(outs[4], 4)
    assert int(s4["tables generated"]) >= 2 and int(s4["schemas generated"]) >= 1 and 1 <= int(s4["PKs generated"]) <= int(s4["tables generated"])
    for n in (1, 2, 3, 4):
        assert outs[n].rstrip().splitlines()[-1].lstrip().startswith("=")                                                    # the summary is the last thing of the log


def test_vsam_dry_run_names_every_missing_destination_table_and_exits_non_zero(repo):
    d, data, env = repo
    _ENV[str(d)] = env
    for step in STEPS[:7]:
        run(d, env, step)
    ok = run(d, env, "vsam_07_load_data", "--dry-run", check=False)
    assert ok.returncode == 0 and " 0 problem(s)" in ok.stdout                                                # every destination table exists
    _q("DROP TABLE bss01104.stg_achfile_v")                                                                   # ONE schema loses the table
    bad = run(d, env, "vsam_07_load_data", "--dry-run", check=False)
    assert bad.returncode != 0 and "PROBLEM" in bad.stdout and "stg_achfile_v does not exist" in bad.stdout and "run Step 05" in bad.stdout
    assert " 0 problem(s)" not in bad.stdout
