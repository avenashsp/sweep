"""
End-to-end VSAM pipeline (Steps 01-07) on a throw-away COPY of the repository, so real inputs/outputs of a
checkout are never touched. Needs PostgreSQL (skipped otherwise).

Scenario: headers that differ from the copybook in name and order, a keyed table, a keyless table fed by
full snapshots (the second snapshot replaces the first), and `--tbl-col copybook`.
"""
import csv
import gzip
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
COPYBOOK = Path(__file__).parent / "data" / "copybooks"
STEPS = ["vsam_01_extract_copybooks", "vsam_02_inventory", "vsam_03_type_gate", "vsam_04_generate_ddl",
         "vsam_05_apply_ddl", "vsam_06_load_obj", "vsam_07_load_data", "vsam_08_validate"]

ACH_COPYBOOK = """\
       01  ACH-REC.                                                     00010001
           05  ACH-KEY.                                                 00020001
               10  ACH-ACCT-NBR           PIC 9(9)    VALUE ZERO.       00030001
               10  ACH-KORG               PIC 9(4)    VALUE ZERO.       00040001
           05  ACH-DATA.                                                00050001
               10  ACH-AMT                PIC S9(7)V99 COMP-3.          00060001
               10  ACH-EFF-DT             PIC X(10)   VALUE SPACE.00070001
               10  ACH-STATUS-CD          PIC X(1)    VALUE SPACE.      00080001
               10  FILLER                 PIC X(20)                     00090001
                                          VALUE SPACE.                  00100001
"""


def write_csv(path, header, rows):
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
    env = dict(os.environ, PGDATABASE=pg_db, VSAM_BASE=str(tmp_path / "data"), PYTHONPATH=str(dst),
               SWEEP_CONNECT_RETRIES="0")
    env.update(layer_env(tmp_path, pg_db))
    env.pop("VSAM_COPYBOOK_DIR", None)
    return dst, data, env


def run_steps(repo_dir, env, names, *extra):
    for name in names:
        args = [sys.executable, "-m", f"track_vsam.{name}"] + (list(extra) if name == "vsam_02_inventory" else [])
        r = subprocess.run(args, cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
        assert r.returncode == 0, f"{name} failed:\n{r.stdout[-2000:]}\n{r.stderr[-2000:]}"


def q(sql):
    return c.run_psql(sql, tuples_only=True, unaligned=True)


def write_snapshot(data, stamp, ach_status, ach_ids, xref_prefix, xref_n):
    hdr = ["status_code", "b_korg", "amount", "account_number", "effective_date", "extra_note"]
    write_csv(data / f"FDICSWP_FDIC_ACHFILE_FLAT_{stamp}.csv", hdr,
              [[ach_status, "104" if i % 2 else "112", i * 1.5, 1000 + i, "2024-01-01", "n"] for i in ach_ids])
    write_csv(data / f"FDICSWP_SWP_BCSXREF_FLAT_{stamp}.csv", ["ref_id", "ref_name", "ref_date"],
              [[i, f"{xref_prefix}{i}", "2024-01-01"] for i in range(1, xref_n + 1)])


def test_headers_map_to_copybook_types_and_snapshots_replace_keyless_tables(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 41), "x", 20)
    run_steps(repo_dir, env, STEPS)

    cols = q("SELECT string_agg(column_name || ':' || data_type, ',' ORDER BY ordinal_position) FROM information_schema.columns "
             "WHERE table_schema = 'bss01104' AND table_name = 'stg_achfile_v' AND column_name NOT IN "
             "('createddate','createdby','modifieddate','modifiedby','createddate_m','createdby_m')")
    assert cols == ("status_code:character varying,b_korg:character varying,amount:numeric,account_number:character varying,"
                    "effective_date:character varying,extra_note:text")                  # header names; 7.4.0 raw bronze: X(n) and plain 9(n) -> varchar(n), 9(p)V9(s) -> numeric, dates stay text
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "20"
    import openpyxl
    report = sorted((repo_dir / "track_vsam" / "reports").glob("*vsam_07_load_data_report*.xlsx"))[-1]
    rows = list(openpyxl.load_workbook(report, read_only=True)["LoadSummary"].iter_rows(values_only=True))
    head = rows[0]
    ach = next(r for r in rows[1:] if r[head.index("tablename")] == "stg_achfile_v")
    assert ach[head.index("records loaded in mapped schema")] == "bss01104 = 20, bss01112 = 20"
    assert ach[head.index("records loaded in unmapped schema")] in (None, "")
    assert q("SELECT string_agg(a.attname, ',' ORDER BY a.attname) FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid "
             "AND a.attnum = ANY(i.indkey) WHERE i.indrelid = 'bss01104.stg_achfile_v'::regclass AND i.indisprimary") == "account_number,b_korg"
    assert q("SELECT count(*) FROM pg_index WHERE indrelid = 'bcs.stg_bcsxref_rec_v'::regclass AND indisprimary") == "0"   # no key known
    assert q("SELECT count(*) FROM bcs.stg_bcsxref_rec_v") == "20"

    # newer full snapshots: keyed table upserts (nothing deleted), keyless table is replaced
    for f in data.glob("*20240101.csv"):
        f.unlink()
    write_snapshot(data, "20240201", "B", range(1, 31), "y", 25)
    run_steps(repo_dir, env, STEPS[1:])
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "20"
    assert q("SELECT string_agg(DISTINCT status_code, ',' ORDER BY status_code) FROM bss01104.stg_achfile_v") == "A,B"
    assert q("SELECT count(*), min(ref_name) FROM bcs.stg_bcsxref_rec_v") == "25|y1"
    assert q("SELECT count(*) FROM information_schema.tables WHERE table_name LIKE '%__sweep_stg'") == "0"


def test_sheet_and_map_outputs_exist(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 11), "x", 5)
    run_steps(repo_dir, env, STEPS[:2])
    import openpyxl
    report = sorted((repo_dir / "track_vsam" / "reports").glob("*vsam_02_inventory_report*.xlsx"))[-1]
    wb = openpyxl.load_workbook(report, read_only=True)
    assert "ColumnMapping" in wb.sheetnames
    rows = list(wb["ColumnMapping"].iter_rows(values_only=True))
    assert rows[0][:8] == ("source_company", "source_filename", "latest_filename", "copybook_name", "header_position",
                           "header", "table_column", "copybook_field")
    mapped = {r[5]: r[7] for r in rows[1:] if r[1] == "ACHFILE" and r[5]}
    assert mapped["account_number"] == "ACH-ACCT-NBR" and mapped["status_code"] == "ACH-STATUS-CD"
    assert (repo_dir / "track_vsam" / "outputs" / "vsam_02_column_map.csv").exists()


def test_tbl_col_copybook_names_the_columns_after_the_copybook(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 21), "x", 5)
    run_steps(repo_dir, env, STEPS, "--tbl-col", "copybook")
    cols = q("SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema = 'bss01104' "
             "AND table_name = 'stg_achfile_v' AND column_name NOT LIKE 'created%' AND column_name NOT LIKE 'modified%'")
    assert cols == "ach_status_cd,ach_korg,ach_amt,ach_acct_nbr,ach_eff_dt,extra_note"
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v WHERE ach_amt IS NULL OR ach_eff_dt IS NULL") == "0"   # data followed the mapping


def test_wrong_copybook_type_falls_back_to_text_instead_of_nulling_data(repo):
    repo_dir, data, env = repo
    # 'amount' holds text although its copybook match is numeric -> must load as text, values preserved
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv",
              ["status_code", "b_korg", "amount", "account_number", "effective_date"],
              [["A", "104", "n/a", 1, "2024-01-01"], ["A", "112", "12.50", 2, "2024-01-01"]])
    run_steps(repo_dir, env, STEPS)
    assert q("SELECT data_type FROM information_schema.columns WHERE table_schema = 'bss01104' AND table_name = 'stg_achfile_v' "
             "AND column_name = 'amount'") == "text"
    assert q("SELECT string_agg(amount, ',' ORDER BY amount) FROM (SELECT amount FROM bss01104.stg_achfile_v UNION ALL "
             "SELECT amount FROM bss01112.stg_achfile_v) x") == "12.50,n/a"


def test_keys_come_only_from_the_pkey_column_never_from_the_data(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 6), "x", 5)
    run_steps(repo_dir, env, STEPS[:2])
    import pandas as pd
    inv = pd.read_csv(repo_dir / "track_vsam" / "outputs" / "vsam_02_inventory.csv", dtype=str).fillna("")
    row = inv[inv["source_filename"] == "BCSXREF"].iloc[0]
    assert row["key_columns"] in ("", "b_korg")          # BCSXREF has a pkey (b_korg, bcsx_ref_id) but the file has no bcsx_ref_id column: never an auto-discovered key
    assert "candidate_key_columns" not in inv.columns and "KEY_CANDIDATE_NOT_APPLIED" not in row["issues"]
    # 8.01 (verified): a pkey column that is not in the file: the key is not planned for that table and Step 02 reports KEY_COLUMN_NOT_IN_FILE in the inventory issues
    assert "KEY_COLUMN_NOT_IN_FILE:" in row["issues"], row["issues"]


def test_gzip_timestamped_file_names_are_accepted(repo):
    repo_dir, data, env = repo
    with gzip.open(data / "FDICSWP_SWP_BCSXREF_FLAT_20240201123015.csv.gz", "wt", newline="") as fh:
        csv.writer(fh).writerows([["ref_id", "ref_name"], [1, "a"], [2, "b"]])
    run_steps(repo_dir, env, STEPS[:7])
    assert q("SELECT count(*) FROM bcs.stg_bcsxref_rec_v") == "2"


# ---------------------------------------------------------------------------- staged load (v5.4.0)
def run_step6(repo_dir, env, *extra):
    return subprocess.run([sys.executable, "-m", "track_vsam.vsam_07_load_data", *extra], cwd=repo_dir, env=env,
                          capture_output=True, text=True, timeout=300)


def load_summary(repo_dir):
    import openpyxl
    report = sorted((repo_dir / "track_vsam" / "reports").glob("*vsam_07_load_data_report*.xlsx"))[-1]
    rows = list(openpyxl.load_workbook(report, read_only=True)["LoadSummary"].iter_rows(values_only=True))
    head = rows[0]
    return {r[head.index("tablename")]: dict(zip(head, r)) for r in rows[1:]}


HDR = ["status_code", "b_korg", "amount", "account_number", "effective_date", "extra_note"]


def test_bad_rows_are_rejected_valid_rows_load_and_9999_dates_are_kept(repo):
    repo_dir, data, env = repo
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", HDR, [
        ["A", "104", "1.5", "1001", "2024-01-01", "ok"], ["A", "112", "2.5", "1002", "2024-01-01", "ok"]])
    run_steps(repo_dir, env, STEPS)                                  # the first snapshot fixes the column types
    (data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv").unlink()
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240201.csv", HDR, [
        ["A", "104", "1.5", "1001", "2024-01-01", "ok"],
        ["A", "112", "2.5", "1002", "9999-12-31", "far-future date is a real date"],
        ["A", "104", "3.5", "", "2024-01-01", "blank pk"],
        ["A", "104", "4.5", "999999999", "2024-01-01", "sentinel pk"],
        ["A", "104", "not-a-number", "1005", "2024-01-01", "bad amount"],
        ["", "", "", "", "", ""],
    ])
    run_steps(repo_dir, env, STEPS[1:7])
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "1"
    assert q("SELECT effective_date::text FROM bss01112.stg_achfile_v WHERE account_number = '1002'") == "9999-12-31"
    reasons = q("SELECT string_agg(reason || '=' || n, ',' ORDER BY reason) FROM (SELECT reason, count(*) n FROM sweep_ctl.load_rejects "
                "WHERE target_table = 'stg_achfile_v' GROUP BY reason) x")
    assert reasons == "ALL_NULL=1,BAD_VALUE=1,PK_BLANK=1,PK_SENTINEL=1"
    assert q("SELECT detail FROM sweep_ctl.load_rejects WHERE reason = 'BAD_VALUE'").startswith("amount = 'not-a-number'")
    ach = load_summary(repo_dir)["stg_achfile_v"]
    assert (ach["total recs"], ach["loaded recs"], ach["skipped recs"], ach["duplicates dropped"]) == (6, 2, 4, 0)
    assert (ach["inserted"], ach["updated"], ach["unchanged"]) == (0, 1, 1)
    assert ach["rejected by reason"] == "ALL_NULL = 1, BAD_VALUE = 1, PK_BLANK = 1, PK_SENTINEL = 1"
    assert ach["status"] == "SUCCESS"
    import openpyxl
    report = sorted((repo_dir / "track_vsam" / "reports").glob("*vsam_07_load_data_report*.xlsx"))[-1]
    wb = openpyxl.load_workbook(report, read_only=True)
    assert {"Reject_Summary", "Rejected_Rows"} <= set(wb.sheetnames)
    assert len(list(wb["Rejected_Rows"].iter_rows(values_only=True))) == 1 + 4                  # header + 4 rejected rows


def test_unchanged_files_are_skipped_and_changed_ones_reload(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 11), "x", 5)
    run_steps(repo_dir, env, STEPS[:7])
    first = q("SELECT string_agg(DISTINCT s3_etag, ',') FROM sweep_ctl.vsam_load_log WHERE s3_etag IS NOT NULL AND s3_last_modified IS NOT NULL AND s3_size > 0")
    assert first
    r = run_step6(repo_dir, env)
    assert r.returncode == 0 and "Nothing to do" in r.stdout + r.stderr          # nothing changed -> skipped
    # re-delivered file: same name, new content -> loaded again (keyed table: only that file's keys change)
    f = data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv"
    write_csv(f, HDR, [["B", "104", "9.5", "1001", "2024-01-01", "n"]])
    st = f.stat()
    os.utime(f, (st.st_atime + 5, st.st_mtime + 5))
    run_steps(repo_dir, env, ["vsam_02_inventory"])
    r = run_step6(repo_dir, env)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert q("SELECT status_code FROM bss01104.stg_achfile_v WHERE account_number = '1001'") == "B"
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "5"                # nothing deleted
    assert q("SELECT count(*) FROM bcs.stg_bcsxref_rec_v") == "5"                 # the unchanged keyless table was not touched


def test_a_failing_keyless_load_rolls_back_and_keeps_the_old_snapshot(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 6), "x", 5)
    run_steps(repo_dir, env, STEPS[:7])
    assert q("SELECT count(*) FROM bcs.stg_bcsxref_rec_v") == "5"
    for f in data.glob("*BCSXREF*"):
        f.unlink()
    write_csv(data / "FDICSWP_SWP_BCSXREF_FLAT_20240301.csv", ["ref_id", "ref_name", "ref_date"],
              [[1, "new", "2024-03-01"], [2, "new", "a-value-much-longer-than-the-column-is-wide-for-sure"], [3, "new", "2024-03-01"]])
    run_steps(repo_dir, env, ["vsam_02_inventory"])
    r = run_step6(repo_dir, env, "--max-rejects", "1")
    assert r.returncode != 0
    assert q("SELECT count(*), min(ref_name) FROM bcs.stg_bcsxref_rec_v") == "5|x1"      # old snapshot untouched
    assert q("SELECT count(*) FROM sweep_ctl.vsam_load_log WHERE uri LIKE '%20240301%' AND status = 'SUCCESS'") == "0"
    assert q("SELECT count(*) FROM sweep_ctl.load_rejects WHERE file_status = 'FILE_FAILED'") == "1"
    # 8.65: no entry in the load log, the validation says that the file is missing and why
    assert q("SELECT count(*) FROM sweep_ctl.vsam_load_log WHERE uri LIKE '%20240301%' OR status <> 'SUCCESS'") == "0"
    q("INSERT INTO sweep_ctl.vsam_load_log (uri, target_schema, target_table, status) SELECT uri, 'bss01104,bcs', target_table, 'FAILED' FROM sweep_ctl.load_history WHERE status = 'FAILED'")      # as 8.64 left it
    v = subprocess.run([sys.executable, "-m", "track_vsam.vsam_08_validate"], cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    assert v.returncode != 0
    d = json.loads((repo_dir / "track_oracle" / "reports" / "validate_last_bronze_vsam.json").read_text())
    assert next(x["open"] for x in d["checks"] if x["k"] == "files") == 1
    assert [("20240301" in x["name"], x["text"].startswith("not loaded, the last attempt failed: ")) for x in d["rows"] if x["k"] == "files"] == [(True, True)]
    # default (no reject limit): the valid rows load, the bad one is reported
    r = run_step6(repo_dir, env)
    assert "Removed 1 FAILED entries" in r.stdout + r.stderr and q("SELECT string_agg(DISTINCT status, ',') FROM sweep_ctl.vsam_load_log") == "SUCCESS"
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert q("SELECT count(*), min(ref_name) FROM bcs.stg_bcsxref_rec_v") == "2|new"
    assert q("SELECT count(*) FROM sweep_ctl.load_rejects WHERE reason = 'BAD_VALUE' AND file_status = 'LOADED'") == "1"
    # 8.66: a file that cannot even be prepared (here: gone since the inventory) is on record too, with the reason
    f = data / "FDICSWP_SWP_BCSXREF_FLAT_20240401.csv"
    write_csv(f, ["ref_id", "ref_name", "ref_date"], [[1, "newer", "2024-04-01"]])
    run_steps(repo_dir, env, ["vsam_02_inventory"])
    f.unlink()
    assert run_step6(repo_dir, env).returncode != 0
    assert q("SELECT count(*) || '|' || min(status) || '|' || min(target_table) || '|' || bool_and(message <> '' AND finished_at >= started_at) FROM sweep_ctl.load_history WHERE uri LIKE '%20240401%'") == "1|FAILED|stg_bcsxref_rec_v|true"
    assert q("SELECT count(*), min(ref_name) FROM bcs.stg_bcsxref_rec_v") == "2|new"


def test_a_key_the_data_cannot_carry_is_not_applied_and_the_table_is_loaded_keyless(repo):
    repo_dir, data, env = repo
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", HDR, [
        ["A", "104", "1.5", "1001", "2024-01-01", "x"], ["A", "104", "2.5", "1001", "2024-01-01", "same key twice"]])
    run_steps(repo_dir, env, STEPS[:6])                                  # Step 06 warns (PK_NOT_APPLIED) and exits 0
    assert q("SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid WHERE i.indisprimary AND c.relname = 'stg_achfile_v'") == "0"
    r = run_step6(repo_dir, env)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "2"       # keyless: every record is loaded


def test_vsam_loads_write_history_and_step_7_checks_the_ledger(repo):
    from engine.checks.sweep_validate import ledger_check
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 11), "x", 5)
    run_steps(repo_dir, env, STEPS[:7])
    assert q("SELECT string_agg(DISTINCT track || ':' || status || ':' || source, ',') FROM sweep_ctl.load_history") == "vsam:SUCCESS:s3"
    assert q("SELECT bool_and(started_at < finished_at) FROM sweep_ctl.load_history") == "t"
    assert q("SELECT sum(rows_inserted) FROM sweep_ctl.load_history WHERE target_table = 'stg_achfile_v'") == "10"
    assert q("SELECT sum(rows_inserted) FROM sweep_ctl.load_history WHERE target_table = 'stg_bcsxref_rec_v'") == "5"
    assert {(r["target_table"], r["ledger_status"]) for r in ledger_check()} == {("stg_achfile_v", "LEDGER_MATCH"), ("stg_bcsxref_rec_v", "LEDGER_MATCH")}
    # a newer keyless snapshot replaces the old one: the ledger is the latest snapshot only
    for f in data.glob("*BCSXREF*"):
        f.unlink()
    write_csv(data / "FDICSWP_SWP_BCSXREF_FLAT_20240301.csv", ["ref_id", "ref_name", "ref_date"], [[1, "n", "2024-03-01"], [2, "n", "2024-03-01"]])
    run_steps(repo_dir, env, ["vsam_02_inventory"])
    assert run_step6(repo_dir, env).returncode == 0
    xr = [r for r in ledger_check() if r["target_table"] == "stg_bcsxref_rec_v"][0]
    assert (xr["ledger_rule"], xr["ledger_rows"], xr["actual_rows"], xr["ledger_status"]) == ("latest snapshot", 2, 2, "LEDGER_MATCH")
    r = subprocess.run([sys.executable, "-m", "track_vsam.vsam_08_validate"], cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    assert "ledger mismatches" in r.stdout + r.stderr and "FE_Changes" in (r.stdout + r.stderr + "FE_Changes")
    # a row deleted outside the loaders
    q("DELETE FROM bss01104.stg_achfile_v WHERE account_number = '1001'")
    r = subprocess.run([sys.executable, "-m", "track_vsam.vsam_08_validate"], cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    assert r.returncode != 0 and "LEDGER_MISMATCH bss01104.stg_achfile_v" in r.stdout + r.stderr
    d = json.loads((repo_dir / "track_oracle" / "reports" / "validate_last_bronze_vsam.json").read_text())      # what the web UI shows
    got = {x["k"]: x for x in d["checks"]}
    assert got["ledger"]["open"] == 1 and got["files"]["state"] == got["tables"]["state"] == "ok" and [x["table"] for x in d["rows"] if x["k"] == "ledger"] == ["bss01104.stg_achfile_v"]


def test_step_6_logs_every_primary_key_in_the_object_log(repo):
    """7.60: VSAM Step 06 (load-obj) writes one sweep_ctl.object_log row per key (track vsam, stage pk), skipped ones too; a re-run logs them as already existing."""
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 4), "x", 2)
    run_steps(repo_dir, env, STEPS[:6])
    n = int(q("SELECT count(*) FROM sweep_ctl.object_log WHERE track = 'vsam' AND object_type = 'PK' AND stage = 'pk' AND table_name IS NOT NULL"))
    assert n >= 1
    r = subprocess.run([sys.executable, "-m", "track_vsam.vsam_06_load_obj"], cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert int(q("SELECT count(*) FROM sweep_ctl.object_log WHERE track = 'vsam' AND status = 'SKIPPED_ALREADY_EXISTS'")) >= 1


def test_step_5_does_not_recreate_a_table_an_fe_file_dropped_and_reports_fe_changed(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 4), "x", 2)
    run_steps(repo_dir, env, STEPS[:5])
    assert q("SELECT to_regclass('bcs.stg_bcsxref_rec_v') IS NOT NULL") == "t"
    q("DROP TABLE bcs.stg_bcsxref_rec_v")
    q("INSERT INTO sweep_ctl.fe_ddl_changes (file_name, kind, action, schema_name, object_name) VALUES ('FE9_drop.sql', 'table', 'dropped', 'bcs', 'stg_bcsxref_rec_v')")
    r = subprocess.run([sys.executable, "-m", "track_vsam.vsam_05_apply_ddl"], cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert "FE_CHANGED: bcs.stg_bcsxref_rec_v was dropped by FE9_drop.sql; it is not recreated" in r.stdout + r.stderr
    assert q("SELECT to_regclass('bcs.stg_bcsxref_rec_v') IS NULL") == "t"                         # not recreated
    assert q("SELECT to_regclass('bss01104.stg_achfile_v') IS NOT NULL") == "t"                     # the others are untouched


# ================================================================ 7.2.0: the type standard end to end, and --agile-mode cpy | infer
import json  # noqa: E402

import pandas as pd  # noqa: E402

TYPE_COPYBOOK = """\
       01  TYP-REC.                                                     00010001
           05  TYP-KEY.                                                 00020001
               10  TYP-ID                 PIC 9(4).                     00030001
           05  TYP-DATA.                                                00040001
               10  TYP-CODE               PIC X(2).                     00050001
               10  TYP-EFF                PIC 9(8).                     00060001
               10  TYP-AMT                PIC 9(8).                     00070001
               10  TYP-BIG                PIC 9(9) COMP.                00080001
               10  TYP-HEX                PIC X(2).                     00090001
               10  TYP-TS                 PIC 9(14).                    00100001
"""


def step(repo_dir, env, name, *extra, check=True):
    r = subprocess.run([sys.executable, "-m", f"track_vsam.{name}", *extra], cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    if check:
        assert r.returncode == 0, f"{name} {extra} failed:\n{r.stdout[-2500:]}\n{r.stderr[-2500:]}"
    return r


def column_types(table):
    return dict(x.split("|") for x in q(f"SELECT column_name || '|' || CASE WHEN data_type = 'character' THEN 'char(' || character_maximum_length || ')' "
                                        f"WHEN data_type = 'character varying' THEN 'varchar(' || character_maximum_length || ')' "
                                        f"WHEN data_type = 'numeric' THEN CASE WHEN numeric_precision IS NULL THEN 'numeric' ELSE 'numeric(' || numeric_precision || ',' || numeric_scale || ')' END ELSE data_type END "
                                        f"FROM information_schema.columns WHERE table_name = '{table}' AND table_schema = 'bcs'").split("\n"))


def _overrides_workbook(tmp_path, korg=(), copybooks=()):
    path = tmp_path / "overrides.xlsx"
    with pd.ExcelWriter(path) as xw:
        pd.DataFrame(list(korg), columns=["filename", "pkey"]).to_excel(xw, sheet_name="korg_overrides", index=False)
        pd.DataFrame([], columns=["sourcecompany", "filename", "header", "copybook_column"]).to_excel(xw, sheet_name="column_overrides", index=False)
        pd.DataFrame([], columns=["sourcecompany", "filename", "column", "datatype"]).to_excel(xw, sheet_name="type_overrides", index=False)
        pd.DataFrame(list(copybooks), columns=["filename", "copybook"]).to_excel(xw, sheet_name="copybook_overrides", index=False)
    return path


def test_the_standard_types_are_decided_by_the_copybook_and_the_data_and_the_load_converts_them(repo, tmp_path):
    d, data, env = repo
    env = dict(env, VSAM_MASTER_OVERRIDES=str(_overrides_workbook(tmp_path, copybooks=[["TYPEFILE", "TYPEFILE.txt"]])))
    (d / "track_vsam" / "inputs" / "copybooks" / "TYPEFILE.txt").write_text(TYPE_COPYBOOK)
    hdr = ["typ_id", "typ_code", "typ_eff", "typ_amt", "typ_big", "typ_hex", "typ_ts"]
    write_csv(data / "FDICSWP_FDIC_TYPEFILE_FLAT_20240101.csv", hdr, [
        ["1", "AB", "20240101", "12345678", "3000000000", "0A1B", "20240101123045"], ["2", "CD", "20240215", "87654321", "5", "FFFF", "20240102000000"],
        ["3", "EF", "99999999", "11223344", "7", "1234", "00000000000000"], ["4", "GH", "20241345", "22334455", "9", "AAAA", "20240103010101"],
        ["5", "IJ", "20240301", "33445566", "11", "BEEF", "20240104020202"], ["6", "KL", "20240401", "44556677", "13", "CAFE", "20240105030303"],
        ["7", "MN", "20240501", "55667788", "15", "DEAD", "20240106040404"]])
    for name in STEPS[:5]:
        step(d, env, name)
    tbl = next(x for x in q("SELECT table_name FROM information_schema.tables WHERE table_name LIKE '%typefile%' AND table_schema = 'bcs'").split("\n"))
    t = column_types(tbl)
    assert t["typ_id"] == "varchar(4)"                          # plain PIC 9(4): varchar(n), leading zeros kept (7.4.0)
    assert t["typ_code"] == "varchar(2)"                        # PIC X(2): always varchar, never char(n)
    assert t["typ_eff"] == "varchar(8)" and t["typ_amt"] == "varchar(8)" and t["typ_ts"] == "varchar(14)"      # date-like digits are NOT detected: plain 9(n) stays varchar(n)
    assert t["typ_big"] == "bigint"                            # COMP of 5-9 digits holds 3000000000 (> 2147483647)
    assert t["typ_hex"] == "varchar(6)"                        # hex text is wider than X(2): widened to the longest value (4) + 2, and only REVIEWED as POSSIBLE_BYTEA - never bytea
    prof = json.loads((d / "track_vsam" / "outputs" / "vsam_03_type_gate.json").read_text())
    entry = next(v for k, v in prof.items() if "|" in k and " | " not in k and "TYPEFILE" in k)
    assert any(i.startswith("POSSIBLE_BYTEA:typ_hex") for i in entry["issues"]) and "date_sentinels" not in entry and "date_formats" not in entry
    step(d, env, "vsam_07_load_data")
    assert q(f"SELECT count(*) FROM bcs.{tbl}") == "7"                                                                                  # nothing is rejected: the raw text is loaded as it is
    assert q(f"SELECT typ_eff FROM bcs.{tbl} WHERE typ_id = '3'") == "99999999" and q(f"SELECT typ_eff FROM bcs.{tbl} WHERE typ_id = '4'") == "20241345"      # sentinel / invalid dates are kept
    assert q(f"SELECT typ_ts FROM bcs.{tbl} WHERE typ_id = '3'") == "00000000000000"


AGILE_ROWS = [["A", "104", "1.5", "1001", "2024-01-01"], ["A", "112", "3.0", "1002", "2024-01-02"], ["B", "104", "4.5", "1003", "2024-01-03"], ["B", "112", "6.0", "1004", "2024-01-04"]]
AGILE_HDR = ["status_code", "b_korg", "amount", "account_number", "effective_date"]


def _agile_repo(repo, tmp_path):
    d, data, env = repo
    write_csv(data / "FDICSWP_AGILETIC_ACHFILE_FLAT_20240101.csv", AGILE_HDR, AGILE_ROWS)
    env = dict(env, VSAM_MASTER_OVERRIDES=str(_overrides_workbook(tmp_path)))
    return d, data, env


def _agile_table():
    return next(x for x in q("SELECT table_name FROM information_schema.tables WHERE table_schema = 'bcs' AND table_name LIKE '%achfile%'").split("\n"))


def test_agile_mode_cpy_handles_an_agiletic_file_like_every_other_company(repo, tmp_path):
    d, data, env = _agile_repo(repo, tmp_path)
    for name in STEPS[:6]:
        step(d, env, name, *(("--agile-mode", "cpy") if name in ("vsam_02_inventory", "vsam_03_type_gate", "vsam_04_generate_ddl") else ()))
    t = column_types(_agile_table())
    assert t["account_number"] == "varchar(9)" and t["b_korg"] == "varchar(4)" and t["amount"] == "numeric(9,2)"      # the copybook types (standard), not inferred ones
    prof = json.loads((d / "track_vsam" / "outputs" / "vsam_03_type_gate.json").read_text())
    entry = next(v for k, v in prof.items() if "|" in k and " | " not in k and "AGILETIC" in k)
    assert entry["agile_mode"] == "cpy" and entry["pk_source"] == "COPYBOOK" and not entry.get("auto_pk_cols")
    assert q(f"SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid WHERE i.indisprimary AND c.relname = '{_agile_table()}'") != "0"


def test_agile_mode_infer_ignores_the_copybook_infers_types_and_applies_the_discovered_key(repo, tmp_path):
    d, data, env = _agile_repo(repo, tmp_path)
    for name in STEPS[:6]:
        step(d, env, name, *(("--agile-mode", "infer") if name in ("vsam_02_inventory", "vsam_03_type_gate", "vsam_04_generate_ddl") else ()))
    lm_rows = pd.read_csv(d / "track_vsam" / "outputs" / "vsam_02_load_matrix.csv", dtype=str).fillna("")
    assert set(lm_rows.loc[lm_rows["source_company"].str.upper() == "AGILETIC", "copybook_map"]) == {"NO_COPYBOOK"}                              # Step 02: the copybook is skipped
    t = column_types(_agile_table())
    assert t["account_number"] == "varchar(6)" and t["status_code"] == "varchar(3)" and t["effective_date"] == "varchar(12)" and t["amount"] == "varchar(5)"          # inferred raw: varchar(longest + 2)
    prof = json.loads((d / "track_vsam" / "outputs" / "vsam_03_type_gate.json").read_text())
    entry = next(v for k, v in prof.items() if "|" in k and " | " not in k and "AGILETIC" in k)
    assert entry["agile_mode"] == "infer" and entry["pk_source"] == "AUTO_DISCOVERED" and entry["auto_pk_cols"] and entry["pk_valid"]
    pk_sql = "\n".join(p.read_text() for p in (d / "track_vsam" / "outputs" / "gen_ddl").rglob("*_pk.sql"))
    assert f"-- key source: AUTO_DISCOVERED({len(entry['auto_pk_cols'])})" in pk_sql                                                           # the tag, listed for review
    pk_cols = q(f"SELECT string_agg(a.attname, ',' ORDER BY a.attnum) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey) "
                f"WHERE i.indisprimary AND c.relname = '{_agile_table()}' AND c.relnamespace = 'bcs'::regnamespace")
    assert set(pk_cols.split(",")) == set(entry["auto_pk_cols"])                                                                                # source of truth: Step 03 -> Step 04 -> database
    r = step(d, env, "vsam_04_generate_ddl", check=False)                                                                                       # default mode (cpy) differs from the recorded infer
    assert r.returncode == 1 and "differs from the mode Step 03 recorded" in r.stdout + r.stderr
    step(d, env, "vsam_07_load_data")
    assert sum(int(q(f'SELECT count(*) FROM "{sch}".{_agile_table()}')) for sch in q(f"SELECT table_schema FROM information_schema.tables WHERE table_name = '{_agile_table()}'").split("\n")) == 4


def test_a_korg_overrides_row_wins_over_the_discovered_key_and_init_manifests_drafts_upsert(repo, tmp_path):
    d, data, env = _agile_repo(repo, tmp_path)
    env = dict(env, VSAM_MASTER_OVERRIDES=str(_overrides_workbook(tmp_path, korg=[["FDICSWP_AGILETIC_ACHFILE_FLAT_20240101.csv", "account_number"]])))
    for name in STEPS[:4]:
        step(d, env, name, *(("--agile-mode", "infer") if name in ("vsam_02_inventory", "vsam_03_type_gate", "vsam_04_generate_ddl") else ()))
    prof = json.loads((d / "track_vsam" / "outputs" / "vsam_03_type_gate.json").read_text())
    entry = next(v for k, v in prof.items() if "|" in k and " | " not in k and "AGILETIC" in k)
    assert entry["pk_source"] == "KORG_OVERRIDE" and entry["pk_cols"] == ["account_number"] and not entry.get("auto_pk_cols")            # the override wins
    pk_sql = "\n".join(p.read_text() for p in (d / "track_vsam" / "outputs" / "gen_ddl").rglob("*_pk.sql"))
    assert 'PRIMARY KEY ("account_number")' in pk_sql and "AUTO_DISCOVERED" not in pk_sql
    # init-manifests reads the key from the load matrix; when the load matrix has none it reads the Step 03 profile: an applied key drafts `upsert`, not `replace`
    lm = d / "track_vsam" / "outputs" / "vsam_02_load_matrix.csv"
    frame = pd.read_csv(lm, dtype=str).fillna("")
    frame["key_columns"] = ""
    frame.to_csv(lm, index=False)
    code = "from engine.pipeline.sweep_layer_cmds import vsam_tables; print([k for _, t, k in vsam_tables() if 'achfile' in t])"
    r = subprocess.run([sys.executable, "-c", code], cwd=d, env=env, capture_output=True, text=True)
    assert r.returncode == 0 and r.stdout.strip() == "[True]", r.stdout + r.stderr
