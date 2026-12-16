"""DM01_cusip end to end against a real PostgreSQL: Phase A (temporary JSONB columns) -> Phase B (cusip_amount_range upsert) -> Phase C (columns dropped),
dry run default, six audit columns, idempotent re-run, changed band updated (needs PostgreSQL)."""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import engine.core.sweep_common as c

ROOT = Path(__file__).resolve().parent.parent
SCH = "bss01105"


@pytest.fixture()
def cu(pg_db, tmp_path):
    c.set_loader_tag("")
    cols = ", ".join(f"bank{i}_fund text, " + ", ".join(f"bank{i}_beg_bal_{j} numeric, bank{i}_ending_bal_{j} numeric, bank{i}_personal_pct_{j} numeric" for j in range(1, 6))
                     for i in range(1, 11))
    c.run_psql(f"""
    CREATE SCHEMA {SCH};
    CREATE TABLE {SCH}.cusip (cusipid bigint PRIMARY KEY, seqid bigint, agileticsfundnumber numeric);
    INSERT INTO {SCH}.cusip VALUES (1, 101, 501), (2, 102, 999);
    CREATE TABLE {SCH}.stg_program_table_bank_rec_v ({cols});
    INSERT INTO {SCH}.stg_program_table_bank_rec_v (bank1_fund, bank1_beg_bal_1, bank1_ending_bal_1, bank1_personal_pct_1,
        bank1_beg_bal_2, bank1_ending_bal_2, bank1_personal_pct_2) VALUES ('501', 0, 100000, 10, 100000, 9999999999999.99, 20);
    """)

    def run(*args):
        e = {k: v for k, v in os.environ.items() if not k.startswith(("PG", "SWEEP_"))}
        e.update(PGHOST=str(c.PGHOST), PGPORT=str(c.PGPORT), PGUSER=str(c.PGUSER), PGPASSWORD=str(c.PGPASSWORD), PGDATABASE=str(c.PGDATABASE),
                 SWEEP_MODEL_WORKDIR=str(tmp_path / "dm01"))
        return subprocess.run([sys.executable, str(ROOT / "data_models" / "DM01_cusip.py"), *args, "--schemas", SCH], capture_output=True, text=True, env=e, cwd=str(ROOT))
    return run


def q(sql):
    return c.run_psql(sql, tuples_only=True, unaligned=True)


def parent_cols():
    return q(f"SELECT string_agg(column_name, ',' ORDER BY column_name) FROM information_schema.columns WHERE table_schema = '{SCH}' AND table_name = 'cusip'")


@pytest.mark.integration
def test_dry_run_is_the_default_and_changes_nothing(cu):
    before = parent_cols()
    r = cu()
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-800:]
    assert parent_cols() == before and q(f"SELECT to_regclass('{SCH}.cusip_amount_range')") in ("", None)
    assert "SWEEP_MODEL_RESULT" in r.stdout


@pytest.mark.integration
def test_phases_a_b_c_fill_the_child_and_drop_the_temporary_columns(cu):
    before = parent_cols()
    r = cu("--execute")
    assert r.returncode == 0, r.stdout[-2500:] + r.stderr[-1200:]
    assert q(f"SELECT count(*) FROM {SCH}.cusip_amount_range") == "3"                                             # 2 bands (matched) + 1 default (unmatched)
    assert q(f"SELECT count(*) FROM {SCH}.cusip_amount_range WHERE seqid = 102 AND begin_balance = 0 AND end_balance = 9999999999999.99") == "1"
    assert parent_cols() == before                                                                                # Phase C dropped the three JSONB columns again
    assert "begin_balance" not in parent_cols() and "mmda_percentage" not in parent_cols()
    ok, total = map(int, q(f"SELECT count(*) FILTER (WHERE createdby = SESSION_USER AND modifiedby = SESSION_USER AND createdby_m = 'fe_migration' "
                           f"AND createddate_m IS NOT NULL AND createddate = modifieddate), count(*) FROM {SCH}.cusip_amount_range").split("|"))
    assert total == 3 and ok == 3
    line = [ln for ln in r.stdout.splitlines() if ln.startswith("SWEEP_MODEL_RESULT")][-1]
    assert json.loads(line.split(" ", 1)[1])["model"] == "dm01_cusip"


@pytest.mark.integration
def test_rerun_is_idempotent_and_a_changed_band_is_updated(cu):
    assert cu("--execute").returncode == 0
    r = cu("--execute", "--mode", "delta")
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-800:]
    assert q(f"SELECT count(*) FROM {SCH}.cusip_amount_range") == "3"
    c.run_psql(f"UPDATE {SCH}.stg_program_table_bank_rec_v SET bank1_ending_bal_1 = 50000")
    r = cu("--execute", "--mode", "delta")
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-800:]
    assert q(f"SELECT count(*) FROM {SCH}.cusip_amount_range") == "3"
    assert q(f"SELECT end_balance FROM {SCH}.cusip_amount_range WHERE seqid = 101 AND begin_balance = 0") == "50000.00"
    assert q(f"SELECT count(*) FROM {SCH}.cusip_amount_range WHERE seqid = 101 AND begin_balance = 0 AND modifiedby = SESSION_USER AND modifieddate > createddate") == "1"
