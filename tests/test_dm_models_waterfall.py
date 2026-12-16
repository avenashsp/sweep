"""DM03-DM06 (waterfall family) end to end against a real PostgreSQL: dry run default, numbered chain, six audit columns, idempotent re-run,
`--replace` / `--truncate` (a model may delete its own rows), result line (needs PostgreSQL)."""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import engine.core.sweep_common as c

ROOT = Path(__file__).resolve().parent.parent
MODELS = ROOT / "data_models"
SCH = "bss01105"


def _wide(prefix, n, typ):
    return ", ".join(f"{prefix}{i} {typ}" for i in range(1, n + 1))


@pytest.fixture()
def wf(pg_db, tmp_path):
    c.set_loader_tag("")
    c.run_psql(f"""
    CREATE SCHEMA bcs; CREATE SCHEMA {SCH};
    CREATE TABLE bcs.broker (brokerid bigint, brokername text);
    INSERT INTO bcs.broker VALUES (1, 'UMB Corporate Trust'), (2, 'Empower'), (3, 'Edelman'), (4, 'Brex'), (5, 'LPL'), (6, 'Access Alternative Investments');
    CREATE TABLE {SCH}.stg_product_info_rec_type4_v (prdct_cusip text, prgbnk_processor_no1 text, prdct_overall_priority_ind text,
        {_wide('prdct_agile_fund_no', 30, 'text')}, {_wide('prgbnk_weighted_rate', 30, 'numeric')}, {_wide('prdct_priority', 30, 'int')},
        {_wide('prdct_agile_prod_no', 30, 'text')});
    INSERT INTO {SCH}.stg_product_info_rec_type4_v (prdct_cusip, prgbnk_processor_no1, prdct_overall_priority_ind, prdct_agile_fund_no1, prgbnk_weighted_rate1,
        prdct_priority1, prdct_agile_prod_no1) VALUES ('SF8888629', 'proc one', 'Y', '501', 0.5, 1, '501'), ('FT8888108', 'proc two', 'N', '502', 0, 1, '502');
    CREATE TABLE {SCH}.stg_program_table_bank_rec_v ({_wide('bank', 10, 'text').replace(' text', '_cusip text').replace(',', ',')});
    INSERT INTO {SCH}.stg_program_table_bank_rec_v (bank1_cusip, bank2_cusip) VALUES ('501', '502');
    CREATE TABLE {SCH}.cusip (cusipid bigint, bankid bigint, agileticsfundnumber int);
    INSERT INTO {SCH}.cusip VALUES (1, 11, 501), (2, 12, 502);
    CREATE TABLE {SCH}.investoraccount (investoraccountid bigint, accountnumber text);
    INSERT INTO {SCH}.investoraccount VALUES (1, 'A1'), (2, 'A2'), (3, 'A3');
    CREATE TABLE {SCH}.stg_mxsopt_wrk_v (broker_account text, original_brk_cusip text, to_product_cusip text);
    INSERT INTO {SCH}.stg_mxsopt_wrk_v VALUES ('A1', 'SF8888629', 'FT8888108');
    CREATE TABLE bcs.waterfall (waterfall_id bigserial PRIMARY KEY, waterfall_code text, broker_id bigint, product_id int, description text,
        static_waterfall text, withdrawal_logic text, is_active boolean, secondary_broker_id int, UNIQUE (waterfall_code, broker_id));
    CREATE TABLE bcs.waterfall_program_bank (wpb_id bigserial PRIMARY KEY, waterfall_id bigint, bank_id bigint, priority int, allocation_percent numeric,
        primary_indicator int, effective_date date NOT NULL, is_active boolean);
    CREATE TABLE {SCH}.waterfall_customer (wcust_id bigserial PRIMARY KEY, waterfall_id bigint, investor_account_id bigint, enrolled_date date,
        opted_out boolean, secondary_primary_bank_id bigint, is_active boolean);
    CREATE TABLE {SCH}.waterfall_customer_opt_out_bank (id bigserial PRIMARY KEY, wcust_id bigint, wpb_id bigint, opt_out_date date, is_active boolean);
    """)

    def run(name, *args):
        e = {k: v for k, v in os.environ.items() if not k.startswith(("PG", "SWEEP_"))}
        e.update(PGHOST=str(c.PGHOST), PGPORT=str(c.PGPORT), PGUSER=str(c.PGUSER), PGPASSWORD=str(c.PGPASSWORD), PGDATABASE=str(c.PGDATABASE),
                 SWEEP_MODEL_WORKDIR=str(tmp_path / name))
        return subprocess.run([sys.executable, str(MODELS / f"{name}.py"), *args, "--schemas", SCH], capture_output=True, text=True, env=e, cwd=str(ROOT))
    return run


def q(sql):
    return c.run_psql(sql, tuples_only=True, unaligned=True)


def result(r):
    lines = [ln for ln in r.stdout.splitlines() if ln.startswith("SWEEP_MODEL_RESULT")]
    assert lines, r.stdout[-600:] + r.stderr[-600:]
    return json.loads(lines[-1].split(" ", 1)[1])


def audit_ok(table):
    r = q(f"SELECT count(*) FILTER (WHERE createdby = SESSION_USER AND modifiedby = SESSION_USER AND createddate = modifieddate AND createdby_m = 'fe_migration' "
          f"AND createddate_m IS NOT NULL), count(*) FROM {table}")
    ok, total = map(int, r.split("|"))
    assert total > 0 and ok == total, (table, r)


def chain(wf):
    for n in ("DM03_waterfall", "DM04_waterfall_program_bank", "DM05_waterfall_customer", "DM06_waterfall_customer_opt_out_bank"):
        r = wf(n, "--execute")
        assert r.returncode == 0, n + "\n" + r.stdout[-1500:] + r.stderr[-800:]


@pytest.mark.integration
@pytest.mark.parametrize("name,table", [("DM03_waterfall", "bcs.waterfall"), ("DM05_waterfall_customer", f"{SCH}.waterfall_customer")])
def test_dry_run_is_the_default_and_changes_nothing(wf, name, table):
    cols = q(f"SELECT count(*) FROM information_schema.columns WHERE table_schema || '.' || table_name = '{table}'")
    r = wf(name)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-800:]
    assert q(f"SELECT count(*) FROM {table}") == "0"
    assert q(f"SELECT count(*) FROM information_schema.columns WHERE table_schema || '.' || table_name = '{table}'") == cols      # no ALTER either
    assert result(r)["dry_run"] is True


@pytest.mark.integration
def test_numbered_chain_loads_all_four_tables_with_the_six_audit_columns(wf):
    chain(wf)
    assert q("SELECT count(*) FROM bcs.waterfall") == "2"
    assert q("SELECT broker_id FROM bcs.waterfall WHERE waterfall_code = 'FT8888108'") == "3"                       # Edelman
    assert q("SELECT secondary_broker_id FROM bcs.waterfall WHERE waterfall_code = 'SF8888629'") == "111"          # post-insert rule
    assert q("SELECT count(*) FROM bcs.waterfall_program_bank") == "2"
    assert q(f"SELECT count(*) FROM {SCH}.waterfall_customer") == "3"
    assert q(f"SELECT count(*) FROM {SCH}.waterfall_customer WHERE opted_out") == "1"
    assert q(f"SELECT count(*) FROM {SCH}.waterfall_customer_opt_out_bank") == "1"
    for t in ("bcs.waterfall", "bcs.waterfall_program_bank", f"{SCH}.waterfall_customer", f"{SCH}.waterfall_customer_opt_out_bank"):
        audit_ok(t)


@pytest.mark.integration
def test_rerun_is_idempotent_and_reports_the_result(wf):
    chain(wf)
    before = {t: q(f"SELECT count(*) FROM {t}") for t in ("bcs.waterfall", "bcs.waterfall_program_bank", f"{SCH}.waterfall_customer", f"{SCH}.waterfall_customer_opt_out_bank")}
    for n in ("DM03_waterfall", "DM04_waterfall_program_bank", "DM05_waterfall_customer", "DM06_waterfall_customer_opt_out_bank"):
        r = wf(n, "--execute", "--mode", "delta")
        assert r.returncode == 0, n + "\n" + r.stdout[-1500:] + r.stderr[-800:]
        assert result(r)["model"] == n.lower()
    assert before == {t: q(f"SELECT count(*) FROM {t}") for t in before}


@pytest.mark.integration
def test_dm03_replace_deletes_only_its_own_rows_and_truncate_empties(wf):
    assert wf("DM03_waterfall", "--execute").returncode == 0
    c.run_psql("INSERT INTO bcs.waterfall (waterfall_code, broker_id, createdby_m) VALUES ('HAND', 9, 'dcc_migration')")
    r = wf("DM03_waterfall", "--execute", "--replace")
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-800:]
    assert q("SELECT count(*) FROM bcs.waterfall WHERE waterfall_code = 'HAND'") == "1"                             # not the model's row: kept
    assert q("SELECT count(*) FROM bcs.waterfall WHERE createdby_m = 'fe_migration'") == "2"                      # re-inserted
    r = wf("DM03_waterfall", "--execute", "--truncate")
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-800:]
    assert q("SELECT count(*) FROM bcs.waterfall WHERE waterfall_code = 'HAND'") == "0"


@pytest.mark.integration
def test_a_missing_output_table_fails_with_a_clear_message(wf):
    assert wf("DM03_waterfall", "--execute").returncode == 0
    c.run_psql("DROP TABLE bcs.waterfall_program_bank")
    r = wf("DM04_waterfall_program_bank", "--execute")
    assert r.returncode != 0 and "FE file" in (r.stdout + r.stderr)
