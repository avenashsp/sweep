#!/usr/bin/env python3
r"""DM06_waterfall_customer_opt_out_bank.py - Waterfall Program Bank Opt-Out Multi-Schema Migration Script:
Target table:
    <schema>.waterfall_customer_opt_out_bank (created by an FE file; another table name via --target-table)
Source tables per schema (all in the silver database):
    <schema>.investoraccount ia
    <schema>.stg_mxsopt_wrk_v m
    <schema>.stg_product_info_rec_type4_v t
    <schema>.cusip c
Customer table per schema (output of DM05):
<schema>.waterfall_customer (another table via --wc-table)
Shared reference tables (outputs of DM03 / DM04):
bcs.waterfall wf (another table via --waterfall-table)
bcs.waterfall_program_bank wpb (another table via --wpb-table)

Business Logic / Spec:
    1. Filter opted-out customers (wc.opted_out = TRUE) that match staging broker accounts.
    2. ORIGINAL_BANKS: Collect bank_id from original waterfall (w.waterfall_code = m.original_brk_cusip).
    3. TO_PRODUCT_BANKS: Collect bank_id from destination product (m.to_product_cusip = t.prdct_cusip)
       via 30 agile prod numbers (prdct_agile_prod_no1..30).
    4. MISMATCHED_BANKS: EXCEPT operation (ORIGINAL_BANKS EXCEPT TO_PRODUCT_BANKS).
    5. FINAL_WPB_IDS: Map mismatched bank_ids to WPB_ID in waterfall_program_bank.
6. Insert into <schema>.waterfall_customer_opt_out_bank: (wcust_id, wpb_id, opt_out_date)
with idempotent WHERE NOT EXISTS check on (wcust_id, wpb_id).
7. Multi-Schema Single Run:
Runs across all schemas in a single atomic transaction.

Post-load comparison:
    Automatically compares wcust_id and wpb_id against source staging across all schemas,
    generating comparereport_waterfall_opt_out_<datetime>.csv for Excel verification.

DRY RUN unless --execute.

Connection: the libpq environment (PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE) - every role (source, customer, reference, target) is the
    SILVER database; --host, --port, --user, --password, --src-db, --tgt-db, --wc-db, --wf-db (or --db) override it by hand.

Commands:
    python3 DM06_waterfall_customer_opt_out_bank.py                     # Dry run preview
    python3 DM06_waterfall_customer_opt_out_bank.py --execute           # Idempotent upsert (skips existing)
    python3 DM06_waterfall_customer_opt_out_bank.py --execute --replace # Delete this model's earlier rows (createdby_m = fe_migration) first
    python3 DM06_waterfall_customer_opt_out_bank.py --execute --truncate # Truncate target table first
"""

SWEEP_MODEL = {
    "name": "dm06_waterfall_customer_opt_out_bank",
    "inputs": ['bss01105.investoraccount', 'bss01105.stg_mxsopt_wrk_v', 'bss01105.stg_product_info_rec_type4_v', 'bss01105.cusip', 'bss01105.waterfall_customer', 'bss01110.investoraccount', 'bss01110.stg_mxsopt_wrk_v', 'bss01110.stg_product_info_rec_type4_v', 'bss01110.cusip', 'bss01110.waterfall_customer', 'bcs.waterfall', 'bcs.waterfall_program_bank'],
    "outputs": ['bss01105.waterfall_customer_opt_out_bank', 'bss01110.waterfall_customer_opt_out_bank'],
    "depends_on": ["dm03_waterfall", "dm04_waterfall_program_bank", "dm05_waterfall_customer"],
    "delta_strategy": "insert_missing",
    "update_key": ["wcust_id", "wpb_id"],
    "timeout": 3600,
}

import argparse
import csv
import os
import subprocess
import sys
from datetime import datetime

import _dm_support as _dm

# ----------------------------------------------------------------------
# DEFAULT CONNECTION & DATABASE CONFIGURATION (Edit here or pass via CLI)
# ----------------------------------------------------------------------
DEFAULT_HOST = _dm.libpq_defaults()["host"]
DEFAULT_PORT = _dm.libpq_defaults()["port"]
DEFAULT_USER = _dm.libpq_defaults()["user"]
DEFAULT_PASS = _dm.libpq_defaults()["password"]   # empty: ~/.pgpass or peer / trust auth
DEFAULT_SRC_DB = _dm.libpq_defaults()["db"]        # source database ($PGDATABASE = silver)
DEFAULT_TGT_DB = _dm.libpq_defaults()["db"]        # target database ($PGDATABASE = silver)
DEFAULT_WC_DB = None # database holding waterfall_customer (defaults to --tgt-db, falls back to --src-db)
DEFAULT_WF_DB = None # database holding bcs.waterfall & bcs.waterfall_program_bank (defaults to --tgt-db)
DEFAULT_TARGET_TABLE = "waterfall_customer_opt_out_bank"
DEFAULT_WC_TABLE = "waterfall_customer"
DEFAULT_WATERFALL_TABLE = "bcs.waterfall"
DEFAULT_WPB_TABLE = "bcs.waterfall_program_bank"

# Default schemas
DEFAULT_SCHEMAS = [
    "bss01105",
    "bss01110",
]

DEFAULT_SRC_INVESTOR_TABLE = "investoraccount"
DEFAULT_SRC_MXSOPT_TABLE = "stg_mxsopt_wrk_v"
DEFAULT_SRC_PRODUCT_TABLE = "stg_product_info_rec_type4_v"
DEFAULT_SRC_CUSIP_TABLE = "cusip"

BUSINESS_COLS = ["wcust_id", "wpb_id", "opt_out_date"]

COLUMN_ALIASES = {
    "wcust_id": ["wcust_id", "wcustid", "waterfall_customer_id", "customer_id"],
    "wpb_id": ["wpb_id", "wpbid", "waterfall_program_bank_id"],
    "opt_out_date": ["opt_out_date", "optoutdate", "enrolled_date", "date"],
}

# Business default (not an audit column): a new row is active
BUSINESS_DEFAULTS = {"is_active": ("TRUE", ["is_active", "isactive"])}
# The six canonical audit columns (createdby, createddate, modifiedby, modifieddate, createddate_m, createdby_m) are handled by
# _dm_support / sweep_audit - see docs/audit_columns.md
HERE = os.path.dirname(os.path.abspath(__file__))
RESULT = {}

SEP = "\x1f"


def q(x):
    """Safely quote SQL identifiers."""
    return '"' + str(x).replace('"', '""') + '"'


def lit(x):
    """Format literal value for SQL strings."""
    return "NULL" if x is None else "'" + str(x).replace("'", "''") + "'"


def run_psql(db, sql, host, port, user, password, readonly=False):
    """Run psql command with connection arguments and environment."""
    env = dict(os.environ, PGDATABASE=db)
    if password:
        env["PGPASSWORD"] = password
    if readonly:
        env["PGOPTIONS"] = (env.get("PGOPTIONS", "") + " -c default_transaction_read_only=on").strip()

    cmd = ["psql", "-X", "-At", "-F", SEP, "-v", "ON_ERROR_STOP=1"]
    if host:
        cmd.extend(["-h", host])
    if port:
        cmd.extend(["-p", str(port)])
    if user:
        cmd.extend(["-U", user])
    cmd.extend(["-c", sql])
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, env=env)
    except FileNotFoundError:
        sys.exit("psql CLI tool not found in PATH. Please ensure PostgreSQL client tools are installed.")
    if r.returncode:
        sys.exit(f"psql on {db} failed: " + (r.stderr or r.stdout).strip()[:600])
    return [ln.split(SEP) for ln in r.stdout.split("\n") if ln]


def run_psql_file(db, sql_path, host, port, user, password, readonly=False):
    """Execute a SQL file via psql -f (avoids CLI length limits for cross-DB VALUES CTEs)."""
    env = dict(os.environ, PGDATABASE=db)
    if password:
        env["PGPASSWORD"] = password
    if readonly:
        env["PGOPTIONS"] = (env.get("PGOPTIONS", "") + " -c default_transaction_read_only=on").strip()

    cmd = ["psql", "-X", "-At", "-F", SEP, "-v", "ON_ERROR_STOP=1"]
    if host:
        cmd.extend(["-h", host])
    if port:
        cmd.extend(["-p", str(port)])
    if user:
        cmd.extend(["-U", user])
    cmd.extend(["-f", sql_path])

    try:
        r = subprocess.run(cmd, capture_output=True, text=True, env=env)
    except FileNotFoundError:
        sys.exit("psql CLI tool not found in PATH. Please ensure PostgreSQL client tools are installed.")
    if r.returncode:
        sys.exit(f"psql on {db} failed: " + (r.stderr or r.stdout).strip()[:600])
    return [ln.split(SEP) for ln in r.stdout.split("\n") if ln]


def find_cols(db, schema, table, host, port, user, password):
    """Case-insensitive catalog lookup: returns (real_schema, real_table, {col_lower: (real_name, type)})"""
    rows = run_psql(
        db,
        "SELECT c.table_schema, c.table_name, c.column_name, format_type(a.atttypid, a.atttypmod) "
        "FROM information_schema.columns c "
        "JOIN pg_namespace n ON n.nspname = c.table_schema "
        "JOIN pg_class k ON k.relnamespace = n.oid AND k.relname = c.table_name "
        "JOIN pg_attribute a ON a.attrelid = k.oid AND a.attname = c.column_name "
        f"WHERE lower(c.table_schema) = {lit(schema.lower())} AND lower(c.table_name) = {lit(table.lower())}",
        host,
        port,
        user,
        password,
        readonly=True,
    )
    if not rows:
        return None, None, {}
    have = {r[2].lower(): (r[2], r[3]) for r in rows}
    return rows[0][0], rows[0][1], have


def discover_schemas_with_table(db, table_name, host, port, user, password):
    """Auto-discover all schemas that contain the given table."""
    rows = run_psql(
        db,
        f"SELECT table_schema FROM information_schema.tables WHERE lower(table_name) = {lit(table_name.lower())} ORDER BY 1",
        host,
        port,
        user,
        password,
        readonly=True,
    )
    return [r[0] for r in rows if r and r[0] not in ("information_schema", "pg_catalog")]


def fetch_waterfall_map(wf_db, wf_table, host, port, user, password):
    """Fetch (waterfall_code, waterfall_id) from wf_db."""
    sql = f"""
    SELECT TRIM(waterfall_code::text), waterfall_id::text
    FROM {wf_table}
    WHERE waterfall_code IS NOT NULL AND waterfall_id IS NOT NULL;
    """
    rows = run_psql(wf_db, sql, host, port, user, password, readonly=True)
    return [(r[0], r[1]) for r in rows if len(r) >= 2]


def fetch_wpb_rows(wf_db, wpb_table, wpb_id_col, host, port, user, password):
    """Fetch (wpb_id, waterfall_id, bank_id) from wf_db."""
    sql = f"""
    SELECT {q(wpb_id_col)}::text, waterfall_id::text, bank_id::text
    FROM {wpb_table}
    WHERE {q(wpb_id_col)} IS NOT NULL AND waterfall_id IS NOT NULL AND bank_id IS NOT NULL;
    """
    rows = run_psql(wf_db, sql, host, port, user, password, readonly=True)
    return [(r[0], r[1], r[2]) for r in rows if len(r) >= 3]


def fetch_opted_out_customers(wc_db, wc_table, host, port, user, password):
    """Fetch opted-out (wcust_id, investor_account_id) from wc_db."""
    sql = f"""
    SELECT wcust_id::text, investor_account_id::text
    FROM {wc_table}
    WHERE opted_out = TRUE
    AND wcust_id IS NOT NULL
    AND investor_account_id IS NOT NULL;
    """
    rows = run_psql(wc_db, sql, host, port, user, password, readonly=True)
    return [(r[0], r[1]) for r in rows if len(r) >= 2]


def build_schema_opt_out_query(sch, wc_rows, wf_rows, wpb_rows, inv_tbl, mxs_tbl, prod_tbl, cusip_tbl):
    """Constructs the CTE-based SELECT query for a schema using cross-DB reference CTEs."""
    if not wc_rows or not wf_rows or not wpb_rows:
        return None

    wc_values = ",\n ".join(f"({lit(wid)}::bigint, {lit(iaid)}::bigint)" for wid, iaid in wc_rows)
    wf_values = ",\n ".join(f"({lit(code)}, {lit(wfid)}::bigint)" for code, wfid in wf_rows)
    wpb_values = ",\n ".join(f"({lit(wpbid)}::bigint, {lit(wfid)}::bigint, {lit(bkid)}::bigint)" for wpbid, wfid, bkid in wpb_rows)

    prod_no_cols = ", ".join([f"NULLIF(TRIM(t.prdct_agile_prod_no{i}::text), '')" for i in range(1, 31)])

    query = f"""
WITH WC_OPTED_OUT(wcust_id, investor_account_id) AS (
VALUES
{wc_values}
),
WF_MAP(waterfall_code, waterfall_id) AS (
VALUES
{wf_values}
),
WPB_MAP(wpb_id, waterfall_id, bank_id) AS (
VALUES
{wpb_values}
),
CUSTOMER_DATA AS (
SELECT
wc.wcust_id,
ia.accountnumber,
TRIM(m.original_brk_cusip::text) AS original_brk_cusip,
TRIM(m.to_product_cusip::text) AS to_product_cusip
FROM WC_OPTED_OUT wc
JOIN {q(sch)}.{q(inv_tbl)} ia
ON wc.investor_account_id = ia.investoraccountid
JOIN {q(sch)}.{q(mxs_tbl)} m
ON TRIM(ia.accountnumber::text) = TRIM(m.broker_account::text)
),
ORIGINAL_BANKS AS (
SELECT DISTINCT
cust.wcust_id,
wpb.bank_id
FROM CUSTOMER_DATA cust
JOIN WF_MAP wf
ON wf.waterfall_code = cust.original_brk_cusip
JOIN WPB_MAP wpb
ON wpb.waterfall_id = wf.waterfall_id
),
TO_PRODUCT_BANKS AS (
SELECT DISTINCT
cust.wcust_id,
c.bankid::bigint AS bank_id
FROM CUSTOMER_DATA cust
JOIN {q(sch)}.{q(prod_tbl)} t
ON cust.to_product_cusip = TRIM(t.prdct_cusip::text)
JOIN {q(sch)}.{q(cusip_tbl)} c
ON TRIM(c.agileticsfundnumber::text) IN ({prod_no_cols})
),
MISMATCHED_BANKS AS (
SELECT wcust_id, bank_id FROM ORIGINAL_BANKS
EXCEPT
SELECT wcust_id, bank_id FROM TO_PRODUCT_BANKS
),
FINAL_WPB_IDS AS (
SELECT DISTINCT
m.wcust_id,
wpb.wpb_id AS wpb_id
FROM MISMATCHED_BANKS m
JOIN WPB_MAP wpb
ON wpb.bank_id = m.bank_id
)
SELECT DISTINCT
wcust_id::text,
wpb_id::text,
CURRENT_DATE::text AS opt_out_date
FROM FINAL_WPB_IDS
ORDER BY 1, 2;
"""
    return query


def run_post_load_comparison(dst_db, valid_schemas_data, host, port, user, password, out_dir):
    """Executes multi-schema comparison on wcust_id and wpb_id, writing an Excel CSV report."""
    print("\n" + "=" * 80)
    print(" [?] AUTOMATIC POST-LOAD VERIFICATION & COMPARISON REPORT")
    print("=" * 80)
    print(f" Schemas Checked: {len(valid_schemas_data)}")
    print(" 2 Natural Fields: wcust_id & wpb_id (surrogate sequence ID bypassed)")

    dt_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    report_csv = os.path.join(out_dir, f"comparereport_waterfall_opt_out_{dt_str}.csv")
    report_rows = []
    total_src_keys = 0
    total_tgt_keys = 0
    total_matched = 0
    total_missing = 0
    total_extra = 0

    for item in valid_schemas_data:
        sch = item["schema"]
        tgt_table = f"{q(item['rs_tgt'])}.{q(item['rt_tgt'])}"
        w_col = q(item["tcols"]["wcust_id"][0])
        p_col = q(item["tcols"]["wpb_id"][0])

        tgt_sql = f"""
SELECT DISTINCT
TRIM({w_col}::text),
TRIM({p_col}::text)
FROM {tgt_table}
WHERE {w_col} IS NOT NULL AND {p_col} IS NOT NULL;
"""
        tgt_data = run_psql(dst_db, tgt_sql, host, port, user, password, readonly=True)

        src_keys = set((str(r[0]).strip(), str(r[1]).strip()) for r in item["rows"])
        tgt_keys = set((str(r[0]).strip(), str(r[1]).strip()) for r in tgt_data)

        matched = src_keys.intersection(tgt_keys)
        missing = src_keys - tgt_keys
        extra = tgt_keys - src_keys

        total_src_keys += len(src_keys)
        total_tgt_keys += len(tgt_keys)
        total_matched += len(matched)
        total_missing += len(missing)
        total_extra += len(extra)

        all_keys = sorted(src_keys.union(tgt_keys))
        for w_id, pb_id in all_keys:
            in_src = "YES" if (w_id, pb_id) in src_keys else "NO"
            in_tgt = "YES" if (w_id, pb_id) in tgt_keys else "NO"
            stat = "MATCH (100%)" if in_src == "YES" and in_tgt == "YES" else ("MISSING_IN_TARGET" if in_src == "YES" else "EXTRA_IN_TARGET")
            report_rows.append([sch, w_id, pb_id, in_src, in_tgt, stat])

    with open(report_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Schema", "WCUST_ID", "WPB_ID", "Source_Present", "Target_Present", "Match_Status"])
        w.writerows(report_rows)
    try:
        import shutil
        shutil.copyfile(report_csv, os.path.join(out_dir, "comparison_report.csv"))
    except Exception:
        pass

    print(f" Total Source Records : {total_src_keys}")
    print(f" Total Target Records : {total_tgt_keys}")
    print(f" Matched Key Pairs : {total_matched} / {total_src_keys}")

    if total_missing == 0 and total_src_keys > 0:
        print("\n [OK] VERIFICATION RESULT: 100% MATCH! All waterfall opt-out records successfully verified in target.")
    else:
        print(f"\n [!] VERIFICATION NOTICE: {total_missing} missing, {total_extra} extra across schemas.")

    print(f" [REPORT] Excel Comparison Report generated: {os.path.abspath(report_csv)}")
    print("=" * 80 + "\n")


def main():
    _dm.init_session()          # model session: sweep.loader = fe_migration
    parser = argparse.ArgumentParser(
        description="Multi-schema Waterfall Program Bank Opt-Out migration script with cross-DB support, dry-run, and pipeline automation."
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Postgres host (default: {DEFAULT_HOST})")
    parser.add_argument("--port", default=DEFAULT_PORT, type=int, help=f"Postgres port (default: {DEFAULT_PORT})")
    parser.add_argument("--user", default=DEFAULT_USER, help=f"Postgres user (default: {DEFAULT_USER})")
    parser.add_argument("--password", default=DEFAULT_PASS, help="Postgres password (default: empty or from env)")
    parser.add_argument("--src-db", default=DEFAULT_SRC_DB, help=f"Source staging database (default: {DEFAULT_SRC_DB})")
    parser.add_argument("--tgt-db", "--dst-db", "--target-db", dest="tgt_db", default=DEFAULT_TGT_DB, help=f"Target database (default: {DEFAULT_TGT_DB})")
    parser.add_argument("--wc-db", default=DEFAULT_WC_DB, help="Database holding waterfall_customer (defaults to --tgt-db, falls back to --src-db)")
    parser.add_argument("--wf-db", default=DEFAULT_WF_DB, help="Database holding bcs.waterfall & bcs.waterfall_program_bank (defaults to --tgt-db)")
    parser.add_argument("--db", default=None, help="Fallback database for all roles if specified")
    parser.add_argument("--schemas", default=",".join(DEFAULT_SCHEMAS),
    help="Comma-separated schemas (or 'all' to discover all matching schemas)")
    parser.add_argument("--investor-table", default=DEFAULT_SRC_INVESTOR_TABLE,
    help=f"Source investoraccount table name (default: {DEFAULT_SRC_INVESTOR_TABLE})")
    parser.add_argument("--mxsopt-table", default=DEFAULT_SRC_MXSOPT_TABLE,
    help=f"Source stg_mxsopt_wrk_v table name (default: {DEFAULT_SRC_MXSOPT_TABLE})")
    parser.add_argument("--product-table", default=DEFAULT_SRC_PRODUCT_TABLE,
    help=f"Source product staging table name (default: {DEFAULT_SRC_PRODUCT_TABLE})")
    parser.add_argument("--cusip-table", default=DEFAULT_SRC_CUSIP_TABLE,
    help=f"Source cusip table name (default: {DEFAULT_SRC_CUSIP_TABLE})")
    parser.add_argument("--target-table", default=DEFAULT_TARGET_TABLE,
    help=f"Target table name per schema (default: {DEFAULT_TARGET_TABLE}, e.g. waterfall_customer_opt_out_bank)")
    parser.add_argument("--wc-table", default=DEFAULT_WC_TABLE,
    help=f"waterfall_customer table name per schema (default: {DEFAULT_WC_TABLE})")
    parser.add_argument("--waterfall-table", default=DEFAULT_WATERFALL_TABLE,
    help=f"bcs.waterfall table (default: {DEFAULT_WATERFALL_TABLE})")
    parser.add_argument("--wpb-table", default=DEFAULT_WPB_TABLE,
    help=f"bcs.waterfall_program_bank table (default: {DEFAULT_WPB_TABLE})")
    parser.add_argument("--replace", action="store_true", help="Delete this model's earlier rows (createdby_m = fe_migration) before inserting (by hand only)")
    parser.add_argument("--truncate", action="store_true", help="Truncate target tables before inserting")
    parser.add_argument("--out-dir", default=None, help="Directory for preview artifacts (default: $SWEEP_MODEL_WORKDIR)")
    parser.add_argument("--execute", action="store_true", help="Execute insert in target database (dry run by default)")
    parser.add_argument("--mode", choices=["full", "delta"], default=os.environ.get("SWEEP_MODE") or "full",
                        help="full / delta (the runner passes it; the WHERE NOT EXISTS check makes both idempotent)")
    args = parser.parse_args()
    src_db = args.src_db
    dst_db = args.tgt_db
    if args.db:
        if args.src_db == DEFAULT_SRC_DB:
            src_db = args.db
        if args.tgt_db == DEFAULT_TGT_DB:
            dst_db = args.db
    wf_db = args.wf_db or dst_db
    wc_db_preferred = args.wc_db or dst_db

    base_out = args.out_dir or os.environ.get("SWEEP_MODEL_WORKDIR") or os.path.join(HERE, "work", "dm06_waterfall_customer_opt_out_bank", "manual")
    os.makedirs(base_out, exist_ok=True)

    # Resolve schema list
    if args.schemas.strip().lower() == "all":
        target_schemas = discover_schemas_with_table(src_db, args.mxsopt_table, args.host, args.port, args.user, args.password)
        if not target_schemas:
            sys.exit(f"No schemas found containing table {args.mxsopt_table} in database {src_db}")
    else:
        target_schemas = [s.strip() for s in args.schemas.split(",") if s.strip()]

    load_mode = "TRUNCATE" if args.truncate else ("DELETE OWN ROWS" if args.replace else "IDEMPOTENT UPSERT (WHERE NOT EXISTS)")

    print("=" * 80)
    print(" WATERFALL_PROGRAM_BANK_OPT_OUT MULTI-SCHEMA ETL PIPELINE")
    print("=" * 80)
    print(f" Connecting to Postgres at {args.host}:{args.port} (User: {args.user})")
    print(f" Source DB (Staging) : {src_db}")
    print(f" Customer DB (WC) : {wc_db_preferred} (fallback: {src_db})")
    print(f" Reference DB (WF) : {wf_db}")
    print(f" Target DB : {dst_db}")
    print(f" Target Table : <schema>.{args.target_table}")
    print(f" Schemas ({len(target_schemas):<2}) : {', '.join(target_schemas)}")
    print(f" Execution Mode : {'EXECUTE' if args.execute else 'DRY RUN (Preview Only)'}")
    print(f" Load Mode : {load_mode}")
    print(f" Artifacts Dir : {os.path.abspath(base_out)}")
    print("-" * 80)

    # -------------------------------------------------------------------------
    # STEP 1: Resolve Shared Tables (waterfall & waterfall_program_bank from wf_db)
    # -------------------------------------------------------------------------
    if args.waterfall_table != "auto":
        wf_sch, wf_tab = args.waterfall_table.split(".", 1) if "." in args.waterfall_table else ("bcs", args.waterfall_table)
        r_wf_sch, r_wf_tab, _ = find_cols(wf_db, wf_sch, wf_tab, args.host, args.port, args.user, args.password)
        if r_wf_sch is None:
            sys.exit(f"Specified waterfall table {args.waterfall_table} not found in {wf_db}")
        chosen_wf_table = f"{q(r_wf_sch)}.{q(r_wf_tab)}"
    else:
        r_wf_sch, r_wf_tab, _ = find_cols(wf_db, "bcs", "waterfall", args.host, args.port, args.user, args.password)
        if not r_wf_sch:
            sys.exit(f"bcs.waterfall not found in {wf_db} (output of DM03_waterfall)")
        chosen_wf_table = f"{q(r_wf_sch)}.{q(r_wf_tab)}"

    # Resolve waterfall_program_bank table in wf_db
    if args.wpb_table != "auto":
        wpb_sch, wpb_tab = args.wpb_table.split(".", 1) if "." in args.wpb_table else ("bcs", args.wpb_table)
        r_wpb_sch, r_wpb_tab, wpb_cols = find_cols(wf_db, wpb_sch, wpb_tab, args.host, args.port, args.user, args.password)
        if r_wpb_sch is None:
            sys.exit(f"Specified waterfall_program_bank table {args.wpb_table} not found in {wf_db}")
        chosen_wpb_table = f"{q(r_wpb_sch)}.{q(r_wpb_tab)}"
    else:
        r_wpb_sch, r_wpb_tab, wpb_cols = find_cols(wf_db, "bcs", "waterfall_program_bank", args.host, args.port, args.user, args.password)
        if not r_wpb_sch:
            sys.exit(f"bcs.waterfall_program_bank not found in {wf_db} (output of DM04_waterfall_program_bank)")
        chosen_wpb_table = f"{q(r_wpb_sch)}.{q(r_wpb_tab)}"

    wpb_id_match = next((wpb_cols[a] for a in ["wpb_id", "wpbid", "id"] if a in wpb_cols), None)
    wpb_id_col = wpb_id_match[0] if wpb_id_match else "wpb_id"

    wf_rows = fetch_waterfall_map(wf_db, chosen_wf_table, args.host, args.port, args.user, args.password)
    wpb_rows = fetch_wpb_rows(wf_db, chosen_wpb_table, wpb_id_col, args.host, args.port, args.user, args.password)
    if not wf_rows:
        sys.exit(f"Waterfall reference table {chosen_wf_table} in {wf_db} returned 0 rows.")
    if not wpb_rows:
        sys.exit(f"Waterfall program bank table {chosen_wpb_table} in {wf_db} returned 0 rows.")

    print(f"[*] Using waterfall reference table : {chosen_wf_table} (DB: {wf_db}, rows: {len(wf_rows)})")
    print(f"[*] Using waterfall_program_bank table : {chosen_wpb_table} (DB: {wf_db}, ID: {wpb_id_col}, rows: {len(wpb_rows)})")

    # -------------------------------------------------------------------------
    # STEP 2: Schema-by-Schema Inspection & Extraction
    # -------------------------------------------------------------------------
    schema_stats = []
    all_preview_rows = []
    valid_schemas_data = []
    total_records_to_insert = 0

    for sch in target_schemas:
        # Check source staging tables in src_db
        rs_ia, _, _ = find_cols(src_db, sch, args.investor_table, args.host, args.port, args.user, args.password)
        rs_m, _, _ = find_cols(src_db, sch, args.mxsopt_table, args.host, args.port, args.user, args.password)
        rs_p, _, _ = find_cols(src_db, sch, args.product_table, args.host, args.port, args.user, args.password)
        rs_c, _, _ = find_cols(src_db, sch, args.cusip_table, args.host, args.port, args.user, args.password)

        if not (rs_ia and rs_m and rs_p and rs_c):
            missing_tbls = []
            if not rs_ia:
                missing_tbls.append(args.investor_table)
            if not rs_m:
                missing_tbls.append(args.mxsopt_table)
            if not rs_p:
                missing_tbls.append(args.product_table)
            if not rs_c:
                missing_tbls.append(args.cusip_table)
            print(f" [!] {sch}: missing staging tables ({', '.join(missing_tbls)}) in {src_db} - SKIPPED")
            schema_stats.append({
                "schema": sch,
                "status": "SRC_TABLES_MISSING",
                "extracted_rows": 0,
            })
            continue

        # Check waterfall_customer in wc_db_preferred, falling back to src_db
        wc_db_found = None
        rs_wc = rt_wc = None
        for candidate_db in ([wc_db_preferred] if wc_db_preferred == src_db else [wc_db_preferred, src_db]):
            if args.wc_table != "auto":
                wc_sch, wc_tab = args.wc_table.split(".", 1) if "." in args.wc_table else (sch, args.wc_table)
                rs_wc, rt_wc, _ = find_cols(candidate_db, wc_sch, wc_tab, args.host, args.port, args.user, args.password)
            else:
                rs_wc, rt_wc, _ = find_cols(candidate_db, sch, "waterfall_customer", args.host, args.port, args.user, args.password)
            if rs_wc:
                wc_db_found = candidate_db
                break

        if not rs_wc:
            print(f" [!] {sch}: waterfall_customer table NOT FOUND in {wc_db_preferred} or {src_db} - SKIPPED")
            schema_stats.append({
                "schema": sch,
                "status": "WC_NOT_FOUND",
                "extracted_rows": 0,
            })
            continue

        chosen_wc_table = f"{q(rs_wc)}.{q(rt_wc)}"

        # Check target table in dst_db
        rs_tgt, rt_tgt, all_tgt_cols = find_cols(dst_db, sch, args.target_table, args.host, args.port, args.user, args.password)
        if rs_tgt is None:
            print(f" [!] {sch}: target table {args.target_table} NOT FOUND in {dst_db} - SKIPPED")
            schema_stats.append({
                "schema": sch,
                "status": "TGT_NOT_FOUND",
                "extracted_rows": 0,
            })
            continue

        # Resolve target columns
        tcols = {}
        missing_tgt_cols = []
        for c in BUSINESS_COLS:
            aliases = COLUMN_ALIASES.get(c, [c])
            found_col = next((all_tgt_cols[a] for a in aliases if a in all_tgt_cols), None)
            if found_col:
                tcols[c] = found_col
            else:
                missing_tgt_cols.append(c)

        if missing_tgt_cols:
            print(f" [!] {sch}.{rt_tgt}: missing target columns ({', '.join(missing_tgt_cols)}) - SKIPPED")
            schema_stats.append({
                "schema": sch,
                "status": "TGT_COL_MISSING",
                "extracted_rows": 0,
            })
            continue

        # Resolve audit columns
        audit_fields = []
        for std_name, (expr_val, aliases) in BUSINESS_DEFAULTS.items():
            matched_audit = next((all_tgt_cols[a] for a in aliases if a in all_tgt_cols), None)
            if matched_audit:
                audit_fields.append((matched_audit[0], matched_audit[1], expr_val))
        audit_fields += _dm.insert_audit(all_tgt_cols)      # the six canonical audit columns (+ legacy variants the table carries)

        # Fetch opted-out customers from wc_db_found and query opt-out data in src_db
        wc_rows = fetch_opted_out_customers(wc_db_found, chosen_wc_table, args.host, args.port, args.user, args.password)
        if not wc_rows:
            sch_rows = []
        else:
            opt_out_query = build_schema_opt_out_query(
                sch,
                wc_rows,
                wf_rows,
                wpb_rows,
                args.investor_table,
                args.mxsopt_table,
                args.product_table,
                args.cusip_table,
            )
            extract_sql_path = os.path.join(base_out, f"extract_{sch}.sql")
            with open(extract_sql_path, "w", encoding="utf-8") as ef:
                ef.write(opt_out_query)
            sch_rows = run_psql_file(src_db, extract_sql_path, args.host, args.port, args.user, args.password, readonly=True)

        count_extracted = len(sch_rows)
        total_records_to_insert += count_extracted

        createdby_real = "createdby_m"      # own rows of the model family: createdby_m = 'fe_migration'

        schema_stats.append({
            "schema": sch,
            "status": "READY",
            "extracted_rows": count_extracted,
        })
        print(f" [+] {sch:<10}: opted-out cust = {len(wc_rows):<5} ({wc_db_found}) | extracted = {count_extracted:<5} | audit cols = {len(audit_fields)}")

        for r in sch_rows:
            all_preview_rows.append({
                "schema": sch,
                "wcust_id": r[0],
                "wpb_id": r[1],
                "opt_out_date": r[2],
                "is_active": "TRUE",
            })

        valid_schemas_data.append({
            "schema": sch,
            "rs_tgt": rs_tgt,
            "rt_tgt": rt_tgt,
            "tcols": tcols,

            "audit_fields": audit_fields,
            "createdby_real": createdby_real,
            "all_tgt_cols": all_tgt_cols,
            "chosen_wc_table": chosen_wc_table,
            "rows": sch_rows,
        })

    print("-" * 80)
    print(" EXTRACTION SUMMARY:")
    print(f" Total Schemas Evaluated: {len(target_schemas)}")
    print(f" Valid Schemas Ready : {len(valid_schemas_data)}")
    print(f" Total Records to Insert: {total_records_to_insert}")
    print("-" * 80)

    # -------------------------------------------------------------------------
    # STEP 3: Write Output Artifacts
    # -------------------------------------------------------------------------
    summary_file = os.path.join(base_out, "schema_summary.csv")
    with open(summary_file, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["schema", "status", "extracted_rows"])
        w.writeheader()
        w.writerows(schema_stats)

    preview_file = os.path.join(base_out, "preview.csv")
    with open(preview_file, "w", newline="", encoding="utf-8") as f:
        fieldnames = ["schema", "wcust_id", "wpb_id", "opt_out_date", "is_active"]
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(all_preview_rows)

    # -------------------------------------------------------------------------
    # STEP 4: Construct Transactional load.sql (for dst_db)
    # -------------------------------------------------------------------------
    sql_statements = [
        "\\set ON_ERROR_STOP on",
        "BEGIN;",
        "SET LOCAL lock_timeout = '60s';",
        "",
        "-- ==========================================================================",
        "-- MULTI-SCHEMA WATERFALL_CUSTOMER_OPT_OUT_BANK TRANSACTIONAL LOAD",
        "-- ==========================================================================",
    ]

    for item in valid_schemas_data:
        sch = item["schema"]
        rs_tgt = item["rs_tgt"]
        rt_tgt = item["rt_tgt"]
        tcols = item["tcols"]
        audit_fields = item["audit_fields"]
        createdby_real = item["createdby_real"]
        sch_rows = item["rows"]

        tgt_q = f"{q(rs_tgt)}.{q(rt_tgt)}"

        sql_statements.append(f"\n-- --- Schema: {sch} ({tgt_q}) ---")
        sql_statements.append(f"LOCK TABLE {tgt_q} IN SHARE ROW EXCLUSIVE MODE;")
        sql_statements.append(_dm.ensure_audit_sql(f"{rs_tgt}.{rt_tgt}"))      # six audit columns + trigger, idempotent

        if args.truncate:
            sql_statements.append(f"TRUNCATE TABLE {tgt_q};")
        elif args.replace and "createdby_m" in item["all_tgt_cols"]:
            sql_statements.append(f"DELETE FROM {tgt_q} WHERE {q(createdby_real)} = {lit(_dm.TAG)};")

        wcust_col = q(tcols["wcust_id"][0])
        wpb_col = q(tcols["wpb_id"][0])

        ins_cols = [
            wcust_col,
            wpb_col,
            q(tcols["opt_out_date"][0]),
        ]
        ins_cols += [q(a[0]) for a in audit_fields]
        ins_cols_str = ", ".join(ins_cols)

        audit_sel = [f", ({a[2]})::{a[1]}" for a in audit_fields]
        audit_sel_sql = "".join(audit_sel)

        if not sch_rows:
            sql_statements.append(f"-- 0 extracted rows for {sch}; skipping INSERT.")
        else:
            stage_file = os.path.join(base_out, f"stage_{sch}.csv")
            with open(stage_file, "w", newline="", encoding="utf-8") as sf:
                w = csv.writer(sf)
                w.writerows(sch_rows)

            stage_path_sql = stage_file.replace("\\", "/")
            temp_tbl = f"opt_out_stage_{sch.replace('.', '_')}"

            sql_statements.append(f"CREATE TEMP TABLE {temp_tbl} (")
            sql_statements.append(" wcust_id bigint,")
            sql_statements.append(" wpb_id bigint,")
            sql_statements.append(" opt_out_date date")
            sql_statements.append(") ON COMMIT DROP;")
            sql_statements.append(f"\\copy {temp_tbl} FROM '{stage_path_sql}' WITH (FORMAT csv)")
            sql_statements.append("")
            sql_statements.append(f"INSERT INTO {tgt_q} ({ins_cols_str})")
            sql_statements.append("SELECT DISTINCT")
            sql_statements.append(" s.wcust_id, s.wpb_id, s.opt_out_date" + audit_sel_sql)
            sql_statements.append(f"FROM {temp_tbl} s")
            sql_statements.append("WHERE NOT EXISTS (")
            sql_statements.append(f" SELECT 1 FROM {tgt_q} t")
            sql_statements.append(f" WHERE t.{wcust_col} = s.wcust_id AND t.{wpb_col} = s.wpb_id")
            sql_statements.append(");")

        sql_statements.append(f"SELECT '{sch}' AS schema, 'TOTAL_OPT_OUT_BANKS' AS status, count(*) AS count FROM {tgt_q};")

    sql_statements.append("\nCOMMIT;")
    sql_file = os.path.join(base_out, "load.sql")
    with open(sql_file, "w", encoding="utf-8") as f:
        f.write("\n".join(sql_statements) + "\n")

    print(f"[*] Generated single multi-schema SQL transaction script: {sql_file}")
    print("[*] Artifacts generated:")
    print(f" - Summary CSV : {summary_file}")
    print(f" - Preview CSV : {preview_file}")
    print(f" - Load SQL : {sql_file}")

    print("-" * 80)
    print(" SAMPLE PREVIEW OF RECORDS (First 5):")
    for item in all_preview_rows[:5]:
        print(f" Schema: {item['schema']:<10} | WCUST_ID: {item['wcust_id']:<6} | WPB_ID: {item['wpb_id']:<6} | Date: {item['opt_out_date']}")

    # -------------------------------------------------------------------------
    # STEP 5: Execute or Dry Run Exit
    # -------------------------------------------------------------------------
    print("-" * 80)
    if not args.execute:
        RESULT.update(extracted=total_records_to_insert, schemas=len(valid_schemas_data), dry_run=True)
        print("[!] DRY RUN COMPLETED SUCCESSFULLY: No database mutations were made.")
        print(f" Review {summary_file} and {preview_file}.")
        print(" To execute the inserts across all schemas in a single transaction, rerun with: --execute")
        return

    if not valid_schemas_data or total_records_to_insert == 0:
        print("[-] EXECUTION HALTED: No valid records to insert.")
        sys.exit(1)

    print(f"[*] Executing multi-schema transaction on database {dst_db}...")
    cmd = ["psql", "-X"]
    if args.host:
        cmd.extend(["-h", args.host])
    if args.port:
        cmd.extend(["-p", str(args.port)])
    if args.user:
        cmd.extend(["-U", args.user])
    cmd.extend(["-f", sql_file])

    env = dict(os.environ, PGDATABASE=dst_db)
    if args.password:
        env["PGPASSWORD"] = args.password

    run_result = subprocess.run(cmd, capture_output=True, text=True, env=env)

    log_file = os.path.join(base_out, "run.log")
    with open(log_file, "w", encoding="utf-8") as f:
        f.write(run_result.stdout + "\n" + run_result.stderr)

    if run_result.returncode != 0:
        print("[-] EXECUTION FAILED! Transaction has rolled back automatically.")
        err_msg = (run_result.stderr or run_result.stdout).strip()[-600:]
        print(f" Error details: {err_msg}")
        sys.exit(1)

    RESULT.update(extracted=total_records_to_insert, schemas=len(valid_schemas_data), dry_run=False)
    print("[+] TRANSACTION COMMITTED SUCCESSFULLY!")
    print(run_result.stdout.strip())
    print(f" Log written to: {log_file}")
    print(f" Done: Successfully migrated {total_records_to_insert} records across {len(valid_schemas_data)} schemas!")

    # ---------------- Step 6: Automatic In-Line Post-Load Comparison
    run_post_load_comparison(dst_db, valid_schemas_data, args.host, args.port, args.user, args.password, base_out)


if __name__ == "__main__":
    main()
    print(_dm.result_line(dict(RESULT, model=SWEEP_MODEL["name"])))
