#!/usr/bin/env python3
r"""DM04_waterfall_program_bank.py - Waterfall Program Bank Multi-Schema Migration Script:
Target table:
    bcs.waterfall_program_bank (created by an FE file; another table via --target-table)
Source tables per schema (configurable via CLI):
    <schema>.stg_program_table_bank_rec_v (--bank-table)
    <schema>.stg_product_info_rec_type4_v (--product-table)
    <schema>.cusip (--cusip-table)
Reference table (configurable via --waterfall-table and --wf-db):
    bcs.waterfall (output of DM03; another table via --waterfall-table, joins on waterfall_code = prdct_cusip)

Performs insertion across all specified schemas in a single run:
    bss01104, bss01105, bss01108, bss01110, bss01112, bss01115, bss01116

Business Logic / Spec:
    1. Unrolls 10 bank cusip columns (bank1_cusip .. bank10_cusip) from stg_program_table_bank_rec_v.
    2. Unrolls 30 product info columns (prdct_agile_fund_no1..30) from stg_product_info_rec_type4_v.
    3. Joins:
       - b.agile_fund_no = c.agileticsfundnumber
       - p.agile_fund_no = c.agileticsfundnumber
       - wf.waterfall_code = p.prdct_cusip (supports cross-database lookup via --wf-db)
    4. Field derivations:
       - allocation_percent: CASE WHEN p.weighted_rate > 0 THEN ROUND(p.weighted_rate * 100, 4) ELSE 0 END
       - primary_indicator: CASE WHEN p.weighted_rate = 0 AND p.priority = 1 THEN 1 ELSE 0 END
    5. Post-insert Update rules from user specification:
       - UPDATE bcs.waterfall_program_bank SET priority = 0 WHERE allocation_percent > 0;
       - UPDATE bcs.waterfall_program_bank SET primary_indicator = 0 WHERE bank_id = 427
         AND waterfall_id IN (SELECT waterfall_id FROM bcs.waterfall WHERE waterfall_code = 'SF8888629');
    6. DDL support from user specification:
       ALTER TABLE bcs.waterfall_program_bank ALTER COLUMN effective_date DROP NOT NULL;

Composite Key & Idempotent Upsert:
    - Unique composite key: (waterfall_id, bank_id)
    - Checks for existing keys before insertion:
      * If all rows already exist: prints "no new records found for upsert" and moves to next schema.
      * If new rows exist: inserts only new rows using WHERE NOT EXISTS and ON CONFLICT DO NOTHING.
    - Prevents duplicate key errors.

Post-load comparison:
    Automatically compares (waterfall_id, bank_id) composite keys against source staging,
    bypassing surrogate auto-generated IDs, generating comparereport_waterfall_program_bank_<datetime>.csv for Excel verification.

DRY RUN unless --execute.

  Connection: the libpq environment (PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE) - source, waterfall reference and target are the SILVER
  database; these override it by hand:
  --host, --port, --user, --password, --src-db, --tgt-db, --wf-db, --db
  --schemas, --bank-table, --product-table, --cusip-table, --waterfall-table, --target-table

Commands:
  python DM04_waterfall_program_bank.py                     # Dry run (all 7 schemas preview)
  python DM04_waterfall_program_bank.py --execute           # Execute inserts across all schemas in one run
  python DM04_waterfall_program_bank.py --execute --schemas bss01104,bss01105
"""

SWEEP_MODEL = {
    "name": "dm04_waterfall_program_bank",
    "inputs": ["bss01104.stg_program_table_bank_rec_v", "bss01104.stg_product_info_rec_type4_v", "bss01104.cusip",
               "bss01105.stg_program_table_bank_rec_v", "bss01105.stg_product_info_rec_type4_v", "bss01105.cusip",
               "bss01108.stg_program_table_bank_rec_v", "bss01108.stg_product_info_rec_type4_v", "bss01108.cusip",
               "bss01110.stg_program_table_bank_rec_v", "bss01110.stg_product_info_rec_type4_v", "bss01110.cusip",
               "bss01112.stg_program_table_bank_rec_v", "bss01112.stg_product_info_rec_type4_v", "bss01112.cusip",
               "bss01115.stg_program_table_bank_rec_v", "bss01115.stg_product_info_rec_type4_v", "bss01115.cusip",
               "bss01116.stg_program_table_bank_rec_v", "bss01116.stg_product_info_rec_type4_v", "bss01116.cusip",
               "bcs.waterfall"],
    "outputs": ["bcs.waterfall_program_bank"],
    "depends_on": ["dm03_waterfall"],
    "delta_strategy": "insert_missing",
    "update_key": ["waterfall_id", "bank_id"],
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
DEFAULT_WF_DB = _dm.libpq_defaults()["db"]         # waterfall reference database ($PGDATABASE = silver)
DEFAULT_TARGET_TABLE = "bcs.waterfall_program_bank"
DEFAULT_WATERFALL_TABLE = "bcs.waterfall"

# Default 7 schemas from waterfall_program_bank.txt
DEFAULT_SCHEMAS = [
    "bss01104",
    "bss01105",
    "bss01108",
    "bss01110",
    "bss01112",
    "bss01115",
    "bss01116",
]

SRC_BANK_TABLE = "stg_program_table_bank_rec_v"
SRC_PRODUCT_TABLE = "stg_product_info_rec_type4_v"
SRC_CUSIP_TABLE = "cusip"

BUSINESS_COLS = [
    "waterfall_id",
    "bank_id",
    "priority",
    "allocation_percent",
    "primary_indicator",
]

COLUMN_ALIASES = {
    "waterfall_id": ["waterfall_id", "waterfallid"],
    "bank_id": ["bank_id", "bankid"],
    "priority": ["priority"],
    "allocation_percent": ["allocation_percent", "allocationpercent"],
    "primary_indicator": ["primary_indicator", "primaryindicator"],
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
def norm_key(w, b):
    """Normalize composite key (waterfall_id, bank_id) for comparison."""
    if w is None or b is None:
        return ("", "")
    w_s = str(w).strip()
    b_s = str(b).strip()
    if w_s.replace(".", "", 1).isdigit():
        try:
            w_s = str(int(float(w_s)))
        except Exception:
            pass
    if b_s.replace(".", "", 1).isdigit():
        try:
            b_s = str(int(float(b_s)))
        except Exception:
            pass
    return (w_s, b_s)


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


def run_psql_file(db, sql_file, host, port, user, password, readonly=False):
    """Run psql against a SQL file to avoid OS command-line argument length limits."""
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
    cmd.extend(["-f", sql_file])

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
    """Fetch (waterfall_code, waterfall_id) mapping from the waterfall reference database."""
    sql = f"""
    SELECT DISTINCT TRIM(waterfall_code::text), waterfall_id::text
    FROM {wf_table}
    WHERE waterfall_code IS NOT NULL AND waterfall_id IS NOT NULL;
    """
    rows = run_psql(wf_db, sql, host, port, user, password, readonly=True)
    return {r[0]: r[1] for r in rows if len(r) >= 2 and r[0]}


def build_schema_select_query(sch, wf_map, bank_tbl, prod_tbl, cusip_tbl):
    """Constructs the CTE-based SELECT query for a specific schema using the cross-DB waterfall map."""
    if not wf_map:
        return None

    wf_values = ",\n ".join(f"({lit(code)}, {lit(wf_id)}::bigint)" for code, wf_id in wf_map.items())
    wf_cte = f"WF_MAP(waterfall_code, waterfall_id) AS (\n VALUES\n {wf_values}\n)"

    bank_unions = []
    for i in range(1, 11):
        bank_unions.append(
            f" SELECT NULLIF(TRIM(bank{i}_cusip), '')::INTEGER AS agile_fund_no FROM {q(sch)}.{q(bank_tbl)}"
        )
    bank_cusip_cte = "BANK_CUSIP AS (\n" + "\n UNION ALL\n".join(bank_unions) + "\n)"

    prod_unions = []
    for i in range(1, 31):
        prod_unions.append(
            f" SELECT NULLIF(TRIM(prdct_agile_fund_no{i}), '')::INTEGER AS agile_fund_no, "
            f"prdct_cusip, prgbnk_weighted_rate{i} AS weighted_rate, prdct_priority{i} AS priority "
            f"FROM {q(sch)}.{q(prod_tbl)}"
        )
    prod_info_cte = "PRODUCT_INFO AS (\n" + "\n UNION ALL\n".join(prod_unions) + "\n)"

    query = f"""
    WITH {wf_cte},
    {bank_cusip_cte},
    {prod_info_cte}
    SELECT DISTINCT
        wf.waterfall_id::text AS waterfall_id,
        c.bankid::text AS bank_id,
        p.priority::text AS priority,
        CASE
            WHEN p.weighted_rate > 0 THEN ROUND(p.weighted_rate * 100, 4)::text
            ELSE '0'
        END AS allocation_percent,
        CASE
            WHEN p.weighted_rate = 0 AND p.priority = 1 THEN '1'
            ELSE '0'
        END AS primary_indicator
    FROM BANK_CUSIP b
    JOIN {q(sch)}.{q(cusip_tbl)} c
        ON b.agile_fund_no = c.agileticsfundnumber
    JOIN PRODUCT_INFO p
        ON p.agile_fund_no = c.agileticsfundnumber
    JOIN WF_MAP wf
        ON wf.waterfall_code = TRIM(p.prdct_cusip::text)
    WHERE b.agile_fund_no IS NOT NULL
      AND p.agile_fund_no IS NOT NULL;
    """
    return query
def run_post_load_comparison(dst_db, target_table, valid_schemas_data, host, port, user, password, out_dir):
    """Executes multi-schema natural composite key comparison (waterfall_id, bank_id) against target, writing an Excel CSV report."""
    print("\n" + "=" * 80)
    print(" [?] AUTOMATIC POST-LOAD VERIFICATION & COMPARISON REPORT")
    print("=" * 80)
    print(f" Target Table: {target_table}")
    print(" 2 Composite Fields: waterfall_id & bank_id (surrogate wpb_id bypassed)")

    dt_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    report_filename = f"comparereport_waterfall_program_bank_{dt_str}.csv"
    report_csv = os.path.join(out_dir, report_filename)
    report_rows = []

    tgt_sql = f"""
    SELECT DISTINCT
        TRIM(waterfall_id::text),
        TRIM(bank_id::text)
    FROM {target_table}
    WHERE waterfall_id IS NOT NULL AND bank_id IS NOT NULL;
    """
    tgt_data = run_psql(dst_db, tgt_sql, host, port, user, password, readonly=True)
    tgt_keys = set(norm_key(r[0], r[1]) for r in tgt_data if len(r) >= 2)

    all_src_keys = set()
    for item in valid_schemas_data:
        for r in item["rows"]:
            all_src_keys.add(norm_key(r[0], r[1]))

    matched = all_src_keys.intersection(tgt_keys)
    missing = all_src_keys - tgt_keys
    extra = tgt_keys - all_src_keys

    total_src_keys = len(all_src_keys)
    total_tgt_keys = len(tgt_keys)
    total_matched = len(matched)
    total_missing = len(missing)
    total_extra = len(extra)

    all_keys = sorted(all_src_keys.union(tgt_keys))
    for wf_id, bk_id in all_keys:
        in_src = "YES" if (wf_id, bk_id) in all_src_keys else "NO"
        in_tgt = "YES" if (wf_id, bk_id) in tgt_keys else "NO"
        stat = "MATCH (100%)" if in_src == "YES" and in_tgt == "YES" else ("MISSING_IN_TARGET" if in_src == "YES" else "EXTRA_IN_TARGET")
        report_rows.append([wf_id, bk_id, in_src, in_tgt, stat])

    with open(report_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Waterfall_ID", "Bank_ID", "Source_Present", "Target_Present", "Match_Status"])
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
        print("\n [OK] VERIFICATION RESULT: 100% MATCH! All waterfall program bank records successfully verified in target.")
    else:
        print(f"\n [!] VERIFICATION NOTICE: {total_missing} missing, {total_extra} extra.")

    print(f" [REPORT] Excel Comparison Report generated: {os.path.abspath(report_csv)}")
    print("=" * 80 + "\n")


def main():
    _dm.init_session()          # model session: sweep.loader = fe_migration
    parser = argparse.ArgumentParser(
        description="Multi-schema Waterfall Program Bank migration script with cross-DB support, dynamic input tables, dry-run, and idempotent upsert."
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Postgres host (default: {DEFAULT_HOST})")
    parser.add_argument("--port", default=DEFAULT_PORT, type=int, help=f"Postgres port (default: {DEFAULT_PORT})")
    parser.add_argument("--user", default=DEFAULT_USER, help=f"Postgres user (default: {DEFAULT_USER})")
    parser.add_argument("--password", default=DEFAULT_PASS, help="Postgres password (default: empty or from env)")
    parser.add_argument("--src-db", default=DEFAULT_SRC_DB, help=f"Source database holding staging schemas (default: {DEFAULT_SRC_DB})")
    parser.add_argument("--tgt-db", "--dst-db", "--target-db", dest="tgt_db", default=DEFAULT_TGT_DB, help=f"Target database (default: {DEFAULT_TGT_DB})")
    parser.add_argument("--wf-db", default=DEFAULT_WF_DB, help="Database holding waterfall reference table (defaults to --tgt-db)")
    parser.add_argument("--db", default=None, help="Fallback database for source, waterfall & target if specified")
    parser.add_argument("--schemas", default=",".join(DEFAULT_SCHEMAS),
        help="Comma-separated schemas or 'all' to auto-discover (default: 7 schemas)")
    parser.add_argument("--bank-table", default=SRC_BANK_TABLE,
        help=f"Source bank staging table name (default: {SRC_BANK_TABLE})")
    parser.add_argument("--product-table", default=SRC_PRODUCT_TABLE,
        help=f"Source product staging table name (default: {SRC_PRODUCT_TABLE})")
    parser.add_argument("--cusip-table", default=SRC_CUSIP_TABLE,
        help=f"Source cusip table name (default: {SRC_CUSIP_TABLE})")
    parser.add_argument("--target-table", "--target", dest="target", default=DEFAULT_TARGET_TABLE,
                        help=f"Target table name (default: {DEFAULT_TARGET_TABLE})")
    parser.add_argument("--waterfall-table", default=DEFAULT_WATERFALL_TABLE,
                        help="Waterfall reference table (default: auto)")
    parser.add_argument("--replace", action="store_true", help="Delete this model's earlier rows (createdby_m = fe_migration) before inserting (by hand only)")
    parser.add_argument("--truncate", action="store_true", help="Truncate target table before inserting")
    parser.add_argument("--out-dir", default=None, help="Directory for preview artifacts")
    parser.add_argument("--execute", action="store_true", help="Execute insert in target database (dry run by default)")
    parser.add_argument("--mode", choices=["full", "delta"], default=os.environ.get("SWEEP_MODE") or "full",
                        help="full / delta (the runner passes it; the composite-key check makes both idempotent)")
    args = parser.parse_args()
    src_db = args.src_db
    dst_db = args.tgt_db
    if args.db:
        if args.src_db == DEFAULT_SRC_DB:
            src_db = args.db
        if args.tgt_db == DEFAULT_TGT_DB:
            dst_db = args.db
    wf_db = args.wf_db or dst_db

    bank_tbl = args.bank_table
    prod_tbl = args.product_table
    cusip_tbl = args.cusip_table

    base_out = args.out_dir or os.environ.get("SWEEP_MODEL_WORKDIR") or os.path.join(HERE, "work", "dm04_waterfall_program_bank", "manual")
    os.makedirs(base_out, exist_ok=True)

    if args.schemas.strip().lower() == "all":
        target_schemas = discover_schemas_with_table(src_db, bank_tbl, args.host, args.port, args.user, args.password)
        if not target_schemas:
            sys.exit(f"No schemas found containing table {bank_tbl} in database {src_db}")
    else:
        target_schemas = [s.strip() for s in args.schemas.split(",") if s.strip()]

    print("=" * 80)
    print(" WATERFALL_PROGRAM_BANK MULTI-SCHEMA ETL PIPELINE")
    print("=" * 80)
    print(f" Connecting to Postgres at {args.host}:{args.port} (User: {args.user})")
    print(f" Source DB : {src_db}")
    print(f" Waterfall DB : {wf_db}")
    print(f" Target DB : {dst_db}")
    print(f" Source Tables : {bank_tbl}, {prod_tbl}, {cusip_tbl}")
    print(f" Target Table : {args.target}")
    print(f" Schemas ({len(target_schemas):<2}) : {', '.join(target_schemas)}")
    print(f" Execution Mode : {'EXECUTE' if args.execute else 'DRY RUN (Preview Only)'}")
    print(f" Upsert Mode : {'TRUNCATE' if args.truncate else ('DELETE OWN ROWS' if args.replace else 'IDEMPOTENT UPSERT (Composite Key waterfall_id + bank_id)')}")
    print(f" Artifacts Dir : {os.path.abspath(base_out)}")
    print("-" * 80)

    # -------------------------------------------------------------------------
    # STEP 1: Resolve Target Table & Waterfall Table (from wf_db)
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

    print(f"[*] Using waterfall reference table: {chosen_wf_table} (from DB: {wf_db})")
    wf_map = fetch_waterfall_map(wf_db, chosen_wf_table, args.host, args.port, args.user, args.password)
    print(f"[*] Loaded {len(wf_map)} waterfall_code -> waterfall_id mappings from {wf_db}")
    if not wf_map:
        sys.exit(f"Waterfall table {chosen_wf_table} in {wf_db} returned 0 rows.")

    tsch, ttab = args.target.split(".", 1) if "." in args.target else ("bcs", args.target)
    rts, rtt, all_tgt_cols = find_cols(dst_db, tsch, ttab, args.host, args.port, args.user, args.password)
    if rts is None:
        sys.exit(f"Target table {args.target} not found in database {dst_db} (it is created by an FE file)")

    tgt_qname = f"{q(rts)}.{q(rtt)}"

    tcols, tmiss = {}, []
    for c in BUSINESS_COLS:
        aliases = COLUMN_ALIASES.get(c, [c])
        found_col = next((all_tgt_cols[a] for a in aliases if a in all_tgt_cols), None)
        if found_col:
            tcols[c] = found_col
        else:
            tmiss.append(c)

    if tmiss:
        sys.exit(f"Target table {tgt_qname} in {dst_db} is missing required business columns: {', '.join(tmiss)}")

    audit_insert_fields = []
    for std_name, (expr_val, aliases) in BUSINESS_DEFAULTS.items():
        matched_audit = next((all_tgt_cols[a] for a in aliases if a in all_tgt_cols), None)
        if matched_audit:
            audit_insert_fields.append((matched_audit[0], matched_audit[1], expr_val))
    audit_insert_fields += _dm.insert_audit(all_tgt_cols)      # the six canonical audit columns (+ legacy variants the table carries)

    createdby_real = "createdby_m"      # own rows of the model family: createdby_m = 'fe_migration'
    # Existing composite keys in target
    wf_tgt_col = q(tcols["waterfall_id"][0])
    bk_tgt_col = q(tcols["bank_id"][0])
    existing_keys_query = f"""
    SELECT DISTINCT
        COALESCE(TRIM({wf_tgt_col}::text), ''),
        COALESCE(TRIM({bk_tgt_col}::text), '')
    FROM {tgt_qname}
    WHERE {wf_tgt_col} IS NOT NULL AND {bk_tgt_col} IS NOT NULL;
    """
    existing_tgt_rows = run_psql(dst_db, existing_keys_query, args.host, args.port, args.user, args.password, readonly=True)
    existing_keys_set = {norm_key(r[0], r[1]) for r in existing_tgt_rows if len(r) >= 2}
    preview_seen_keys = set(existing_keys_set)

    # -------------------------------------------------------------------------
    # STEP 2: Schema-by-Schema Extraction (from src_db using wf_map)
    # -------------------------------------------------------------------------
    schema_stats = []
    all_preview_rows = []
    valid_schemas_data = []
    total_source_records = 0
    total_new_records = 0

    is_same_db = (src_db == dst_db == wf_db)

    for sch in target_schemas:
        rs_b, _, _ = find_cols(src_db, sch, bank_tbl, args.host, args.port, args.user, args.password)
        rs_p, _, _ = find_cols(src_db, sch, prod_tbl, args.host, args.port, args.user, args.password)
        rs_c, _, _ = find_cols(src_db, sch, cusip_tbl, args.host, args.port, args.user, args.password)

        if not (rs_b and rs_p and rs_c):
            missing_tbls = [t for t, r in [(bank_tbl, rs_b), (prod_tbl, rs_p), (cusip_tbl, rs_c)] if not r]
            print(f" [!] {sch}: missing tables ({', '.join(missing_tbls)}) in {src_db} - SKIPPED")
            schema_stats.append({"schema": sch, "status": "TABLES_MISSING", "source_rows": 0, "new_rows": 0, "already_exist": 0})
            continue

        sch_query = build_schema_select_query(sch, wf_map, bank_tbl, prod_tbl, cusip_tbl)
        extract_sql_path = os.path.join(base_out, f"extract_{sch}.sql")
        with open(extract_sql_path, "w", encoding="utf-8") as ef:
            ef.write(sch_query)

        try:
            sch_rows = run_psql_file(src_db, extract_sql_path, args.host, args.port, args.user, args.password, readonly=True)
        except Exception as e:
            print(f" [!] {sch}: error extracting source records: {e} - SKIPPED")
            continue

        src_row_count = len(sch_rows)
        total_source_records += src_row_count

        new_rows = []
        seen_keys = set()
        already_existing_count = 0
        for r in sch_rows:
            k = norm_key(r[0], r[1])
            if k in existing_keys_set:
                already_existing_count += 1
            elif k in seen_keys:
                already_existing_count += 1
            else:
                seen_keys.add(k)
                existing_keys_set.add(k)
                new_rows.append(r)
        effective_new_count = len(new_rows) if (not args.replace and not args.truncate) else src_row_count
        effective_exist_count = already_existing_count if (not args.replace and not args.truncate) else 0
        total_new_records += effective_new_count

        if not args.replace and not args.truncate and src_row_count > 0 and already_existing_count == src_row_count:
            status_desc = "ALL_EXIST"
            print(f" [i] {sch:<10}: composite key check -> all {src_row_count} rows already exist in target ({already_existing_count} matched) | no new records found for upsert")
        elif not args.replace and not args.truncate and already_existing_count > 0:
            status_desc = "PARTIAL_EXIST"
            print(f" [+] {sch:<10}: source rows = {src_row_count:<5} | new rows to insert = {len(new_rows):<5} | already exist = {already_existing_count:<5}")
        else:
            status_desc = "READY"
            print(f" [+] {sch:<10}: source rows = {src_row_count:<5} | new rows to insert = {effective_new_count:<5}")

        schema_stats.append({
            "schema": sch,
            "status": status_desc,
            "source_rows": src_row_count,
            "new_rows": effective_new_count,
            "already_exist": effective_exist_count,
        })

        for r in sch_rows:
            k = norm_key(r[0], r[1])
            exists = k in preview_seen_keys
            if not exists:
                preview_seen_keys.add(k)
            all_preview_rows.append({
                "schema": sch,
                "waterfall_id": r[0],
                "bank_id": r[1],
                "priority": r[2],
                "allocation_percent": r[3],
                "primary_indicator": r[4],
                "is_active": "TRUE",
                "action": "SKIP (Already Exists)" if (exists and not args.replace and not args.truncate) else "INSERT",
            })

        valid_schemas_data.append({
            "schema": sch,
            "rows": sch_rows,
            "new_rows": new_rows,
            "already_existing_count": already_existing_count,
        })

    print("-" * 80)
    print(" EXTRACTION SUMMARY:")
    print(f" Total Schemas Checked : {len(target_schemas)}")
    print(f" Valid Schemas Ready : {len(valid_schemas_data)}")
    print(f" Total Source Records : {total_source_records}")
    print(f" New Records to Insert : {total_new_records}")
    print(f" Already Existing Rows : {total_source_records - total_new_records}")
    print("-" * 80)

    # -------------------------------------------------------------------------
    # STEP 3: Write Output Preview Artifacts
    # -------------------------------------------------------------------------
    summary_file = os.path.join(base_out, "schema_summary.csv")
    with open(summary_file, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["schema", "status", "source_rows", "new_rows", "already_exist"])
        w.writeheader()
        w.writerows(schema_stats)

    preview_file = os.path.join(base_out, "preview.csv")
    with open(preview_file, "w", newline="", encoding="utf-8") as f:
        fieldnames = ["schema", "waterfall_id", "bank_id", "priority", "allocation_percent", "primary_indicator", "is_active", "action"]
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(all_preview_rows)

    # -------------------------------------------------------------------------
    # STEP 4: Construct Single Consolidated Transaction SQL (load.sql)
    # -------------------------------------------------------------------------
    ins_cols = [
        wf_tgt_col,
        bk_tgt_col,
        q(tcols["priority"][0]),
        q(tcols["allocation_percent"][0]),
        q(tcols["primary_indicator"][0]),
    ]
    ins_cols += [q(a[0]) for a in audit_insert_fields]
    ins_cols_sql = ", ".join(ins_cols)

    audit_sel = [f", ({a[2]})::{a[1]}" for a in audit_insert_fields]
    audit_sel_sql = "".join(audit_sel)

    unique_idx_name = q(f"uq_{rtt}_wf_bank")

    sql_statements = [
        "\\set ON_ERROR_STOP on",
        "BEGIN;",
        "SET LOCAL lock_timeout = '60s';",
        f"LOCK TABLE {tgt_qname} IN SHARE ROW EXCLUSIVE MODE;",
        _dm.ensure_audit_sql(f"{rts}.{rtt}"),      # six audit columns + trigger, idempotent
        "",
        "-- DDL update from user specification: drop NOT NULL on effective_date",
        f"ALTER TABLE {tgt_qname} ALTER COLUMN effective_date DROP NOT NULL;",
        "",
        "-- Ensure unique index exists on composite key for ON CONFLICT idempotency",
        f"CREATE UNIQUE INDEX IF NOT EXISTS {unique_idx_name} ON {tgt_qname} ({wf_tgt_col}, {bk_tgt_col});",
        "",
    ]
    if args.truncate:
        sql_statements.append(f"TRUNCATE TABLE {tgt_qname};\n")
    elif args.replace and "createdby_m" in all_tgt_cols:
        sql_statements.append(f"DELETE FROM {tgt_qname} WHERE {q(createdby_real)} = {lit(_dm.TAG)};\n")

    for item in valid_schemas_data:
        sch = item["schema"]
        already_existing_count = item["already_existing_count"]
        src_row_count = len(item["rows"])
        new_rows = item["new_rows"]

        sql_statements.append(f"\n-- --- Schema: {sch} ---")

        if not args.truncate and not args.replace and already_existing_count == src_row_count and src_row_count > 0:
            sql_statements.append(f"-- Composite key check: All {src_row_count} records already exist in target.")
            sql_statements.append(f"SELECT '{sch}' AS schema, 'no new records found for upsert' AS status, count(*) AS total_count FROM {tgt_qname};")
            continue

        if is_same_db:
            bank_unions = [f"SELECT NULLIF(TRIM(bank{i}_cusip), '')::INTEGER AS agile_fund_no FROM {q(sch)}.{q(bank_tbl)}" for i in range(1, 11)]
            prod_unions = [
                f"SELECT NULLIF(TRIM(prdct_agile_fund_no{i}), '')::INTEGER AS agile_fund_no, "
                f"prdct_cusip, prgbnk_weighted_rate{i} AS weighted_rate, prdct_priority{i} AS priority "
                f"FROM {q(sch)}.{q(prod_tbl)}" for i in range(1, 31)
            ]

            sql_statements.append(f"INSERT INTO {tgt_qname} ({ins_cols_sql})")
            sql_statements.append("WITH BANK_CUSIP AS (")
            sql_statements.append("\n UNION ALL\n".join(bank_unions))
            sql_statements.append("),")
            sql_statements.append("PRODUCT_INFO AS (")
            sql_statements.append("\n UNION ALL\n".join(prod_unions))
            sql_statements.append(")")
            sql_statements.append("SELECT DISTINCT")
            sql_statements.append(" wf.waterfall_id,")
            sql_statements.append(" c.bankid AS bank_id,")
            sql_statements.append(" p.priority,")
            sql_statements.append(" CASE WHEN p.weighted_rate > 0 THEN ROUND(p.weighted_rate * 100, 4) ELSE 0 END AS allocation_percent,")
            sql_statements.append(" CASE WHEN p.weighted_rate = 0 AND p.priority = 1 THEN 1 ELSE 0 END AS primary_indicator" + audit_sel_sql)
            sql_statements.append("FROM BANK_CUSIP b")
            sql_statements.append(f"JOIN {q(sch)}.{q(cusip_tbl)} c ON b.agile_fund_no = c.agileticsfundnumber")
            sql_statements.append("JOIN PRODUCT_INFO p ON p.agile_fund_no = c.agileticsfundnumber")
            sql_statements.append(f"JOIN {chosen_wf_table} wf ON wf.waterfall_code = p.prdct_cusip")
            sql_statements.append("WHERE b.agile_fund_no IS NOT NULL AND p.agile_fund_no IS NOT NULL")
            sql_statements.append(" AND NOT EXISTS (")
            sql_statements.append(f" SELECT 1 FROM {tgt_qname} t")
            sql_statements.append(f" WHERE t.{wf_tgt_col} = wf.waterfall_id AND t.{bk_tgt_col} = c.bankid")
            sql_statements.append(" )")
            sql_statements.append(f"ON CONFLICT ({wf_tgt_col}, {bk_tgt_col}) DO NOTHING;")
        else:
            rows_to_stage = new_rows if (not args.replace and not args.truncate) else item["rows"]
            stage_file = os.path.join(base_out, f"stage_{sch}.csv")
            with open(stage_file, "w", newline="", encoding="utf-8") as sf:
                w = csv.writer(sf)
                w.writerows(rows_to_stage)

            stage_path_sql = stage_file.replace("\\", "/")
            temp_tbl = f"wpb_stage_{sch.replace('.', '_')}"

            sql_statements.append(f"CREATE TEMP TABLE {temp_tbl} (")
            sql_statements.append(" waterfall_id bigint, bank_id bigint, priority int, allocation_percent numeric, primary_indicator int")
            sql_statements.append(") ON COMMIT DROP;")
            sql_statements.append(f"\\copy {temp_tbl} FROM '{stage_path_sql}' WITH (FORMAT csv)")

            sql_statements.append(f"""
INSERT INTO {tgt_qname} ({ins_cols_sql})
SELECT s.waterfall_id, s.bank_id, s.priority, s.allocation_percent, s.primary_indicator{audit_sel_sql}
FROM {temp_tbl} s
WHERE NOT EXISTS (
    SELECT 1 FROM {tgt_qname} t
    WHERE t.{wf_tgt_col} = s.waterfall_id AND t.{bk_tgt_col} = s.bank_id
)
ON CONFLICT ({wf_tgt_col}, {bk_tgt_col}) DO NOTHING;
""")

        sql_statements.append(f"SELECT '{sch}' AS schema, 'upserted ({len(new_rows)} new)' AS status, count(*) AS total_count FROM {tgt_qname};")

    p_col_name = q(tcols["priority"][0])
    alloc_col_name = q(tcols["allocation_percent"][0])
    pi_col_name = q(tcols["primary_indicator"][0])

    # an UPDATE also sets modifiedby / modifieddate
    audit_set = ", ".join(f"{q(c)} = {e}" for c, e in _dm.update_audit(all_tgt_cols))

    # Post-insert Update rule 1
    sql_statements.append(f"""
-- Step 5: Post-insert Update rules from user specification:
UPDATE {tgt_qname}
SET {p_col_name} = 0, {audit_set}
WHERE {alloc_col_name} > 0
  AND ({p_col_name} IS DISTINCT FROM 0);
    """)

    # Post-insert Update rule 2 (handles cross-DB waterfall table lookup via wf_map)
    sf_wf_id = wf_map.get("SF8888629")
    if sf_wf_id is not None:
        sql_statements.append(f"""
UPDATE {tgt_qname}
SET {pi_col_name} = 0, {audit_set}
WHERE {bk_tgt_col} = 427
AND {wf_tgt_col} = {lit(sf_wf_id)}::bigint
  AND ({pi_col_name} IS DISTINCT FROM 0);
        """)
    else:
        sql_statements.append("-- Note: waterfall_code 'SF8888629' not present in waterfall lookup; skipped Rule 2 update.")

    sql_statements.append(f"\nSELECT 'TOTAL_WATERFALL_PROGRAM_BANK_ROWS' AS status, count(*) AS count FROM {tgt_qname};")
    sql_statements.append("COMMIT;")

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
        print(f" Schema: {item['schema']:<10} | WF_ID: {item['waterfall_id']:<5} | Bank_ID: {item['bank_id']:<5} | Priority: {item['priority']:<3} | Alloc%: {item['allocation_percent']:<8} | Action: {item['action']}")

    # -------------------------------------------------------------------------
    # STEP 5: Execution / Dry-Run
    # -------------------------------------------------------------------------
    print("-" * 80)
    if not args.execute:
        RESULT.update(inserted=0, source_rows=total_source_records, would_insert=total_new_records, schemas=len(valid_schemas_data), dry_run=True)
        print("[!] DRY RUN COMPLETED SUCCESSFULLY: No database mutations were made.")
        print(f" Review {summary_file} and {preview_file}.")
        print(" To execute the inserts across all schemas in a single transaction, rerun with: --execute")
        return

    if not valid_schemas_data or total_source_records == 0:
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

    RESULT.update(inserted=total_new_records, source_rows=total_source_records, schemas=len(valid_schemas_data), dry_run=False)
    print("[+] TRANSACTION COMMITTED SUCCESSFULLY!")
    print(run_result.stdout.strip())
    print(f" Log written to: {log_file}")
    if total_new_records > 0:
        print(f" Done: Successfully migrated {total_new_records} new records across {len(valid_schemas_data)} schemas into {tgt_qname}!")
    else:
        print(f" Done: All records already exist in target across {len(valid_schemas_data)} schemas (no new records found for upsert).")

    # ---------------- Step 6: Automatic In-Line Post-Load Comparison
    run_post_load_comparison(dst_db, tgt_qname, valid_schemas_data, args.host, args.port, args.user, args.password, base_out)


if __name__ == "__main__":
    main()
    print(_dm.result_line(dict(RESULT, model=SWEEP_MODEL["name"])))
