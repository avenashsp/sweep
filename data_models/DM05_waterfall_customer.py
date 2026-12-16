#!/usr/bin/env python3
r"""DM05_waterfall_customer.py - Waterfall Customer Multi-Schema Migration Script:
Target table:
    <schema>.waterfall_customer (created by an FE file; another table name via --target-table)
Source tables per schema:
    <schema>.stg_mxsopt_wrk_v s (optional - if missing or empty, defaults all investoraccount rows to opted_out = FALSE)
    <schema>.investoraccount ia
Shared table:
    bcs.waterfall w (output of DM03; another table via --waterfall-table)

Performs insertion across all specified schemas in a single run:
    bss01104, bss01105, bss01108, bss01110, bss01112, bss01115, bss01116

Business Logic / Spec:
    1. Standard Schemas (bss01105, bss01108, bss01110, bss01112, bss01115, bss01116):
      - If <schema>.stg_mxsopt_wrk_v exists:
      * MATCHING INSERT:
        Joins <schema>.stg_mxsopt_wrk_v with bcs.waterfall (waterfall_code = original_brk_cusip)
        and <schema>.investoraccount (accountnumber = broker_account) -> opted_out = TRUE.
      * UNMATCHING INSERT:
        CROSS JOIN <schema>.investoraccount with bcs.waterfall (SF8888629)
        LEFT JOIN <schema>.stg_mxsopt_wrk_v WHERE s.broker_account IS NULL -> opted_out = FALSE.
    - If <schema>.stg_mxsopt_wrk_v is missing or empty:
      * FALLBACK INSERT:
        CROSS JOIN <schema>.investoraccount with bcs.waterfall (SF8888629) -> opted_out = FALSE (no error thrown).
    2. Schema bss01104:
       - MATCHING INSERT:
         CROSS JOIN bss01104.investoraccount with bcs.waterfall (SF8888629)
         WHERE TRIM(ia.accountnumber) IN ('1581761', '1587633') -> opted_out = TRUE.
       - UNMATCHING INSERT:
         CROSS JOIN bss01104.investoraccount with bcs.waterfall (SF8888629)
         WHERE TRIM(ia.accountnumber) NOT IN ('1581761', '1587633') -> opted_out = FALSE.
       - UPDATE:
         UPDATE bss01104.<target_table> SET secondary_primary_bank_id = 111
         WHERE waterfall_id IN (SELECT waterfall_id FROM bcs.waterfall WHERE waterfall_code = 'SF0000111');

Composite Key & Idempotent Upsert:
    - Unique composite key: (waterfall_id, investor_account_id)
    - Checks for existing keys before insertion:
      * If all rows already exist: prints "no new records found for upsert" and moves to next schema.
      * If new rows exist: inserts only new rows using WHERE NOT EXISTS under SHARE ROW EXCLUSIVE table lock
        (works safely on both constrained production tables and constraint-less backup tables).
    - Prevents duplicate key errors.

Post-load comparison:
    Automatically compares (waterfall_id, investor_account_id) composite keys against source staging,
    bypassing surrogate auto-generated IDs, generating comparereport_waterfall_customer_<datetime>.csv for Excel verification.

DRY RUN unless --execute.

Connection: the libpq environment (PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE) - source and target are the SILVER database;
    --host, --port, --user, --password, --src-db, --tgt-db (or --db) override it by hand.

Commands:
    python DM05_waterfall_customer.py                     # Dry run (all schemas preview)
    python DM05_waterfall_customer.py --execute           # Execute inserts across all schemas in one run
    python DM05_waterfall_customer.py --execute --replace # Delete this model's earlier rows (createdby_m = fe_migration) before insert
    python DM05_waterfall_customer.py --execute --schemas bss01104,bss01105
"""

# stg_mxsopt_wrk_v is an OPTIONAL source (a schema without it falls back to opted_out = FALSE), so it is not listed as an input: the runner
# requires every listed input to exist. investoraccount (loaded table) and bcs.waterfall (output of DM03) always exist.
SWEEP_MODEL = {
    "name": "dm05_waterfall_customer",
    "inputs": ['bss01104.investoraccount', 'bss01105.investoraccount', 'bss01108.investoraccount', 'bss01110.investoraccount', 'bss01112.investoraccount', 'bss01115.investoraccount', 'bss01116.investoraccount', 'bcs.waterfall'],
    "outputs": ['bss01104.waterfall_customer', 'bss01105.waterfall_customer', 'bss01108.waterfall_customer', 'bss01110.waterfall_customer', 'bss01112.waterfall_customer', 'bss01115.waterfall_customer', 'bss01116.waterfall_customer'],
    "depends_on": ["dm04_waterfall_program_bank"],
    "delta_strategy": "insert_missing",
    "update_key": ["waterfall_id", "investor_account_id"],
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
DEFAULT_TARGET_TABLE = "waterfall_customer"
DEFAULT_WATERFALL_TABLE = "bcs.waterfall"

# Default schemas
DEFAULT_SCHEMAS = [
    "bss01104",
    "bss01105",
    "bss01108",
    "bss01110",
    "bss01112",
    "bss01115",
    "bss01116",
]

SRC_MXSOPT_TABLE = "stg_mxsopt_wrk_v"
SRC_INVESTOR_TABLE = "investoraccount"

BUSINESS_COLS = ["waterfall_id", "investor_account_id", "enrolled_date", "opted_out", "secondary_primary_bank_id"]

COLUMN_ALIASES = {
    "waterfall_id": ["waterfall_id", "waterfallid"],
    "investor_account_id": ["investor_account_id", "investoraccountid", "investor_accountid"],
    "enrolled_date": ["enrolled_date", "enrolleddate"],
    "opted_out": ["opted_out", "optedout"],
    "secondary_primary_bank_id": ["secondary_primary_bank_id", "secondaryprimarybankid"],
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


def norm_key(w, ia):
    """Normalize composite key (waterfall_id, investor_account_id) for comparison."""
    if w is None or ia is None:
        return ("", "")
    w_s = str(w).strip()
    ia_s = str(ia).strip()
    if w_s.replace(".", "", 1).isdigit():
        try:
            w_s = str(int(float(w_s)))
        except Exception:
            pass
    if ia_s.replace(".", "", 1).isdigit():
        try:
            ia_s = str(int(float(ia_s)))
        except Exception:
            pass
    return (w_s, ia_s)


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
def run_post_load_comparison(dst_db, valid_schemas_data, host, port, user, password, out_dir):
    """Executes multi-schema natural composite key comparison (waterfall_id, investor_account_id), writing an Excel CSV report."""
    print("\n" + "=" * 80)
    print(" [?] AUTOMATIC POST-LOAD VERIFICATION & COMPARISON REPORT")
    print("=" * 80)
    print(f" Schemas Checked: {len(valid_schemas_data)}")
    print(" 2 Composite Fields: waterfall_id & investor_account_id (surrogate wcust_id bypassed)")

    dt_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    report_filename = f"comparereport_waterfall_customer_{dt_str}.csv"
    report_csv = os.path.join(out_dir, report_filename)
    report_rows = []
    total_src_keys = 0
    total_tgt_keys = 0
    total_matched = 0
    total_missing = 0
    total_extra = 0

    for item in valid_schemas_data:
        sch = item["schema"]
        tgt_table = f"{q(item['rs_tgt'])}.{q(item['rt_tgt'])}"
        w_col = q(item["tcols"]["waterfall_id"][0])
        ia_col = q(item["tcols"]["investor_account_id"][0])

        # Query inserted rows in target
        tgt_sql = f"""
        SELECT DISTINCT
            TRIM({w_col}::text),
            TRIM({ia_col}::text)
        FROM {tgt_table}
        WHERE {w_col} IS NOT NULL AND {ia_col} IS NOT NULL;
        """
        tgt_data = run_psql(dst_db, tgt_sql, host, port, user, password, readonly=True)

        src_keys = set(norm_key(r[0], r[1]) for r in item["rows"])
        tgt_keys = set(norm_key(r[0], r[1]) for r in tgt_data if len(r) >= 2)

        matched = src_keys.intersection(tgt_keys)
        missing = src_keys - tgt_keys
        extra = tgt_keys - src_keys

        total_src_keys += len(src_keys)
        total_tgt_keys += len(tgt_keys)
        total_matched += len(matched)
        total_missing += len(missing)
        total_extra += len(extra)

        all_keys = sorted(src_keys.union(tgt_keys))
        for w_id, ia_id in all_keys:
            in_src = "YES" if (w_id, ia_id) in src_keys else "NO"
            in_tgt = "YES" if (w_id, ia_id) in tgt_keys else "NO"
            stat = "MATCH (100%)" if in_src == "YES" and in_tgt == "YES" else ("MISSING_IN_TARGET" if in_src == "YES" else "EXTRA_IN_TARGET")
            report_rows.append([sch, w_id, ia_id, in_src, in_tgt, stat])

    with open(report_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Schema", "Waterfall_ID", "Investor_Account_ID", "Source_Present", "Target_Present", "Match_Status"])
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
        print("\n [OK] VERIFICATION RESULT: 100% MATCH! All waterfall customer records successfully verified in target.")
    else:
        print(f"\n [!] VERIFICATION NOTICE: {total_missing} missing, {total_extra} extra across schemas.")

    print(f" [REPORT] Excel Comparison Report generated: {os.path.abspath(report_csv)}")
    print("=" * 80 + "\n")

def build_source_extraction_query(sch, wf_table, has_mxsopt=True):
    """Builds the exact source SQL query for a schema based on user model specification."""
    if sch.lower() == "bss01104":
        return f"""
        -- MATCHING (bss01104)
        SELECT DISTINCT
            w.waterfall_id::text,
            ia.investoraccountid::text,
            CURRENT_DATE::text AS enrolled_date,
            'TRUE' AS opted_out,
            NULL::text AS secondary_primary_bank_id
        FROM {wf_table} w
        CROSS JOIN {sch}.{SRC_INVESTOR_TABLE} ia
        WHERE w.waterfall_code = 'SF8888629'
        AND TRIM(ia.accountnumber) IN ('1581761', '1587633')
        UNION ALL
        -- UNMATCHING (bss01104)
        SELECT DISTINCT
            w.waterfall_id::text,
            ia.investoraccountid::text,
            CURRENT_DATE::text AS enrolled_date,
            'FALSE' AS opted_out,
            NULL::text AS secondary_primary_bank_id
        FROM {wf_table} w
        CROSS JOIN {sch}.{SRC_INVESTOR_TABLE} ia
        WHERE w.waterfall_code = 'SF8888629'
        AND TRIM(ia.accountnumber) NOT IN ('1581761', '1587633')
        """
    elif not has_mxsopt:
        # Fallback when <schema>.stg_mxsopt_wrk_v is missing: all investoraccounts get opted_out = FALSE
        return f"""
        SELECT DISTINCT
        w.waterfall_id::text,
        ia.investoraccountid::text,
        CURRENT_DATE::text AS enrolled_date,
        'FALSE' AS opted_out,
        NULL::text AS secondary_primary_bank_id
        FROM {sch}.{SRC_INVESTOR_TABLE} ia
        CROSS JOIN (
            SELECT waterfall_id
            FROM {wf_table}
            WHERE waterfall_code = 'SF8888629'
        ) w
        """
    else:
        return f"""
        WITH matching AS (
        SELECT DISTINCT
        w.waterfall_id,
        ia.investoraccountid AS investor_account_id,
        CURRENT_DATE AS enrolled_date,
        TRUE AS opted_out,
        NULL::bigint AS secondary_primary_bank_id
        FROM {sch}.{SRC_MXSOPT_TABLE} s
        INNER JOIN {wf_table} w
        ON TRIM(w.waterfall_code) = TRIM(s.original_brk_cusip)
        INNER JOIN {sch}.{SRC_INVESTOR_TABLE} ia
        ON TRIM(ia.accountnumber) = TRIM(s.broker_account)
        ),
        unmatching AS (
        SELECT DISTINCT
        w.waterfall_id,
        ia.investoraccountid AS investor_account_id,
        CURRENT_DATE AS enrolled_date,
        FALSE AS opted_out,
        NULL::bigint AS secondary_primary_bank_id
        FROM {sch}.{SRC_INVESTOR_TABLE} ia
        CROSS JOIN (
        SELECT waterfall_id
        FROM {wf_table}
        WHERE waterfall_code = 'SF8888629'
        ) w
        LEFT JOIN {sch}.{SRC_MXSOPT_TABLE} s
        ON TRIM(ia.accountnumber) = TRIM(s.broker_account)
        WHERE s.broker_account IS NULL
        AND NOT EXISTS (
        SELECT 1 FROM matching m
        WHERE m.waterfall_id = w.waterfall_id
        AND m.investor_account_id = ia.investoraccountid
        )
        )
        SELECT
        waterfall_id::text,
        investor_account_id::text,
        enrolled_date::text,
        CASE WHEN opted_out THEN 'TRUE' ELSE 'FALSE' END AS opted_out,
        secondary_primary_bank_id::text
        FROM matching
        UNION ALL
        SELECT
        waterfall_id::text,
        investor_account_id::text,
        enrolled_date::text,
        CASE WHEN opted_out THEN 'TRUE' ELSE 'FALSE' END AS opted_out,
        secondary_primary_bank_id::text
        FROM unmatching
        """


def main():
    _dm.init_session()          # model session: sweep.loader = fe_migration
    parser = argparse.ArgumentParser(
        description="Multi-schema Waterfall Customer migration script with dry-run, idempotent upsert, and pipeline automation support."
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Postgres host (default: {DEFAULT_HOST})")
    parser.add_argument("--port", default=DEFAULT_PORT, type=int, help=f"Postgres port (default: {DEFAULT_PORT})")
    parser.add_argument("--user", default=DEFAULT_USER, help=f"Postgres user (default: {DEFAULT_USER})")
    parser.add_argument("--password", default=DEFAULT_PASS, help="Postgres password (default: empty or from env)")
    parser.add_argument("--src-db", default=DEFAULT_SRC_DB, help=f"Source database (default: {DEFAULT_SRC_DB})")
    parser.add_argument("--tgt-db", "--dst-db", "--target-db", dest="tgt_db", default=DEFAULT_TGT_DB, help=f"Target database (default: {DEFAULT_TGT_DB})")
    parser.add_argument("--db", default=None, help="Fallback database for both source & target if specified")
    parser.add_argument("--schemas", default=",".join(DEFAULT_SCHEMAS),
                        help="Comma-separated schemas")
    parser.add_argument("--target-table", default=DEFAULT_TARGET_TABLE,
                        help=f"Target table name per schema (default: {DEFAULT_TARGET_TABLE})")
    parser.add_argument("--waterfall-table", default=DEFAULT_WATERFALL_TABLE,
                        help=f"Waterfall table (default: {DEFAULT_WATERFALL_TABLE})")
    parser.add_argument("--replace", action="store_true", help="Delete this model's earlier rows (createdby_m = fe_migration) before inserting (by hand only)")
    parser.add_argument("--truncate", action="store_true", help="Truncate target tables before inserting")
    parser.add_argument("--out-dir", default=None, help="Directory for preview/staging artifacts")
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

    base_out = args.out_dir or os.environ.get("SWEEP_MODEL_WORKDIR") or os.path.join(HERE, "work", "dm05_waterfall_customer", "manual")
    os.makedirs(base_out, exist_ok=True)

    target_schemas = [s.strip() for s in args.schemas.split(",") if s.strip()]

    print("=" * 80)
    print(" WATERFALL_CUSTOMER MULTI-SCHEMA ETL PIPELINE")
    print("=" * 80)
    print(f" Connecting to Postgres at {args.host}:{args.port} (User: {args.user})")
    print(f" Source DB : {src_db}")
    print(f" Target DB : {dst_db}")
    print(f" Target Table : <schema>.{args.target_table}")
    print(f" Waterfall Table: {args.waterfall_table}")
    print(f" Schemas ({len(target_schemas):<2}) : {', '.join(target_schemas)}")
    print(f" Execution Mode : {'EXECUTE' if args.execute else 'DRY RUN (Preview Only)'}")
    print(f" Upsert Mode : {'TRUNCATE' if args.truncate else ('DELETE OWN ROWS' if args.replace else 'IDEMPOTENT UPSERT (Composite Key waterfall_id + investor_account_id)')}")
    print(f" Artifacts Dir : {os.path.abspath(base_out)}")
    print("-" * 80)

    # -------------------------------------------------------------------------
    # STEP 1: Schema Inspection & Extraction
    # -------------------------------------------------------------------------
    schema_stats = []
    all_preview_rows = []
    valid_schemas_data = []
    total_source_records = 0
    total_new_records = 0

    is_same_db = (src_db == dst_db)
    for sch in target_schemas:
        # Check target table
        rs_tgt, rt_tgt, all_tgt_cols = find_cols(dst_db, sch, args.target_table, args.host, args.port, args.user, args.password)
        if rs_tgt is None:
            print(f" [!] {sch}: target table {args.target_table} NOT FOUND in {dst_db} - SKIPPED")
            schema_stats.append({
                "schema": sch,
                "status": "TGT_NOT_FOUND",
                "source_rows": 0,
                "new_rows": 0,
                "already_exist": 0,
                "target_rows": 0,
                "system_rows": 0,
                "audit_columns": "",
            })
            continue

        # Resolve target business columns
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
            print(f" [!] {sch}.{rt_tgt}: missing target columns: {', '.join(missing_tgt_cols)} - SKIPPED")
            schema_stats.append({
                "schema": sch,
                "status": "TGT_COL_MISSING",
                "source_rows": 0,
                "new_rows": 0,
                "already_exist": 0,
                "target_rows": 0,
                "system_rows": 0,
                "audit_columns": "",
            })
            continue

        # Resolve target audit columns
        audit_fields = []
        for std_name, (expr_val, aliases) in BUSINESS_DEFAULTS.items():
            matched_audit = next((all_tgt_cols[a] for a in aliases if a in all_tgt_cols), None)
            if matched_audit:
                audit_fields.append((matched_audit[0], matched_audit[1], expr_val))
        audit_fields += _dm.insert_audit(all_tgt_cols)      # the six canonical audit columns (+ legacy variants the table carries)

        # Check if staging VSAM table (stg_mxsopt_wrk_v) exists in source schema
        rs_mxs, _, _ = find_cols(src_db, sch, SRC_MXSOPT_TABLE, args.host, args.port, args.user, args.password)
        has_mxsopt = rs_mxs is not None
        if not has_mxsopt and sch.lower() != "bss01104":
            print(f" [i] {sch}: {SRC_MXSOPT_TABLE} not found in {src_db} -> defaulting all {SRC_INVESTOR_TABLE} rows to opted_out = FALSE")

        # Query source records
        src_sql = build_source_extraction_query(sch, args.waterfall_table, has_mxsopt=has_mxsopt)
        try:
            raw_rows = run_psql(src_db, src_sql, args.host, args.port, args.user, args.password, readonly=True)
        except Exception as e:
            print(f" [!] {sch}: failed to query source tables: {e} - SKIPPED")
            continue

        src_row_count = len(raw_rows)
        total_source_records += src_row_count

        # Target stats & existing composite keys
        tgt_qname = f"{q(rs_tgt)}.{q(rt_tgt)}"
        count_tgt = run_psql(dst_db, f"SELECT count(*) FROM {tgt_qname}", args.host, args.port, args.user, args.password, readonly=True)[0][0]
        createdby_real = "createdby_m"      # own rows of the model family: createdby_m = 'fe_migration'

        count_sys = "0"
        if "createdby_m" in all_tgt_cols:
            count_sys = run_psql(
                dst_db,
                f"SELECT count(*) FROM {tgt_qname} WHERE {q(createdby_real)} = {lit(_dm.TAG)}",
                args.host,
                args.port,
                args.user,
                args.password,
                readonly=True,
            )[0][0]

        # Composite Key Check: (waterfall_id, investor_account_id)
        w_tgt_col = q(tcols["waterfall_id"][0])
        ia_tgt_col = q(tcols["investor_account_id"][0])
        existing_keys_query = f"""
        SELECT DISTINCT
            COALESCE(TRIM({w_tgt_col}::text), ''),
            COALESCE(TRIM({ia_tgt_col}::text), '')
        FROM {tgt_qname}
        WHERE {w_tgt_col} IS NOT NULL AND {ia_tgt_col} IS NOT NULL;
        """
        existing_tgt_rows = run_psql(dst_db, existing_keys_query, args.host, args.port, args.user, args.password, readonly=True)
        existing_keys_set = {norm_key(r[0], r[1]) for r in existing_tgt_rows if len(r) >= 2}

        # Partition raw_rows into new vs already existing
        new_rows = []
        seen_keys = set()
        already_existing_count = 0
        for r in raw_rows:
            k = norm_key(r[0], r[1])
            if k in existing_keys_set:
                already_existing_count += 1
            elif k in seen_keys:
                already_existing_count += 1
            else:
                seen_keys.add(k)
                new_rows.append(r)

        effective_new_count = len(new_rows) if (not args.replace and not args.truncate) else src_row_count
        effective_exist_count = already_existing_count if (not args.replace and not args.truncate) else 0
        total_new_records += effective_new_count

        # Schema status reporting
        if not args.replace and not args.truncate and src_row_count > 0 and already_existing_count == src_row_count:
            status_desc = "ALL_EXIST"
            print(f" [i] {sch:<10}: composite key check -> all {src_row_count} rows already exist in target ({already_existing_count} matched) | no new records found for upsert")
        elif not args.replace and not args.truncate and already_existing_count > 0:
            status_desc = "PARTIAL_EXIST"
            print(f" [+] {sch:<10}: source rows = {src_row_count:<5} | new rows to insert = {len(new_rows):<5} | already exist = {already_existing_count:<5} | target total = {count_tgt}")
        else:
            status_desc = "READY"
            print(f" [+] {sch:<10}: source rows = {src_row_count:<5} | target rows = {count_tgt:<5} ({count_sys} SYSTEM) | audit cols: {len(audit_fields)}")

        schema_stats.append({
            "schema": sch,
            "status": status_desc,
            "source_rows": src_row_count,
            "new_rows": effective_new_count,
            "already_exist": effective_exist_count,
            "target_rows": int(count_tgt),
            "system_rows": int(count_sys),
            "audit_columns": ";".join(a[0] for a in audit_fields),
        })

        for r in raw_rows:
            exists = norm_key(r[0], r[1]) in existing_keys_set
            all_preview_rows.append({
                "schema": sch,
                "waterfall_id": r[0],
                "investor_account_id": r[1],
                "enrolled_date": r[2],
                "opted_out": r[3],
                "secondary_primary_bank_id": r[4] or "",
                "is_active": "TRUE",
                "action": "SKIP (Already Exists)" if (exists and not args.replace and not args.truncate) else "INSERT",
            })

        valid_schemas_data.append({
            "schema": sch,
            "rs_tgt": rs_tgt,
            "rt_tgt": rt_tgt,
            "tcols": tcols,
            "audit_fields": audit_fields,
            "all_tgt_cols": all_tgt_cols,
            "createdby_real": createdby_real,
            "has_mxsopt": has_mxsopt,
            "rows": raw_rows,
            "new_rows": new_rows,
            "already_existing_count": already_existing_count,
        })

    # Summary table
    print("-" * 80)
    print(" INSPECTION SUMMARY:")
    print(f" Total Schemas Checked : {len(target_schemas)}")
    print(f" Valid Schemas Ready : {len(valid_schemas_data)}")
    print(f" Total Source Records : {total_source_records}")
    print(f" New Records to Insert : {total_new_records}")
    print(f" Already Existing Rows : {total_source_records - total_new_records}")
    print("-" * 80)

    # -------------------------------------------------------------------------
    # STEP 2: Write Output Preview Artifacts
    # -------------------------------------------------------------------------
    summary_file = os.path.join(base_out, "source_summary.csv")
    with open(summary_file, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["schema", "status", "source_rows", "new_rows", "already_exist", "target_rows", "system_rows", "audit_columns"])
        w.writeheader()
        w.writerows(schema_stats)

    preview_file = os.path.join(base_out, "preview.csv")
    with open(preview_file, "w", newline="", encoding="utf-8") as f:
        fieldnames = ["schema", "waterfall_id", "investor_account_id", "enrolled_date", "opted_out", "secondary_primary_bank_id", "is_active", "action"]
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(all_preview_rows)
    # -------------------------------------------------------------------------
    # STEP 3: Construct Single Consolidated Transaction SQL (load.sql)
    # -------------------------------------------------------------------------
    sql_statements = [
        "\\set ON_ERROR_STOP on",
        "BEGIN;",
        "SET LOCAL lock_timeout = '60s';",
        "",
        "-- ==========================================================================",
        "-- MULTI-SCHEMA WATERFALL_CUSTOMER TRANSACTIONAL LOAD SCRIPT",
        "-- ==========================================================================",
    ]

    for item in valid_schemas_data:
        sch = item["schema"]
        rs_tgt = item["rs_tgt"]
        rt_tgt = item["rt_tgt"]
        tcols = item["tcols"]
        audit_fields = item["audit_fields"]
        audit_set = ", ".join(f"{q(c)} = {e}" for c, e in _dm.update_audit(item["all_tgt_cols"]))      # an UPDATE also sets modifiedby / modifieddate
        createdby_real = item["createdby_real"]
        has_mxsopt = item.get("has_mxsopt", True)
        already_existing_count = item["already_existing_count"]
        src_row_count = len(item["rows"])
        new_rows = item["new_rows"]

        tgt_table = f"{q(rs_tgt)}.{q(rt_tgt)}"

        sql_statements.append(f"\n-- --- Schema: {sch} ({tgt_table}) ---")

        if not args.truncate and not args.replace and already_existing_count == src_row_count and src_row_count > 0:
            sql_statements.append(f"-- Composite key check: All {src_row_count} records already exist in target.")
            sql_statements.append(f"SELECT '{sch}' AS schema, 'no new records found for upsert' AS status, count(*) AS total_count FROM {tgt_table};")
            # Apply schema bss01104 update if applicable
            if sch.lower() == "bss01104":
                sql_statements.append(f"""
UPDATE {tgt_table} wc
SET secondary_primary_bank_id = 111, {audit_set}
FROM {args.waterfall_table} w
WHERE wc.waterfall_id = w.waterfall_id
  AND w.waterfall_code = 'SF0000111'
  AND (wc.secondary_primary_bank_id IS DISTINCT FROM 111);
""")
            continue

        sql_statements.append(f"LOCK TABLE {tgt_table} IN SHARE ROW EXCLUSIVE MODE;")
        sql_statements.append(_dm.ensure_audit_sql(f"{rs_tgt}.{rt_tgt}"))      # six audit columns + trigger, idempotent

        if args.truncate:
            sql_statements.append(f"TRUNCATE TABLE {tgt_table};")
        elif args.replace and "createdby_m" in item["all_tgt_cols"]:
            sql_statements.append(f"DELETE FROM {tgt_table} WHERE {q(createdby_real)} = {lit(_dm.TAG)};")

        w_col = q(tcols["waterfall_id"][0])
        ia_col = q(tcols["investor_account_id"][0])
        enr_col = q(tcols["enrolled_date"][0])
        opt_col = q(tcols["opted_out"][0])
        sec_col = q(tcols["secondary_primary_bank_id"][0])

        ins_cols = [w_col, ia_col, enr_col, opt_col, sec_col]
        ins_cols += [q(a[0]) for a in audit_fields]
        ins_cols_str = ", ".join(ins_cols)

        audit_exprs_str = ", " + ", ".join(a[2] for a in audit_fields) if audit_fields else ""

        if is_same_db:
            if sch.lower() == "bss01104":
                # Schema bss01104 user logic
                sql_statements.append(f"""
-- bss01104 MATCHING INSERT
INSERT INTO {tgt_table} ({ins_cols_str})
SELECT DISTINCT
    w.waterfall_id,
    ia.investoraccountid AS investor_account_id,
    CURRENT_DATE AS enrolled_date,
    TRUE AS opted_out,
    NULL::BIGINT AS secondary_primary_bank_id{audit_exprs_str}
FROM {args.waterfall_table} w
CROSS JOIN {sch}.{SRC_INVESTOR_TABLE} ia
WHERE w.waterfall_code = 'SF8888629'
  AND TRIM(ia.accountnumber) IN ('1581761', '1587633')
  AND NOT EXISTS (
      SELECT 1 FROM {tgt_table} t
      WHERE t.{w_col} = w.waterfall_id AND t.{ia_col} = ia.investoraccountid
  );

-- bss01104 UNMATCHING INSERT
INSERT INTO {tgt_table} ({ins_cols_str})
SELECT DISTINCT
    w.waterfall_id,
    ia.investoraccountid AS investor_account_id,
    CURRENT_DATE AS enrolled_date,
    FALSE AS opted_out,
    NULL::BIGINT AS secondary_primary_bank_id{audit_exprs_str}
FROM {args.waterfall_table} w
CROSS JOIN {sch}.{SRC_INVESTOR_TABLE} ia
WHERE w.waterfall_code = 'SF8888629'
AND TRIM(ia.accountnumber) NOT IN ('1581761', '1587633')
  AND NOT EXISTS (
      SELECT 1 FROM {tgt_table} t
      WHERE t.{w_col} = w.waterfall_id AND t.{ia_col} = ia.investoraccountid
  );

-- bss01104 UPDATE
UPDATE {tgt_table} wc
SET secondary_primary_bank_id = 111, {audit_set}
FROM {args.waterfall_table} w
WHERE wc.waterfall_id = w.waterfall_id
  AND w.waterfall_code = 'SF0000111'
  AND (wc.secondary_primary_bank_id IS DISTINCT FROM 111);
""")
            elif not has_mxsopt:
                # Fallback when stg_mxsopt_wrk_v is missing in source schema
                sql_statements.append(f"""
                -- FALLBACK UNMATCHING INSERT for {sch} ({SRC_MXSOPT_TABLE} missing -> all opted_out = FALSE)
                INSERT INTO {tgt_table} ({ins_cols_str})
                SELECT DISTINCT
                w.waterfall_id,
                ia.investoraccountid,
                CURRENT_DATE,
                FALSE,
                NULL::BIGINT AS secondary_primary_bank_id{audit_exprs_str}
                FROM {sch}.{SRC_INVESTOR_TABLE} ia
                CROSS JOIN (
                SELECT waterfall_id
                FROM {args.waterfall_table}
                WHERE waterfall_code = 'SF8888629'
                ) w
                WHERE NOT EXISTS (
                SELECT 1 FROM {tgt_table} t
                WHERE t.{w_col} = w.waterfall_id AND t.{ia_col} = ia.investoraccountid
                );
                """)
            else:
                # Standard schemas (bss01105, bss01108, bss01110, bss01112, bss01115, bss01116)
                sql_statements.append(f"""
-- MATCHING INSERT for {sch}
INSERT INTO {tgt_table} ({ins_cols_str})
SELECT DISTINCT
    w.waterfall_id,
    ia.investoraccountid,
    CURRENT_DATE,
    TRUE,
    NULL::BIGINT AS secondary_primary_bank_id{audit_exprs_str}
FROM {sch}.{SRC_MXSOPT_TABLE} s
INNER JOIN {args.waterfall_table} w
    ON TRIM(w.waterfall_code) = TRIM(s.original_brk_cusip)
INNER JOIN {sch}.{SRC_INVESTOR_TABLE} ia
    ON TRIM(ia.accountnumber) = TRIM(s.broker_account)
WHERE NOT EXISTS (
    SELECT 1 FROM {tgt_table} t
    WHERE t.{w_col} = w.waterfall_id AND t.{ia_col} = ia.investoraccountid
);

-- UNMATCHING INSERT for {sch}
INSERT INTO {tgt_table} ({ins_cols_str})
SELECT DISTINCT
    w.waterfall_id,
    ia.investoraccountid,
    CURRENT_DATE,
    FALSE,
    NULL::BIGINT AS secondary_primary_bank_id{audit_exprs_str}
FROM {sch}.{SRC_INVESTOR_TABLE} ia
CROSS JOIN (
    SELECT waterfall_id
    FROM {args.waterfall_table}
    WHERE waterfall_code = 'SF8888629'
) w
LEFT JOIN {sch}.{SRC_MXSOPT_TABLE} s
    ON TRIM(ia.accountnumber) = TRIM(s.broker_account)
WHERE s.broker_account IS NULL
  AND NOT EXISTS (
      SELECT 1 FROM {tgt_table} t
      WHERE t.{w_col} = w.waterfall_id AND t.{ia_col} = ia.investoraccountid
  );
""")
        else:
            # Cross-db staging file approach
            rows_to_stage = new_rows if (not args.replace and not args.truncate) else item["rows"]
            stage_file = os.path.join(base_out, f"stage_{sch}.csv")
            with open(stage_file, "w", newline="", encoding="utf-8") as sf:
                w = csv.writer(sf)
                w.writerows(rows_to_stage)

            stage_path_sql = stage_file.replace("\\", "/")
            temp_tbl = f"wc_stage_{sch.replace('.', '_')}"

            sql_statements.append(f"CREATE TEMP TABLE {temp_tbl} (")
            sql_statements.append(" waterfall_id bigint, investor_account_id bigint, enrolled_date date, opted_out boolean, secondary_primary_bank_id bigint")
            sql_statements.append(") ON COMMIT DROP;")
            sql_statements.append(f"\\copy {temp_tbl} FROM '{stage_path_sql}' WITH (FORMAT csv)")

            sql_statements.append(f"""
INSERT INTO {tgt_table} ({ins_cols_str})
SELECT DISTINCT
    s.waterfall_id, s.investor_account_id, s.enrolled_date, s.opted_out, s.secondary_primary_bank_id{audit_exprs_str}
FROM {temp_tbl} s
WHERE NOT EXISTS (
    SELECT 1 FROM {tgt_table} t
    WHERE t.{w_col} = s.waterfall_id AND t.{ia_col} = s.investor_account_id
);
""")
            if sch.lower() == "bss01104":
                sql_statements.append(f"""
UPDATE {tgt_table} wc
SET secondary_primary_bank_id = 111, {audit_set}
FROM {args.waterfall_table} w
WHERE wc.waterfall_id = w.waterfall_id
  AND w.waterfall_code = 'SF0000111'
  AND (wc.secondary_primary_bank_id IS DISTINCT FROM 111);
""")

        sql_statements.append(f"SELECT '{sch}' AS schema, 'upserted ({len(new_rows)} new)' AS status, count(*) AS total_count FROM {tgt_table};")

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
        print(f" Schema: {item['schema']:<10} | WF_ID: {item['waterfall_id']:<6} | InvestorAcct: {item['investor_account_id']:<10} | OptedOut: {item['opted_out']:<5} | Action: {item['action']}")

    # -------------------------------------------------------------------------
    # STEP 4: Execution / Dry-Run
    # -------------------------------------------------------------------------
    print("-" * 80)
    if not args.execute:
        RESULT.update(inserted=0, source_rows=total_source_records, would_insert=total_new_records, schemas=len(valid_schemas_data), dry_run=True)
        print("[!] DRY RUN COMPLETED SUCCESSFULLY: No database mutations were made.")
        print(f" Review {summary_file} and {preview_file}.")
        print(" To execute the inserts across all schemas in a single transaction, rerun with: --execute")
        return

    if not valid_schemas_data or total_source_records == 0:
        print("[-] EXECUTION HALTED: No valid schemas or source rows found in source database.")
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
        print(f" Done: Successfully migrated {total_new_records} new records across {len(valid_schemas_data)} schemas!")
    else:
        print(f" Done: All records already exist in target across {len(valid_schemas_data)} schemas (no new records found for upsert).")

    # ---------------- Step 5: Automatic In-Line Post-Load Comparison
    run_post_load_comparison(dst_db, valid_schemas_data, args.host, args.port, args.user, args.password, base_out)


if __name__ == "__main__":
    main()
    print(_dm.result_line(dict(RESULT, model=SWEEP_MODEL["name"])))
