#!/usr/bin/env python3
r"""DM03_waterfall.py - Data model 3: Waterfall Multi-Schema Migration Script:
Target table:
    bcs.waterfall (created by an FE file; another table via --target-table)
Source table per schema:
    <schema>.stg_product_info_rec_type4_v s
Broker table:
    bcs.broker

Performs insertion across all specified schemas in a single run:
    bss01104, bss01105, bss01108, bss01110, bss01112, bss01115, bss01116

Business Logic / Spec:
    1. Filter CUSIPs: 'SF8888629', 'SF0000111', 'FT8888629', 'FT8888108', 'FT8888110', 'FT8888115', 'FT8888116'
    2. Broker ID mapped via CASE expression from bcs.broker by brokername:
       - 'SF8888629', 'SF0000111' -> 'UMB Corporate Trust'
       - 'FT8888629'               -> 'Empower'
       - 'FT8888108'               -> 'Edelman'
       - 'FT8888110'               -> 'Brex'
       - 'FT8888115'               -> 'LPL'
       - 'FT8888116'               -> 'Access Alternative Investments'
    3. Additional fields:
       - product_id:          2
       - description:         s.prgbnk_processor_no1
       - static_waterfall:    CASE WHEN s.prdct_overall_priority_ind = 'Y' THEN 'N'
                                   WHEN s.prdct_overall_priority_ind = 'N' THEN 'Y' ELSE NULL END
       - withdrawal_logic:    'FILO'
       - is_active:           'TRUE'
       - secondary_broker_id: NULL::INTEGER
    4. Post-insert update:
       UPDATE bcs.waterfall SET secondary_broker_id = 111 WHERE waterfall_code IN ('SF0000111', 'SF8888629');

Composite Key & Idempotent Upsert:
    - Unique composite key: (waterfall_code, broker_id)
    - Checks for existing keys before insertion:
      * If all rows already exist: prints "no new records found for upsert" and moves to next schema.
      * If new rows exist: inserts only new rows using idempotent WHERE NOT EXISTS.
    - Prevents duplicate key errors.

Post-load comparison:
    Automatically compares (waterfall_code, broker_id) natural keys against source staging,
    bypassing surrogate auto-generated IDs, generating comparereport_waterfall_<datetime>.csv for Excel verification.

DRY RUN unless --execute.

Connection: the libpq environment (PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE) - source and target are the SILVER database;
    --host, --port, --user, --password, --src-db, --tgt-db (or --db) override it by hand.

Commands:
    python DM03_waterfall.py                     # Dry run (all 7 schemas preview)
    python DM03_waterfall.py --execute           # Execute inserts across all schemas in one run
    python DM03_waterfall.py --execute --replace # Delete this model's earlier rows (createdby_m = fe_migration) before insert
    python DM03_waterfall.py --execute --truncate
"""

SWEEP_MODEL = {
    "name": "dm03_waterfall",
    "inputs": ["bss01104.stg_product_info_rec_type4_v", "bss01105.stg_product_info_rec_type4_v", "bss01108.stg_product_info_rec_type4_v",
               "bss01110.stg_product_info_rec_type4_v", "bss01112.stg_product_info_rec_type4_v", "bss01115.stg_product_info_rec_type4_v",
               "bss01116.stg_product_info_rec_type4_v", "bcs.broker"],
    "outputs": ["bcs.waterfall"],
    "depends_on": ["dm02_bank"],
    "delta_strategy": "insert_missing",
    "update_key": ["waterfall_code", "broker_id"],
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
DEFAULT_TARGET_TABLE = "bcs.waterfall"
DEFAULT_BROKER_TABLE = "bcs.broker"

# Default 7 schemas from waterfall_model.txt
DEFAULT_SCHEMAS = [
    "bss01104",
    "bss01105",
    "bss01108",
    "bss01110",
    "bss01112",
    "bss01115",
    "bss01116",
]

DEFAULT_CUSIPS = [
    "SF8888629",
    "SF0000111",
    "FT8888629",
    "FT8888108",
    "FT8888110",
    "FT8888115",
    "FT8888116",
]

SRC_TABLE = "stg_product_info_rec_type4_v"
BUSINESS_COLS = ["waterfall_code", "broker_id", "product_id", "description", "static_waterfall", "withdrawal_logic", "is_active", "secondary_broker_id"]

COLUMN_ALIASES = {
    "waterfall_code": ["waterfall_code", "waterfallcode", "code"],
    "broker_id": ["broker_id", "brokerid"],
    "product_id": ["product_id", "productid"],
    "description": ["description", "descr"],
    "static_waterfall": ["static_waterfall", "staticwaterfall"],
    "withdrawal_logic": ["withdrawal_logic", "withdrawallogic"],
    "is_active": ["is_active", "isactive", "active"],
    "secondary_broker_id": ["secondary_broker_id", "secondarybrokerid"],
}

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


def norm_key(c, b):
    """Normalize composite key (waterfall_code, broker_id) for comparison."""
    if c is None or b is None:
        return ("", "")
    c_s = str(c).strip()
    b_s = str(b).strip()
    if b_s.replace(".", "", 1).isdigit():
        try:
            b_s = str(int(float(b_s)))
        except Exception:
            pass
    return (c_s, b_s)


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


def build_broker_case_expr(broker_tbl):
    """Returns the exact CASE expression mapping CUSIPs to brokerid from bcs.broker."""
    return f"""CASE
        WHEN s.prdct_cusip IN ('SF8888629','SF0000111') THEN
            (SELECT brokerid FROM {broker_tbl} WHERE brokername = 'UMB Corporate Trust')
        WHEN s.prdct_cusip = 'FT8888629' THEN
            (SELECT brokerid FROM {broker_tbl} WHERE brokername = 'Empower')
        WHEN s.prdct_cusip = 'FT8888108' THEN
            (SELECT brokerid FROM {broker_tbl} WHERE brokername = 'Edelman')
        WHEN s.prdct_cusip = 'FT8888110' THEN
            (SELECT brokerid FROM {broker_tbl} WHERE brokername = 'Brex')
        WHEN s.prdct_cusip = 'FT8888115' THEN
            (SELECT brokerid FROM {broker_tbl} WHERE brokername = 'LPL')
        WHEN s.prdct_cusip = 'FT8888116' THEN
            (SELECT brokerid FROM {broker_tbl} WHERE brokername = 'Access Alternative Investments')
    END"""
def run_post_load_comparison(dst_db, tgt_table, valid_schemas_data, cusips, host, port, user, password, out_dir):
    """Executes natural composite key comparison (waterfall_code, broker_id) against target, writing an Excel CSV report."""
    print("\n" + "=" * 80)
    print(" [?] AUTOMATIC POST-LOAD VERIFICATION & COMPARISON REPORT")
    print("=" * 80)
    print(f" Target Table:       {tgt_table}")
    print(" 2 Composite Fields: waterfall_code & broker_id (surrogate waterfall_id bypassed)")

    dt_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    report_filename = f"comparereport_waterfall_{dt_str}.csv"
    report_csv = os.path.join(out_dir, report_filename)
    report_rows = []
    total_src_keys = 0
    total_tgt_keys = 0
    total_matched = 0
    total_missing = 0
    total_extra = 0

    cusips_in = ",".join(lit(c) for c in cusips)
    tgt_sql = f"""
    SELECT DISTINCT
        TRIM(waterfall_code::text),
        TRIM(broker_id::text)
    FROM {tgt_table}
    WHERE waterfall_code IN ({cusips_in})
      AND broker_id IS NOT NULL;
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
    for wf_code, b_id in all_keys:
        in_src = "YES" if (wf_code, b_id) in all_src_keys else "NO"
        in_tgt = "YES" if (wf_code, b_id) in tgt_keys else "NO"
        stat = "MATCH (100%)" if in_src == "YES" and in_tgt == "YES" else ("MISSING_IN_TARGET" if in_src == "YES" else "EXTRA_IN_TARGET")
        report_rows.append([wf_code, b_id, in_src, in_tgt, stat])

    with open(report_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Waterfall_Code", "Broker_ID", "Source_Present", "Target_Present", "Match_Status"])
        w.writerows(report_rows)

    try:
        import shutil
        shutil.copyfile(report_csv, os.path.join(out_dir, "comparison_report.csv"))
    except Exception:
        pass

    print(f" Total Source Records : {total_src_keys}")
    print(f" Total Target Records : {total_tgt_keys}")
    print(f" Matched Key Pairs    : {total_matched} / {total_src_keys}")

    if total_missing == 0 and total_src_keys > 0:
        print("\n [OK] VERIFICATION RESULT: 100% MATCH! All waterfall records successfully verified in target.")
    else:
        print(f"\n [!] VERIFICATION NOTICE: {total_missing} missing, {total_extra} extra.")

    print(f" [REPORT] Excel Comparison Report generated: {os.path.abspath(report_csv)}")
    print("=" * 80 + "\n")


def main():
    _dm.init_session()          # model session: sweep.loader = fe_migration
    parser = argparse.ArgumentParser(
        description="Multi-schema Waterfall migration script with dry-run, idempotent upsert, and pipeline automation support."
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Postgres host (default: {DEFAULT_HOST})")
    parser.add_argument("--port", default=DEFAULT_PORT, type=int, help=f"Postgres port (default: {DEFAULT_PORT})")
    parser.add_argument("--user", default=DEFAULT_USER, help=f"Postgres user (default: {DEFAULT_USER})")
    parser.add_argument("--password", default=DEFAULT_PASS, help="Postgres password (default: empty or from env)")
    parser.add_argument("--src-db", default=DEFAULT_SRC_DB, help=f"Source database (default: {DEFAULT_SRC_DB})")
    parser.add_argument("--tgt-db", "--dst-db", "--target-db", dest="tgt_db", default=DEFAULT_TGT_DB, help=f"Target database (default: {DEFAULT_TGT_DB})")
    parser.add_argument("--db", default=None, help="Fallback database for both source & target if specified")
    parser.add_argument("--schemas", default=",".join(DEFAULT_SCHEMAS),
                        help="Comma-separated schemas (default: 7 schemas)")
    parser.add_argument("--target-table", default=DEFAULT_TARGET_TABLE,
                        help=f"Target table name (default: {DEFAULT_TARGET_TABLE})")
    parser.add_argument("--broker-table", default=DEFAULT_BROKER_TABLE,
                        help=f"Broker table name (default: {DEFAULT_BROKER_TABLE})")
    parser.add_argument("--replace", action="store_true", help="Delete this model's earlier rows (createdby_m = fe_migration) before inserting (by hand only)")
    parser.add_argument("--truncate", action="store_true", help="Truncate target table before inserting")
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
    base_out = args.out_dir or os.environ.get("SWEEP_MODEL_WORKDIR") or os.path.join(HERE, "work", "dm03_waterfall", "manual")
    os.makedirs(base_out, exist_ok=True)

    target_schemas = [s.strip() for s in args.schemas.split(",") if s.strip()]

    print("=" * 80)
    print(" WATERFALL MULTI-SCHEMA ETL PIPELINE")
    print("=" * 80)
    print(f" Connecting to Postgres at {args.host}:{args.port} (User: {args.user})")
    print(f" Source DB      : {src_db}")
    print(f" Target DB      : {dst_db}")
    print(f" Target Table   : {args.target_table}")
    print(f" Broker Table   : {args.broker_table}")
    print(f" Schemas ({len(target_schemas):<2})   : {', '.join(target_schemas)}")
    print(f" Execution Mode : {'EXECUTE' if args.execute else 'DRY RUN (Preview Only)'}")
    print(f" Upsert Mode    : {'TRUNCATE' if args.truncate else ('DELETE OWN ROWS' if args.replace else 'IDEMPOTENT UPSERT (Composite Key waterfall_code + broker_id)')}")
    print(f" Artifacts Dir  : {os.path.abspath(base_out)}")
    print("-" * 80)

    # Resolve target table
    tgt_parts = args.target_table.split(".", 1) if "." in args.target_table else ("bcs", args.target_table)
    rs_tgt, rt_tgt, all_tgt_cols = find_cols(dst_db, tgt_parts[0], tgt_parts[1], args.host, args.port, args.user, args.password)
    if rs_tgt is None:
        sys.exit(f"Target table {args.target_table} not found in {dst_db} (it is created by an FE file)")

    tgt_full_name = f"{q(rs_tgt)}.{q(rt_tgt)}"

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

    used_cols = {v[0].lower() for v in tcols.values()}
    audit_fields = [f for f in _dm.insert_audit(all_tgt_cols) if f[0].lower() not in used_cols]   # the six canonical audit columns (+ legacy variants)
    createdby_real = "createdby_m"      # own rows of the model family: createdby_m = 'fe_migration'

    # Query existing target rows and composite keys
    code_tgt_col = q(tcols["waterfall_code"][0])
    b_tgt_col = q(tcols["broker_id"][0])
    existing_keys_query = f"""
    SELECT DISTINCT
        COALESCE(TRIM({code_tgt_col}::text), ''),
        COALESCE(TRIM({b_tgt_col}::text), '')
    FROM {tgt_full_name}
    WHERE {code_tgt_col} IS NOT NULL AND {b_tgt_col} IS NOT NULL;
    """
    existing_tgt_rows = run_psql(dst_db, existing_keys_query, args.host, args.port, args.user, args.password, readonly=True)
    existing_keys_set = {norm_key(r[0], r[1]) for r in existing_tgt_rows if len(r) >= 2}

    # -------------------------------------------------------------------------
    # STEP 1: Schema-by-Schema Extraction
    # -------------------------------------------------------------------------
    schema_stats = []
    all_preview_rows = []
    valid_schemas_data = []
    total_source_records = 0
    total_new_records = 0
    cusips_in_sql = ",".join(lit(c) for c in DEFAULT_CUSIPS)

    is_same_db = (src_db == dst_db)
    broker_case = build_broker_case_expr(args.broker_table)

    for sch in target_schemas:
        rs_src, rt_src, _ = find_cols(src_db, sch, SRC_TABLE, args.host, args.port, args.user, args.password)
        if rs_src is None:
            print(f" [!] {sch}: source table {SRC_TABLE} NOT FOUND in {src_db} - SKIPPED")
            schema_stats.append({"schema": sch, "status": "SRC_NOT_FOUND", "source_rows": 0, "new_rows": 0, "already_exist": 0})
            continue

        src_extract_sql = f"""
        SELECT DISTINCT
            s.prdct_cusip AS waterfall_code,
            {broker_case}::text AS broker_id,
            2 AS product_id,
            s.prgbnk_processor_no1 AS description,
            CASE
                WHEN s.prdct_overall_priority_ind = 'Y' THEN 'N'
                WHEN s.prdct_overall_priority_ind = 'N' THEN 'Y'
                ELSE NULL
            END AS static_waterfall,
            'FILO' AS withdrawal_logic,
            'TRUE' AS is_active,
            NULL::INTEGER AS secondary_broker_id
        FROM {sch}.{SRC_TABLE} s
        WHERE s.prdct_cusip IN ({cusips_in_sql})
        ORDER BY 1;
        """
        try:
            raw_rows = run_psql(src_db, src_extract_sql, args.host, args.port, args.user, args.password, readonly=True)
        except Exception as e:
            print(f" [!] {sch}: error extracting source records: {e} - SKIPPED")
            continue

        src_row_count = len(raw_rows)
        total_source_records += src_row_count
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

        new_row_keys = {norm_key(r[0], r[1]) for r in new_rows}
        for r in raw_rows:
            is_new = norm_key(r[0], r[1]) in new_row_keys
            all_preview_rows.append({
                "schema": sch,
                "waterfall_code": r[0],
                "broker_id": r[1],
                "product_id": r[2],
                "description": r[3],
                "static_waterfall": r[4],
                "withdrawal_logic": r[5],
                "is_active": r[6],
                "secondary_broker_id": r[7] or "",
                "action": "INSERT" if (is_new or args.replace or args.truncate) else "SKIP (Already Exists)",
            })

        valid_schemas_data.append({
            "schema": sch,
            "rows": raw_rows,
            "new_rows": new_rows,
            "already_existing_count": already_existing_count,
        })

    print("-" * 80)
    print(" INSPECTION SUMMARY:")
    print(f"    Total Schemas Checked  : {len(target_schemas)}")
    print(f"    Valid Schemas Ready    : {len(valid_schemas_data)}")
    print(f"    Total Source Records   : {total_source_records}")
    print(f"    New Records to Insert  : {total_new_records}")
    print(f"    Already Existing Rows  : {total_source_records - total_new_records}")
    print("-" * 80)

    # -------------------------------------------------------------------------
    # STEP 2: Write Output Preview Artifacts
    # -------------------------------------------------------------------------
    summary_file = os.path.join(base_out, "source_summary.csv")
    with open(summary_file, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["schema", "status", "source_rows", "new_rows", "already_exist"])
        w.writeheader()
        w.writerows(schema_stats)

    preview_file = os.path.join(base_out, "preview.csv")
    with open(preview_file, "w", newline="", encoding="utf-8") as f:
        fieldnames = ["schema", "waterfall_code", "broker_id", "product_id", "description", "static_waterfall", "withdrawal_logic", "is_active", "secondary_broker_id", "action"]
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
        "-- MULTI-SCHEMA BCS.WATERFALL TRANSACTIONAL LOAD SCRIPT",
        "-- ==========================================================================",
        f"LOCK TABLE {tgt_full_name} IN SHARE ROW EXCLUSIVE MODE;",
        _dm.ensure_audit_sql(f"{rs_tgt}.{rt_tgt}"),      # six audit columns + trigger, idempotent
    ]

    if args.truncate:
        sql_statements.append(f"TRUNCATE TABLE {tgt_full_name};")
    elif args.replace and "createdby_m" in all_tgt_cols:
        sql_statements.append(f"DELETE FROM {tgt_full_name} WHERE {q(createdby_real)} = {lit(_dm.TAG)};")

    w_col = q(tcols["waterfall_code"][0])
    b_col = q(tcols["broker_id"][0])
    p_col = q(tcols["product_id"][0])
    d_col = q(tcols["description"][0])
    s_col = q(tcols["static_waterfall"][0])
    wl_col = q(tcols["withdrawal_logic"][0])
    a_col = q(tcols["is_active"][0])
    sec_col = q(tcols["secondary_broker_id"][0])

    ins_cols = [w_col, b_col, p_col, d_col, s_col, wl_col, a_col, sec_col]
    ins_cols += [q(a[0]) for a in audit_fields]
    ins_cols_str = ", ".join(ins_cols)

    audit_exprs_str = ", " + ", ".join(a[2] for a in audit_fields) if audit_fields else ""

    for item in valid_schemas_data:
        sch = item["schema"]
        already_existing_count = item["already_existing_count"]
        src_row_count = len(item["rows"])
        new_rows = item["new_rows"]

        sql_statements.append(f"\n-- --- Schema: {sch} ---")

        if not args.truncate and not args.replace and already_existing_count == src_row_count and src_row_count > 0:
            sql_statements.append(f"-- Composite key check: All {src_row_count} records already exist in target.")
            sql_statements.append(f"SELECT '{sch}' AS schema, 'no new records found for upsert' AS status, count(*) AS total_count FROM {tgt_full_name};")
            continue

        if is_same_db:
            sql_statements.append(f"""
INSERT INTO {tgt_full_name} ({ins_cols_str})
SELECT
    s.prdct_cusip AS waterfall_code,
    {broker_case} AS broker_id,
    2 AS product_id,
    s.prgbnk_processor_no1 AS description,
    CASE
        WHEN s.prdct_overall_priority_ind = 'Y' THEN 'N'
        WHEN s.prdct_overall_priority_ind = 'N' THEN 'Y'
        ELSE NULL
    END AS static_waterfall,
    'FILO' AS withdrawal_logic,
    'TRUE' AS is_active,
    NULL::INTEGER AS secondary_broker_id{audit_exprs_str}
FROM {sch}.stg_product_info_rec_type4_v s
WHERE s.prdct_cusip IN ({cusips_in_sql})
  AND NOT EXISTS (
      SELECT 1 FROM {tgt_full_name} t
      WHERE t.{w_col} = s.prdct_cusip AND t.{b_col} = {broker_case}
  );
""")
        else:
            rows_to_stage = new_rows if (not args.replace and not args.truncate) else item["rows"]
            stage_file = os.path.join(base_out, f"stage_{sch}.csv")
            with open(stage_file, "w", newline="", encoding="utf-8") as sf:
                w = csv.writer(sf)
                w.writerows(rows_to_stage)

            stage_path_sql = stage_file.replace("\\", "/")
            temp_tbl = f"wf_stage_{sch.replace('.', '_')}"

            sql_statements.append(f"CREATE TEMP TABLE {temp_tbl} (")
            sql_statements.append("    waterfall_code text, broker_id numeric, product_id int, description text, static_waterfall text, withdrawal_logic text, is_active boolean, secondary_broker_id int")
            sql_statements.append(") ON COMMIT DROP;")
            sql_statements.append(f"\\copy {temp_tbl} FROM '{stage_path_sql}' WITH (FORMAT csv)")

            sql_statements.append(f"""
INSERT INTO {tgt_full_name} ({ins_cols_str})
SELECT
    s.waterfall_code, s.broker_id, s.product_id, s.description, s.static_waterfall, s.withdrawal_logic, s.is_active, s.secondary_broker_id{audit_exprs_str}
FROM {temp_tbl} s
WHERE NOT EXISTS (
    SELECT 1 FROM {tgt_full_name} t
    WHERE t.{w_col} = s.waterfall_code AND t.{b_col} = s.broker_id
);
""")

        sql_statements.append(f"SELECT '{sch}' AS schema, 'upserted ({len(new_rows)} new)' AS status, count(*) AS total_count FROM {tgt_full_name};")

    # Post-insert Update rule from user specification (an UPDATE also sets modifiedby / modifieddate)
    audit_set = ", ".join(f"{q(c)} = {e}" for c, e in _dm.update_audit(all_tgt_cols))
    sql_statements.append(f"""
-- Post-Insert Update from user specification:
UPDATE {tgt_full_name}
SET secondary_broker_id = 111, {audit_set}
WHERE waterfall_code IN ('SF0000111', 'SF8888629')
  AND (secondary_broker_id IS DISTINCT FROM 111);
""")

    sql_statements.append("\nCOMMIT;")

    sql_file = os.path.join(base_out, "load.sql")
    with open(sql_file, "w", encoding="utf-8") as f:
        f.write("\n".join(sql_statements) + "\n")

    print(f"[*] Generated single multi-schema SQL transaction script: {sql_file}")
    print("[*] Artifacts generated:")
    print(f"    - Summary CSV : {summary_file}")
    print(f"    - Preview CSV : {preview_file}")
    print(f"    - Load SQL    : {sql_file}")

    print("-" * 80)
    print(" SAMPLE PREVIEW OF RECORDS (First 5):")
    for item in all_preview_rows[:5]:
        print(f"   Schema: {item['schema']:<10} | Code: {item['waterfall_code']:<10} | Broker: {item['broker_id']:<6} | Logic: {item['withdrawal_logic']:<5} | Action: {item['action']}")

    # -------------------------------------------------------------------------
    # STEP 4: Execution / Dry-Run
    # -------------------------------------------------------------------------
    print("-" * 80)
    if not args.execute:
        RESULT.update(inserted=0, source_rows=total_source_records, would_insert=total_new_records, schemas=len(valid_schemas_data), dry_run=True)
        print("[!] DRY RUN COMPLETED SUCCESSFULLY: No database mutations were made.")
        print(f"    Review {summary_file} and {preview_file}.")
        print("    To execute the inserts across all schemas in a single transaction, rerun with: --execute")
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
        print(f"    Error details: {err_msg}")
        sys.exit(1)

    RESULT.update(inserted=total_new_records, source_rows=total_source_records, schemas=len(valid_schemas_data), dry_run=False)
    print("[+] TRANSACTION COMMITTED SUCCESSFULLY!")
    print(run_result.stdout.strip())
    print(f"    Log written to: {log_file}")
    if total_new_records > 0:
        print(f"    Done: Successfully migrated {total_new_records} new records across {len(valid_schemas_data)} schemas!")
    else:
        print(f"    Done: All records already exist in target across {len(valid_schemas_data)} schemas (no new records found for upsert).")

    # ---------------- Step 5: Automatic In-Line Post-Load Comparison
    run_post_load_comparison(dst_db, tgt_full_name, valid_schemas_data, DEFAULT_CUSIPS, args.host, args.port, args.user, args.password, base_out)


if __name__ == "__main__":
    main()
    print(_dm.result_line(dict(RESULT, model=SWEEP_MODEL["name"])))
