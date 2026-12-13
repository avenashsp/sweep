#!/usr/bin/env python3
r"""DM01_cusip.py - Unified CUSIP Parent + CUSIP_AMOUNT_RANGE Child Multi-Schema ETL & Upsert Script:

Execution Order (Atomic Transaction per Run):
    - Phase A (Parent: <schema>.cusip):
        * Checks if begin_balance, end_balance, mmda_percentage exist on parent; adds any
          missing ones as JSONB (does NOT add reclass_exclude, aba_routing_number, or seqid).
        * Populates begin_balance, end_balance, mmda_percentage in keyset chunks:
            - Matched rows   -> JSONB arrays from staging (stg_mxstbl_rec or stg_program_table_bank_rec_v)
            - Unmatched rows -> 5-element default JSONB arrays ([0.00..], [9999999999999.99..], [0..])
    - Phase B (Child: <schema>.cusip_amount_range):
        * Unpivots bank1..10 & unnests tier slots 1..5 directly in SQL via LATERAL UNNEST.
        * Deduplicates staging rows cleanly on (match_key, begin_balance) -> NO duplicates.
        * Matched cusips receive staging bands; unmatched cusips receive 1 distinct default row:
          (0.00, 9999999999999.99, 0).
        * Full-Row Upsert using 2 Composite Fields (seqid, begin_balance):
            1. UPDATE existing (seqid, begin_balance) rows ONLY when end_balance or mmda_percentage
               differs (IS DISTINCT FROM).
            2. INSERT missing (seqid, begin_balance) rows via WHERE NOT EXISTS.
        * Enforces child constraints (uq_car_seqid_begin, ck_car_amounts, ck_car_band,
          ck_car_percent, fk_cusip_amount_range -> <schema>.cusip(seqid)).
    - Phase C (Parent Cleanup):
        * Drops begin_balance, end_balance, and mmda_percentage from <schema>.cusip.

DRY RUN unless --execute.

Connection: the libpq environment (PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE) - source and target are the SILVER database;
    --host, --port, --user, --password, --src-db, --tgt-db (or --db) override it by hand.

Commands:
    python DM01_cusip.py                              # Dry run preview
    python DM01_cusip.py --execute                    # Execute Phase A -> Phase B -> Phase C in 1 transaction
    python DM01_cusip.py --batch-size 25000 --execute # Custom chunk size for large tables
    python DM01_cusip.py --execute --replace          # Delete this model's earlier child rows (createdby_m = fe_migration) first
"""

# <schema>.cusip is a LOADED table (bronze -> silver): the model adds three JSONB columns to it (Phase A), reads them (Phase B) and drops
# them again (Phase C), so the table is an input, not an output. The only output is <schema>.cusip_amount_range.
# bss01001 reads bcs.stg_mxstbl_rec_v, the other schemas their own stg_program_table_bank_rec_v.
SWEEP_MODEL = {
    "name": "dm01_cusip",
    "inputs": ['bcs.stg_mxstbl_rec_v', 'bss01001.cusip', 'bss01104.cusip', 'bss01105.cusip', 'bss01108.cusip', 'bss01110.cusip', 'bss01112.cusip', 'bss01115.cusip', 'bss01116.cusip', 'bss01104.stg_program_table_bank_rec_v', 'bss01105.stg_program_table_bank_rec_v', 'bss01108.stg_program_table_bank_rec_v', 'bss01110.stg_program_table_bank_rec_v', 'bss01112.stg_program_table_bank_rec_v', 'bss01115.stg_program_table_bank_rec_v', 'bss01116.stg_program_table_bank_rec_v'],
    "outputs": ['bss01001.cusip_amount_range', 'bss01104.cusip_amount_range', 'bss01105.cusip_amount_range', 'bss01108.cusip_amount_range', 'bss01110.cusip_amount_range', 'bss01112.cusip_amount_range', 'bss01115.cusip_amount_range', 'bss01116.cusip_amount_range'],
    "depends_on": [],
    "delta_strategy": "insert_missing",
    "update_key": ["seqid", "begin_balance"],
    "timeout": 7200,
}

import argparse
import csv
import os
import shutil
import subprocess
import sys
from datetime import datetime

import _dm_support as _dm

DEFAULT_HOST = _dm.libpq_defaults()["host"]
DEFAULT_PORT = _dm.libpq_defaults()["port"]
DEFAULT_USER = _dm.libpq_defaults()["user"]
DEFAULT_PASS = _dm.libpq_defaults()["password"]   # empty: ~/.pgpass or peer / trust auth
DEFAULT_SRC_DB = _dm.libpq_defaults()["db"]        # source database ($PGDATABASE = silver)
DEFAULT_TGT_DB = _dm.libpq_defaults()["db"]        # target database ($PGDATABASE = silver)
DEFAULT_PARENT_TABLE = "cusip"
DEFAULT_CHILD_TABLE = "cusip_amount_range"
DEFAULT_BATCH_SIZE = 50000
DEFAULT_PREVIEW_LIMIT = 100

DEFAULT_SCHEMAS = [
    "bss01001",
    "bss01104",
"bss01105",
"bss01108",
"bss01110",
"bss01112",
"bss01115",
"bss01116",
]

MXSTBL_SCHEMAS = {"bss01001"}
MXSTBL_STG_SCHEMA = "bcs"
MXSTBL_STG_TABLE = "stg_mxstbl_rec_v"
PROGRAM_BANK_STG_TABLE = "stg_program_table_bank_rec_v"

TEMP_JSONB_COLS = ["begin_balance", "end_balance", "mmda_percentage"]

CHILD_BUSINESS_COLS = [
    "seqid",
    "begin_balance",
    "end_balance",
    "mmda_percentage",
]

CHILD_ALIASES = {
    "seqid": ["seqid", "seq_id"],
    "begin_balance": ["begin_balance", "beginbalance"],
    "end_balance": ["end_balance", "endbalance"],
    "mmda_percentage": ["mmda_percentage", "mmdapercentage"],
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


def get_schema_mode(schema):
    """Determine source staging routing mode for a given schema."""
    return "mxstbl" if schema.lower() in MXSTBL_SCHEMAS else "program_bank"


def run_psql(db, sql, host, port, user, password, readonly=False):
    """Run psql command with connection arguments and return parsed rows."""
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
        sys.exit(f"psql on {db} failed: " + (r.stderr or r.stdout).strip()[:800])
    return [ln.split(SEP) for ln in r.stdout.split("\n") if ln]


def run_psql_stdin(db, script_text, host, port, user, password):
    """Execute a multi-statement psql script (including \\copy) via stdin."""
    env = dict(os.environ, PGDATABASE=db)
    if password:
        env["PGPASSWORD"] = password
    cmd = ["psql", "-X", "-At", "-F", SEP, "-v", "ON_ERROR_STOP=1"]
    if host:
        cmd.extend(["-h", host])
    if port:
        cmd.extend(["-p", str(port)])
    if user:
        cmd.extend(["-U", user])
    proc = subprocess.run(cmd, input=script_text, capture_output=True, text=True, env=env)
    if proc.returncode != 0:
        sys.exit(f"psql on {db} failed: {(proc.stderr or proc.stdout).strip()[:800]}")
    return [ln.split(SEP) for ln in proc.stdout.split("\n") if ln and not ln.startswith("COPY ")]


def find_cols(db, schema, table, host, port, user, password):
    """Case-insensitive catalog lookup: returns (real_schema, real_table, {col_lower: (real_name, type, has_auto_gen)})"""
    rows = run_psql(
        db,
        "SELECT c.table_schema, c.table_name, c.column_name, "
        "format_type(a.atttypid, a.atttypmod), "
        "(CASE WHEN c.is_identity = 'YES' OR c.column_default IS NOT NULL THEN '1' ELSE '0' END) "
        "FROM information_schema.columns c "
        "JOIN pg_namespace n ON n.nspname = c.table_schema "
        "JOIN pg_class k ON k.relnamespace = n.oid AND k.relname = c.table_name "
        "JOIN pg_attribute a ON a.attrelid = k.oid AND a.attname = c.column_name "
        f"WHERE lower(c.table_schema) = {lit(schema.lower())} AND lower(c.table_name) = {lit(table.lower())} "
        "ORDER BY c.ordinal_position",
        host,
        port,
        user,
        password,
        readonly=True,
    )
    if not rows:
        return None, None, {}
    have = {r[2].lower(): (r[2], r[3], r[4] == "1") for r in rows}
    return rows[0][0], rows[0][1], have


def build_stg_ctes_sql(schema, stg_schema, stg_table):
    """Build read-only CTEs unpivoting bank1..10 & unnesting tier slots 1..5 directly."""
    mode = get_schema_mode(schema)
    stg_qname = f"{q(stg_schema)}.{q(stg_table)}"
    values_blocks = []

    if mode == "mxstbl":
        for i in range(1, 11):
            beg_arr = ", ".join(f"(s.bk{i}_beginning_bal_{j})::numeric" for j in range(1, 6))
            end_arr = ", ".join(f"(s.bk{i}_ending_bal_{j})::numeric" for j in range(1, 6))
            pct_arr = ", ".join(f"(s.bk{i}_personal_percent_{j})::numeric" for j in range(1, 6))
            values_blocks.append(
                f"        (s.bnk_{i}_cusip::text, NULLIF(TRIM(s.pgm_bnk_aba::text), '')::varchar(9), "
                f"ARRAY[{beg_arr}], ARRAY[{end_arr}], ARRAY[{pct_arr}])"
            )
        key_expr = "TRIM(x.raw_key)"
        key_filter = "x.raw_key IS NOT NULL\n      AND TRIM(x.raw_key) <> ''"
        aba_col_sel = "x.pgm_aba"
        aba_bank_sel = "MAX(pgm_aba) AS pgm_aba"
    else:
        for i in range(1, 11):
            beg_arr = ", ".join(f"(s.bank{i}_beg_bal_{j})::numeric" for j in range(1, 6))
            end_arr = ", ".join(f"(s.bank{i}_ending_bal_{j})::numeric" for j in range(1, 6))
            pct_arr = ", ".join(f"(s.bank{i}_personal_pct_{j})::numeric" for j in range(1, 6))
            values_blocks.append(
                f"        (s.bank{i}_fund::text, NULL::varchar(9), "
                f"ARRAY[{beg_arr}], ARRAY[{end_arr}], ARRAY[{pct_arr}])"
            )
        key_expr = "NULLIF(TRIM(x.raw_key), '')::numeric"
        key_filter = "x.raw_key IS NOT NULL\n      AND NULLIF(TRIM(x.raw_key), '') IS NOT NULL"
        aba_col_sel = "x.pgm_aba"
        aba_bank_sel = "NULL::varchar(9) AS pgm_aba"

    values_sql = ",\n".join(values_blocks)
    return f"""stg_raw AS (
    SELECT
        {key_expr} AS match_key,
        {aba_col_sel} AS pgm_aba,
        x.beg_arr,
        x.end_arr,
        x.pct_arr
    FROM {stg_qname} s
    CROSS JOIN LATERAL (
        VALUES
{values_sql}
    ) AS x(raw_key, pgm_aba, beg_arr, end_arr, pct_arr)
    WHERE {key_filter}
),
stg_banks AS (
    SELECT
        match_key,
        {aba_bank_sel}
    FROM stg_raw
    GROUP BY match_key
),
stg_tiers AS (
    SELECT DISTINCT ON (sr.match_key, begin_balance)
        sr.match_key,
        u.beg_raw::numeric(15,2) AS begin_balance,
        u.end_raw::numeric(15,2) AS end_balance,
        u.pct_raw::numeric(3,0) AS mmda_percentage
    FROM stg_raw sr
    CROSS JOIN LATERAL UNNEST(sr.beg_arr, sr.end_arr, sr.pct_arr) WITH ORDINALITY AS u(beg_raw, end_raw, pct_raw, ord)
    WHERE u.beg_raw IS NOT NULL
    ORDER BY
        sr.match_key,
        begin_balance,
        CASE WHEN COALESCE(u.end_raw, 0) > 0 THEN 0 ELSE 1 END,
        u.ord
)"""
def build_parent_delta_cte(
    schema,
    parent_qname,
    cusipid_col,
    match_col,
    has_beg,
    has_end,
    has_pct,
    stg_raw_ref="stg_raw",
    stg_banks_ref="stg_banks",
    range_clause="",
):
    """Build CTE comparing expected 3 JSONB columns vs current values on <schema>.cusip."""
    mode = get_schema_mode(schema)

    cur_beg = f"c.{q('begin_balance')}::jsonb" if has_beg else "NULL::jsonb"
    cur_end = f"c.{q('end_balance')}::jsonb" if has_end else "NULL::jsonb"
    cur_pct = f"c.{q('mmda_percentage')}::jsonb" if has_pct else "NULL::jsonb"
    where_range = f"WHERE {range_clause}" if range_clause else ""

    if mode == "mxstbl":
        join_raw = f"TRIM(c.{q(match_col)}::text) = sr.match_key"
        join_bnk = f"TRIM(c.{q(match_col)}::text) = sb.match_key"
    else:
        join_raw = f"c.{q(match_col)} = sr.match_key"
        join_bnk = f"c.{q(match_col)} = sb.match_key"

    return f"""stg_json_dedup AS (
    SELECT DISTINCT ON (match_key)
        match_key,
        to_jsonb(beg_arr) AS exp_beg,
        to_jsonb(end_arr) AS exp_end,
        to_jsonb(pct_arr) AS exp_pct
    FROM {stg_raw_ref}
    ORDER BY match_key
),
parent_delta AS (
    SELECT
        c.{q(cusipid_col)}::bigint AS cusipid,
        {cur_beg} AS cur_beg,
        {cur_end} AS cur_end,
        {cur_pct} AS cur_pct,
        CASE
            WHEN sr.match_key IS NOT NULL THEN sr.exp_beg
            WHEN c.{q(match_col)} IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {stg_banks_ref} sb WHERE {join_bnk})
                THEN to_jsonb(array_fill(0.00::numeric(15,2), ARRAY[5]))
            ELSE {cur_beg}
        END AS exp_beg,
        CASE
            WHEN sr.match_key IS NOT NULL THEN sr.exp_end
            WHEN c.{q(match_col)} IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {stg_banks_ref} sb WHERE {join_bnk})
                THEN to_jsonb(array_fill(9999999999999.99::numeric(15,2), ARRAY[5]))
            ELSE {cur_end}
        END AS exp_end,
        CASE
            WHEN sr.match_key IS NOT NULL THEN sr.exp_pct
            WHEN c.{q(match_col)} IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {stg_banks_ref} sb WHERE {join_bnk})
                THEN to_jsonb(array_fill(0::numeric(3,0), ARRAY[5]))
            ELSE {cur_pct}
        END AS exp_pct
    FROM {parent_qname} c
    LEFT JOIN stg_json_dedup sr
        ON {join_raw}
    {where_range}
)"""
def build_child_resolved_cte(
    schema,
    parent_qname,
    seq_expr,
    match_col,
    seq_filter,
    stg_tiers_ref="stg_tiers",
    stg_banks_ref="stg_banks",
    range_clause="",
):
    """Build resolved_rows CTE for .cusip_amount_range keyed on (seqid, begin_balance)."""
    mode = get_schema_mode(schema)

    matched_filters = []
    if seq_filter:
        matched_filters.append(seq_filter)
    if range_clause:
        matched_filters.append(range_clause)
    matched_where = (
        ("WHERE " + "\n      AND ".join(matched_filters)) if matched_filters else ""
    )

    if mode == "mxstbl":
        join_tiers = f"TRIM(c.{q(match_col)}::text) = st.match_key"
        join_banks = f"TRIM(c.{q(match_col)}::text) = sb.match_key"
        scope_cond = f"c.{q(match_col)} IS NOT NULL"
    else:
        join_tiers = f"c.{q(match_col)} = st.match_key"
        join_banks = f"c.{q(match_col)} = sb.match_key"
        scope_cond = f"c.{q(match_col)} IS NOT NULL"

    unmatched_filters = [
        f"NOT EXISTS (\n        SELECT 1 FROM {stg_banks_ref} sb\n        WHERE {join_banks}\n    )",
        scope_cond,
    ]
    if seq_filter:
        unmatched_filters.append(seq_filter)
    if range_clause:
        unmatched_filters.append(range_clause)
    unmatched_where = "WHERE " + "\n      AND ".join(unmatched_filters)

    return f"""resolved_rows AS (
    SELECT
        {seq_expr} AS seqid,
        st.begin_balance::numeric(15,2) AS begin_balance,
        st.end_balance::numeric(15,2) AS end_balance,
        st.mmda_percentage::numeric(3,0) AS mmda_percentage,
        'MATCHED'::text AS rule_source
    FROM {parent_qname} c
    INNER JOIN {stg_tiers_ref} st
        ON {join_tiers}
    {matched_where}
    UNION ALL
    SELECT
        {seq_expr} AS seqid,
        0.00::numeric(15,2) AS begin_balance,
        9999999999999.99::numeric(15,2) AS end_balance,
        0::numeric(3,0) AS mmda_percentage,
        'DEFAULT_UNMATCHED'::text AS rule_source
    FROM {parent_qname} c
    {unmatched_where}
)"""

def build_parent_ddl_sql(schema, rs_p, rt_p, parent_cols):
    """Phase A DDL: Add begin_balance, end_balance, mmda_percentage ONLY if not already present (do NOT add reclass_exclude, aba_routing_number, seqid)."""
    p_qname = f"{q(rs_p)}.{q(rt_p)}"
    mode = get_schema_mode(schema)
    ddl = []
    missing_jsonb_adds = []

    for col_name in TEMP_JSONB_COLS:
        if col_name not in parent_cols:
            missing_jsonb_adds.append(f"    ADD COLUMN IF NOT EXISTS {q(col_name)} JSONB")
    if missing_jsonb_adds:
        ddl.append(f"ALTER TABLE {p_qname}\n" + ",\n".join(missing_jsonb_adds) + ";")

    if mode == "mxstbl":
        if "nowddanumber" in parent_cols and "varying(30)" not in parent_cols["nowddanumber"][1].lower():
            ddl.append(f"ALTER TABLE {p_qname} ALTER COLUMN nowddanumber TYPE varchar(30);")
        if "mmdaddanumber" in parent_cols:
            if "varying(30)" not in parent_cols["mmdaddanumber"][1].lower():
                ddl.append(f"ALTER TABLE {p_qname} ALTER COLUMN mmdaddanumber TYPE varchar(30);")
            ddl.append(f"ALTER TABLE {p_qname} ALTER COLUMN mmdaddanumber DROP NOT NULL;")
        if "agileticsfundnumber" in parent_cols:
            ddl.append(f"ALTER TABLE {p_qname} ALTER COLUMN agileticsfundnumber DROP NOT NULL;")
        if "agileticsproductnumber" in parent_cols:
            ddl.append(f"ALTER TABLE {p_qname} ALTER COLUMN agileticsproductnumber DROP NOT NULL;")

    # Ensure existing seqid has UNIQUE constraint so child fk_cusip_amount_range can reference it cleanly
    if "seqid" in parent_cols:
        uq_seq_name = f"uq_{rt_p}_seqid"
        ddl.append(f"""DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = {lit(f'{q(rs_p)}.{q(rt_p)}')}::regclass
          AND contype IN ('p', 'u')
          AND pg_get_constraintdef(oid) LIKE '%(seqid)%'
    ) THEN
        ALTER TABLE {p_qname} ADD CONSTRAINT {q(uq_seq_name)} UNIQUE (seqid);
    END IF;
END $$;""")

    return "\n".join(ddl)
def build_parent_drop_ddl_sql(rs_p, rt_p):
    """Phase C DDL: Drop begin_balance, end_balance, mmda_percentage from parent table after child insert/upsert."""
    p_qname = f"{q(rs_p)}.{q(rt_p)}"
    return (
        f"ALTER TABLE {p_qname} DROP COLUMN IF EXISTS begin_balance;\n"
        f"ALTER TABLE {p_qname} DROP COLUMN IF EXISTS end_balance;\n"
        f"ALTER TABLE {p_qname} DROP COLUMN IF EXISTS mmda_percentage;"
    )


def build_child_ddl_sql(rs_c, rt_c, child_cols, parent_qname, parent_seq_col, seq_target_type):
    """Idempotent child DDL & constraint enforcement on existing or new .cusip_amount_range."""
    c_qname = f"{q(rs_c)}.{q(rt_c)}"
    c_reg_lit = lit(f"{q(rs_c)}.{q(rt_c)}")
    uq_name = "uq_car_seqid_begin" if rt_c.lower() == "cusip_amount_range" else f"uq_{rt_c}seqid_begin"
    fk_name = "fk_cusip_amount_range" if rt_c.lower() == "cusip_amount_range" else f"fk{rt_c}"
    parts = []

    if not child_cols:
        parts.append(f"""
CREATE TABLE IF NOT EXISTS {c_qname} (
    seqid {seq_target_type},
    begin_balance NUMERIC(15,2) NOT NULL,
    end_balance NUMERIC(15,2),
    mmda_percentage NUMERIC(3,0),
    createddate timestamptz NOT NULL DEFAULT now(),
    createdby varchar(100) NOT NULL DEFAULT SESSION_USER,
    modifieddate timestamptz,
    modifiedby varchar(100),
    createddate_m timestamptz NOT NULL DEFAULT now(),
    createdby_m varchar(100) NOT NULL DEFAULT {lit(_dm.TAG)}
);""")
    else:
        if "begin_balance" in child_cols and "numeric(15,2)" not in child_cols["begin_balance"][1].lower():
            parts.append(f"ALTER TABLE {c_qname} ALTER COLUMN begin_balance TYPE numeric(15,2) USING begin_balance::numeric(15,2);")
        if "end_balance" in child_cols and "numeric(15,2)" not in child_cols["end_balance"][1].lower():
            parts.append(f"ALTER TABLE {c_qname} ALTER COLUMN end_balance TYPE numeric(15,2) USING end_balance::numeric(15,2);")
        if "mmda_percentage" in child_cols and "numeric(3,0)" not in child_cols["mmda_percentage"][1].lower():
            parts.append(f"ALTER TABLE {c_qname} ALTER COLUMN mmda_percentage TYPE numeric(3,0) USING mmda_percentage::numeric(3,0);")

    parts.append(f"""DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = {c_reg_lit}::regclass AND attname = 'begin_balance' AND NOT attnotnull AND NOT attisdropped
    ) THEN
        ALTER TABLE {c_qname} ALTER COLUMN begin_balance SET NOT NULL;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = {c_reg_lit}::regclass
          AND contype IN ('p', 'u')
          AND pg_get_constraintdef(oid) LIKE '%(seqid, begin_balance)%'
    ) THEN
        ALTER TABLE {c_qname} ADD CONSTRAINT {q(uq_name)} UNIQUE (seqid, begin_balance);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = {c_reg_lit}::regclass AND conname = 'ck_car_amounts'
    ) THEN
        ALTER TABLE {c_qname} ADD CONSTRAINT ck_car_amounts
        CHECK (begin_balance >= 0 AND (end_balance IS NULL OR end_balance >= 0));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = {c_reg_lit}::regclass AND conname = 'ck_car_band'
    ) THEN
        ALTER TABLE {c_qname} ADD CONSTRAINT ck_car_band
        CHECK (end_balance IS NULL OR end_balance >= begin_balance);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = {c_reg_lit}::regclass AND conname = 'ck_car_percent'
    ) THEN
        ALTER TABLE {c_qname} ADD CONSTRAINT ck_car_percent
        CHECK (mmda_percentage IS NULL OR (mmda_percentage >= 0 AND mmda_percentage <= 100));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = {c_reg_lit}::regclass AND conname = {lit(fk_name)}
    ) THEN
        ALTER TABLE {c_qname} ADD CONSTRAINT {q(fk_name)}
        FOREIGN KEY (seqid) REFERENCES {parent_qname} ({q(parent_seq_col)}) ON UPDATE RESTRICT ON DELETE CASCADE;
    END IF;
END $$;""")

    return "\n".join(parts)
def run_post_load_comparison(dst_db, valid_schemas_data, host, port, user, password, out_dir, is_same_db):
    """Server-side full-row comparison on (seqid, begin_balance) + end_balance + mmda_percentage across all schemas."""
    print("\n" + "=" * 80)
    print(" [?] AUTOMATIC POST-LOAD VERIFICATION & COMPARISON REPORT")
    print("=" * 80)
    print(f" Schemas Checked:    {len(valid_schemas_data)}")
    print(" 2 Composite Fields: seqid & begin_balance + full-row values (O(1) Python RAM)")

    dt_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    report_filename = f"comparereport_cusip_{dt_str}.csv"
    report_csv = os.path.join(out_dir, report_filename)

    total_src_keys = 0
    total_tgt_keys = 0
    total_matched = 0
    total_missing = 0
    total_extra = 0
    total_val_diff = 0

    with open(report_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Schema", "Seq_ID", "Begin_Balance", "Source_Present", "Target_Present", "Match_Status"])

        for item in valid_schemas_data:
            sch = item["schema"]
            child_qname = item["child_qname"]
            parent_qname = item["parent_qname"]
            parent_seq_col = item["parent_seq_col"]
            match_col = item["match_col"]
            seq_cast = item["seq_cast"]

            s_col_c = q(item["tcols"]["seqid"][0])
            b_col_c = q(item["tcols"]["begin_balance"][0])
            e_col_c = q(item["tcols"]["end_balance"][0])
            m_col_c = q(item["tcols"]["mmda_percentage"][0])

            seq_expr = f"c.{q(parent_seq_col)}::{seq_cast}"
            seq_filter = f"c.{q(parent_seq_col)} IS NOT NULL"

            if is_same_db:
                ctes = build_stg_ctes_sql(sch, item["rs_stg"], item["rt_stg"])
                setup_prefix = ""
            else:
                stage_sql_path = item["stg_stage_file"].replace("\\", "/")
                tmp_stg = f"cmp_cusip_stg_{sch}"
                mode = get_schema_mode(sch)
                stg_cast = "match_key" if mode == "mxstbl" else "match_key::numeric AS match_key"

                setup_prefix = (
                    f"CREATE TEMP TABLE {tmp_stg} (match_key text, pgm_aba varchar(9), beg_arr numeric[], end_arr numeric[], pct_arr numeric[]);\n"
                    f"\\copy {tmp_stg} FROM '{stage_sql_path}' WITH (FORMAT csv)\n"
                )
                ctes = (
                    f"stg_raw AS (SELECT {stg_cast}, pgm_aba, beg_arr, end_arr, pct_arr FROM {tmp_stg}),\n"
                    f"stg_banks AS (SELECT match_key, MAX(NULLIF(TRIM(pgm_aba), ''))::varchar(9) AS pgm_aba FROM stg_raw GROUP BY 1),\n"
                    f"stg_tiers AS (SELECT DISTINCT ON (sr.match_key, begin_balance) sr.match_key, "
                    f"u.beg_raw::numeric(15,2) AS begin_balance, u.end_raw::numeric(15,2) AS end_balance, u.pct_raw::numeric(3,0) AS mmda_percentage "
                    f"FROM stg_raw sr CROSS JOIN LATERAL UNNEST(sr.beg_arr, sr.end_arr, sr.pct_arr) WITH ORDINALITY AS u(beg_raw, end_raw, pct_raw, ord) "
                    f"WHERE u.beg_raw IS NOT NULL ORDER BY sr.match_key, begin_balance, CASE WHEN COALESCE(u.end_raw, 0) > 0 THEN 0 ELSE 1 END, u.ord)"
                )

            res_cte = build_child_resolved_cte(sch, parent_qname, seq_expr, match_col, seq_filter)

            counts_sql = f"""
WITH {ctes},
{res_cte},
src_rows AS (
    SELECT DISTINCT ON (seqid, begin_balance) seqid, begin_balance, end_balance, mmda_percentage
    FROM resolved_rows
    ORDER BY seqid, begin_balance
),
tgt_rows AS (
    SELECT {s_col_c}::{seq_cast} AS seqid, {b_col_c}::numeric(15,2) AS begin_balance,
           {e_col_c}::numeric(15,2) AS end_balance, {m_col_c}::numeric(3,0) AS mmda_percentage
    FROM {child_qname}
    WHERE {s_col_c} IS NOT NULL AND {b_col_c} IS NOT NULL
)
SELECT
    (SELECT count(*) FROM src_rows),
    (SELECT count(*) FROM tgt_rows),
    (SELECT count(*) FROM src_rows s JOIN tgt_rows t
        ON s.seqid = t.seqid AND s.begin_balance = t.begin_balance
       AND s.end_balance IS NOT DISTINCT FROM t.end_balance
       AND s.mmda_percentage IS NOT DISTINCT FROM t.mmda_percentage),
    (SELECT count(*) FROM src_rows s WHERE NOT EXISTS (SELECT 1 FROM tgt_rows t WHERE t.seqid = s.seqid AND t.begin_balance = s.begin_balance)),
    (SELECT count(*) FROM tgt_rows t WHERE NOT EXISTS (SELECT 1 FROM src_rows s WHERE s.seqid = t.seqid AND s.begin_balance = t.begin_balance)),
    (SELECT count(*) FROM src_rows s JOIN tgt_rows t
        ON s.seqid = t.seqid AND s.begin_balance = t.begin_balance
       WHERE s.end_balance IS DISTINCT FROM t.end_balance OR s.mmda_percentage IS DISTINCT FROM t.mmda_percentage);
"""
            if setup_prefix:
                cnt_rows = run_psql_stdin(dst_db, setup_prefix + counts_sql, host, port, user, password)
            else:
                cnt_rows = run_psql(dst_db, counts_sql, host, port, user, password, readonly=True)

            s_cnt, t_cnt, m_cnt, miss_cnt, ext_cnt, diff_cnt = [int(x) for x in cnt_rows[-1]]
            total_src_keys += s_cnt
            total_tgt_keys += t_cnt
            total_matched += m_cnt
            total_missing += miss_cnt
            total_extra += ext_cnt
            total_val_diff += diff_cnt
            detail_limit = "" if (s_cnt + t_cnt) <= 50000 else "LIMIT 5000"
            detail_sql = f"""
WITH {ctes},
{res_cte},
src_rows AS (
    SELECT DISTINCT ON (seqid, begin_balance) seqid, begin_balance, end_balance, mmda_percentage
    FROM resolved_rows
    ORDER BY seqid, begin_balance
),
tgt_rows AS (
    SELECT {s_col_c}::{seq_cast} AS seqid, {b_col_c}::numeric(15,2) AS begin_balance,
           {e_col_c}::numeric(15,2) AS end_balance, {m_col_c}::numeric(3,0) AS mmda_percentage
    FROM {child_qname}
    WHERE {s_col_c} IS NOT NULL AND {b_col_c} IS NOT NULL
),
joined AS (
    SELECT
        COALESCE(s.seqid, t.seqid) AS seqid,
        COALESCE(s.begin_balance, t.begin_balance) AS begin_balance,
        CASE WHEN s.seqid IS NOT NULL THEN 'YES' ELSE 'NO' END AS src_present,
        CASE WHEN t.seqid IS NOT NULL THEN 'YES' ELSE 'NO' END AS tgt_present,
        CASE
            WHEN s.seqid IS NOT NULL AND t.seqid IS NOT NULL
             AND s.end_balance IS NOT DISTINCT FROM t.end_balance
             AND s.mmda_percentage IS NOT DISTINCT FROM t.mmda_percentage THEN 'MATCH (100%)'
            WHEN s.seqid IS NOT NULL AND t.seqid IS NOT NULL THEN 'VALUE_MISMATCH'
            WHEN s.seqid IS NOT NULL THEN 'MISSING_IN_TARGET'
            ELSE 'EXTRA_IN_TARGET'
        END AS match_status
    FROM src_rows s
    FULL OUTER JOIN tgt_rows t
      ON s.seqid = t.seqid AND s.begin_balance = t.begin_balance
)
SELECT * FROM (
    SELECT seqid, begin_balance, src_present, tgt_present, match_status
    FROM joined
    WHERE match_status <> 'MATCH (100%)'
    UNION ALL
    (SELECT seqid, begin_balance, src_present, tgt_present, match_status
     FROM joined
     WHERE match_status = 'MATCH (100%)'
     ORDER BY seqid, begin_balance {detail_limit})
) out_rows
ORDER BY 5 DESC, 1, 2;
"""
            if setup_prefix:
                d_rows = run_psql_stdin(dst_db, setup_prefix + detail_sql, host, port, user, password)
            else:
                d_rows = run_psql(dst_db, detail_sql, host, port, user, password, readonly=True)

            for dr in d_rows:
                if len(dr) >= 5:
                    w.writerow([sch, dr[0], dr[1], dr[2], dr[3], dr[4]])

    try:
        shutil.copyfile(report_csv, os.path.join(out_dir, "comparison_report.csv"))
    except Exception:
        pass

    print(f" Total Source Keys    : {total_src_keys}")
    print(f" Total Target Keys    : {total_tgt_keys}")
    print(f" Full-Row 100% Match  : {total_matched} / {total_src_keys}")
    if total_missing == 0 and total_val_diff == 0 and total_src_keys > 0:
        print("\n [OK] VERIFICATION RESULT: 100% MATCH! Parent & Child tables fully verified.")
    else:
        print(f"\n [!] VERIFICATION NOTICE: {total_missing} missing, {total_val_diff} value diffs, {total_extra} extra.")
    print(f" [REPORT] Excel Comparison Report generated: {os.path.abspath(report_csv)}")
    print("=" * 80 + "\n")

def main():
    _dm.init_session()          # model session: sweep.loader = fe_migration
    parser = argparse.ArgumentParser(
        description="Unified CUSIP (parent) + CUSIP_AMOUNT_RANGE (child) Multi-Schema Migration & Upsert Script."
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Postgres host (default: {DEFAULT_HOST})")
    parser.add_argument("--port", default=DEFAULT_PORT, type=int, help=f"Postgres port (default: {DEFAULT_PORT})")
    parser.add_argument("--user", default=DEFAULT_USER, help=f"Postgres user (default: {DEFAULT_USER})")
    parser.add_argument("--password", default=DEFAULT_PASS, help="Postgres password")
    parser.add_argument("--src-db", default=DEFAULT_SRC_DB, help=f"Source database (default: {DEFAULT_SRC_DB})")
    parser.add_argument(
        "--tgt-db",
        "--dst-db",
        "--target-db",
        dest="tgt_db",
        default=DEFAULT_TGT_DB,
        help=f"Target database (default: {DEFAULT_TGT_DB})",
    )
    parser.add_argument("--db", default=None, help="Fallback database for both source & target")
    parser.add_argument("--schemas", default=",".join(DEFAULT_SCHEMAS), help="Comma-separated schemas")
    parser.add_argument(
        "--parent-table",
        "--target-table",
        dest="parent_table",
        default=DEFAULT_PARENT_TABLE,
        help=f"Parent cusip table per schema (default: {DEFAULT_PARENT_TABLE})",
    )
    parser.add_argument(
        "--child-table",
        default=DEFAULT_CHILD_TABLE,
        help=f"Child cusip_amount_range table per schema (default: {DEFAULT_CHILD_TABLE})",
    )
    parser.add_argument(
        "--batch-size",
        default=DEFAULT_BATCH_SIZE,
        type=int,
        help=f"Keyset chunk size on cusipid (default: {DEFAULT_BATCH_SIZE})",
    )
    parser.add_argument(
        "--preview-limit",
        default=DEFAULT_PREVIEW_LIMIT,
        type=int,
        help=f"Max rows/schema in preview.csv (default: {DEFAULT_PREVIEW_LIMIT})",
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Delete this model's earlier child rows (createdby_m = fe_migration) before inserting (by hand only)",
    )
    parser.add_argument("--truncate", action="store_true", help="Truncate child tables before inserting")
    parser.add_argument("--out-dir", default=None, help="Artifacts directory (default: $SWEEP_MODEL_WORKDIR)")
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Execute transaction in target database (dry run by default)",
    )
    parser.add_argument("--mode", choices=["full", "delta"], default=os.environ.get("SWEEP_MODE") or "full",
                        help="full / delta (the runner passes it; the (seqid, begin_balance) upsert makes both idempotent)")
    args = parser.parse_args()

    src_db = args.src_db
    dst_db = args.tgt_db
    if args.db:
        if args.src_db == DEFAULT_SRC_DB:
            src_db = args.db
        if args.tgt_db == DEFAULT_TGT_DB:
            dst_db = args.db

    base_out = args.out_dir or os.environ.get("SWEEP_MODEL_WORKDIR") or os.path.join(HERE, "work", "dm01_cusip", "manual")
    os.makedirs(base_out, exist_ok=True)
    target_schemas = [s.strip() for s in args.schemas.split(",") if s.strip()]
    is_same_db = src_db == dst_db

    print("=" * 80)
    print(" UNIFIED CUSIP + CUSIP_AMOUNT_RANGE MULTI-SCHEMA ETL PIPELINE")
    print("=" * 80)
    print(f" Connecting to Postgres at {args.host}:{args.port} (User: {args.user})")
    print(f" Source DB      : {src_db}")
    print(f" Target DB      : {dst_db}")
    print(f" Parent Table   : .{args.parent_table} (Phase A: add/update 3 JSONB cols -> Phase C: drop 3 cols)")
    print(f" Child Table    : .{args.child_table} (Phase B: composite upsert seqid + begin_balance)")
    print(f" Schemas ({len(target_schemas):<2})   : {', '.join(target_schemas)}")
    print(f" Batch Size     : {args.batch_size:,} cusipid/chunk")
    print(f" Execution Mode : {'EXECUTE' if args.execute else 'DRY RUN (Preview Only)'}")
    print("-" * 80)

    schema_stats = []
    all_preview_rows = []
    valid_schemas_data = []
    total_parent_updates = 0
    total_child_inserts = 0
    total_child_updates = 0

    for sch in target_schemas:
        mode = get_schema_mode(sch)
        stg_sch = MXSTBL_STG_SCHEMA if mode == "mxstbl" else sch
        stg_tbl = MXSTBL_STG_TABLE if mode == "mxstbl" else PROGRAM_BANK_STG_TABLE
        rs_stg, rt_stg, _ = find_cols(src_db, stg_sch, stg_tbl, args.host, args.port, args.user, args.password)

        if rs_stg is None:
            print(f" [!] {sch}: staging table {stg_sch}.{stg_tbl} NOT FOUND in {src_db} - SKIPPED")
            schema_stats.append(
                {
                    "schema": sch,
                    "status": "STG_NOT_FOUND",
                    "parent_rows": 0,
                    "parent_updates": 0,
                    "child_candidates": 0,
                    "child_inserts": 0,
                    "child_updates": 0,
                    "child_unchanged": 0,
                }
            )
            continue

        rs_p, rt_p, parent_cols = find_cols(
            dst_db, sch, args.parent_table, args.host, args.port, args.user, args.password
        )
        if rs_p is None:
            print(f" [!] {sch}: parent table {sch}.{args.parent_table} NOT FOUND in {dst_db} - SKIPPED")
            schema_stats.append(
                {
                    "schema": sch,
                    "status": "PARENT_NOT_FOUND",
                    "parent_rows": 0,
                    "parent_updates": 0,
                    "child_candidates": 0,
                    "child_inserts": 0,
                    "child_updates": 0,
                    "child_unchanged": 0,
                }
            )
            continue

        cusipid_col = parent_cols.get("cusipid", ("cusipid",))[0]
        match_key = "cusipname" if mode == "mxstbl" else "agileticsfundnumber"
        if match_key not in parent_cols:
            print(f" [!] {sch}: {rs_p}.{rt_p} missing {match_key} - SKIPPED")
            schema_stats.append(
                {
                    "schema": sch,
                    "status": "MISSING_MATCH_COL",
                    "parent_rows": 0,
                    "parent_updates": 0,
                    "child_candidates": 0,
                    "child_inserts": 0,
                    "child_updates": 0,
                    "child_unchanged": 0,
                }
            )
            continue

        match_col = parent_cols[match_key][0]
        parent_qname = f"{q(rs_p)}.{q(rt_p)}"
        rs_c, rt_c, child_cols = find_cols(
            dst_db, sch, args.child_table, args.host, args.port, args.user, args.password
        )
        child_exists = rs_c is not None
        child_rs_real = rs_c or rs_p
        child_rt_real = rt_c or args.child_table
        child_qname = f"{q(child_rs_real)}.{q(child_rt_real)}"

        # Respect existing seqid datatype on parent or child; default to bigint when absent
        if "seqid" in parent_cols:
            seq_target_type = parent_cols["seqid"][1]
        elif child_exists and "seqid" in child_cols:
            seq_target_type = child_cols["seqid"][1]
        else:
            seq_target_type = "bigint"

        seq_cast = (
            "smallint"
            if "smallint" in seq_target_type.lower()
            else (
                "integer"
                if "int4" in seq_target_type.lower() or seq_target_type.lower() == "integer"
                else "bigint"
            )
        )

        tcols = {}
        audit_fields = []
        createdby_real = None

        if child_exists:
            tmiss = []
            for c in CHILD_BUSINESS_COLS:
                aliases = CHILD_ALIASES.get(c, [c])
                found = next((child_cols[a] for a in aliases if a in child_cols), None)
                if found:
                    tcols[c] = found
                else:
                    tmiss.append(c)

            if tmiss:
                print(f" [!] {sch}: child {child_qname} missing columns {tmiss} - SKIPPED")
                schema_stats.append(
                    {
                        "schema": sch,
                        "status": "CHILD_MISSING_COLS",
                        "parent_rows": 0,
                        "parent_updates": 0,
                        "child_candidates": 0,
                        "child_inserts": 0,
                        "child_updates": 0,
                        "child_unchanged": 0,
                    }
                )
                continue

            used_cols = {v[0].lower() for v in tcols.values()}
            for std_name, (expr_val, aliases) in BUSINESS_DEFAULTS.items():
                matched_audit = next(
                    (child_cols[a] for a in aliases if a in child_cols and child_cols[a][0].lower() not in used_cols),
                    None,
                )
                if matched_audit:
                    audit_fields.append((matched_audit[0], matched_audit[1], expr_val))
                    used_cols.add(matched_audit[0].lower())
            audit_fields += [f for f in _dm.insert_audit(child_cols) if f[0].lower() not in used_cols]   # the six canonical audit columns
            createdby_real = "createdby_m"      # own rows of the model family: createdby_m = 'fe_migration'
        else:
            tcols = {
                "seqid": ("seqid", seq_target_type, False),
                "begin_balance": ("begin_balance", "numeric(15,2)", False),
                "end_balance": ("end_balance", "numeric(15,2)", False),
                "mmda_percentage": ("mmda_percentage", "numeric(3,0)", False),
            }
            audit_fields = _dm.insert_audit({})      # the child is created by Phase B DDL: the six canonical audit columns
            createdby_real = "createdby_m"

                # Dense chunk bounds on cusipid
        bounds_sql = f"""
WITH ordered AS (
    SELECT {q(cusipid_col)} AS cid, ROW_NUMBER() OVER (ORDER BY {q(cusipid_col)}) AS rn
    FROM {parent_qname}
    WHERE {q(cusipid_col)} IS NOT NULL
)
SELECT MIN(cid), MAX(cid), COUNT(*)
FROM ordered
GROUP BY ((rn - 1) / {max(1, args.batch_size)})
ORDER BY 1;
"""
        chunk_rows = run_psql(dst_db, bounds_sql, args.host, args.port, args.user, args.password, readonly=True)
        chunks = [(int(r[0]), int(r[1])) for r in chunk_rows if len(r) >= 3]
        parent_cnt = sum(int(r[2]) for r in chunk_rows if len(r) >= 3)

        has_seqid = "seqid" in parent_cols
        has_beg = "begin_balance" in parent_cols
        has_end = "end_balance" in parent_cols
        has_pct = "mmda_percentage" in parent_cols
        missing_temp_cols = [c for c in TEMP_JSONB_COLS if c not in parent_cols]
        parent_seq_col = parent_cols["seqid"][0] if has_seqid else "seqid"

        preview_seq_expr = (
            f"COALESCE(c.{q(parent_seq_col)}::{seq_cast}, c.{q(cusipid_col)}::{seq_cast})"
            if has_seqid
            else f"c.{q(cusipid_col)}::{seq_cast}"
        )
        preview_seq_filter = f"c.{q(cusipid_col)} IS NOT NULL"

        s_col_c = q(tcols["seqid"][0])
        b_col_c = q(tcols["begin_balance"][0])
        e_col_c = q(tcols["end_balance"][0])
        m_col_c = q(tcols["mmda_percentage"][0])
        stg_stage_file = None

        if is_same_db:
            ctes = build_stg_ctes_sql(sch, rs_stg, rt_stg)
            p_cte = build_parent_delta_cte(sch, parent_qname, cusipid_col, match_col, has_beg, has_end, has_pct)
            c_cte = build_child_resolved_cte(sch, parent_qname, preview_seq_expr, match_col, preview_seq_filter)

            if child_exists and not args.truncate and not args.replace and has_seqid:
                match_join = (
                    f"LEFT JOIN {child_qname} t ON t.{s_col_c} = r.seqid AND t.{b_col_c} = r.begin_balance"
                )
                child_agg_cols = f"""
                    COUNT(*),
                    COUNT(*) FILTER (WHERE t.{s_col_c} IS NULL),
                    COUNT(*) FILTER (WHERE t.{s_col_c} IS NOT NULL AND (t.{e_col_c} IS DISTINCT FROM r.end_balance OR t.{m_col_c} IS DISTINCT FROM r.mmda_percentage)),
                    COUNT(*) FILTER (WHERE t.{s_col_c} IS NOT NULL AND t.{e_col_c} IS NOT DISTINCT FROM r.end_balance AND t.{m_col_c} IS NOT DISTINCT FROM r.mmda_percentage)"""
                action_expr = f"""CASE
                    WHEN t.{s_col_c} IS NULL THEN 'INSERT'
                    WHEN (t.{e_col_c} IS DISTINCT FROM r.end_balance OR t.{m_col_c} IS DISTINCT FROM r.mmda_percentage) THEN 'UPDATE'
                    ELSE 'SKIP (Identical Row)'
                END"""
            else:
                match_join = ""
                child_agg_cols = "\n    COUNT(*), COUNT(*), 0, 0"
                action_expr = "'INSERT'"

            agg_sql = f"""
                WITH {ctes},
                {p_cte},
                {c_cte}
                SELECT
                    (SELECT COUNT(*) FROM parent_delta WHERE cur_beg IS DISTINCT FROM exp_beg OR cur_end IS DISTINCT FROM exp_end OR cur_pct IS DISTINCT FROM exp_pct),
                    c_stats.*
                FROM (
                    SELECT {child_agg_cols}
                    FROM resolved_rows r
                    {match_join}
                ) c_stats;
                """
            agg_res = run_psql(dst_db, agg_sql, args.host, args.port, args.user, args.password, readonly=True)
            p_upds, c_cand, c_ins, c_upd, c_same = [int(x) for x in agg_res[0]]
            prev_sql = f"""
            WITH {ctes},
            {c_cte}
            SELECT r.seqid, r.begin_balance, r.end_balance, r.mmda_percentage, r.rule_source, {action_expr}
            FROM resolved_rows r
            {match_join}
            ORDER BY r.seqid, r.begin_balance
            LIMIT {args.preview_limit};
            """
            prev_rows = run_psql(dst_db, prev_sql, args.host, args.port, args.user, args.password, readonly=True)
        else:
            # Cross-DB: extract deduplicated staging rows including arrays for Phase A + Phase B
            ctes = build_stg_ctes_sql(sch, rs_stg, rt_stg)
            stg_extract_sql = f"""
WITH {ctes},
dedup_sr AS (
    SELECT DISTINCT ON (match_key) match_key, beg_arr, end_arr, pct_arr
    FROM stg_raw
    ORDER BY match_key
)
SELECT sr.match_key::text, COALESCE(sb.pgm_aba, ''), sr.beg_arr::text, sr.end_arr::text, sr.pct_arr::text
FROM dedup_sr sr
JOIN stg_banks sb ON sb.match_key = sr.match_key
ORDER BY 1;
"""
            stg_rows = run_psql(src_db, stg_extract_sql, args.host, args.port, args.user, args.password, readonly=True)
            stg_stage_file = os.path.join(base_out, f"stg_cusip_{sch}.csv")
            with open(stg_stage_file, "w", newline="", encoding="utf-8") as sf:
                csv.writer(sf).writerows(stg_rows)

            tmp_stg = f"inspect_cusip_stg_{sch}"
            stg_sql_path = stg_stage_file.replace("\\", "/")
            stg_cast = "match_key" if mode == "mxstbl" else "match_key::numeric AS match_key"

            local_ctes = (
                f"stg_raw AS (SELECT {stg_cast}, pgm_aba, beg_arr, end_arr, pct_arr FROM {tmp_stg}),\n"
                f"stg_banks AS (SELECT match_key, MAX(NULLIF(TRIM(pgm_aba), ''))::varchar(9) AS pgm_aba FROM stg_raw GROUP BY 1),\n"
                f"stg_tiers AS (SELECT DISTINCT ON (sr.match_key, begin_balance) sr.match_key, "
                f"u.beg_raw::numeric(15,2) AS begin_balance, u.end_raw::numeric(15,2) AS end_balance, u.pct_raw::numeric(3,0) AS mmda_percentage "
                f"FROM stg_raw sr CROSS JOIN LATERAL UNNEST(sr.beg_arr, sr.end_arr, sr.pct_arr) WITH ORDINALITY AS u(beg_raw, end_raw, pct_raw, ord) "
                f"WHERE u.beg_raw IS NOT NULL ORDER BY sr.match_key, begin_balance, CASE WHEN COALESCE(u.end_raw, 0) > 0 THEN 0 ELSE 1 END, u.ord)"
            )
            p_cte = build_parent_delta_cte(sch, parent_qname, cusipid_col, match_col, has_beg, has_end, has_pct)
            c_cte = build_child_resolved_cte(sch, parent_qname, preview_seq_expr, match_col, preview_seq_filter)

            if child_exists and not args.truncate and not args.replace and has_seqid:
                match_join = f"LEFT JOIN {child_qname} t ON t.{s_col_c} = r.seqid AND t.{b_col_c} = r.begin_balance"
                child_agg_cols = f"""
    COUNT(*),
    COUNT(*) FILTER (WHERE t.{s_col_c} IS NULL),
    COUNT(*) FILTER (WHERE t.{s_col_c} IS NOT NULL AND (t.{e_col_c} IS DISTINCT FROM r.end_balance OR t.{m_col_c} IS DISTINCT FROM r.mmda_percentage)),
    COUNT(*) FILTER (WHERE t.{s_col_c} IS NOT NULL AND t.{e_col_c} IS NOT DISTINCT FROM r.end_balance AND t.{m_col_c} IS NOT DISTINCT FROM r.mmda_percentage)"""
                action_expr = f"""CASE
    WHEN t.{s_col_c} IS NULL THEN 'INSERT'
    WHEN (t.{e_col_c} IS DISTINCT FROM r.end_balance OR t.{m_col_c} IS DISTINCT FROM r.mmda_percentage) THEN 'UPDATE'
    ELSE 'SKIP (Identical Row)'
END"""
            else:
                match_join = ""
                child_agg_cols = "\n    COUNT(*), COUNT(*), 0, 0"
                action_expr = "'INSERT'"

            tmp_setup = (
                f"CREATE TEMP TABLE {tmp_stg} (match_key text, pgm_aba varchar(9), beg_arr numeric[], end_arr numeric[], pct_arr numeric[]);\n"
                f"\\copy {tmp_stg} FROM '{stg_sql_path}' WITH (FORMAT csv)\n"
            )
            agg_batch = (
                tmp_setup
                + f"WITH {local_ctes}, {p_cte}, {c_cte}\n"
                "SELECT (SELECT COUNT(*) FROM parent_delta WHERE cur_beg IS DISTINCT FROM exp_beg OR cur_end IS DISTINCT FROM exp_end OR cur_pct IS DISTINCT FROM exp_pct), "
                f"c_stats.* FROM (SELECT {child_agg_cols} FROM resolved_rows r {match_join}) c_stats;\n"
            )

            agg_res = run_psql_stdin(dst_db, agg_batch, args.host, args.port, args.user, args.password)
            p_upds, c_cand, c_ins, c_upd, c_same = [int(x) for x in agg_res[-1]]

            prev_batch = (
                tmp_setup
                + f"WITH {local_ctes}, {c_cte}\n"
                f"SELECT r.seqid, r.begin_balance, r.end_balance, r.mmda_percentage, r.rule_source, {action_expr} "
                f"FROM resolved_rows r {match_join} ORDER BY r.seqid, r.begin_balance LIMIT {args.preview_limit};\n"
            )
            prev_rows = run_psql_stdin(dst_db, prev_batch, args.host, args.port, args.user, args.password)

        total_parent_updates += p_upds
        total_child_inserts += c_ins
        total_child_updates += c_upd

        for pr in prev_rows:
            if len(pr) >= 6:
                all_preview_rows.append(
                    {
                        "schema": sch,
                        "seqid": pr[0],
                        "begin_balance": pr[1],
                        "end_balance": pr[2],
                        "mmda_percentage": pr[3],
                        "rule_source": pr[4],
                        "action": pr[5],
                    }
                )

        cols_note = f"add_cols={missing_temp_cols}" if missing_temp_cols else "3_cols_exist"
        print(
            f" [+] {sch:<10}: parent={parent_cnt} ({cols_note}, jsonb_upd={p_upds}) | "
            f"child={c_cand} (ins={c_ins}, upd={c_upd}, same={c_same})"
        )
        schema_stats.append(
            {
                "schema": sch,
                "status": "READY",
                "parent_rows": parent_cnt,
                "parent_updates": p_upds,
                "child_candidates": c_cand,
                "child_inserts": c_ins,
                "child_updates": c_upd,
                "child_unchanged": c_same,
            }
        )
        valid_schemas_data.append(
            {
                "schema": sch,
                "rs_stg": rs_stg,
                "rt_stg": rt_stg,
                "rs_p": rs_p,
                "rt_p": rt_p,
                "parent_qname": parent_qname,
                "parent_cols": parent_cols,
                "cusipid_col": cusipid_col,
                "match_col": match_col,
                "parent_seq_col": parent_seq_col,
                "rs_c": child_rs_real,
                "rt_c": child_rt_real,
                "child_qname": child_qname,
                "child_exists": child_exists,
                "child_cols": child_cols,
                "tcols": tcols,
                "audit_fields": audit_fields,
                "createdby_real": createdby_real,
                "seq_target_type": seq_target_type,
                "seq_cast": seq_cast,
                "p_upds": p_upds,
                "c_cand": c_cand,
                "c_ins": c_ins,
                "c_upd": c_upd,
                "chunks": chunks,
                "stg_stage_file": stg_stage_file,
            }
        )

    print("-" * 80)
    print(" INSPECTION SUMMARY:")
    print(f"    Total Schemas Checked   : {len(target_schemas)}")
    print(f"    Valid Schemas Ready     : {len(valid_schemas_data)}")
    print(f"    Parent Rows to Update   : {total_parent_updates}")
    print(f"    Child Rows to Insert    : {total_child_inserts}")
    print(f"    Child Rows to Update    : {total_child_updates}")
    print("-" * 80)

    summary_file = os.path.join(base_out, "source_summary.csv")
    with open(summary_file, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(
            f,
            fieldnames=[
                "schema",
                "status",
                "parent_rows",
                "parent_updates",
                "child_candidates",
                "child_inserts",
                "child_updates",
                "child_unchanged",
            ],
        )
        w.writeheader()
        w.writerows(schema_stats)

    preview_file = os.path.join(base_out, "preview.csv")
    with open(preview_file, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(
            f,
            fieldnames=["schema", "seqid", "begin_balance", "end_balance", "mmda_percentage", "rule_source", "action"],
        )
        w.writeheader()
        w.writerows(all_preview_rows)

    # -------------------------------------------------------------------------
    # STEP 3: Construct Atomic Multi-Schema Transaction Script (load.sql)
    #   Order per schema:
    #     1) Phase A: Add missing JSONB cols (begin_balance, end_balance, mmda_percentage)
    #                 & UPDATE parent matched + unmatched rows
    #     2) Phase B: Child INSERT / UPSERT on (seqid, begin_balance)
    #     3) Phase C: DROP begin_balance, end_balance, mmda_percentage from parent
    # -------------------------------------------------------------------------
    sql_statements = [
        "\\set ON_ERROR_STOP on",
        "BEGIN;",
        "SET LOCAL lock_timeout = '60s';",
        "",
        "-- ==========================================================================",
        "-- UNIFIED CUSIP (PARENT) + CUSIP_AMOUNT_RANGE (CHILD) UPSERT SCRIPT",
        "-- Phase A: Add missing 3 JSONB cols & update parent (matched + unmatched)",
        "-- Phase B: Child full-row upsert on composite key (seqid, begin_balance)",
        "-- Phase C: Drop begin_balance, end_balance, mmda_percentage from parent",
        "-- ==========================================================================",
    ]

    for item in valid_schemas_data:
        sch = item["schema"]
        mode = get_schema_mode(sch)
        parent_qname = item["parent_qname"]
        child_qname = item["child_qname"]
        cusipid_col = item["cusipid_col"]
        match_col = item["match_col"]
        parent_seq_col = item["parent_seq_col"]
        seq_target_type = item["seq_target_type"]
        seq_cast = item["seq_cast"]
        tcols = item["tcols"]
        audit_fields = item["audit_fields"]
        createdby_real = item["createdby_real"]

        sql_statements.append(f"\n-- ==================== Schema: {sch} ====================")
        # Phase A DDL: Add begin_balance, end_balance, mmda_percentage ONLY if not already present
        sql_statements.append(build_parent_ddl_sql(sch, item["rs_p"], item["rt_p"], item["parent_cols"]))
        # Child DDL & constraints
        sql_statements.append(
            build_child_ddl_sql(
                item["rs_c"], item["rt_c"], item["child_cols"], parent_qname, parent_seq_col, seq_target_type
            )
        )
        sql_statements.append(_dm.ensure_audit_sql(f"{item['rs_c']}.{item['rt_c']}"))      # six audit columns + trigger, idempotent

        if not is_same_db:
            tmp_stg = f"load_cusip_stg_{sch}"
            stg_sql_path = item["stg_stage_file"].replace("\\", "/")
            sql_statements.append(
                f"CREATE TEMP TABLE {tmp_stg} (match_key text, pgm_aba varchar(9), beg_arr numeric[], end_arr numeric[], pct_arr numeric[]) ON COMMIT DROP;"
            )
            sql_statements.append(f"\\copy {tmp_stg} FROM '{stg_sql_path}' WITH (FORMAT csv)")
            if mode == "program_bank":
                sql_statements.append(
                    f"CREATE TEMP TABLE {tmp_stg}_raw ON COMMIT DROP AS "
                    f"SELECT match_key::numeric AS match_key, pgm_aba, beg_arr, end_arr, pct_arr FROM {tmp_stg};"
                )
            else:
                sql_statements.append(
                    f"CREATE TEMP TABLE {tmp_stg}_raw ON COMMIT DROP AS "
                    f"SELECT match_key, pgm_aba, beg_arr, end_arr, pct_arr FROM {tmp_stg};"
                )
            sql_statements.append(f"CREATE INDEX ON {tmp_stg}_raw (match_key);")
            sql_statements.append(
                f"CREATE TEMP TABLE {tmp_stg}_banks ON COMMIT DROP AS "
                f"SELECT match_key, MAX(NULLIF(TRIM(pgm_aba), ''))::varchar(9) AS pgm_aba FROM {tmp_stg}_raw GROUP BY match_key;"
            )
            sql_statements.append(f"CREATE INDEX ON {tmp_stg}_banks (match_key);")
            sql_statements.append(
                f"CREATE TEMP TABLE {tmp_stg}_tiers ON COMMIT DROP AS "
                f"SELECT DISTINCT ON (sr.match_key, begin_balance) sr.match_key, "
                f"u.beg_raw::numeric(15,2) AS begin_balance, u.end_raw::numeric(15,2) AS end_balance, u.pct_raw::numeric(3,0) AS mmda_percentage "
                f"FROM {tmp_stg}_raw sr CROSS JOIN LATERAL UNNEST(sr.beg_arr, sr.end_arr, sr.pct_arr) WITH ORDINALITY AS u(beg_raw, end_raw, pct_raw, ord) "
                f"WHERE u.beg_raw IS NOT NULL ORDER BY sr.match_key, begin_balance, CASE WHEN COALESCE(u.end_raw, 0) > 0 THEN 0 ELSE 1 END, u.ord;"
            )
            sql_statements.append(f"CREATE INDEX ON {tmp_stg}_tiers (match_key);")
            ctes_prefix = ""
            stg_raw_ref = f"{tmp_stg}_raw"
            stg_banks_ref = f"{tmp_stg}_banks"
            stg_tiers_ref = f"{tmp_stg}_tiers"
        else:
            ctes_prefix = build_stg_ctes_sql(sch, item["rs_stg"], item["rt_stg"]) + ",\n"
            stg_raw_ref = "stg_raw"
            stg_banks_ref = "stg_banks"
            stg_tiers_ref = "stg_tiers"

        # --- PHASE A: Step 1 - Parent .cusip chunked JSONB update (matched + unmatched) ---
        for idx, (lo, hi) in enumerate(item["chunks"], start=1):
            range_cond = f"c.{q(cusipid_col)} BETWEEN {lo} AND {hi}"
            if mode == "mxstbl":
                join_cond = f"TRIM(c.{q(match_col)}::text) = sr.match_key"
                not_exists_join = f"TRIM(c.{q(match_col)}::text) = sb.match_key"
            else:
                join_cond = f"c.{q(match_col)} = sr.match_key"
                not_exists_join = f"c.{q(match_col)} = sb.match_key"
            sql_statements.append(f"""
-- [Phase A - Chunk {idx}/{len(item['chunks'])}] Update 3 JSONB columns for MATCHED rows
WITH {ctes_prefix}dedup_stg AS (
    SELECT DISTINCT ON (match_key)
        match_key,
        to_jsonb(beg_arr) AS exp_beg,
        to_jsonb(end_arr) AS exp_end,
        to_jsonb(pct_arr) AS exp_pct
    FROM {stg_raw_ref}
    ORDER BY match_key
)
UPDATE {parent_qname} c
SET begin_balance   = sr.exp_beg,
    end_balance     = sr.exp_end,
    mmda_percentage = sr.exp_pct
FROM dedup_stg sr
WHERE {range_cond}
  AND {join_cond}
  AND (
      c.begin_balance IS DISTINCT FROM sr.exp_beg
      OR c.end_balance IS DISTINCT FROM sr.exp_end
      OR c.mmda_percentage IS DISTINCT FROM sr.exp_pct
  );
""")
            sql_statements.append(f"""
-- [Phase A - Chunk {idx}/{len(item['chunks'])}] Update 3 JSONB columns for UNMATCHED rows
WITH {ctes_prefix}def_vals AS (
    SELECT
        to_jsonb(array_fill(0.00::numeric(15,2), ARRAY[5])) AS def_beg,
        to_jsonb(array_fill(9999999999999.99::numeric(15,2), ARRAY[5])) AS def_end,
        to_jsonb(array_fill(0::numeric(3,0), ARRAY[5])) AS def_pct
)
UPDATE {parent_qname} c
SET begin_balance   = d.def_beg,
    end_balance     = d.def_end,
    mmda_percentage = d.def_pct
FROM def_vals d
WHERE {range_cond}
  AND c.{q(match_col)} IS NOT NULL
  AND NOT EXISTS (
      SELECT 1 FROM {stg_banks_ref} sb
      WHERE {not_exists_join}
  )
  AND (
      c.begin_balance IS DISTINCT FROM d.def_beg
      OR c.end_balance IS DISTINCT FROM d.def_end
      OR c.mmda_percentage IS DISTINCT FROM d.def_pct
  );
""")

        # --- PHASE B: Step 2 - Child .cusip_amount_range chunked full-row upsert ---
        sql_statements.append(f"LOCK TABLE {child_qname} IN SHARE ROW EXCLUSIVE MODE;")
        if args.truncate:
            sql_statements.append(f"TRUNCATE TABLE {child_qname};")
        elif args.replace:
            sql_statements.append(f"DELETE FROM {child_qname} WHERE {q(createdby_real)} = {lit(_dm.TAG)};")

        s_col_c = q(tcols["seqid"][0])
        b_col_c = q(tcols["begin_balance"][0])
        e_col_c = q(tcols["end_balance"][0])
        m_col_c = q(tcols["mmda_percentage"][0])
        ins_cols = [s_col_c, b_col_c, e_col_c, m_col_c] + [q(a[0]) for a in audit_fields]
        ins_cols_str = ", ".join(ins_cols)
        audit_exprs_str = (", " + ", ".join(a[2] for a in audit_fields)) if audit_fields else ""

        # an UPDATE sets the data columns + modifiedby / modifieddate (docs/audit_columns.md)
        mod_sets = [f"{q(c)} = {e}" for c, e in _dm.update_audit(item["child_cols"])]
        mod_sql = (", " + ", ".join(mod_sets)) if mod_sets else ""

        seq_expr_sql = f"c.{q(parent_seq_col)}::{seq_cast}"
        seq_filter_sql = f"c.{q(parent_seq_col)} IS NOT NULL"

        for idx, (lo, hi) in enumerate(item["chunks"], start=1):
            range_cond = f"c.{q(cusipid_col)} BETWEEN {lo} AND {hi}"
            c_cte = build_child_resolved_cte(
                sch,
                parent_qname,
                seq_expr_sql,
                match_col,
                seq_filter_sql,
                stg_tiers_ref=stg_tiers_ref,
                stg_banks_ref=stg_banks_ref,
                range_clause=range_cond,
            )
            if not args.truncate and not args.replace:
                sql_statements.append(f"""
-- [Phase B - Chunk {idx}/{len(item['chunks'])}] Full-row UPDATE on composite key (seqid, begin_balance)
WITH {ctes_prefix}{c_cte}
UPDATE {child_qname} t
SET {e_col_c} = r.end_balance,
    {m_col_c} = r.mmda_percentage{mod_sql}
FROM resolved_rows r
WHERE t.{s_col_c} = r.seqid
  AND t.{b_col_c} = r.begin_balance
   AND (
      t.{e_col_c} IS DISTINCT FROM r.end_balance
      OR t.{m_col_c} IS DISTINCT FROM r.mmda_percentage
  );
""")
            where_not_exists = ""
            if not args.truncate and not args.replace:
                where_not_exists = f"""
WHERE NOT EXISTS (
    SELECT 1 FROM {child_qname} t
    WHERE t.{s_col_c} = r.seqid
      AND t.{b_col_c} = r.begin_balance
)"""
            sql_statements.append(f"""
-- [Phase B - Chunk {idx}/{len(item['chunks'])}] Idempotent INSERT (no duplicates)
WITH {ctes_prefix}{c_cte}
INSERT INTO {child_qname} ({ins_cols_str})
SELECT
    r.seqid, r.begin_balance, r.end_balance, r.mmda_percentage{audit_exprs_str}
FROM resolved_rows r{where_not_exists};
""")

                # --- PHASE C: Step 3 - Drop begin_balance, end_balance, mmda_percentage from parent ---
        sql_statements.append(f"""
-- [Phase C] Drop temporary JSONB columns from parent after child insert/upsert
{build_parent_drop_ddl_sql(item['rs_p'], item['rt_p'])}
""")
        sql_statements.append(
            f"SELECT '{sch}' AS schema, 'Phase A->B->C complete' AS status, count(*) AS child_count FROM {child_qname};"
        )

    sql_statements.append("\nCOMMIT;")
    sql_file = os.path.join(base_out, "load.sql")
    with open(sql_file, "w", encoding="utf-8") as f:
        f.write("\n".join(sql_statements) + "\n")

    print(f"[*] Generated single multi-schema SQL transaction script: {sql_file}")
    print(f"    - Summary CSV : {summary_file}")
    print(f"    - Preview CSV : {preview_file} (sample up to {args.preview_limit}/schema)")
    print(f"    - Load SQL    : {sql_file}")
    print("-" * 80)
    print(" SAMPLE PREVIEW OF CHILD RECORDS (First 5):")
    for row in all_preview_rows[:5]:
        print(
            f"   Schema: {row['schema']:<10} | SeqID: {row['seqid']:<8} | "
            f"BegBal: {row['begin_balance']:<10} | EndBal: {row['end_balance']:<16} | "
            f"MMDA%: {row['mmda_percentage']:<4} | {row['rule_source']} | {row['action']}"
        )
    print("-" * 80)

    if not args.execute:
        RESULT.update(child_inserts=0, child_updates=0, would_insert=total_child_inserts, would_update=total_child_updates,
                      parent_updates=total_parent_updates, schemas=len(valid_schemas_data), dry_run=True)
        print("[!] DRY RUN COMPLETED SUCCESSFULLY: No database mutations were made.")
        print("    To execute Phase A -> Phase B -> Phase C in 1 transaction, rerun with: --execute")
        return

    if not valid_schemas_data:
        print("[-] EXECUTION HALTED: No valid schemas found.")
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
        print(f"    Error details: {(run_result.stderr or run_result.stdout).strip()[-800:]}")
        sys.exit(1)

    RESULT.update(child_inserts=total_child_inserts, child_updates=total_child_updates, parent_updates=total_parent_updates,
                  schemas=len(valid_schemas_data), dry_run=False)
    print("[+] TRANSACTION COMMITTED SUCCESSFULLY!")
    print(run_result.stdout.strip())
    print(f"    Log written to: {log_file}")
    run_post_load_comparison(
        dst_db, valid_schemas_data, args.host, args.port, args.user, args.password, base_out, is_same_db
    )


if __name__ == "__main__":
    main()
    print(_dm.result_line(dict(RESULT, model=SWEEP_MODEL["name"])))
