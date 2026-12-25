#!/usr/bin/env python3
"""
=============================================================================
track_vsam/vsam_04_generate_ddl.py - Step 04: PostgreSQL DDL Generation
=============================================================================
Generates valid PostgreSQL DDL for all VSAM target tables using:
  - Column metadata from Step 01 (copybook_extracts.csv) or Step 03 profile
  - Table/schema mapping from Step 02 (load_matrix.csv)
  - Profile (including schema_col & key columns) from Step 03 (type_gate.json)

Columns and types come from the copybook, with the type decisions of Step 03 and the type_overrides sheet on top. The key of a table is the
korg_overrides row, else the `pkey` column of the mapping sheet. Only `--agile-mode infer` (AGILETIC) takes columns, types and keys from the data.

Generates (with --layer in a folder per layer, gen_ddl/<layer>/):
  - track_vsam/outputs/gen_ddl/<schema>.sql      (CREATE SCHEMA + CREATE TABLE)
  - track_vsam/outputs/gen_ddl/all_tables.sql    (all tables combined)
  - track_vsam/outputs/gen_ddl/<schema>_pk.sql  (ALTER TABLE ADD PRIMARY KEY)
  - track_vsam/outputs/gen_ddl/all_pk.sql       (all pk constraints combined)
  - track_vsam/outputs/gen_ddl/pk_plan.csv      (schema, table, key columns of every planned key)
  - track_vsam/reports/<db>_vsam_04_generate_ddl_report_<ts>.xlsx
=============================================================================
"""
import engine.core.sweep_audit as sweep_audit
import sys
import re
import json
import shutil
import argparse
from pathlib import Path
import pandas as pd

from engine.core.sweep_common import (
    log_summary,
    VSAM_OUTPUTS_DIR,
    VSAM_GEN_DDL_DIR,
    VSAM_REPORTS_DIR,
    get_logger,
    get_timestamp,
    get_db_name,
    generate_excel_report,
    run_psql,
    q,
    norm_col,
)
from track_vsam.common_colmap import effective_columns_meta
from engine.core.sweep_common import layer_dir
from engine.core.sweep_ddlfrag import FragmentStore
from engine.core.sweep_merge import write_text_file
from engine.evolution.sweep_migrate import CTL_ALL_SQL
from engine.core.sweep_targeting import add_targeting_args, selector_or_exit, validate_or_exit
from engine.pipeline.sweep_layers import add_layer_arg, ensure_layer
from track_vsam.vsam_common import get_all_active_schemas, get_korg_override_pkey, load_csv_safe, OUT
from track_vsam.common_mapping import resolve_type_overrides
from track_vsam.common_types import add_agile_arg, is_agiletic as is_agiletic_company, resolve_agile_mode

logger = get_logger("vsam_04_generate_ddl", "vsam_04_generate_ddl")

AUDIT_COLS = sweep_audit.create_table_lines()      # the six canonical audit columns (sweep_audit)

CTL_DDL = CTL_ALL_SQL      # control schema objects (oracle_load_log / vsam_load_log, rejects, delta registry ...)


AUDIT_COL_NAMES = set(sweep_audit.AUDIT_NAMES)


def build_table_ddl(schema, table, columns, key_cols):
    """
    Returns (pre_load_sql, post_load_sql) tuple.
    pre_load: CREATE TABLE without PK constraint.
    post_load: ALTER TABLE ADD CONSTRAINT pk.
    Deduplicates column names (case-insensitive) — first occurrence wins.
    A data column named like one of the six audit columns is NOT skipped: its data is loaded into the canonical column (7.0.0).
    """
    col_lines = []
    seen_cols = set()  # normalised names already emitted
    for c in columns:
        if c.get("is_filler") == "YES":
            continue
        col_name_raw = norm_col(c.get("col_name", ""))
        if not col_name_raw:
            continue
        if col_name_raw in seen_cols:
            logger.warning(
                "Duplicate column '%s' in %s.%s — keeping first occurrence, skipping duplicate.",
                col_name_raw, schema, table
            )
            continue
        # Reserve audit column names for the audit block below
        if col_name_raw in AUDIT_COL_NAMES:      # a source column named like an audit column KEEPS its data: it is the canonical column
            seen_cols.add(col_name_raw)
            continue
        seen_cols.add(col_name_raw)
        col_type = c.get("sql_type") or "text"
        col_lines.append(f"  {q(col_name_raw)} {col_type}")

    col_lines.extend(AUDIT_COLS)

    pre_sql = (
        f"CREATE TABLE IF NOT EXISTS {q(schema)}.{q(table)} (\n"
        + ",\n".join(col_lines)
        + "\n);\n"
        + sweep_audit.trigger_sql(schema, table)
    )

    post_sql = ""
    if key_cols:
        pk_name = q(f"pk_{table}")
        pk_def = ", ".join(q(k) for k in key_cols)
        post_sql = (
            f"ALTER TABLE {q(schema)}.{q(table)}\n"
            f"  ADD CONSTRAINT {pk_name} PRIMARY KEY ({pk_def});"
        )

    return pre_sql, post_sql


def _add_fragment(bucket, schema, table, sql):
    """Collects the distinct statements generated for one (schema, table) during the run."""
    stmts = bucket.setdefault((schema, table), [])
    if sql not in stmts:
        stmts.append(sql)


def main():
    parser = argparse.ArgumentParser(description="Step 04: Generate PostgreSQL DDL for VSAM tables.")
    parser.add_argument("--execute", action="store_true", help="Apply pre-load DDL to PostgreSQL immediately")
    parser.add_argument("--bg", action="store_true", help="Run in background")
    add_agile_arg(parser)
    add_targeting_args(parser, company=True)
    add_layer_arg(parser)
    args = parser.parse_args()
    sel = selector_or_exit(args, logger)
    try:
        agile_mode = resolve_agile_mode(args.agile_mode)
    except ValueError as e:
        logger.error(f"Invalid selection: {e}")
        sys.exit(2)
    ensure_layer(args, logger, required=bool(args.execute), db=bool(args.execute), ddl_what="Step 04 (generate DDL)")
    store = FragmentStore(layer_dir(VSAM_OUTPUTS_DIR / "ddl_fragments"))

    logger.info("=" * 75)
    logger.info("SWEEP VSAM MIGRATION - STEP 04: TARGET DDL GENERATION")
    logger.info("=" * 75)

    # Load Step 02 load matrix
    lm_file = OUT / "vsam_02_load_matrix.csv" if (OUT / "vsam_02_load_matrix.csv").exists() else OUT / "load_matrix.csv"
    lm = load_csv_safe(lm_file)
    if sel.filtered and not lm.empty:
        validate_or_exit(sel.validate_companies, lm["source_company"].astype(str).unique(), what="the load matrix", logger=logger)
        validate_or_exit(sel.validate_tables, list(zip(lm["target_schema"], lm["target_table"])), what="the load matrix", logger=logger)

    # Load Step 01 copybook extracts
    cb_csv = OUT / "vsam_01_copybook_extracts.csv"
    cb_meta = {}  # copybook_name_upper -> [field_dict]
    if cb_csv.exists():
        cb_df = pd.read_csv(cb_csv, dtype=str).fillna("")
        for cb_name, grp in cb_df.groupby("copybook_file"):
            cb_key = cb_name.upper().split(".")[0]
            cb_meta[cb_key] = grp.to_dict(orient="records")

    # Load Step 03 profile (for schema_col and pk_valid info)
    tg_file = OUT / "vsam_03_type_gate.json"
    tg_prof = {}
    if tg_file.exists():
        tg_prof = json.loads(tg_file.read_text(encoding="utf-8"))

    # --agile-mode must be the one Step 03 profiled the AGILETIC sources with (the columns, types and key of an inferred source come from that profile)
    recorded = {str(v.get("agile_mode")) for k, v in tg_prof.items() if isinstance(v, dict) and "|" in k and " | " not in k
                and is_agiletic_company(k.split("|", 1)[0]) and v.get("agile_mode") in ("cpy", "infer")}
    if recorded and recorded != {agile_mode}:
        logger.error(f"--agile-mode {agile_mode} differs from the mode Step 03 recorded for the AGILETIC sources ({', '.join(sorted(recorded))}): "
                     f"re-run Step 03 with --agile-mode {agile_mode} (python3 sweep.py vsam type-gate --agile-mode {agile_mode}), or run Step 04 with the recorded mode")
        sys.exit(1)
    logger.info(f"AGILETIC mode: {agile_mode}")

    # Prepare output directories (nothing is cleaned: a targeted run must not destroy the DDL of other tables)
    VSAM_GEN_DDL_DIR.mkdir(parents=True, exist_ok=True)
    full = not sel.filtered
    if full:      # legacy folders of older versions
        for obsolete_dir in [VSAM_OUTPUTS_DIR / "pre_load", VSAM_OUTPUTS_DIR / "post_load"]:
            if obsolete_dir.exists():
                try:
                    shutil.rmtree(obsolete_dir)
                    logger.info(f"Removed legacy directory: {obsolete_dir}")
                except OSError as e:
                    logger.debug(f"Could not remove {obsolete_dir}: {e}")

    src_col = "source_filename" if "source_filename" in lm.columns else "source_file"
    targets = lm.drop_duplicates(["target_schema", "target_table"])
    if sel.filtered:
        companies_of = lm.groupby(["target_schema", "target_table"])["source_company"].apply(lambda x: {str(v).upper() for v in x})
        targets = targets[[sel.matches(r.target_schema, r.target_table)
                           and (not sel.companies or bool(companies_of[(r.target_schema, r.target_table)] & sel.companies))
                           for r in targets.itertuples()]]
    if sel.dry_run:
        for r in targets.itertuples():
            logger.info(f"[dry-run] would generate DDL for {r.target_schema}.{r.target_table}")
        logger.info(f"[dry-run] {sel.describe()}: DDL of {len(targets)} table(s); nothing written")
        return True
    per_schema_pre = {}   # schema -> [pre_sql, ...]   (this run's tables)
    per_schema_post = {}  # schema -> [post_sql, ...]
    frag_pre, frag_post = {}, {}       # (schema, table) -> [distinct statements]
    manifest_entries = {}
    report = []

    for r in targets.itertuples():
        schema = r.target_schema
        table = r.target_table

        # Find the source company and source file for this target
        src_rows = lm[(lm["target_schema"] == schema) & (lm["target_table"] == table)]
        if src_rows.empty:
            report.append({
                "schema": schema, "table": table, "status": "SKIPPED",
                "columns_count": 0, "pk_cols": "", "schema_col": "", "detail": "No source rows in load matrix"
            })
            continue

        # Get copybook name
        cb_name_raw = src_rows["copybook_map"].iloc[0] if "copybook_map" in src_rows.columns else ""
        cb_key = cb_name_raw.upper().split(".")[0] if cb_name_raw else ""
        columns_meta = cb_meta.get(cb_key, [])

        # Get key columns from load matrix
        key_cols_raw = src_rows["key_columns"].iloc[0] if "key_columns" in src_rows.columns else ""
        key_cols = [norm_col(c.strip()) for c in re.split(r"[,;+]", key_cols_raw) if c.strip()] if key_cols_raw else []

        # Get schema_col and dynamic type_overrides from Step 03 profile
        co = src_rows["source_company"].iloc[0]
        src = src_rows[src_col].iloc[0]
        tg = tg_prof.get(f"{co}|{src}", {})
        schema_col = tg.get("schema_col")
        type_overrides = tg.get("type_overrides", {})

        cb_display = cb_name_raw if (cb_name_raw and cb_name_raw.upper() != "NO_COPYBOOK") else "NO_COPYBOOK"
        sc_display = schema_col if (schema_col and schema_col.upper() != "NO_KORG") else "NO_KORG"

        # Check for AGILETIC source company
        is_agiletic = is_agiletic_company(co) and agile_mode == "infer"      # cpy (default): handled like every other company

        # A key is planned ONLY when it comes from the `pkey` column of copybook_mapping (Step 02: every key column an ACCEPTED match,
        # already in the load matrix) or from korg_overrides (which wins). Nothing is guessed and Step 03's profile is never a source
        # of keys; a source without a trusted key is created (and loaded) without a primary key.
        if is_agiletic:
            # --agile-mode infer: Step 03 profile -> Step 04 DDL -> database. The key is the one Step 03 found valid (the korg_overrides row, else the unique
            # combination found in the data, tag AUTO_DISCOVERED); the copybook key is ignored.
            key_cols = [norm_col(c) for c in (tg.get("pk_cols") or [])] if tg.get("pk_valid") else []
        if not key_cols:
            first_fn = src_rows["s3_filename"].iloc[0] if "s3_filename" in src_rows.columns else ""
            key_cols = get_korg_override_pkey(co, src, first_fn)
        key_tag = f"AUTO_DISCOVERED({len(key_cols)})" if (is_agiletic and key_cols and tg.get("pk_source") == "AUTO_DISCOVERED") else ""

        if is_agiletic:
            # For AGILETIC: directly create column names and datatype inferred from CSV in Step 03
            columns_meta = tg.get("columns", [])
        elif columns_meta:
            # Step 02 column map: columns named per --tbl-col, datatype from the mapped copybook column.
            # Sources that share this table contribute their columns too (union, first occurrence wins).
            merged, seen = [], set()
            src_pairs = src_rows[["source_company", src_col]].drop_duplicates().itertuples(index=False)
            for co_i, src_i in src_pairs:
                for c in effective_columns_meta(co_i, src_i, cb_meta.get(cb_key, [])):
                    if c["col_name"] not in seen:
                        seen.add(c["col_name"])
                        merged.append(c)
            columns_meta = merged
        elif not columns_meta:
            # When copybook is missing: retrieve columns inferred from file header in Step 03
            columns_meta = tg.get("columns", [])

        if not columns_meta:
            report.append({
                "schema": schema, "table": table, "status": "NO_COLUMNS",
                "columns_count": 0, "pk_cols": ", ".join(key_cols),
                "copybook": cb_display,
                "schema_col": sc_display,
                "detail": f"No copybook metadata or file header columns found for '{cb_display}'"
            })
            continue

        # Final type of a column: the type_overrides SHEET (a person decided) > the Step 03 data-driven decision > the standard copybook type.
        # The sheet is read here again, so a row added after Step 03 takes effect without re-running it.
        type_overrides = dict(type_overrides)
        all_cols = [c.get("col_name", "") for c in columns_meta]
        for co_i, src_i, fn_i in dict.fromkeys(zip(src_rows["source_company"], src_rows[src_col], src_rows["s3_filename"] if "s3_filename" in src_rows.columns else [""] * len(src_rows))):
            sheet = resolve_type_overrides(co_i, src_i, fn_i, all_cols)
            if sheet:
                type_overrides.update(sheet)
                logger.info(f"  [OVERRIDE_APPLIED] {schema}.{table}: type_overrides sheet fixes {', '.join(f'{c}->{t}' for c, t in sheet.items())}")

        # Apply the type decisions (data-driven + sheet)
        effective_cols = []
        for c in columns_meta:
            c_eff = dict(c)
            cn = c_eff.get("col_name", "")
            if cn in type_overrides:
                c_eff["sql_type"] = type_overrides[cn]
            effective_cols.append(c_eff)

        pre_sql, post_sql = build_table_ddl(schema, table, effective_cols, key_cols)
        if post_sql and key_tag:
            post_sql = f"-- key source: {key_tag}\n{post_sql}"
        per_schema_pre.setdefault(schema, []).append(pre_sql)
        _add_fragment(frag_pre, schema, table, pre_sql)
        if post_sql:
            per_schema_post.setdefault(schema, []).append(post_sql)
            _add_fragment(frag_post, schema, table, post_sql)

        # Provision table across ALL active schemas and 'bcs' fallback schema
        # (Ensures cross-company active schema records e.g. 110 in FDIC file have destination table ready)
        for act_s in get_all_active_schemas():
            act_tables = per_schema_pre.setdefault(act_s, [])
            act_pre_sql, act_post_sql = build_table_ddl(act_s, table, effective_cols, key_cols)
            if act_post_sql and key_tag:
                act_post_sql = f"-- key source: {key_tag}\n{act_post_sql}"
            if act_pre_sql not in act_tables:
                act_tables.append(act_pre_sql)
                _add_fragment(frag_pre, act_s, table, act_pre_sql)
                if act_post_sql:
                    per_schema_post.setdefault(act_s, []).append(act_post_sql)
                    _add_fragment(frag_post, act_s, table, act_post_sql)

        data_cols = [c for c in effective_cols if c.get("is_filler") != "YES"]
        pk_desc = (f"pk={','.join(key_cols)}" + (f" ({key_tag})" if key_tag else "")) if key_cols else "NO_PK"
        status_desc = "DDL_OK" if key_cols else "DDL_OK (NO_PK)"
        report.append({
            "schema": schema, "table": table, "status": status_desc,
            "columns_count": len(data_cols),
            "pk_cols": ", ".join(key_cols) if key_cols else "NONE",
            "copybook": cb_display,
            "schema_col": sc_display,
            "detail": f"{pk_desc} | korg={sc_display} | copybook={cb_display}"
        })

    # Per-table fragments (only this run's tables), then the per-schema scripts assembled from ALL fragments
    for (sch, tbl), stmts in frag_pre.items():
        kinds = ["pre"] if store.write(sch, tbl, "pre", "\n\n".join(stmts) + "\n") else []
        if store.write(sch, tbl, "pk", "\n\n".join(frag_post.get((sch, tbl), [])) + "\n" if frag_post.get((sch, tbl)) else ""):
            kinds.append("pk")
        manifest_entries[f"{sch}.{tbl}"] = {"schema": sch, "table": tbl, "kinds": kinds}
    if full:
        pruned = store.prune(set(frag_pre))
        if pruned:
            logger.info(f"full run: removed {pruned} stale DDL fragment(s)")
    store.record(manifest_entries, full=full)
    touched = sorted({s_ for s_, _ in frag_pre}) if not full else store.schemas()
    for s_ in touched:
        store.assemble(s_, "pre", f"CREATE SCHEMA IF NOT EXISTS {q(s_)};\n\n", VSAM_GEN_DDL_DIR / f"{s_}.sql")
        store.assemble(s_, "pk", "", VSAM_GEN_DDL_DIR / f"{s_}_pk.sql")
    all_pre_sql = [CTL_DDL] + [(VSAM_GEN_DDL_DIR / f"{s_}.sql").read_text(encoding="utf-8") for s_ in store.schemas()
                               if (VSAM_GEN_DDL_DIR / f"{s_}.sql").exists()]
    all_post_sql = [t for t in ((VSAM_GEN_DDL_DIR / f"{s_}_pk.sql").read_text(encoding="utf-8") for s_ in store.schemas()
                                if (VSAM_GEN_DDL_DIR / f"{s_}_pk.sql").exists()) if t.strip()]

    all_pre_file = VSAM_GEN_DDL_DIR / "all_tables.sql"
    write_text_file(all_pre_file, "\n".join(all_pre_sql))
    write_text_file(VSAM_GEN_DDL_DIR / "vsam_04_all.sql", "\n".join(all_pre_sql))

    all_post_file = VSAM_GEN_DDL_DIR / "all_pk.sql"
    if all_post_sql:
        write_text_file(all_post_file, "\n".join(all_post_sql))
        write_text_file(VSAM_GEN_DDL_DIR / "vsam_04_all_pk.sql", "\n".join(all_post_sql))
    else:
        empty_note = "-- No primary keys: tables without a copybook / override key load keyless (snapshot replace).\n"
        write_text_file(all_post_file, empty_note)
        write_text_file(VSAM_GEN_DDL_DIR / "vsam_04_all_pk.sql", empty_note)

    # 8.01: the planned keys as a table (schema, table, key_columns), for a quick look and for scripts; Step 06 load-obj creates them
    pk_re = re.compile(r'ALTER TABLE\s+"([^"]+)"\."([^"]+)"\s+ADD CONSTRAINT\s+"[^"]+"\s+PRIMARY KEY\s*\(([^)]*)\)')
    plan = [{"schema": m.group(1), "table": m.group(2), "key_columns": ", ".join(c.strip().strip('"') for c in m.group(3).split(","))}
            for text in all_post_sql for m in pk_re.finditer(text)]
    write_text_file(VSAM_GEN_DDL_DIR / "pk_plan.csv",
                    pd.DataFrame(sorted(plan, key=lambda r: (r["schema"], r["table"])), columns=["schema", "table", "key_columns"]).to_csv(index=False))

    ts = get_timestamp()
    report_file = VSAM_REPORTS_DIR / f"{get_db_name()}_vsam_04_generate_ddl_report_{ts}.xlsx"
    VSAM_REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    generate_excel_report(report_file, {
        "DDL_Summary": report,
        "GeneratedSchemas": [
            {"schema": s, "table_count": len(t), "has_pk": s in per_schema_post}
            for s, t in per_schema_pre.items()
        ]
    })

    logger.info(f"DDL generated: {len(per_schema_pre)} schemas, {sum(len(v) for v in per_schema_pre.values())} tables.")
    logger.info(f"Tables DDL file : {all_pre_file}")
    logger.info(f"PK DDL file     : {all_post_file}")
    logger.info(f"Excel Report    : {report_file}")

    if args.execute:
        logger.info("Executing pre-load DDL in PostgreSQL...")
        if full:
            run_psql(all_pre_file, is_file=True)
        else:      # a targeted run applies only its own tables
            run_psql(CTL_DDL + "\n" + "\n".join(store.script_for(s_, "pre", sorted(t_ for ss_, t_ in frag_pre if ss_ == s_)) for s_ in touched))
        logger.info("[+] Pre-load DDL executed successfully.")
    else:
        logger.info("Dry run complete. Use --execute or 'sweep.py vsam apply-ddl' to provision tables.")

    # distinct (schema, table) pairs of THIS run: a table that several sources feed is one table, and its key is one key
    items = [("schemas generated", len({sc for sc, _ in frag_pre})),
             ("tables generated", len(frag_pre)),
             ("PKs generated", len(frag_post))]
    n_skipped = sum(1 for r in report if r["status"] not in ("DDL_OK", "DDL_OK (NO_PK)"))
    if n_skipped:
        items.append(("sources skipped (no columns)", n_skipped))
    log_summary(logger, f"VSAM step 4 ({Path(__file__).name})", items)


if __name__ == "__main__":
    sys.exit(0 if main() is not False else 1)
