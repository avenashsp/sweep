#!/usr/bin/env python3
"""
=============================================================================
track_vsam/vsam_06_apply_obj.py - Step 06: Apply Primary Keys (apply-obj)
=============================================================================
Creates the primary keys of the VSAM tables. OPTIONAL: skip this step and every table stays keyless (Step 07 then replaces each table by the
new snapshot, rejecting only records that are completely empty). Run it later, for the tables you choose, to key them.

Which keys: only the planned ones from Step 04 (the `pk` fragments): the key of the korg_overrides sheet if the table has one (it wins), else the `pkey`
column of the copybook_mapping sheet. Nothing is detected or guessed; a table with no key in either stays keyless.

  --tables a,b          only these tables            (table or schema.table)
  --exclude x,y         leave these tables keyless   (alias of --exclude-tables; applied after --tables)
  --schemas s           only tables in these schemas
  --dry-run             check and list what would happen, create nothing

A key cannot be created when the table already holds duplicate keys or NULLs in a key column: that table stays keyless, the reason is logged (how
many NULL rows / duplicated key values) and the other tables continue (exit code 1). Re-running is safe: a table that has the planned key is left
alone, a table with a different key is reported and never changed.

Once a table has its key, Step 07 loads only the valid records and upserts them (NULL / blank / sentinel key records and completely empty records
are rejected; of a repeated key the last record wins).

Generates:
  - reports/vsam/<db>_vsam_06_apply_obj_report_<ts>.xlsx
=============================================================================
"""
import argparse
import sys
from pathlib import Path

from engine.core.sweep_common import (
    VSAM_OUTPUTS_DIR, VSAM_REPORTS_DIR, generate_excel_report, get_db_name, get_logger, get_timestamp, layer_dir, log_summary,
)
from engine.core.sweep_ddlfrag import FragmentStore
from engine.core.sweep_targeting import add_targeting_args, selector_or_exit, validate_or_exit
from engine.evolution.sweep_fwd_ddl import load_fe_changes
from engine.pipeline.sweep_layers import add_layer_arg, ensure_layer, restrict_to_manifest
from engine.pipeline.sweep_objlog import log_objects
from track_vsam.common_pk import apply_primary_keys

logger = get_logger("vsam_06_apply_obj", "vsam_06_apply_obj")


def main():
    parser = argparse.ArgumentParser(description="Step 06: Create the primary keys of the VSAM tables (optional; skip it and every table stays keyless).")
    parser.add_argument("--exclude", "--exclude-tables", dest="exclude_tables", metavar="TABLES",
                        help="Comma-separated tables that stay keyless (same syntax as --tables; applied after --tables)")
    parser.add_argument("--bg", action="store_true", help="Run in background")
    add_targeting_args(parser, schema_alias=True)
    add_layer_arg(parser)
    args = parser.parse_args()
    sel = selector_or_exit(args, logger)
    layer = ensure_layer(args, logger, ddl_what="Step 06 (apply primary keys)")
    store = FragmentStore(layer_dir(VSAM_OUTPUTS_DIR / "ddl_fragments"))
    known = [(sc, t) for sc in store.schemas() for t in store.tables(sc) if store.read(sc, t, "pk").strip()]
    all_tables = [(sc, t) for sc in store.schemas() for t in store.tables(sc)]
    if not all_tables:
        logger.error("No per-table DDL found; run 'sweep.py vsam gen-ddl' first (Step 04 plans the keys)")
        sys.exit(1)
    validate_or_exit(sel.validate_tables, all_tables, what="the generated DDL", logger=logger)
    manifest_driven = layer is not None and layer.manifest_path.exists()
    candidates = [(sc, t) for sc, t in known if sel.matches(sc, t)]
    if manifest_driven:
        candidates = restrict_to_manifest(layer, candidates, logger, "primary keys")
    fe = load_fe_changes()
    for sc, t in [(sc, t) for sc, t in candidates if fe.table_dropped(sc, t)]:
        logger.info(f"FE_CHANGED: {sc}.{t} was dropped by {fe.dropped_tables[(sc, t)]}; no key is created")
    targets = [(sc, t) for sc, t in candidates if not fe.table_dropped(sc, t)]
    excluded = len(known) - len(candidates)

    logger.info("=" * 75)
    logger.info("SWEEP VSAM MIGRATION - STEP 06: APPLY PRIMARY KEYS (apply-obj)")
    logger.info("=" * 75)
    logger.info(f"{len(known)} table(s) have a planned key (Step 04); {len(targets)} selected" + (f", {excluded} left keyless by the selection" if excluded else "")
                + ("  [dry run: nothing is created]" if sel.dry_run else ""))
    results = apply_primary_keys(store, targets, dry_run=sel.dry_run)
    for r in results:
        name = f"{r['schema']}.{r['table']}"
        if r["status"] == "APPLIED":
            logger.info(f"{'WOULD APPLY' if sel.dry_run else 'APPLIED'} primary key ({r['columns']}) on {name}")
        elif r["status"] == "EXISTS":
            logger.info(f"EXISTS {name}: the planned key ({r['columns']}) is already in place")
        elif r["status"] == "BLOCKED":
            logger.warning(f"PK_NOT_APPLIED {name}: {r['message']}")
        else:
            logger.error(f"{r['status']} {name}: {r['message']}")
    if not sel.dry_run:
        log_objects([{"object_type": "PK", "schema": r["schema"], "name": f"pk_{r['table']}", "table_schema": r["schema"], "table_name": r["table"], "stage": "pk",
                      "status": "SKIPPED_ALREADY_EXISTS" if r["status"] == "EXISTS" else r["status"], "message": r["message"]} for r in results],
                    "vsam", layer.name if layer is not None else None)

    failed = [r for r in results if r["status"] in ("FAILED", "TABLE_MISSING", "DIFFERENT_KEY")]
    report_file = VSAM_REPORTS_DIR / f"{get_db_name()}_vsam_06_apply_obj_report_{get_timestamp()}.xlsx"
    VSAM_REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    generate_excel_report(report_file, {"PrimaryKeys": results or [{"schema": "", "table": "", "columns": "", "status": "no key planned / selected", "message": ""}]})
    logger.info(f"Excel Report: {report_file}")

    def n(*st):
        return sum(1 for r in results if r["status"] in st)
    summary = [("tables with a planned key", len(known)),
               ("  selected", len(targets)),
               ("  left keyless by --tables / --exclude", excluded),
               ("keys created" if not sel.dry_run else "keys that would be created", n("APPLIED")),
               ("keys already in place", n("EXISTS")),
               ("keys not applied: data holds duplicates / NULLs (table stays keyless)", n("BLOCKED")),
               ("keys failed", len(failed))]
    for status, label in (("FAILED", "  the database refused the key"), ("DIFFERENT_KEY", "  the table has a different key"),
                          ("TABLE_MISSING", "  the table does not exist (run Step 05)")):
        if n(status):
            summary.append((label, n(status)))
    log_summary(logger, f"VSAM step 6 ({Path(__file__).name})", summary)
    return not failed


if __name__ == "__main__":
    sys.exit(0 if main() is not False else 1)
