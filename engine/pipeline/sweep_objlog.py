#!/usr/bin/env python3
"""
sweep_objlog.py - sweep_ctl.object_log: ONE row for every object a run looked at (7.5.0).

Table-level objects (Oracle Step 07, VSAM Step 05): PK, UNIQUE (AK), FK, CHECK, INDEX, TRIGGER and the alter / validate statements.
Schema-level objects (`layers schema-obj`): type, sequence, function, procedure, view, materialized_view.
Applied, failed AND skipped objects all get a row (status APPLIED / FAILED / SKIPPED_* / UP_TO_DATE ...), so the log shows the full set of a run.
A run writes its rows with ONE INSERT per 500 rows and never fails because of the log: a database that was not migrated only produces a warning.
"""
from engine.core.sweep_common import CTL_SCHEMA, get_logger, lit, run_psql
from engine.core.sweep_merge import current_run_id

logger = get_logger("sweep_objlog", to_file=False)

_COLUMNS = ("track, layer, object_type, schema_name, name, table_schema, table_name, status, message, ddl_sha, run_id, stage, duration_sec")
CHUNK = 500


def _row_sql(r, track, layer, run_id):
    def t(key):
        v = r.get(key)
        return lit(str(v)) if v not in (None, "") else "NULL"
    dur = r.get("duration_sec")
    return ("(" + ", ".join([lit(track), lit(layer or "-"), lit(str(r.get("object_type") or "")), lit(str(r.get("schema") or "")), lit(str(r.get("name") or "")),
                             t("table_schema"), t("table_name"), lit(str(r.get("status") or "")), lit(str(r.get("message") or "")[:1000]),
                             lit(str(r.get("ddl_sha") or "")), lit(run_id), t("stage"),
                             f"{float(dur):.3f}" if isinstance(dur, (int, float)) else "NULL"]) + ")")


def log_objects(rows, track, layer=None):
    """rows: dicts {object_type, schema, name, status, message, ddl_sha, table_schema, table_name, stage, duration_sec}. Returns the number written."""
    rows = [r for r in rows if r.get("name") is not None]
    if not rows:
        return 0
    run_id, written = current_run_id(), 0
    try:
        for i in range(0, len(rows), CHUNK):
            part = rows[i:i + CHUNK]
            run_psql(f"INSERT INTO {CTL_SCHEMA}.object_log ({_COLUMNS}) VALUES\n" + ",\n".join(_row_sql(r, track, layer, run_id) for r in part) + ";")
            written += len(part)
    except Exception as e:                                          # the log never fails a load
        logger.warning(f"object_log: {written} of {len(rows)} row(s) written ({str(e).strip()[:200]}); run `python3 sweep.py migrate` if the schema version is old")
    return written
