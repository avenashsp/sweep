#!/usr/bin/env python3
"""
sweep_rejects.py - `sweep.py oracle|vsam load-rejects`: loads the rejected rows of sweep_ctl.load_rejects again (bronze only).

A reject entry holds the whole source row (row_data), so S3 is not read. One transaction per file and table:

    take the entries out of load_rejects -> raw staging -> the SAME checks as a normal load -> insert / upsert -> what is still wrong goes back to
    load_rejects with its new reason -> delta + registry (promote carries the rows on) -> load log + load_history

Left alone: DUP_IN_FILE (the last row of the key already won), VSAM records without a usable key or data (PK_BLANK, PK_SENTINEL, ALL_NULL) and the
sample rows of a file that failed completely (FILE_FAILED: the file itself has to be loaded again).
An old row never overwrites newer data: when a LATER run loaded another file of the table, only keys the table does not have are inserted (the others
stay as KEY_EXISTS), and the rows of a table without a key are skipped (that later delivery replaced the table).
"""
import argparse
import sys
import time
from typing import NamedTuple

import engine.core.sweep_audit as sweep_audit
import engine.core.sweep_common as sweep_common
from engine.core.sweep_common import ORACLE_LOAD_LOG_TABLE, VSAM_LOAD_LOG_TABLE, clip_error, get_logger, lit, q, query_db_dicts, run_psql_script
from engine.core.sweep_merge import current_run_id
from engine.core.sweep_targeting import Selector, SelectorError, parse_table_ref, split_list
from engine.pipeline.sweep_delta import ensure_delta_table
from engine.pipeline.sweep_insert_only import is_insert_only
from engine.pipeline.sweep_loadpipe import (HISTORY_TABLE, REJECT_TABLE, ensure_reject_table, history_insert_sql, load_table_meta,
                                            parse_output, probe_trigger_mode, record_history_failure, sequence_sql)

logger = get_logger("load_rejects", "load_rejects")
RETRY_TAG = "rejected rows loaded again"
KEY_EXISTS = "KEY_EXISTS"
NOT_RETRIED = {"oracle": ("DUP_IN_FILE",), "vsam": ("DUP_IN_FILE", "PK_BLANK", "PK_SENTINEL", "ALL_NULL")}
PSQL_OPTIONS = "-c synchronous_commit=off -c statement_timeout=0 -c lock_timeout=0"


class Skip(RuntimeError):
    """The rows of a file are left in load_rejects on purpose (not an error)."""


class Result(NamedTuple):
    status: str               # SUCCESS / DRY_RUN / SKIPPED / FAILED
    rows: int = 0
    loaded: int = 0
    unchanged: int = 0
    left: int = 0
    message: str = ""
    reasons: tuple = ()


def _where(track, alias="r"):
    a = f"{alias}."
    skip = ", ".join(lit(x) for x in NOT_RETRIED[track])
    return (f"COALESCE({a}track, 'oracle') = {lit(track)} AND {a}file_status = 'LOADED' AND {a}row_no IS NOT NULL AND {a}row_data IS NOT NULL "
            f"AND {a}reason NOT IN ({skip})")


def groups(track, sel, reasons=()):
    """[{schema, table, uri, n}] of the selected rejected rows; a row that broke several rules counts once."""
    why = f" AND r.reason IN ({', '.join(lit(x) for x in reasons)})" if reasons else ""
    rows = query_db_dicts(f"SELECT r.target_schema AS schema, r.target_table AS table, r.uri, count(DISTINCT r.row_no) AS n FROM {REJECT_TABLE} r "
                          f"WHERE {_where(track)}{why} GROUP BY 1, 2, 3 ORDER BY 1, 2, 3")
    return [dict(r, n=int(r["n"])) for r in rows if sel.matches(r["schema"], r["table"])]


def _mine(track, g):
    return f"{_where(track)} AND r.uri = {lit(g['uri'])} AND r.target_schema = {lit(g['schema'])} AND r.target_table = {lit(g['table'])}"


def take_sql(track, g, reasons=()):
    """Moves the selected entries into the temp table _src (one line per source row). A row picked by --reason is taken with ALL its entries."""
    why = f" AND r.reason IN ({', '.join(lit(x) for x in reasons)})" if reasons else ""
    return ("CREATE TEMP TABLE _src (row_no bigint, row_data jsonb) ON COMMIT DROP;\n"
            f"WITH pick AS (SELECT DISTINCT r.row_no FROM {REJECT_TABLE} r WHERE {_mine(track, g)}{why}), "
            f"d AS (DELETE FROM {REJECT_TABLE} r WHERE {_mine(track, g)} AND r.row_no IN (SELECT row_no FROM pick) RETURNING r.id, r.row_no, r.row_data) "
            "INSERT INTO _src SELECT DISTINCT ON (row_no) row_no, row_data FROM d ORDER BY row_no, id DESC;\n")


def fill_sql(raw, cols, bytea=()):
    """The raw staging table (text columns) from _src, keeping the record number of the file. A bytea value that was already decoded is hex again."""
    item = lambda c: f"regexp_replace(row_data->>{lit(c)}, '^\\\\x', '')" if c in bytea else f"row_data->>{lit(c)}"
    return (f"INSERT INTO {raw} (_row_no, {', '.join(q(c) for c in cols)}) OVERRIDING SYSTEM VALUE "
            f"SELECT row_no, {', '.join(item(c) for c in cols)} FROM _src ORDER BY row_no;\n")


def row_columns(track, g):
    return [r["k"] for r in query_db_dicts(f"SELECT DISTINCT k FROM {REJECT_TABLE} r CROSS JOIN LATERAL jsonb_object_keys(r.row_data) k "
                                           f"WHERE {_mine(track, g)} ORDER BY k")]


def origin(track, g):
    """
    (order, run id, later) of the file: its last normal load, and whether a LATER run loaded another file of the table. The files of one run count as
    one delivery (part files). Without a load_history row nobody knows, so the row is treated as an old one.
    """
    scope = f"target_table = {lit(g['table'])}" + ("" if track == "vsam" else f" AND target_schema = {lit(g['schema'])}")
    rows = query_db_dicts(f"SELECT id, uri, run_id FROM {HISTORY_TABLE} WHERE {scope} AND status = 'SUCCESS' AND source = 's3' "
                          f"AND COALESCE(message, '') NOT LIKE {lit(RETRY_TAG + '%')} ORDER BY id")
    mine = [r for r in rows if r["uri"] == g["uri"]]
    if not mine:
        return 0, None, True
    last = mine[-1]
    return int(last["id"]), last["run_id"], any(int(r["id"]) > int(last["id"]) and r["run_id"] != last["run_id"] for r in rows)


def guard_sql(stage, rej_head, tgt, key_cols, reason, detail, drop=""):
    """Staged rows whose key the table already has are not applied: they go back to load_rejects."""
    on = " AND ".join(f"t.{q(c)} = s.{q(c)}" for c in key_cols)
    return (f"WITH d AS (DELETE FROM {stage} s USING {tgt} t WHERE {on} RETURNING s._row_no, to_jsonb(s) - '_row_no'{drop} AS js) "
            f"INSERT INTO _rej SELECT {rej_head}_row_no, {lit(reason)}, {lit(detail)}, js FROM d;\n")


def _guard_text(g, late, key, track="oracle"):
    if is_insert_only(g["schema"], g["table"], track):
        return "DUPLICATE_KEY", f"already in the table: ({', '.join(key)})"
    return (KEY_EXISTS, f"a later file was loaded for this table: the existing row with this key ({', '.join(key)}) was kept") if late else (None, None)


def _finish(track, g, run_id, n):
    """Load log (rows loaded so far) and the load_history row. It keeps the run id of the original load: the rows belong to that delivery."""
    log = ORACLE_LOAD_LOG_TABLE if track == "oracle" else VSAM_LOAD_LOG_TABLE
    more = "" if track == "oracle" else f" AND target_schema = {lit(g['schema'])}"
    return (f"UPDATE {log} SET loaded_rows = COALESCE(loaded_rows, 0) + {n('inserted')} + {n('updated')} WHERE uri = {lit(g['uri'])}{more};\n"
            + history_insert_sql(track, "bronze", "s3", run_id or current_run_id(), g["uri"], g["schema"], g["table"], read=n("raw"), inserted=n("inserted"),
                                 updated=n("updated"), unchanged=n("unchanged"), rejected=n("rejected"), dup=n("dup"),
                                 message=f"{RETRY_TAG} (run {current_run_id()})"))


def _capture(g, full):
    return {"run_id": current_run_id(), "layer": "bronze", "full": full, "message": RETRY_TAG}


def oracle_script(g, reasons, trigger_mode, dry):
    from track_oracle import oracle_06_order as order
    from track_oracle.oracle_06_pipeline import csum, plan_load, staged_chunk, staged_epilogue, staged_prologue
    schema, table = g["schema"], g["table"]
    meta = load_table_meta(schema, table)
    if not meta["columns"]:
        raise RuntimeError(f"table {schema}.{table} does not exist")
    have = [c for c in row_columns("oracle", g) if c not in sweep_audit.DISCARD_COLUMNS]
    unknown = [c for c in have if c not in meta["columns"]]
    if unknown:
        raise RuntimeError(f"column(s) {', '.join(unknown)} of the rejected rows are not in {schema}.{table}")
    cols = [c for c in meta["columns"] if c in have]
    plan, problem = plan_load(meta, cols)
    if problem:
        raise RuntimeError(problem)
    _, run_id, late = origin("oracle", g)
    if not plan["arbiter"]:
        if order.oracle_key_state(schema, table) != order.KEYLESS:
            raise RuntimeError(f"{schema}.{table} has no primary key in PostgreSQL: apply the keys first (python3 sweep.py oracle load-obj)")
        if late:
            raise Skip("a later delivery replaced the whole table: these rows are out of date")
    guard, pk = "", plan["arbiter"]["cols"] if plan["arbiter"] else []
    reason, detail = _guard_text(g, late, pk) if pk else (None, None)
    if reason:
        guard = guard_sql("_stg", "", f"{q(schema)}.{q(table)}", pk, reason, detail)
    capture = None if dry else _capture(g, not pk)
    if capture and pk:
        ensure_delta_table(schema, table)
    script = (staged_prologue(schema, table, cols, meta, trigger_mode, take_sql("oracle", g, reasons))
              + fill_sql("_raw", cols)
              + staged_chunk(schema, table, cols, meta, plan, 0, None, capture=capture, guard_sql=guard)
              + staged_epilogue(schema, table, cols, meta, trigger_mode, g["uri"], _finish("oracle", g, run_id, csum), capture=capture,
                                post_sql="" if dry else sequence_sql(schema, table, meta), clear_rejects=False))
    return script


def vsam_script(g, reasons, trigger_mode, dry):
    from track_vsam.vsam_07_pipeline import build_unit_script
    schema, table = g["schema"], g["table"]
    meta = load_table_meta(schema, table)
    cols = meta["columns"]
    if not cols:
        raise RuntimeError(f"table {schema}.{table} does not exist")
    raw = row_columns("vsam", g)
    present = [c for c in cols if c in raw]
    pk = next((k["cols"] for k in meta["keys"] if k["primary"]), [])
    _, run_id, late = origin("vsam", g)
    if not pk and late:
        raise Skip("a later snapshot replaced the whole table: these rows are out of date")
    guard = ""
    reason, detail = _guard_text(g, late, pk, "vsam") if pk else (None, None)
    if reason:
        guard = guard_sql("_s0", f"0, {lit(schema)}, ", f"{q(schema)}.{q(table)}", pk, reason, detail, " - '_dest'")
    if not dry and pk:
        ensure_delta_table(schema, table)
    n = lambda kind: f"(SELECT COALESCE(sum(n), 0) FROM _c WHERE split_part(k, '|', 1) = '{kind}')"
    f = {"i": 0, "uri": g["uri"], "name": g["uri"].rsplit("/", 1)[-1], "raw_cols": raw, "present": present, "route_col": None, "dest": schema,
         "raw_sql": fill_sql("_raw0", raw, [c for c in present if cols[c]["type"] == "bytea"])}
    # sequence values are not rolled back with a transaction: a dry run must not touch them
    unit_cols = {c: dict(v, identity="", hasdef=False) for c, v in cols.items()} if dry else cols
    return build_unit_script({"table": table, "files": [f], "dests": [schema], "cols": unit_cols, "arbiter": pk, "route": [], "max_rejects": 0,
                              "replica": trigger_mode == "replica", "encoding": "UTF8", "capture": None if dry else _capture(g, not pk),
                              "pre_sql": take_sql("vsam", g, reasons), "guard_sql": guard, "append": True, "log_sql": _finish("vsam", g, run_id, n)})


def load_group(track, g, reasons, trigger_mode, dry):
    """One file of one table in ONE transaction; a dry run does exactly the same work and rolls it back."""
    begun = time.time()
    try:
        script = (oracle_script if track == "oracle" else vsam_script)(g, reasons, trigger_mode, dry)
        if dry:
            head, sep, tail = script.rpartition("COMMIT;")
            script = head + "ROLLBACK;" + tail
        res = run_psql_script(script, options=PSQL_OPTIONS)
        if res.returncode != 0:
            raise RuntimeError(clip_error(res.stderr or res.stdout or "psql failed"))
    except Skip as e:
        return Result("SKIPPED", rows=g["n"], left=g["n"], message=str(e))
    except RuntimeError as e:
        if not dry:
            record_history_failure(track, "bronze", "s3", current_run_id(), g["uri"], g["schema"], g["table"], f"{RETRY_TAG}: {clip_error(e)}", started=begun)
        return Result("FAILED", rows=g["n"], left=g["n"], message=clip_error(e))
    counts, summary, _rows = parse_output(res.stdout)
    total = lambda kind: sum(v for k, v in counts.items() if k.split("|")[0] == kind)
    return Result("DRY_RUN" if dry else "SUCCESS", total("raw"), total("inserted") + total("updated"), total("unchanged"), total("rejected") + total("dup"),
                  reasons=tuple((s["reason"], s.get("detail") or "", int(s["n"])) for s in summary))


def _in_order(track, found):
    """Parent tables first (Oracle: child rows need their parents), and the files of a table in the order they were loaded."""
    level = {}
    if track == "oracle":
        from track_oracle import oracle_06_order as order
        edges = order.extracted_edges()
        for child, parents in order.live_edges().items():
            edges[child] |= parents
        level = order.compute_levels([order.key_of(g["schema"], g["table"]) for g in found], edges)
    return sorted(found, key=lambda g: (level.get((g["schema"], g["table"]), 0), g["schema"], g["table"], origin(track, g)[0], g["uri"]))


def load_rejects(track, tables, schemas=None, reasons=(), dry_run=False):
    """Returns (results [(group, Result)], exit code)."""
    sel = Selector(tables=[parse_table_ref(t) for t in tables], schemas={s.lower() for s in split_list(schemas)})
    ensure_reject_table()
    found = _in_order(track, groups(track, sel, reasons))
    if not found:
        logger.info("No rejected rows to load again for this selection.")
        return [], 0
    trigger_mode, out = probe_trigger_mode(), []
    for g in found:
        r = load_group(track, g, reasons, trigger_mode, dry_run)
        out.append((g, r))
        text = f"{g['schema']}.{g['table']} <- {g['uri'].rsplit('/', 1)[-1]}"
        if r.status == "FAILED":
            logger.error(f"FAILED {text}: {r.message}")
        elif r.status == "SKIPPED":
            logger.warning(f"SKIPPED {text}: {r.rows:,} row(s) left in load_rejects - {r.message}")
        else:
            logger.info(f"{'[dry run] ' if dry_run else ''}{text}: {r.rows:,} rejected row(s), {r.loaded:,} {'would load' if dry_run else 'loaded'}, "
                        f"{r.unchanged:,} already identical in the table, {r.left:,} {'would stay' if dry_run else 'stay'} in load_rejects")
            for reason, detail, n in r.reasons:
                logger.info(f"    still rejected: {reason} {n:,} ({detail})")
    failed = sum(1 for _, r in out if r.status == "FAILED")
    logger.info(f"{'[dry run] nothing was changed. ' if dry_run else ''}Total: {sum(r.rows for _, r in out):,} row(s), "
                f"{sum(r.loaded for _, r in out):,} {'would load' if dry_run else 'loaded'}, {sum(r.left for _, r in out):,} "
                f"{'would stay' if dry_run else 'stay'} in load_rejects, {failed} file(s) failed")
    return out, 1 if failed else 0


def main():
    from engine.evolution.sweep_migrate import require_migrated
    from engine.pipeline.sweep_layers import add_layer_arg, ensure_layer, require_bronze
    p = argparse.ArgumentParser(description="Loads the rejected rows of sweep_ctl.load_rejects again; rows that load are removed from it.")
    p.add_argument("--track", choices=["oracle", "vsam"], required=True)
    p.add_argument("--tables", required=True, help="Comma-separated tables: SCHEMA.TABLE or TABLE")
    p.add_argument("--schemas", help="Comma-separated schemas")
    p.add_argument("--reason", help="Comma-separated reject reasons, e.g. BAD_VALUE,FK_MISSING (default: every reason that can be loaded again)")
    p.add_argument("--dry-run", action="store_true", help="Do the whole load and roll it back: shows how many rows would load")
    add_layer_arg(p)
    args = p.parse_args()
    layer = ensure_layer(args, logger)
    require_bronze(layer, logger, "load-rejects")
    sweep_common.set_loader_tag(sweep_common.TAG_LOADER)
    require_migrated(logger)
    tables = split_list(args.tables)
    if not tables:
        logger.error("--tables needs at least one table")
        return 2
    try:
        return load_rejects(args.track, tables, args.schemas, [x.upper() for x in split_list(args.reason)], args.dry_run)[1]
    except SelectorError as e:
        logger.error(str(e))
        return 2


if __name__ == "__main__":
    sys.exit(main())
