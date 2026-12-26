#!/usr/bin/env python3
"""
sweep_reset.py - `sweep.py layers reset-table`: empties tables in the chosen layers and removes their entries from sweep_ctl, so that the next load
starts from scratch (optionally right away: --reload; its files are looked up in S3 before anything is emptied).

Per layer ONE transaction (the layers from diamond back to bronze): TRUNCATE of all named tables together (never CASCADE: a table that another table
references is refused unless that table is reset too), their delta tables, and their rows in oracle_load_log, vsam_load_log, load_rejects, load_history,
delta_registry and promote_log. load_audit (per run) and the DDL history stay.

Numbering: when bronze is reset, a RESET marker with the highest sequence number of ALL layers stays in the registry, so the reload gets higher numbers
than anything a later layer has applied and promote picks it up. A layer that is reset without bronze gets no marker: promote applies the deltas of the
layer before it again.
"""
import csv
import os
import re
import subprocess
import sys
import time

from engine.core.sweep_common import (
    BASE_DIR, ORACLE_LOAD_LOG_TABLE, ORACLE_OUTPUTS_DIR, SWEEP_SESSIONS, VSAM_LOAD_LOG_TABLE, clip_error, format_size_actual, lit, norm_col, q, query_db_dicts, run_psql,
)
from engine.core.sweep_merge import current_run_id
from engine.core.sweep_targeting import split_list
from engine.pipeline.sweep_delta import DELTA_SCHEMA, REGISTRY, reset_marker_sql
from engine.pipeline.sweep_layers import LayerError, chain, get_layer, load_layers, manifest_rows, use_layer, verify_database
from engine.pipeline.sweep_loadpipe import is_insert_only
from engine.pipeline.sweep_s3meta import head_many

CTL = "sweep_ctl"
LOCK_TIMEOUT = "10s"
MAX_FILES_SHOWN = 20
DATA_JOB = re.compile(r"load|promote|chain|run.?all|models|reset|copy|purge", re.I)      # job names that may write tables


def parse_tables(text):
    """[(schema, table)]; the schema is required: this command must never guess which table is meant."""
    out = []
    for t in split_list(text):
        parts = [p.strip().strip('"').lower() for p in t.split(".")]
        if len(parts) != 2 or not all(parts):
            raise LayerError(f"--tables needs SCHEMA.TABLE, not {t!r}")
        if tuple(parts) not in out:
            out.append(tuple(parts))
    if not out:
        raise LayerError("--tables needs at least one SCHEMA.TABLE")
    return out


def _and(schema, table):
    return f"target_schema = {lit(schema)} AND target_table = {lit(table)}"


def _vsam_uris(schema, table):
    """Files that loaded (or failed to load) into the table. A failed file names all its schemas in one row: 'a,b'."""
    return (f"SELECT uri FROM {VSAM_LOAD_LOG_TABLE} WHERE target_table = {lit(table)} AND "
            f"{lit(schema)} = ANY(string_to_array(replace(target_schema, ' ', ''), ','))")


def ctl_deletes(schema, table):
    """{control table: WHERE}. A VSAM file is loaded as a whole, so its load log goes for every schema it was routed to (else it would be skipped)."""
    here = _and(schema, table)
    return {ORACLE_LOAD_LOG_TABLE: here, VSAM_LOAD_LOG_TABLE: f"target_table = {lit(table)} AND uri IN ({_vsam_uris(schema, table)})",
            f"{CTL}.load_rejects": here, f"{CTL}.load_history": here, REGISTRY: here, f"{CTL}.promote_log": here}


def children_sql(names):
    """Foreign keys that point to one of the tables `names` ('schema.table'): child, parent."""
    return (
        "SELECT DISTINCT cn.nspname || '.' || c.relname AS child, pn.nspname || '.' || p.relname AS parent FROM pg_constraint k "
        "JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace cn ON cn.oid = c.relnamespace JOIN pg_class p ON p.oid = k.confrelid "
        f"JOIN pg_namespace pn ON pn.oid = p.relnamespace WHERE k.contype = 'f' AND NOT c.relispartition AND pn.nspname || '.' || p.relname IN ({', '.join(lit(n) for n in sorted(names))})")


def children(tables):
    """[(child, parent)] of foreign keys from a table that is NOT reset to one that is (TRUNCATE would refuse it)."""
    names = {f"{s}.{t}" for s, t in tables}
    rows = query_db_dicts(children_sql(names))
    return sorted((r["child"], r["parent"]) for r in rows if r["child"] not in names)


def linked_tables(table, run):
    """Every table that has to be emptied together with `table` ('schema.table'): tables that reference it, the tables that reference those, and so on.
    `run` executes a SELECT in the database of one layer."""
    names, new = {table}, True
    while new:
        new = {r["child"] for r in run(children_sql(names))} - names
        names |= new
    return sorted(names - {table})


def state_sql(schema, table):
    """One row about an existing table: filled (t / f), rows (estimate) and the number of its entries in every table that a reset cleans."""
    name = lit(q(schema) + "." + q(table))
    counts = "".join(f", (SELECT count(*) FROM {tab} WHERE {where}) AS {_short(tab)}" for tab, where in ctl_deletes(schema, table).items())
    return (f"SELECT EXISTS (SELECT 1 FROM {q(schema)}.{q(table)}) AS filled, (SELECT COALESCE(sum(GREATEST(c.reltuples, 0)), 0)::bigint FROM pg_class c WHERE "
            f"c.oid = {name}::regclass OR c.oid IN (SELECT relid FROM pg_partition_tree({name}::regclass) WHERE isleaf)) AS rows{counts}")


def _short(tab):
    return tab.split(".")[-1].strip('"')


def table_state(row):
    """state_sql as numbers: {"filled", "rows", "removed": {control table: entries}} (without the empty ones)."""
    return {"filled": str(row["filled"]).lower() in ("t", "true"), "rows": int(row["rows"]), "removed": {k: int(v) for k, v in row.items() if k not in ("filled", "rows") and int(v)}}


def max_seq(schema, table):
    """Highest delta number of the table in any layer."""
    return max(int(query_db_dicts(f"SELECT COALESCE(max(seq), 0) AS n FROM {REGISTRY} WHERE {_and(schema, table)}", dbname=_db(lay))[0]["n"]) for lay in chain())


def _db(lay):
    return lay.database


def files_in_map(track, schema, table):
    """{uri: bytes} of the files a reload of the table would read (the size of the last inventory, 0 = unknown)."""
    if track == "oracle":
        paths = [ORACLE_OUTPUTS_DIR / "oracle_02_s3_file_map.csv", ORACLE_OUTPUTS_DIR / "s3_file_map.csv"]
    else:
        out = BASE_DIR / "track_vsam" / "outputs"
        paths = [out / "vsam_02_load_matrix.csv", out / "load_matrix.csv"]
    path = next((p for p in paths if p.exists()), None)
    if path is None:
        return {}
    with open(path, "r", encoding="utf-8", newline="") as fh:
        rows = [r for r in csv.DictReader(fh) if (r.get("target_schema") or "").strip().lower() == schema and norm_col((r.get("target_table") or "").strip()) == table]

    def size(r):
        for col, factor in (("s3_size", 1), ("size_bytes", 1), ("size_mb", 1024 ** 2)):
            try:
                if float(r.get(col) or 0) > 0:
                    return int(float(r[col]) * factor)
            except ValueError:
                pass
        return 0
    return {u: size(r) for r in rows for u in [(r.get("uri" if track == "oracle" else "full_path") or "").strip()] if u}


def check_files(kinds):
    """
    The files --reload would load, looked up in S3 BEFORE a table is emptied: {(schema, table): [(uri, meta)]}.
    LayerError when a table has no file in the file map, or a file is gone, cannot be read or is empty.
    """
    files = {}
    for (s, t), track in kinds.items():
        files[(s, t)] = list(files_in_map(track, s, t))
        if not files[(s, t)]:
            raise LayerError(f"no file of {s}.{t} in the {track} file map: run `python3 sweep.py {track} inventory` first. Nothing was changed")
    heads = head_many([u for us in files.values() for u in us])
    bad = [u for u, h in heads.items() if not h or not int(h.get("size") or 0)]
    if bad:
        raise LayerError(f"{len(bad)} file(s) of the file map are missing, empty or cannot be read: {', '.join(bad[:5])}{' ...' if len(bad) > 5 else ''}. "
                         "Run the inventory again (or fix the access). Nothing was changed")
    return {k: [(u, heads[u]) for u in us] for k, us in files.items()}


def print_files(files):
    for (s, t), rows in files.items():
        print(f"  Files to load into {s}.{t} ({len(rows)}):")
        for uri, h in rows[:MAX_FILES_SHOWN]:
            print(f"    {uri}  {format_size_actual(int(h['size']) / 1024 ** 2)}, modified {h.get('last_modified') or 'unknown'}")
        if len(rows) > MAX_FILES_SHOWN:
            print(f"    ... and {len(rows) - MAX_FILES_SHOWN} more")
        if len(rows) > 1:
            print(f"  WARNING {s}.{t} has {len(rows)} files and all of them are loaded. That is right for part files; if one is an OLD snapshot, "
                  "move it out of the S3 folder and run the inventory again first.")


def running_work(layers, polls=3, wait=0.5):
    """SWEEP work that is running now: background jobs of this machine and database sessions of any machine. A batched load is between two transactions
    for a moment, so the sessions are looked at more than once."""
    from engine.monitor.sweep_jobs import list_jobs
    own = os.environ.get("SWEEP_JOB_NAME")
    found = [f"background job {j['name']}" for j in list_jobs() if j["alive"] and j["name"] != own and DATA_JOB.search(str(j["name"]))]
    for n in range(polls):
        rows = [(l.name, r) for l in layers for r in query_db_dicts(
            f"SELECT pid, left(regexp_replace(query, '\\s+', ' ', 'g'), 80) AS stmt FROM pg_stat_activity WHERE datname = current_database() AND {SWEEP_SESSIONS} "
            "AND pid <> pg_backend_pid() AND state <> 'idle' AND xact_start < clock_timestamp() - interval '1 second'", dbname=_db(l))]
        if rows:
            return found + [f"{name} session {r['pid']}: {r['stmt']}" for name, r in rows]
        if n + 1 < polls:
            time.sleep(wait)
    return found


def tracks(tables, layers):
    """{(schema, table): track} from the manifests; only tables that come from the source systems can be loaded again."""
    known = {}
    for lay in layers:
        for r in manifest_rows(lay, include_disabled=True):
            known.setdefault((r["schema"].lower(), r["table"].lower()), r["track"])
    for s, t in tables:
        if known.get((s, t)) == "model_output":
            raise LayerError(f"{s}.{t} is written by a data model, not by a load: run the model again (python3 sweep.py models run --full)")
        if (s, t) not in known:
            raise LayerError(f"{s}.{t} is not in the manifest of {', '.join(l.name for l in layers)} (manifest/<layer>_tables.csv)")
    return {k: known[k] for k in tables}


def reset_layer(lay, tables, marker, dry_run):
    """Empties the tables of one layer. Returns the report rows."""
    out = []
    with use_layer(lay):
        verify_database(lay)
        for s, t in tables:
            if not query_db_dicts(f"SELECT 1 AS x WHERE to_regclass({lit(q(s) + '.' + q(t))}) IS NOT NULL"):
                raise LayerError(f"{s}.{t} does not exist in {lay.name}")
        kids = children(tables)
        if kids:
            raise LayerError(f"{lay.name}: " + "; ".join(f"{c} references {p}" for c, p in kids[:10]) + ". Add the child table(s) to --tables to reset them too")
        sql = [f"SET LOCAL lock_timeout = {lit(LOCK_TIMEOUT)}", "TRUNCATE TABLE " + ", ".join(f"{q(s)}.{q(t)}" for s, t in tables)]
        for s, t in tables:
            state = table_state(query_db_dicts(state_sql(s, t))[0])
            sql += [f"DELETE FROM {tab} WHERE {where}" for tab, where in ctl_deletes(s, t).items()]
            delta = f"{q(DELTA_SCHEMA)}.{q(f'{s}__{t}')}"
            if query_db_dicts(f"SELECT 1 AS x WHERE to_regclass({lit(delta)}) IS NOT NULL"):
                sql.append(f"TRUNCATE TABLE {delta}")
            if marker.get((s, t)):
                sql.append(reset_marker_sql(s, t, marker[(s, t)], current_run_id(), lay.name).rstrip().rstrip(";"))
            out.append({"layer": lay.name, "table": f"{s}.{t}", **state})
        if not dry_run:
            run_psql("BEGIN;\n" + ";\n".join(sql) + ";\nCOMMIT;\n")
    return out


def reload_commands(kinds):
    out = []
    for track in ("oracle", "vsam"):
        names = [f"{s}.{t}" for (s, t), k in kinds.items() if k == track]
        if names:
            out.append([sys.executable, str(BASE_DIR / "sweep.py"), track, "load-data", "--layer", "bronze", "--tables", ",".join(names)])
    return out


def reset_table_cmd(tables_text, layers_text="bronze", reload=False, dry_run=False, allow_final=False, confirm=None, ask=input, run=subprocess.run):
    """CLI of `layers reset-table`. Exit code 0 / 1 (failed) ; LayerError = refused, nothing was changed."""
    tables = parse_tables(tables_text)
    chosen = {get_layer(x).name for x in split_list(layers_text or "bronze")}
    layers = [l for l in reversed(load_layers()) if l.name in chosen]            # diamond first: a failure half way leaves the layers it could be filled from
    if not layers:
        raise LayerError("--layers needs at least one layer")
    final = [l.name for l in layers if l.final]
    if final and not allow_final:
        raise LayerError(f"{', '.join(final)} is a live database: changes made directly by the application would be lost. Add --allow-diamond to reset it")
    if reload and "bronze" not in chosen:
        raise LayerError("--reload loads the S3 files into bronze: bronze must be one of --layers (for another layer reset it and run promote)")
    kinds = tracks(tables, layers)
    files = check_files(kinds) if reload else {}
    names = ",".join(f"{s}.{t}" for s, t in tables)
    # every check of every layer runs before the first change
    marker = {k: max_seq(*k) for k in tables} if "bronze" in chosen else {}
    plan = [row for lay in layers for row in reset_layer(lay, tables, marker, True)]
    print("Reset of " + names + " in " + ", ".join(l.name for l in layers))
    for r in plan:
        size = f"about {r['rows']:,} row(s)" if r["rows"] else ("holds rows (not counted)" if r["filled"] else "already empty")
        print(f"  {r['layer']:<12} {r['table']:<44} {size}; sweep_ctl: " + (", ".join(f"{k} {v:,}" for k, v in r["removed"].items()) or "no entries"))
    others = [l.name for l in chain() if l.name not in chosen]
    if "bronze" in chosen and others:
        print(f"  Not reset: {', '.join(others)}. Promote never deletes rows of a table with a key: rows missing from the new snapshot stay there, "
              f"and the check at the end of promote then reports a gap (exit code 1) although the data was copied. Reset those layers too to avoid it.")
        for s, t in tables:
            if is_insert_only(t):
                print(f"  WARNING {s}.{t} only receives inserts: rows those layers already hold are rejected as duplicates when the reload is promoted. "
                      f"Reset them too for a complete reload.")
    print_files(files)
    busy = running_work(layers)
    if busy:
        print("  WARNING SWEEP is working right now: " + "; ".join(busy[:5]) + (f" (and {len(busy) - 5} more)" if len(busy) > 5 else "")
              + ". If it loads or promotes one of these tables, wait for it to end first.")
    if dry_run:
        print("Dry run: nothing was changed.")
        return 0
    if confirm is None:
        if ask is input and not sys.stdin.isatty():
            raise LayerError(f"type the table name to confirm: --confirm {names}")
        confirm = ask(f"Type {names} to empty it: ")
    if ",".join(split_list(confirm)).lower() != names:
        raise LayerError(f"the confirmation does not match {names}. Nothing was changed")
    for lay in layers:
        try:
            reset_layer(lay, tables, marker, False)
        except (RuntimeError, LayerError) as e:
            print(f"FAILED in {lay.name}: {clip_error(e)}. This layer was not changed; a running load or promote of the table blocks the reset.", file=sys.stderr)
            return 1
        print(f"  {lay.name}: emptied")
    if reload:
        for cmd in reload_commands(kinds):
            print("Reload: python3 sweep.py " + " ".join(cmd[2:]), flush=True)
            code = run(cmd, cwd=str(BASE_DIR)).returncode
            if code:
                print("The reload failed: the table is empty (or partly loaded). Fix the cause and run the load-data command above again.", file=sys.stderr)
                return code
    return 0
