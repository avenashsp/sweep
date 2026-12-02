#!/usr/bin/env python3
"""
sweep_objects.py - the schema-level OBJECTS of a layer (views, materialized views, standalone sequences, functions, procedures, triggers, types):
the objects manifest layers/<layer>_objects.csv, `layers apply-objects` and `layers sync-manifests` (7.0.0).

  * VIEWS ARE NEVER PROMOTED (they hold no data): `apply-objects` creates them in every layer whose "objects" key is "apply"; the last layer
    (gold, owned by the application) defaults to "report": it only lists missing / extra objects and never runs DDL.
  * An object is created only when EVERY name in `reads` is (a) an enabled table or partitioned parent of THAT layer's tables manifest that exists in
    the layer's database, or (b) another view of the same layer that is itself eligible. A partition child is never a valid `reads` target.
  * Creation order: types, sequences, functions / procedures, views (topological), materialized views, triggers; one transaction per object, a failure is
    reported and does not stop the others; every run is logged in sweep_ctl.object_log.
  * The per-object DDL (translated, idempotent) lives in <outputs>/objects/<schema>/<name>.<type>.sql (SWEEP_OBJECTS_DDL_DIR overrides the folder).
"""
import csv
import hashlib
import os
import re
from pathlib import Path

import engine.core.sweep_audit as sweep_audit
import engine.core.sweep_common as c
from engine.core.sweep_common import EXCLUDED_SCHEMAS, EXCLUDED_SCHEMAS_SQL
from engine.core.sweep_common import CTL_SCHEMA, clip_error, get_logger, lit, norm_col, q, query_db_dicts, run_psql, run_psql_script
from engine.pipeline.sweep_layers import (DATA_KINDS, LayerError, OBJECT_FIELDS, get_layer, manifest_rows, read_objects, validate_object_rows, write_objects)
from engine.core.sweep_merge import atomic_write_csv

logger = get_logger("sweep_objects", to_file=False)

CREATE_ORDER = ("type", "sequence", "function", "procedure", "view", "materialized_view", "trigger")
SYSTEM_SCHEMAS = EXCLUDED_SCHEMAS            # the ONE shared list (sweep_common.EXCLUDED_SCHEMAS, 7.4.2): system schemas, SWEEP schemas and public
ORACLE_TO_TYPE = {"FUNCTION": "function", "PROCEDURE": "procedure", "TYPE": "type", "MATERIALIZED VIEW": "materialized_view"}


def ddl_dir():
    return Path(os.environ.get("SWEEP_OBJECTS_DDL_DIR") or (c.ORACLE_OUTPUTS_DIR / "objects"))


def ddl_path(row):
    return ddl_dir() / row["schema"] / f"{row['name']}.{row['object_type']}.sql"


def parse_reads(sql, default_schema):
    """schema.name of the tables / views a piece of SQL reads (the READ_RE of `layers scan-models`); unqualified names belong to `default_schema`."""
    from engine.pipeline.sweep_layer_cmds import scan_text
    reads, _ = scan_text(sql)
    return sorted({f"{s or default_schema}.{t}" for s, t in reads})


# -----------------------------------------------------------------------------
# drafting (`layers init-manifests`): the objects Step 04 / Step 07 already recognise
# -----------------------------------------------------------------------------
def draft_oracle_objects(write_files=True):
    """
    ([rows of the objects manifest], [untranslated]) from the Oracle dump / metadata. Views and triggers are translated with the Step 04 functions,
    sequences with Step 04's sequence statement. Functions, procedures, types and materialized views are listed as enabled=false with a note
    (PL/SQL is not translated automatically); packages and synonyms have no manifest type and are listed in `untranslated` (never dropped silently).
    """
    from track_oracle import oracle_04_generate_ddl as o4
    rows, untranslated = [], []
    views_by_owner, triggers_by_owner = o4.extract_views_and_triggers_from_dump()
    tables_by_schema = {}
    try:
        with open(c.META_TABLES_CSV, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                o, t = (r.get("owner") or "").lower().strip(), norm_col(r.get("table_name", ""))
                if o and t:
                    tables_by_schema.setdefault(o, set()).add(t)
    except OSError:
        pass

    def add(object_type, schema, name, sql, reads, note="", enabled=True):
        row = {"object_type": object_type, "schema": schema, "name": name, "reads": reads, "source": "oracle_dump", "enabled": enabled, "note": note}
        rows.append(row)
        if write_files and sql:
            p = ddl_path(row)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(sql, encoding="utf-8")

    for owner, views in sorted(views_by_owner.items()):
        schema = owner.lower()
        base = schema[:-5] if schema.endswith("_code") else schema
        for v in views:
            sql = o4.translate_view_ddl(owner, v["name"], v["ddl"], known_tables=tables_by_schema.get(base, set()))
            name = norm_col(v["name"])
            reads = [r for r in parse_reads(sql, schema) if r != f"{schema}.{name}"]
            add("view", schema, name, sql, reads)
    for owner, triggers in sorted(triggers_by_owner.items()):
        schema = owner.lower()
        for t in triggers:
            sql = o4.translate_trigger_ddl(owner, t["name"], t["ddl"])
            m = re.search(r'\bON\s+"?([\w$#]+)"?\s*\.\s*"?([\w$#]+)"?', sql, re.I)
            if sql.lstrip().startswith("-- Could not parse"):
                add("trigger", schema, norm_col(t["name"]), "", [], note="not translated: the trigger header could not be parsed", enabled=False)
                continue
            add("trigger", schema, norm_col(t["name"]), sql, [f"{m.group(1).lower()}.{norm_col(m.group(2))}"] if m else [])
    try:
        with open(c.META_SEQUENCES_CSV, newline="", encoding="utf-8") as fh:
            for sq in csv.DictReader(fh):
                owner = (sq.get("owner") or "").strip()
                if owner and sq.get("sequence_name"):
                    add("sequence", owner.lower(), norm_col(sq["sequence_name"]), o4.sequence_ddl(owner.lower(), sq), [])
    except OSError:
        pass
    done = {(r["object_type"], r["schema"], r["name"]) for r in rows}
    try:
        with open(c.META_OBJECTS_CSV, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                kind = (r.get("object_type") or "").upper().strip()
                owner, name = (r.get("owner") or "").lower().strip(), norm_col(r.get("object_name", ""))
                if not name or kind in ("VIEW", "TRIGGER"):
                    continue                                   # translated above
                otype = ORACLE_TO_TYPE.get(kind)
                if otype and (otype, owner, name) not in done:
                    add(otype, owner, name, "", [], note=f"not translated: Oracle {kind} (PL/SQL is not translated automatically)", enabled=False)
                elif not otype:
                    untranslated.append({"schema": owner, "name": name, "oracle_type": kind, "note": "no manifest type (package / synonym): recreate by hand if needed"})
    except OSError:
        pass
    return rows, untranslated


def draft_objects(layers, force=False):
    """Writes layers/<layer>_objects.csv for every layer (existing files are kept unless force) + the untranslated report. Returns {layer: (path|None, n)}."""
    rows, untranslated = draft_oracle_objects()
    out = {}
    for lay in layers:
        if lay.objects_path.exists() and not force:
            logger.warning(f"{lay.objects_path} exists and is kept (reviewed by people); use --force to replace it")
            out[lay.name] = (None, len(rows))
            continue
        out[lay.name] = (write_objects(lay, rows, force=True), len(rows))
    if untranslated:
        path = layers[0].objects_path.with_name("objects_untranslated.draft.csv")
        atomic_write_csv(path, untranslated, ["schema", "name", "oracle_type", "note"])
        logger.info(f"{len(untranslated)} object(s) without a manifest type listed in {path}")
    return out


# -----------------------------------------------------------------------------
# what the database holds
# -----------------------------------------------------------------------------
_SYS = ", ".join(f"'{s}'" for s in SYSTEM_SCHEMAS)
DB_OBJECTS_SQL = f"""
SELECT 'view' AS object_type, n.nspname AS schema, c.relname AS name FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind = 'v' AND n.nspname NOT IN ({_SYS}) AND n.nspname NOT LIKE 'pg\\_%'
UNION ALL
SELECT 'materialized_view', n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind = 'm' AND n.nspname NOT IN ({_SYS}) AND n.nspname NOT LIKE 'pg\\_%'
UNION ALL
SELECT 'sequence', n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind = 'S' AND n.nspname NOT IN ({_SYS}) AND n.nspname NOT LIKE 'pg\\_%'
   AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = c.oid AND d.classid = 'pg_class'::regclass AND d.deptype IN ('a', 'i'))
UNION ALL
SELECT CASE p.prokind WHEN 'p' THEN 'procedure' ELSE 'function' END, n.nspname, p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
 WHERE p.prokind IN ('f', 'p') AND n.nspname NOT IN ({_SYS}, 'public') AND n.nspname NOT LIKE 'pg\\_%' AND p.prorettype <> 'trigger'::regtype
   AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = p.oid AND d.deptype = 'e')
UNION ALL
SELECT 'trigger', n.nspname, t.tgname FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE NOT t.tgisinternal AND t.tgname <> '{sweep_audit.TRIGGER_NAME}' AND n.nspname NOT IN ({_SYS}) AND n.nspname NOT LIKE 'pg\\_%' AND NOT c.relispartition
UNION ALL
SELECT 'type', n.nspname, t.typname FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
 WHERE n.nspname NOT IN ({_SYS}) AND n.nspname NOT LIKE 'pg\\_%'
   AND (t.typtype IN ('e', 'd') OR (t.typtype = 'c' AND EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = t.typrelid AND c.relkind = 'c')))
"""


TOOL_OBJECTS = {("view", "public", "dual")}      # created by sweep_meta.sql (Oracle compatibility), not an object of any manifest


def db_objects(dbname=None):
    """{(object_type, schema, name)} the connected database (or `dbname`) holds (the objects the tool itself creates are left out)."""
    return {(r["object_type"], r["schema"].lower(), r["name"].lower()) for r in query_db_dicts(DB_OBJECTS_SQL, dbname=dbname)} - TOOL_OBJECTS


def db_relations(dbname=None):
    """{(schema, name)} of the tables, partitioned tables, views and materialized views of the database."""
    rows = query_db_dicts("SELECT n.nspname AS s, c.relname AS t FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                          "WHERE c.relkind IN ('r', 'p', 'v', 'm') AND n.nspname NOT IN " + EXCLUDED_SCHEMAS_SQL, dbname=dbname)
    return {(r["s"].lower(), r["t"].lower()) for r in rows}


# -----------------------------------------------------------------------------
# eligibility
# -----------------------------------------------------------------------------
def analyse(layer, objects, tables, children, existing):
    """
    Which objects of `objects` (enabled rows) may be created in `layer`. `tables` = {(schema, table)} enabled tables + partitioned parents of the layer's
    manifest, `children` = {(schema, table)} of its partition rows, `existing` = {(schema, name)} relations that exist in the layer's database.
    Returns (order, ineligible): `order` = rows in creation order, `ineligible` = [(row, reason)].
    """
    layer_name = layer.name if hasattr(layer, "name") else str(layer)
    views = {(r["schema"], r["name"]): r for r in objects if r["object_type"] in ("view", "materialized_view")}
    state, reason = {}, {}

    def check(row, stack):
        key = (row["schema"], row["name"], row["object_type"])
        if key in state:
            return state[key]
        if key in stack:
            members = " -> ".join(f"{s}.{n}" for s, n, _ in stack[stack.index(key):] + [key])
            for k in stack[stack.index(key):]:
                state[k] = False
                reason[k] = f"cycle between views: {members}"
            return False
        stack = stack + [key]
        why = ""
        for dep in row["reads"]:
            d = tuple(dep.split(".", 1)) if "." in dep else (row["schema"], dep)
            if d in children:
                why = f"{dep} is a partition child, not a valid reads target (use its parent)"
            elif d in tables:
                if d not in existing:
                    why = f"table {dep} does not exist yet in {layer_name}"
            elif d in views and d != (row["schema"], row["name"]):
                if not check(views[d], stack):
                    why = f"view {dep} is itself not eligible" + (f" ({reason.get((d[0], d[1], views[d]['object_type']), '')})" if reason.get((d[0], d[1], views[d]['object_type'])) else "")
            else:
                why = f"table {dep} is not in the {layer_name} manifest"
            if why:
                break
        if key in state and state[key] is False:           # marked by a cycle found deeper in the recursion
            return False
        state[key] = not why
        if why:
            reason[key] = why
        return state[key]

    for r in objects:
        check(r, [])
    ok = [r for r in objects if state.get((r["schema"], r["name"], r["object_type"]))]
    ineligible = [(r, reason.get((r["schema"], r["name"], r["object_type"]), "")) for r in objects if not state.get((r["schema"], r["name"], r["object_type"]))]

    def depth(r, seen=()):
        if r["object_type"] not in ("view", "materialized_view"):
            return 0
        return 1 + max([depth(views[d], seen + ((r["schema"], r["name"]),)) for dep in r["reads"]
                        for d in [tuple(dep.split(".", 1)) if "." in dep else (r["schema"], dep)] if d in views and d not in seen] or [0])
    order = sorted(ok, key=lambda r: (CREATE_ORDER.index(r["object_type"]), depth(r), r["schema"], r["name"]))
    return order, ineligible


def _exists_sql(row):
    s, n, t = row["schema"], row["name"], row["object_type"]
    if t in ("view", "materialized_view", "sequence"):
        return f"SELECT to_regclass({lit(q(s) + '.' + q(n))}) IS NOT NULL AS ok"
    if t == "type":
        return f"SELECT to_regtype({lit(q(s) + '.' + q(n))}) IS NOT NULL AS ok"
    if t == "trigger":
        return (f"SELECT EXISTS (SELECT 1 FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
                f"WHERE t.tgname = {lit(n)} AND n.nspname = {lit(s)} AND NOT t.tgisinternal) AS ok")
    return (f"SELECT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE p.proname = {lit(n)} AND n.nspname = {lit(s)}) AS ok")


def object_exists(row, dbname=None):
    rows = query_db_dicts(_exists_sql(row), dbname=dbname)
    return bool(rows) and rows[0]["ok"] in ("t", "true")


def _log(layer, row, status, message, sha):
    run_psql(f"INSERT INTO {CTL_SCHEMA}.object_log (layer, object_type, schema_name, name, status, message, ddl_sha) VALUES "
             f"({lit(layer)}, {lit(row['object_type'])}, {lit(row['schema'])}, {lit(row['name'])}, {lit(status)}, {lit((message or '')[:1000])}, {lit(sha or '')})")


def _last_sha(layer, row):
    try:
        r = query_db_dicts(f"SELECT ddl_sha FROM {CTL_SCHEMA}.object_log WHERE layer = {lit(layer)} AND object_type = {lit(row['object_type'])} "
                           f"AND schema_name = {lit(row['schema'])} AND name = {lit(row['name'])} AND status = 'APPLIED' ORDER BY id DESC LIMIT 1")
    except RuntimeError:
        return ""
    return r[0]["ddl_sha"] if r else ""


def layer_context(layer):
    """(tables, children, existing relations) of a layer: the connected database must be the layer's (the caller is inside use_layer)."""
    tables = {(r["schema"], r["table"]) for r in manifest_rows(layer, kinds=DATA_KINDS)}
    children = {(r["schema"], r["table"]) for r in manifest_rows(layer, kinds=("partition",))}
    return tables, children, db_relations()


def objects_status(layer):
    """
    (missing, extra, undue) of the connected database against the layer's objects manifest (call it inside use_layer): `missing` = eligible objects
    apply-objects has not created, `extra` = objects present but not in the manifest, `undue` = objects present although a dependency is not in the
    layer's manifest. Each entry reads 'schema.name (type)'.
    """
    layer = layer if hasattr(layer, "objects") else get_layer(layer)
    rows = read_objects(layer, include_disabled=True)
    enabled = [r for r in rows if r["enabled"]]
    have = db_objects()
    tables, children, existing = layer_context(layer)
    order, ineligible = analyse(layer, enabled, tables, children, existing)
    label = lambda r: f"{r['schema']}.{r['name']} ({r['object_type']})"
    missing = [label(r) for r in order if (r["object_type"], r["schema"], r["name"]) not in have]
    undue = [label(r) for r, _ in ineligible if (r["object_type"], r["schema"], r["name"]) in have]
    listed = {(r["object_type"], r["schema"], r["name"]) for r in rows}
    extra = [f"{s}.{n} ({t})" for t, s, n in sorted(have - listed)]
    return missing, extra, undue


def apply_objects(layer, only=None, dry_run=False):
    """
    `layers apply-objects` for one layer (inside use_layer(layer)). Returns a list of result dicts {object_type, schema, name, status, message}:
    APPLIED / UP_TO_DATE / TRIAL_OK (dry run) / FAILED / NOT_ELIGIBLE / NO_DDL / FE_PRESENT / FE_MISSING / MISSING / EXTRA / DISABLED.
    A layer whose "objects" key is "report" creates nothing (MISSING / EXTRA only).
    """
    layer = layer if hasattr(layer, "objects") else get_layer(layer)
    rows = read_objects(layer, include_disabled=True)
    validate_object_rows(rows, str(layer.objects_path))
    wanted = {x.strip().lower() for x in (only or "").split(",") if x.strip()} if isinstance(only, str) else {x.lower() for x in (only or [])}
    results = []
    if layer.objects == "report":
        have = db_objects()
        listed = {(r["object_type"], r["schema"], r["name"]) for r in rows if r["enabled"]}
        for r in rows:
            if r["enabled"] and (r["object_type"], r["schema"], r["name"]) not in have:
                results.append({"object_type": r["object_type"], "schema": r["schema"], "name": r["name"], "status": "MISSING",
                                "message": f"in the {layer.name} manifest but not in the database (this layer only reports)"})
        for t, s, n in sorted(have - listed):
            results.append({"object_type": t, "schema": s, "name": n, "status": "EXTRA", "message": f"in the {layer.name} database but not in its objects manifest"})
        return results
    active = [r for r in rows if r["enabled"] and (not wanted or f"{r['schema']}.{r['name']}" in wanted)]
    for r in rows:
        if not r["enabled"] and (not wanted or f"{r['schema']}.{r['name']}" in wanted):
            results.append({"object_type": r["object_type"], "schema": r["schema"], "name": r["name"], "status": "DISABLED", "message": r["note"] or "enabled=false"})
    tables, children, existing = layer_context(layer)
    order, ineligible = analyse(layer, [r for r in rows if r["enabled"]], tables, children, existing)
    order = [r for r in order if r in active]
    for r, why in ineligible:
        if r in active:
            results.append({"object_type": r["object_type"], "schema": r["schema"], "name": r["name"], "status": "NOT_ELIGIBLE", "message": f"not eligible: {why}"})
    by_key = {(x["schema"], x["name"]): x for x in order}
    ddl_of = {}                                   # DDL text of the objects tried so far (dry run: a dependent object is tried together with them)
    failed = set()                                # (schema, name) of the objects that failed in this run

    def _pending_deps(x, seen=None):
        """The not-yet-created objects of this run that `x` reads, dependencies first (dry run only: nothing is committed, so they are created
        inside the trial transaction of `x`)."""
        seen = set() if seen is None else seen
        out = []
        for dep in x["reads"]:
            k = tuple(dep.split(".", 1))
            d = by_key.get(k)
            if d is None or k in seen or k not in ddl_of:
                continue
            seen.add(k)
            out += _pending_deps(d, seen)
            if not object_exists(d):
                out.append(k)
        return out

    for r in order:
        res = {"object_type": r["object_type"], "schema": r["schema"], "name": r["name"], "status": "", "message": ""}
        results.append(res)
        if r["source"] == "fe":                                    # created by an FE file (fwd-ddl): only checked here
            res.update(status="FE_PRESENT" if object_exists(r) else "FE_MISSING", message="created by an FE file; apply-objects never executes FE files")
            continue
        p = ddl_path(r)
        if not p.exists():
            res.update(status="NO_DDL", message=f"no DDL file {p}")
            continue
        sql = p.read_text(encoding="utf-8")
        sha = hashlib.sha256(sql.encode("utf-8")).hexdigest()[:16]
        if not dry_run and _last_sha(layer.name, r) == sha and object_exists(r):
            res.update(status="UP_TO_DATE", message="already created from this DDL")
            continue
        body = sql.rstrip()
        if not body.endswith(";"):                       # the COMMIT / ROLLBACK must never become part of the last statement
            body += ";"
        key = (r["schema"], r["name"])
        deps_sql = ""
        if dry_run:
            bad = [".".join(k) for k in (tuple(d.split(".", 1)) for d in r["reads"]) if k in failed]
            if bad:
                failed.add(key)
                res.update(status="TRIAL_SKIPPED", message=f"not tried: it reads {', '.join(bad)}, which failed in this dry run")
                continue
            deps_sql = "".join(ddl_of[k].rstrip().rstrip(";") + ";\n" for k in _pending_deps(r))   # earlier objects it reads, created in the same trial
            ddl_of[key] = body
        out = run_psql_script("\\set ON_ERROR_STOP on\nBEGIN;\n" + deps_sql + body + "\n" + ("ROLLBACK;\n" if dry_run else "COMMIT;\n"))
        if out.returncode != 0:
            msg = clip_error(out.stderr or out.stdout or "psql failed")
            res.update(status="FAILED", message=msg)
            failed.add(key)
            if not dry_run:
                _log(layer.name, r, "FAILED", msg, sha)
            continue
        res.update(status="TRIAL_OK" if dry_run else "APPLIED", message="trial creation rolled back" if dry_run else "")
        if not dry_run:
            _log(layer.name, r, "APPLIED", "", sha)
    return results


def format_results(layer, results):
    lines = [f"== {layer.name}: objects ({layer.objects})"]
    if not results:
        lines.append("   nothing to do (no objects manifest or no objects)")
    for r in sorted(results, key=lambda x: (x["status"], x["schema"], x["name"])):
        lines.append(f"   {r['status']:<13} {r['object_type']:<18} {r['schema']}.{r['name']}" + (f"  {r['message']}" if r["message"] else ""))
    return "\n".join(lines)


def summary_line(results):
    from collections import Counter
    n = Counter(r["status"] for r in results)
    return ", ".join(f"{v} {k}" for k, v in sorted(n.items())) or "no objects"


def apply_objects_cmd(layer_name, objects=None, dry_run=False):
    """CLI entry: runs inside use_layer(layer); prints the results; exit code 1 when an object failed."""
    from engine.pipeline.sweep_layers import use_layer, verify_database
    layer = get_layer(layer_name)
    with use_layer(layer):
        verify_database(layer)
        results = apply_objects(layer, only=objects, dry_run=dry_run)
    print(format_results(layer, results))
    return 1 if any(r["status"] == "FAILED" for r in results) else 0


# -----------------------------------------------------------------------------
# sync-manifests
# -----------------------------------------------------------------------------
def sync_manifests(layer):
    """
    Reads pg_inherits / pg_class of the layer's database (the caller is inside use_layer) and writes what exists there but is missing from the layer's
    manifests into layers/<layer>_tables.additions.csv (partition children, any depth) and layers/<layer>_objects.additions.csv for people to review and
    append. Never edits a reviewed manifest, never touches data. Returns (tables_path|None, objects_path|None, n_children, n_objects).
    """
    all_rows = manifest_rows(layer, kinds=("table", "partitioned", "partition"), include_disabled=True)
    listed = {(r["schema"], r["table"]) for r in all_rows}
    parents = {(r["schema"], r["table"]): r for r in all_rows}
    kids = query_db_dicts(
        "SELECT cn.nspname AS cs, c.relname AS ct, pn.nspname AS ps, p.relname AS pt FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
        "JOIN pg_namespace cn ON cn.oid = c.relnamespace JOIN pg_class p ON p.oid = i.inhparent JOIN pg_namespace pn ON pn.oid = p.relnamespace "
        "WHERE c.relkind IN ('r', 'p') AND p.relkind = 'p' AND cn.nspname NOT IN " + EXCLUDED_SCHEMAS_SQL + " ORDER BY 1, 2")
    fields = ["track", "schema", "table", "promote_mode", "conflict_policy", "enabled", "kind", "parent"]
    add_tables = []
    for k in kids:
        key = (k["cs"].lower(), k["ct"].lower())
        if key in listed:
            continue
        par = parents.get((k["ps"].lower(), k["pt"].lower()), {})
        add_tables.append({"track": par.get("track", "oracle"), "schema": key[0], "table": key[1], "promote_mode": par.get("promote_mode", "upsert"),
                           "conflict_policy": par.get("conflict_policy", layer.conflict_policy), "enabled": "true", "kind": "partition",
                           "parent": f"{k['ps'].lower()}.{k['pt'].lower()}"})
    parent_missing = [(k["ps"].lower(), k["pt"].lower()) for k in kids if (k["ps"].lower(), k["pt"].lower()) not in listed]
    tpath = opath = None
    if add_tables:
        tpath = layer.manifest_path.with_name(f"{layer.name}_tables.additions.csv")
        atomic_write_csv(tpath, add_tables, fields)
    have = {(r["object_type"], r["schema"], r["name"]) for r in read_objects(layer, include_disabled=True)}
    add_objs = []
    for t, s, n in sorted(db_objects() - have):
        reads = []
        if t == "view" or t == "materialized_view":
            body = query_db_dicts(f"SELECT pg_get_viewdef(to_regclass({lit(q(s) + '.' + q(n))}), true) AS d")
            reads = parse_reads(body[0]["d"], s) if body else []
        elif t == "trigger":
            tab = query_db_dicts(f"SELECT n.nspname || '.' || c.relname AS t FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
                                 f"WHERE t.tgname = {lit(n)} AND n.nspname = {lit(s)} LIMIT 1")
            reads = [tab[0]["t"]] if tab else []
        add_objs.append({"object_type": t, "schema": s, "name": n, "reads": ";".join(reads), "source": "manual", "enabled": "true", "note": "found by sync-manifests"})
    if add_objs:
        opath = layer.objects_path.with_name(f"{layer.name}_objects.additions.csv")
        atomic_write_csv(opath, add_objs, OBJECT_FIELDS)
    if parent_missing:
        logger.warning(f"layer {layer.name}: partitioned parent(s) not in the tables manifest: {', '.join(f'{s}.{t}' for s, t in sorted(set(parent_missing))[:5])}")
    return tpath, opath, len(add_tables), len(add_objs)


def sync_manifests_cmd(layer_name=None, all_layers=False):
    from engine.pipeline.sweep_layers import chain, use_layer, verify_database
    layers = chain() if all_layers else [get_layer(layer_name)]
    if not all_layers and not layer_name:
        raise LayerError("give --layer <name> or --all-layers")
    for lay in layers:
        with use_layer(lay):
            verify_database(lay)
            tpath, opath, nt, no = sync_manifests(lay)
        print(f"{lay.name}: {nt} partition child(ren) -> {tpath or '-'}; {no} object(s) -> {opath or '-'}")
    return 0
