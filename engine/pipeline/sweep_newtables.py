#!/usr/bin/env python3
"""
sweep_newtables.py - new tables and new Oracle columns after day 1 (8.54), used by `sweep.py chain`.

The user delivers a new Oracle DDL dump (or a VSAM copybook) and the files, and runs `chain`:
  prepare_bronze   reads a changed dump or copybook (extract), lists the files (inventory), creates the new tables in bronze with their keys and adds new
                   Oracle columns (gen-ddl, apply-ddl, load-obj), and adds the new tables to the table lists (manifest/<layer>_tables.csv);
  complete_layer   before a promote: creates the listed tables that the next layer lacks, from their definition in bronze, and adds the new columns.

A table that a list has with enabled=false, and a table that an FE file dropped, is not created. VSAM tables go to silver only when a data model reads them.
Nothing is ever dropped or changed here.
"""
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import engine.core.sweep_audit as sweep_audit
import engine.core.sweep_common as c
from engine.core.sweep_common import clip_error, get_logger, norm_col, q, query_db_dicts, run_psql
from engine.pipeline.sweep_layers import KINDS, LayerError, chain, manifest_rows, switched_off, use_layer, write_manifest

logger = get_logger("sweep_newtables", to_file=False)

SEEN_FILE = "definitions_seen.json"                # in the outputs folder of a track: the dump files / copybooks that were read
UNKNOWN_FILES = "oracle_02_unknown_files.json"      # written by the Oracle inventory: files that belong to no known table


def _step(*args):
    """Runs one step (`sweep.py oracle inventory` ...) and returns its exit code; its output is part of the log of the chain."""
    logger.info("chain: " + " ".join(args))
    return subprocess.run([sys.executable, str(c.BASE_DIR / "sweep.py"), *args], cwd=str(c.BASE_DIR), env=os.environ.copy()).returncode


# -----------------------------------------------------------------------------
# what is where
# -----------------------------------------------------------------------------
def tables_in(dbname, schemas=None):
    """{(schema, table)} of the tables and partitions of a database (without the control schemas)."""
    rows = query_db_dicts(f"SELECT n.nspname AS s, r.relname AS t FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE r.relkind IN ('r', 'p') AND n.nspname NOT IN {c.EXCLUDED_SCHEMAS_SQL}",
                          dbname=dbname)
    return {(r["s"], r["t"]) for r in rows}


def columns_in(dbname):
    """{(schema, table): {column: type}} of the tables of a database (partitions are left out: they follow their parent)."""
    out = {}
    for r in query_db_dicts(f"SELECT n.nspname AS s, r.relname AS t, a.attname AS c, format_type(a.atttypid, a.atttypmod) AS ty FROM pg_attribute a JOIN pg_class r ON r.oid = a.attrelid "
                            f"JOIN pg_namespace n ON n.oid = r.relnamespace WHERE r.relkind IN ('r', 'p') AND NOT r.relispartition AND a.attnum > 0 AND NOT a.attisdropped "
                            f"AND n.nspname NOT IN {c.EXCLUDED_SCHEMAS_SQL} ORDER BY a.attnum", dbname=dbname):
        out.setdefault((r["s"], r["t"]), {})[r["c"]] = r["ty"]
    return out


def missing_tables(layer, have=None, bronze=None):
    """[row of the table list] of the Oracle and VSAM tables that bronze has and `layer` lacks: listed (enabled) and not dropped by an FE file."""
    from engine.evolution.sweep_fe_ddl import load_fe_changes
    have = tables_in(layer.database) if have is None else have
    bronze = tables_in(chain()[0].database) if bronze is None else bronze
    rows = [r for r in manifest_rows(layer, kinds=KINDS) if r["track"] in ("oracle", "vsam") and (r["schema"], r["table"]) not in have and (r["schema"], r["table"]) in bronze]
    if not rows:
        return []
    fe = load_fe_changes(layer.database)
    gone = {(r["schema"], r["table"]) for r in rows if fe.table_dropped(r["schema"], r["table"])}
    return [r for r in rows if (r["schema"], r["table"]) not in gone and tuple((r["parent"] or ".").split(".", 1)) not in gone]


# -----------------------------------------------------------------------------
# silver, gold, diamond
# -----------------------------------------------------------------------------
def complete_layer(layer, dry_run=False):
    """
    Creates the tables `layer` lacks (missing_tables) from their definition in bronze, with keys, indexes, foreign keys and triggers, and adds the columns that bronze has and the layer
    does not, unless an FE file of the layer dropped or renamed them. What somebody dropped in the layer by hand is only reported, never created again.
    Returns (created ["schema.table"], added ["schema.table.column"], problems [text]).
    """
    from engine.evolution.sweep_fe_ddl import load_fe_changes
    from engine.evolution.sweep_fe_rules import load_rules, rules_for
    bronze, problems = chain()[0], []
    rows = missing_tables(layer)
    if rows:
        before = {(r["s"], r["t"]) for r in query_db_dicts("SELECT DISTINCT target_schema AS s, target_table AS t FROM sweep_ctl.delta_registry", dbname=layer.database)}
        gone = {(r["schema"], r["table"]) for r in rows} & before
        problems += [f"{s}.{t} was in {layer.name} and is gone: it is not created again. Set enabled=false in the table list, or run `layers reset-table` for it" for s, t in sorted(gone)]
        rows = [r for r in rows if (r["schema"], r["table"]) not in gone and tuple((r["parent"] or ".").split(".", 1)) not in gone]
    names = [f"{r['schema']}.{r['table']}" for r in rows if r["kind"] != "partition"]
    if rows and not dry_run:
        problems += _create_like(bronze, layer, rows)
        have = tables_in(layer.database)
        failed = [n for n in names if tuple(n.split(".", 1)) not in have]
        problems += [f"{n} could not be created" for n in failed]
        names = [n for n in names if n not in failed]
    # columns
    raw, own, added = columns_in(bronze.database), columns_in(layer.database), []
    listed = {(r["schema"], r["table"]) for r in manifest_rows(layer) if r["track"] == "oracle"}
    with use_layer(layer):
        rules = load_rules()
    lacks = {}
    for key in sorted(listed & set(raw) & set(own)):
        known = rules_for(rules, *key)
        new = [x for x in raw[key] if x not in own[key] and x not in sweep_audit.AUDIT_SET and x not in known.ignore and x not in known.rename]
        if new:
            lacks[key] = new
    by_hand = _dropped_by_hand(layer, lacks, load_fe_changes(layer.database)) if lacks else set()
    for key, new in lacks.items():
        if key in by_hand:                                      # PostgreSQL does not keep the name, so it is not sure which one it was
            problems.append(f"{key[0]}.{key[1]} lacks {', '.join(new)} in {layer.name}, and a column was dropped there by hand: nothing is added. Add the column, or drop it with an FE file")
            continue
        for x in new:
            if not dry_run:
                try:
                    run_psql(f"ALTER TABLE {q(key[0])}.{q(key[1])} ADD COLUMN IF NOT EXISTS {q(x)} {raw[key][x]}", dbname=layer.database, timeout=0)
                except RuntimeError as e:
                    problems.append(f"{key[0]}.{key[1]}.{x} could not be added: {clip_error(e)}")
                    continue
            added.append(f"{key[0]}.{key[1]}.{x}")
    return names, added, problems


def _dropped_by_hand(layer, tables, changes):
    """The tables of `tables` that lost more columns in the layer than the FE files dropped."""
    given = json.dumps([list(k) for k in tables]).replace("'", "''")
    n = {(r["s"], r["t"]): int(r["n"]) for r in query_db_dicts(
        f"SELECT n.nspname AS s, r.relname AS t, count(*) AS n FROM json_array_elements('{given}'::json) g JOIN pg_namespace n ON n.nspname = g->>0 JOIN pg_class r ON r.relnamespace = n.oid AND r.relname = g->>1 "
        "JOIN pg_attribute a ON a.attrelid = r.oid AND a.attisdropped GROUP BY 1, 2", dbname=layer.database)}
    fe = {}
    for x in changes.rows:
        if x["kind"] == "column" and x["action"] == "dropped":
            key = (x["schema_name"].lower(), x["object_name"].split(".")[0].lower())
            fe[key] = fe.get(key, 0) + 1
    return {k for k, v in n.items() if v > fe.get((k[0].lower(), k[1].lower()), 0)}


def _create_like(src, tgt, rows):
    """Creates tables in the target with the definition they have in the source (pg_dump -s | psql). Returns the errors."""
    from engine.pipeline.sweep_copy import DB_FACTS_SQL, NO_LIMITS, RIGHTS, _foreign_owners, _rows, find_tools, tools_problem
    major = _rows(src.database, DB_FACTS_SQL)[0]["major"]
    tools = find_tools(major)
    if not tools:
        return [tools_problem(major)]
    name = lambda x: '"' + x.replace('"', '""') + '"'      # noqa: E731
    r = subprocess.run([tools[0], "-w", "-h", str(c.PGHOST), "-p", str(c.PGPORT), "-U", str(c.PGUSER), "-d", src.database, "-s", *(["--no-owner"] if _foreign_owners(src.database) else []),
                        *[f"--table={name(x['schema'])}.{name(x['table'])}" for x in rows]], capture_output=True, text=True, env=c.psql_env(options=NO_LIMITS))
    if r.returncode != 0:
        return [f"pg_dump failed: {r.stderr.strip()[-400:]}"]
    schemas = "".join(f"CREATE SCHEMA IF NOT EXISTS {q(s)};\n" for s in sorted({x["schema"] for x in rows}))
    p = subprocess.run([*c.psql_base_args(tgt.database), "-q", "-v", "ON_ERROR_STOP=0", "-f", "-"], input=schemas + r.stdout, capture_output=True, text=True, env=c.psql_env(options=NO_LIMITS))
    # a foreign key to a table that this layer does not have, or a right for a user that does not exist, does not matter
    return [x.split("ERROR:", 1)[1].strip() for x in p.stderr.splitlines() if "ERROR:" in x and not re.search(r"already exists|role .* does not exist|relation .* does not exist", x) and not RIGHTS.match(x)]


# -----------------------------------------------------------------------------
# table lists
# -----------------------------------------------------------------------------
def extend_lists(new):
    """
    Adds new tables, {(schema, table)}, to the table lists that exist: bronze gets all of them, the later layers the Oracle tables, silver also the VSAM tables a data model reads.
    A table that is listed already, enabled or not, stays as it is. Returns {layer: number of new rows}.
    """
    from engine.pipeline.sweep_layer_cmds import draft_manifests
    layers = chain()
    full = draft_manifests(need_oracle=False)[layers[0].name]
    draft = [r for r in full if (r["schema"], r["table"]) in new or tuple((r["parent"] or ".").split(".", 1)) in new]
    reads = set()
    if any(r["track"] == "vsam" for r in draft):
        try:
            from engine.evolution.sweep_models import discover
            reads = {tuple(i.split(".", 1)) for m in discover() for i in m.inputs}
        except (RuntimeError, OSError) as e:
            logger.warning(f"the inputs of the data models could not be read: {clip_error(e)}")
    out = {}
    for lay in layers:
        if not lay.manifest_path.exists():
            continue
        rows = manifest_rows(lay, kinds=KINDS, include_disabled=True)
        have = {(r["schema"], r["table"]) for r in rows}
        add = [r for r in draft if (r["schema"], r["table"]) not in have and tuple((r["parent"] or ".").split(".", 1)) not in {k for k in have if k not in new}
               and (r["track"] == "oracle" or lay.upstream is None or lay.upstream == layers[0].name and (r["schema"], r["table"]) in reads)]
        if add:
            write_manifest(lay, rows + add, force=True)            # keeps a .bak
            out[lay.name] = len(add)
    return out


def missing_lists():
    """The layers of the chain without a table list."""
    return [lay for lay in chain() if not lay.manifest_path.exists()]


def ensure_lists(note, dry_run=False):
    """
    The table lists (manifest/<layer>_tables.csv) before a chain or a copy (8.55): the ones that do not exist are created like `layers init-manifests` and `accept-drafts` do it. A table that
    is in bronze but in no list, because its track was loaded after the lists were made, is added. Every other row of an existing list stays as it is.
    """
    from engine.pipeline.sweep_layer_cmds import planned_lists
    from engine.pipeline.sweep_objects import draft_objects
    lack = missing_lists()
    try:
        if lack:
            plan = planned_lists()
            if not any(r["track"] != "model_output" for rows in plan.values() for r in rows):
                return note("warn", "Table lists", "could not be created: neither the Oracle metadata nor the VSAM file list exists", "Run steps 1 to 3 of the tracks first.")
            tables = {n: sum(1 for r in rows if r["enabled"] and r["kind"] != "partition") for n, rows in plan.items()}
            left = sorted(f"{r['schema']}.{r['table']}" for r in plan.get("bronze", []) if r["track"] == "vsam" and "silver" in plan
                          and (r["schema"], r["table"]) not in {(x["schema"], x["table"]) for x in plan["silver"]})
            if not dry_run:
                for lay in lack:
                    write_manifest(lay, plan[lay.name])
                draft_objects(chain())
            note("ok", "Table lists", ("would be created: " if dry_run else "created: ") + ", ".join(f"{n} {k:,} table(s)" for n, k in tables.items())
                 + (f"; {len(left):,} VSAM table(s) stay in bronze, no data model reads them" if left else ""), "To leave a table out, set enabled=false in manifest/<layer>_tables.csv."
                 + (f" In bronze only: {', '.join(left[:10])}{' ...' if len(left) > 10 else ''}" if left else ""))
        first = chain()[0]
        if first.manifest_path.exists():
            listed = {(r["schema"], r["table"]) for r in manifest_rows(first, kinds=KINDS, include_disabled=True)}
            more = sorted((_known_oracle() | _known_vsam()) - listed)
            more = sorted(set(more) & tables_in(first.database)) if more else []
            if more:
                if not dry_run:
                    extend_lists(set(more))
                note("ok", "Table lists", f"{len(more)} table(s) of bronze were in no list and {'would be' if dry_run else 'were'} added: {_short(more)}")
    except (LayerError, RuntimeError, OSError, ValueError, KeyError) as e:
        note("warn", "Table lists", f"could not be checked: {clip_error(e)}")


def _known_vsam():
    """{(schema, table)} of the VSAM tables, empty when this installation does not use the VSAM track."""
    if not (c.VSAM_OUTPUTS_DIR / "vsam_02_load_matrix.csv").exists():
        return set()
    from engine.pipeline.sweep_layer_cmds import vsam_destination_tables
    return {(s, t) for s, t, _k in vsam_destination_tables()}


# -----------------------------------------------------------------------------
# bronze
# -----------------------------------------------------------------------------
def _changed_files(folder, patterns, outputs, made):
    """([files that are new or changed since they were read], what to store when they were read). `made` = a file the step writes: without a list, older files count as read."""
    files = sorted({f for p in patterns for f in Path(folder).glob(p) if f.is_file()}) if Path(folder).is_dir() else []
    now = {f.name: [f.stat().st_size, int(f.stat().st_mtime)] for f in files}
    try:
        seen = json.loads((outputs / SEEN_FILE).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        since = made.stat().st_mtime if made.exists() else 0
        seen = {n: v for n, v in now.items() if v[1] <= since}
    return [f for f in files if seen.get(f.name) != now[f.name]], now


def _seen(outputs, now):
    outputs.mkdir(parents=True, exist_ok=True)
    (outputs / SEEN_FILE).write_text(json.dumps(now, indent=1), encoding="utf-8")


_CREATE = re.compile(r'^\s*CREATE\s+(?:GLOBAL\s+TEMPORARY\s+)?TABLE\s+"?([\w$#]+)"?\s*\.\s*"?([\w$#]+)"?', re.I)


def _dump_tables(path):
    """{(schema, table)} that a dump creates."""
    out = set()
    with open(path, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            m = _CREATE.match(line) if "able" in line.lower() else None
            if m:
                out.add((m.group(1).lower(), norm_col(m.group(2))))
    return out


def _known_oracle():
    from engine.pipeline.sweep_layer_cmds import oracle_tables
    return {(s, t) for s, t, _k in oracle_tables()} if c.META_TABLES_CSV.exists() else set()


def _prepare_oracle(note, dry_run, inventory):
    from engine.core.sweep_ddlfrag import FragmentStore
    bronze = chain()[0]
    changed, now = _changed_files(c.ORACLE_INPUTS_DIR, ("*.sql", "*.ddl", "*.txt"), c.ORACLE_OUTPUTS_DIR, c.META_TABLES_CSV)
    main, read = c.find_oracle_dump(), []
    for f in changed:
        inside, known = _dump_tables(f), _known_oracle()
        if dry_run:
            fresh, views = sorted(inside - known - switched_off(bronze)), _new_views(bronze, f)
            note("ok", "New definitions (Oracle)", f"{f.name} would be read" + (f", {len(fresh)} new table(s) would be created: {_short(fresh)}" if fresh else "")
                 + (f", {len(views)} new view(s) would be created: {_names(views)}" if views else ""))
            continue
        if not inside:
            read.append(f)                                          # e.g. a file with views only
            continue
        whole = f == main and known <= inside                       # a dump of everything replaces the metadata; one with only the new tables is added to it
        code = _step("oracle", "extract", "--file", str(f), *([] if whole else ["--tables", ",".join(f"{s}.{t}" for s, t in sorted(inside))]))
        if code:
            note("warn", "New definitions (Oracle)", f"{f.name} could not be read, see the log above")
            now.pop(f.name, None)
        else:
            read.append(f)
    if read:
        from engine.pipeline.sweep_objects import extend_object_lists
        new = [f"{r['schema']}.{r['name']}" for r in extend_object_lists(read) if r["enabled"]]
        if new:
            note("ok", "New views and sequences (Oracle)", f"{len(new)} found: {_names(new)}", "They are created in every layer when their tables are there.")
    if changed and not dry_run:
        _seen(c.ORACLE_OUTPUTS_DIR, now)
    if inventory and not dry_run:
        if _step("oracle", "inventory"):
            note("warn", "File list (Oracle)", "the files could not be listed; the last list is used")
        else:
            try:
                unknown = json.loads((c.ORACLE_OUTPUTS_DIR / UNKNOWN_FILES).read_text(encoding="utf-8"))
            except (OSError, ValueError):
                unknown = []
            if unknown:
                note("warn", "File list (Oracle)", f"{len(unknown)} file(s) belong to no known table and are left out: {', '.join(unknown[:5])}{' ...' if len(unknown) > 5 else ''}",
                     "Put the DDL of the new tables into track_oracle/inputs and run the chain again.")
    known = _known_oracle()
    have, off = tables_in(bronze.database), switched_off(bronze)
    new = sorted(known - have - off)
    if new and not dry_run:
        lists = extend_lists(set(new))
        arg = ",".join(f"{s}.{t}" for s, t in new)
        bad = _step("oracle", "gen-ddl", "--tables", arg) or _step("oracle", "apply-ddl", "--skip-meta", "--tables", arg)
        bad = _step("oracle", "load-obj", "--tables", arg) or bad
        made = tables_in(bronze.database)
        lost = [f"{s}.{t}" for s, t in new if (s, t) not in made]
        note("warn" if lost or bad else "ok", "New tables (Oracle)", f"{len(new) - len(lost)} created in bronze: {_short(new, lost)}" + (f"; not created: {', '.join(lost[:5])}" if lost else ""),
             f"Added to the table lists of {', '.join(lists)}." if lists else "")
    elif new:
        note("ok", "New tables (Oracle)", f"{len(new)} would be created: {_short(new)}")
    # new columns of tables that exist
    cols, want = columns_in(bronze.database), _metadata_columns()
    lack = {k: [x for x in v if x not in cols[k] and x not in sweep_audit.AUDIT_SET] for k, v in want.items() if k in cols and k not in off}
    lack = {k: v for k, v in lack.items() if v}
    if lack and dry_run:
        note("ok", "New columns (Oracle)", ", ".join(f"{s}.{t}.{x}" for (s, t), v in sorted(lack.items()) for x in v)[:300] + " would be added")
    elif lack:
        _step("oracle", "gen-ddl", "--tables", ",".join(f"{s}.{t}" for s, t in sorted(lack)))
        store, done, bad = FragmentStore(c.ORACLE_OUTPUTS_DIR / "ddl_fragments" / bronze.name), [], []
        for (s, t), names in sorted(lack.items()):
            text = store.read(s, t, "tables")
            for x in names:
                m = re.search(rf'^\s*{re.escape(q(x))}\s+(.+?),?\s*$', text, re.M)
                kind = re.sub(r"\s+(?:NOT NULL|GENERATED\b.*|DEFAULT\b.*)", "", m.group(1), flags=re.I) if m else ""
                try:
                    if not kind:
                        raise RuntimeError("its type is not known")
                    run_psql(f"ALTER TABLE {q(s)}.{q(t)} ADD COLUMN IF NOT EXISTS {q(x)} {kind}", dbname=bronze.database, timeout=0)
                    done.append(f"{s}.{t}.{x}")
                except RuntimeError as e:
                    bad.append(f"{s}.{t}.{x}: {clip_error(e)}")
        note("warn" if bad else "ok", "New columns (Oracle)", f"{len(done)} added in bronze: {', '.join(done[:8])}{' ...' if len(done) > 8 else ''}" + (f"; not added: {'; '.join(bad[:3])}" if bad else ""))


def _new_views(bronze, dump):
    """["schema.view"] of a dump file that the object list of bronze does not have (nothing is written)."""
    from engine.pipeline.sweep_layers import read_objects
    from engine.pipeline.sweep_objects import draft_oracle_objects
    have = {(r["schema"], r["name"]) for r in read_objects(bronze, include_disabled=True)}
    return sorted(f"{r['schema']}.{r['name']}" for r in draft_oracle_objects(write_files=False, dump=dump)[0] if (r["schema"], r["name"]) not in have) if bronze.objects_path.exists() else []


def _metadata_columns():
    """{(schema, table): [column]} of the Oracle metadata (Step 01)."""
    import csv
    out = {}
    try:
        with open(c.META_TABLES_CSV, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                out.setdefault(((r.get("owner") or "").strip().lower(), norm_col(r.get("table_name", ""))), []).append(norm_col(r.get("column_name", "")))
    except OSError:
        pass
    return out


def _short(tables, without=()):
    return _names([f"{s}.{t}" for s, t in tables if f"{s}.{t}" not in without])


def _names(names):
    return ", ".join(names[:8]) + (f" and {len(names) - 8} more" if len(names) > 8 else "")


def _prepare_vsam(note, dry_run, inventory):
    from track_vsam.common_config import COPYBOOK_DIR
    bronze, matrix = chain()[0], c.VSAM_OUTPUTS_DIR / "vsam_02_load_matrix.csv"
    changed, now = _changed_files(COPYBOOK_DIR, ("*.txt", "*.cbl", "*.cob"), c.VSAM_OUTPUTS_DIR, matrix)
    if not matrix.exists() and not now:
        return                                                      # this installation does not use the VSAM track
    if changed and dry_run:
        note("ok", "New definitions (VSAM)", f"{len(changed)} copybook(s) would be read: {', '.join(f.name for f in changed[:5])}")
    elif changed:
        if _step("vsam", "extract"):
            note("warn", "New definitions (VSAM)", "the copybooks could not be read, see the log above")
        else:
            _seen(c.VSAM_OUTPUTS_DIR, now)
    if inventory and not dry_run and _step("vsam", "inventory"):
        note("warn", "File list (VSAM)", "the files could not be listed; the last list is used")
    if not matrix.exists():
        return
    from engine.pipeline.sweep_layer_cmds import vsam_destination_tables
    have, off = tables_in(bronze.database), switched_off(bronze)
    new = sorted({(s, t) for s, t, _k in vsam_destination_tables()} - have - off)
    if not new:
        return
    if dry_run:
        return note("ok", "New tables (VSAM)", f"{len(new)} would be created: {_short(new)}")
    lists = extend_lists(set(new))
    names = ",".join(sorted({t for _s, t in new}))
    _step("vsam", "type-gate", "--tables", names)                       # its exit code also stands for findings that only need a look
    bad = _step("vsam", "gen-ddl", "--tables", names) or _step("vsam", "apply-ddl", "--skip-meta", "--tables", names)
    bad = _step("vsam", "load-obj", "--tables", names) or bad
    made = tables_in(bronze.database)
    lost = [f"{s}.{t}" for s, t in new if (s, t) not in made]
    note("warn" if lost or bad else "ok", "New tables (VSAM)", f"{len(new) - len(lost)} created in bronze: {_short(new, lost)}" + (f"; not created: {', '.join(lost[:5])}" if lost else ""),
         f"Added to the table lists of {', '.join(lists)}." if lists else "")


def prepare_bronze(tracks, note, dry_run=False, inventory=True):
    """New definitions, the file list, new tables and new columns in bronze. note(state, stage, text, detail) takes the results. A problem here never stops the chain."""
    for track, run in (("oracle", _prepare_oracle), ("vsam", _prepare_vsam)):
        if track in tracks:
            try:
                run(note, dry_run, inventory)
            except (RuntimeError, OSError, ValueError, KeyError) as e:
                note("warn", f"New tables ({'Oracle' if track == 'oracle' else 'VSAM'})", f"could not be checked: {clip_error(e)}")


def waiting():
    """["schema.table"] that the next chain creates: in a new or changed DDL dump, or listed, in bronze, and missing in a later layer that is filled (for the web UI)."""
    from engine.pipeline.sweep_copy import layer_fill
    first = chain()[0]
    bronze, out = tables_in(first.database), []
    if not bronze:
        return []                                                   # day 1: everything is new
    fresh = _known_oracle()
    for f in _changed_files(c.ORACLE_INPUTS_DIR, ("*.sql", "*.ddl", "*.txt"), c.ORACLE_OUTPUTS_DIR, c.META_TABLES_CSV)[0]:
        fresh |= _dump_tables(f)
    out += [f"{s}.{t}" for s, t in fresh - bronze - switched_off(first)]
    for lay in chain()[1:]:
        if lay.database and layer_fill(lay) == "filled":
            out += [f"{r['schema']}.{r['table']}" for r in missing_tables(lay, bronze=bronze) if r["kind"] != "partition"]
    return sorted(set(out))


