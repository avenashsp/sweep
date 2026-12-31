#!/usr/bin/env python3
"""
sweep_copy.py - `layers copy`: fills a whole layer with a copy of the layer before it (day 1, also done by `chain`), and the extra layers after diamond (8.36).

  python3 sweep.py layers copy   --from bronze --to silver [--dry-run] [--workers 4] [--replace] [--bg]      # then silver -> gold, gold -> diamond (8.54)
  python3 sweep.py layers add    --name diamond_1 --database <name>
  python3 sweep.py layers copy   --from diamond --to diamond_1
  python3 sweep.py layers remove --name diamond_1

The copy is one point in time: one session exports a snapshot of the source and pg_dump and every COPY session read that snapshot. No data touches the
disk of this machine: the definitions go through pg_dump / pg_restore (a small file), the rows are streamed psql -> psql, big tables in several pieces.
Order: types, tables, functions, views (pre-data) -> rows and sequence values -> keys, indexes, foreign keys, triggers (post-data) -> ANALYZE ->
comparison with the source -> sweep_ctl.layer_identity.

A main layer does not get the tables of the source list (manifest) that its own list does not enable (left_out). It is never overwritten when it has data
(diamond), or only with --replace (silver, gold).
A copy that was stopped goes on where it ended: the schema sweep_copy of the target knows the finished pieces; tables that changed in the source since are
copied again. As long as that schema exists the layer guard refuses the layer, so an unfinished copy is never used.
"""
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import engine.core.sweep_common as c
from engine.core.sweep_common import clip_error, get_logger, lit, q, query_db_rows
from engine.pipeline.sweep_layers import LAYERS_FILE, LayerError, get_layer, identity_problem, load_layers

logger = get_logger("sweep_copy", to_file=False)

PIECE_MB = 1024                    # a bigger table is read in pieces of this size, by several workers at once
DROP_BATCH = 100                   # tables per DROP statement of --replace (every dropped table needs locks)
SKIP_DATA = ("sweep_delta", "sweep_stage")      # staging and delta rows: what the source applied is already in the tables
STATE_SCHEMA = "sweep_copy"        # in the target while a copy is not finished: what is done already
PROGRESS_FILE = "layers_copy_progress.json"      # in the Oracle reports folder: what the web UI shows in the Live Monitor
NO_LIMITS = "-c statement_timeout=0 -c idle_in_transaction_session_timeout=0"
USER_SCHEMA = "n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'"
NOT_EXT = "NOT EXISTS (SELECT 1 FROM pg_depend dep WHERE dep.objid = {oid} AND dep.classid = '{cls}'::regclass AND dep.deptype = 'e')"
IN_SCOPE = USER_SCHEMA + " AND n.nspname NOT IN (" + ", ".join(lit(s) for s in (*SKIP_DATA, STATE_SCHEMA)) + ")"


# -----------------------------------------------------------------------------
# settings file: add / remove
# -----------------------------------------------------------------------------
def _write_settings(lines):
    """Replaces the settings file atomically (same permissions); the old one is kept as .bak.<time>."""
    p = c.settings_file()
    backup = p.with_name(f"{p.name}.bak.{time.strftime('%Y%m%d_%H%M%S')}")
    n = 0
    while backup.exists():
        n += 1
        backup = p.with_name(f"{p.name}.bak.{time.strftime('%Y%m%d_%H%M%S')}_{n}")
    shutil.copy2(p, backup)
    tmp = p.with_name(f".{p.name}.tmp{os.getpid()}")
    try:
        with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, p.stat().st_mode & 0o777), "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        os.replace(tmp, p)
    finally:
        tmp.unlink(missing_ok=True)
    return backup.name


def _settings_lines():
    p = c.settings_file()
    if not p.exists():
        raise LayerError(f"{c.settings_label()} does not exist; create it first (cp settings/{c.SETTINGS_NAME}.sample settings/{c.SETTINGS_NAME})")
    return p.read_text(encoding="utf-8").splitlines()


def _name_of(line):
    kv = c.parse_env_line(line)
    return kv[0] if kv else None


def add_lines(lines, name, database, used):
    """The lines of the settings file with the new layer after the last database line, and its number. Raises LayerError."""
    name, database = str(name or "").strip().lower(), str(database or "").strip()
    problem = c.extra_name_problem(name, [n for n in used])
    if problem:
        raise LayerError(problem)
    if not c.DB_NAME_RE.match(database):
        raise LayerError("a database name has letters, digits, _ $ - (at most 63)")
    for other, db in used.items():
        if db and db.lower() == database.lower():
            raise LayerError(f"database {database} already belongs to layer {other}; every layer needs its own database")
    taken = {int(m.group(1)) for ln in lines for m in [re.match(r"^(?:LAYER|PGDATABASE)_(\d+)$", _name_of(ln) or "")] if m}
    n = next(i for i in range(len(c.MAIN_LAYERS) + 1, 1000) if i not in taken)
    at = max((i for i, ln in enumerate(lines) if c.ENV_LAYER_VAR.match(_name_of(ln) or "")), default=len(lines) - 1) + 1
    return lines[:at] + [f"export LAYER_{n}={name}", f"export PGDATABASE_{n}={database}"] + lines[at:], n


def remove_lines(lines, name):
    """The lines without the extra layer. Raises LayerError when there is no such extra layer."""
    name = str(name or "").strip().lower()
    n = next((m.group(1) for ln in lines for kv in [c.parse_env_line(ln)] if kv for m in [re.match(r"^LAYER_(\d+)$", kv[0])]
              if m and kv[1].strip().lower() == name), None)
    if name in c.MAIN_LAYERS:
        raise LayerError(f"{name} is one of the four main layers and cannot be removed")
    if n is None:
        raise LayerError(f"there is no extra layer {name!r}")
    return [ln for ln in lines if _name_of(ln) not in (f"LAYER_{n}", f"PGDATABASE_{n}")]


def database_state(dbname):
    """'empty' | 'filled'. Raises LayerError when the database cannot be reached."""
    try:
        return "filled" if _objects_count(dbname) else "empty"
    except RuntimeError as e:
        raise LayerError(f"database {dbname} cannot be reached: {clip_error(e)}. Create it first (for example in pgAdmin); nothing was changed") from None


def add_layer(name, database):
    """`layers add`: tests the connection, then writes LAYER_<n> and PGDATABASE_<n>. Returns (number, state of the database, backup)."""
    lines = _settings_lines()
    new, n = add_lines(lines, name, database, {l.name: l.database for l in load_layers()})
    state = database_state(database.strip())
    return n, state, _write_settings(new)


def remove_layer(name):
    """`layers remove`: only the settings; the database is never touched. Also removes the layer's own entry of sweep_layers.json."""
    lay_name = str(name or "").strip().lower()
    backup = _write_settings(remove_lines(_settings_lines(), lay_name))
    doc = json.loads(LAYERS_FILE.read_text(encoding="utf-8"))
    kept = [e for e in doc.get("layers", []) if e.get("name") != lay_name]
    if len(kept) != len(doc.get("layers", [])):
        doc["layers"] = kept
        tmp = LAYERS_FILE.with_name(f".{LAYERS_FILE.name}.tmp{os.getpid()}")
        tmp.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        os.replace(tmp, LAYERS_FILE)
    return backup


# -----------------------------------------------------------------------------
# pg_dump / pg_restore
# -----------------------------------------------------------------------------
def tool_version(path):
    try:
        out = subprocess.run([str(path), "--version"], capture_output=True, text=True, timeout=20).stdout
    except (OSError, subprocess.TimeoutExpired):
        return 0
    m = re.search(r"\)\s+(\d+)", out)                  # pg_dump (PostgreSQL) 16.3 (Ubuntu 16.3-1)
    return int(m.group(1)) if m else 0


def find_tools(server_major):
    """(pg_dump, pg_restore, major) with the lowest suitable version: pg_dump must not be older than the server. None when there is none."""
    folders = [Path(p).parent for p in (shutil.which("pg_dump"), shutil.which(c.PSQL_BIN)) if p]
    for pattern in ("usr/pgsql-*/bin", "usr/lib/postgresql/*/bin", "opt/homebrew/opt/postgresql@*/bin", "Program Files/PostgreSQL/*/bin"):
        folders += sorted(Path("/").glob(pattern))
    best = None
    for d in dict.fromkeys(folders):
        dump, restore = (shutil.which(t, path=str(d)) for t in ("pg_dump", "pg_restore"))
        if not dump or not restore:
            continue
        v = tool_version(dump)
        if v >= server_major and tool_version(restore) >= v and (best is None or v < best[2]):
            best = (dump, restore, v)
    return best


def tools_problem(server_major):
    return None if find_tools(server_major) else (f"pg_dump and pg_restore {server_major} or newer are needed on this machine to copy a layer or a new table "
                                                  f"(for example: dnf install postgresql{server_major}, or apt install postgresql-client-{server_major})")


# -----------------------------------------------------------------------------
# facts about a database
# -----------------------------------------------------------------------------
class Session:
    """One psql session that stays open (it holds the snapshot, or the lock of the target)."""

    def __init__(self, dbname):
        self.p = subprocess.Popen([*c.psql_base_args(dbname), "-qAt", "-v", "ON_ERROR_STOP=1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True, encoding="utf-8", env=c.psql_env({"PGCLIENTENCODING": "UTF8"}, options=NO_LIMITS))

    def ask(self, sql):
        out = []
        try:
            self.p.stdin.write(sql.rstrip().rstrip(";") + ";\n\\echo @@SWEEP_END@@\n")
            self.p.stdin.flush()
        except OSError:
            pass
        for line in self.p.stdout:
            if line.rstrip("\n") == "@@SWEEP_END@@":
                return out
            out.append(line.rstrip("\n"))
        raise RuntimeError("database session ended: " + " ".join(out)[-500:])

    def rows(self, sql):
        return [json.loads(x) for x in self.ask(f"SELECT row_to_json(x) FROM ({sql}) x") if x]

    def close(self):
        try:
            self.p.stdin.close()
            self.p.wait(timeout=10)
        except (OSError, subprocess.TimeoutExpired):
            self.p.kill()
            self.p.wait()
        self.p.stdout.close()


def _rows(dbname, sql):
    """Rows as dicts with real types."""
    return [json.loads(x) for x in query_db_rows(f"SELECT row_to_json(x) FROM ({sql}) x", dbname=dbname) if x.strip()]


# (kind, SQL for the names): everything pg_dump copies that a layer uses. Automatic objects of partitions are left out: PostgreSQL names them itself.
INVENTORY = [
    ("schema", f"SELECT n.nspname AS name FROM pg_namespace n WHERE {USER_SCHEMA} AND " + NOT_EXT.format(oid="n.oid", cls="pg_namespace")),
    ("table", f"SELECT n.nspname || '.' || r.relname FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE r.relkind IN ('r', 'p', 'f') AND {IN_SCOPE} AND "
     + NOT_EXT.format(oid="r.oid", cls="pg_class")),
    ("view", f"SELECT n.nspname || '.' || r.relname FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE r.relkind IN ('v', 'm') AND {IN_SCOPE} AND "
     + NOT_EXT.format(oid="r.oid", cls="pg_class")),
    ("sequence", f"SELECT n.nspname || '.' || r.relname FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE r.relkind = 'S' AND {IN_SCOPE} AND "
     + NOT_EXT.format(oid="r.oid", cls="pg_class")),
    ("index", f"SELECT n.nspname || '.' || r.relname FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace JOIN pg_index i ON i.indexrelid = r.oid WHERE i.indisvalid "
     f"AND {IN_SCOPE} AND NOT r.relispartition AND " + NOT_EXT.format(oid="i.indrelid", cls="pg_class")),
    ("constraint", f"SELECT n.nspname || '.' || r.relname || '.' || k.conname FROM pg_constraint k JOIN pg_class r ON r.oid = k.conrelid JOIN pg_namespace n ON n.oid = r.relnamespace "
     f"WHERE k.contype IN ('c', 'f', 'p', 'u', 'x') AND k.conparentid = 0 AND {IN_SCOPE} AND " + NOT_EXT.format(oid="r.oid", cls="pg_class")),
    ("trigger", f"SELECT n.nspname || '.' || r.relname || '.' || t.tgname FROM pg_trigger t JOIN pg_class r ON r.oid = t.tgrelid JOIN pg_namespace n ON n.oid = r.relnamespace "
     f"WHERE NOT t.tgisinternal AND t.tgparentid = 0 AND {IN_SCOPE} AND " + NOT_EXT.format(oid="r.oid", cls="pg_class")),
    ("function", f"SELECT n.nspname || '.' || f.proname || '(' || pg_get_function_identity_arguments(f.oid) || ')' FROM pg_proc f JOIN pg_namespace n ON n.oid = f.pronamespace "
     f"WHERE {IN_SCOPE} AND " + NOT_EXT.format(oid="f.oid", cls="pg_proc")),
    ("type", f"SELECT n.nspname || '.' || t.typname FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace LEFT JOIN pg_class r ON r.oid = t.typrelid "
     f"WHERE (t.typtype IN ('e', 'd', 'r') OR (t.typtype = 'c' AND r.relkind = 'c')) AND {IN_SCOPE} AND " + NOT_EXT.format(oid="t.oid", cls="pg_type")),
    ("extension", "SELECT extname FROM pg_extension"),
    ("event trigger", "SELECT evtname FROM pg_event_trigger e WHERE " + NOT_EXT.format(oid="e.oid", cls="pg_event_trigger")),
]


def inventory_sql():
    return " UNION ALL ".join(f"SELECT {lit(kind)} AS kind, x.name::text AS name FROM ({sql}) x(name)" for kind, sql in INVENTORY)


def _objects_count(dbname):
    """Objects of the user in the database. The default schema public and extensions do not count: such a database is empty."""
    return sum(1 for r in _rows(dbname, inventory_sql()) if r["kind"] != "extension" and not (r["kind"] == "schema" and r["name"] == "public"))


TABLES_SQL = f"""
SELECT r.oid::bigint AS oid, n.nspname AS s, r.relname AS t, r.relkind::text AS kind, r.relfilenode::bigint AS node,
       CASE WHEN r.relkind = 'r' THEN pg_relation_size(r.oid) ELSE 0 END AS bytes,
       (SELECT coalesce(json_agg(a.attname ORDER BY a.attnum), '[]') FROM pg_attribute a WHERE a.attrelid = r.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '') AS cols
  FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace
 WHERE r.relkind IN ('r', 'p') AND {IN_SCOPE} AND {NOT_EXT.format(oid='r.oid', cls='pg_class')}
"""

DB_FACTS_SQL = """
SELECT pg_encoding_to_char(d.encoding) AS encoding, d.datcollate AS "collation", d.datctype AS ctype, to_jsonb(d) ->> 'datlocprovider' AS provider,
       pg_get_userbyid(d.datdba) AS owner, pg_has_role(current_user, d.datdba, 'USAGE') AS mine, has_database_privilege(d.oid, 'CREATE') AS can_create,
       current_user::text AS me, current_setting('server_version_num')::int / 10000 AS major, pg_database_size(d.oid) AS bytes,
       (SELECT coalesce(json_agg(coalesce('for user ' || pg_get_userbyid(nullif(x.setrole, 0)) || ': ', '') || u ORDER BY 1), '[]')
          FROM pg_db_role_setting x, unnest(x.setconfig) u WHERE x.setdatabase = d.oid) AS settings,
       (SELECT coalesce(json_agg(DISTINCT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END || ': ' || a.privilege_type), '[]')
          FROM aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a WHERE a.grantee <> d.datdba) AS grants
  FROM pg_database d WHERE d.datname = current_database()
"""


def _size(n):
    for unit in ("B", "kB", "MB", "GB"):
        if abs(n) < 1024:
            return f"{n:.0f} {unit}" if unit in ("B", "kB") else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


# -----------------------------------------------------------------------------
# what is in a layer, and what a layer does not get
# -----------------------------------------------------------------------------
CONTROL_SCHEMAS = (*c.EXCLUDED_SCHEMAS, STATE_SCHEMA)      # public: SWEEP keeps its helper functions and the view dual there


def layer_fill(layer):
    """'empty' (no table or view apart from the control tables of SWEEP) | 'unfinished' (a copy into it did not finish) | 'filled'. Raises LayerError when it cannot be reached."""
    try:
        r = _rows(layer.database, f"SELECT to_regclass('{STATE_SCHEMA}.state') IS NOT NULL AS part, EXISTS (SELECT 1 FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace "
                                  f"WHERE r.relkind IN ('r', 'p', 'v', 'm', 'f') AND {USER_SCHEMA} AND n.nspname NOT IN ({', '.join(lit(s) for s in CONTROL_SCHEMAS)}) AND "
                                  + NOT_EXT.format(oid="r.oid", cls="pg_class") + ") AS objects")[0]
    except RuntimeError as e:
        raise LayerError(f"database {layer.database} (layer {layer.name}) cannot be reached: {clip_error(e)}") from None
    return "unfinished" if r["part"] else "filled" if r["objects"] else "empty"


def left_out(src, tgt):
    """
    The tables a main layer does not get, although the one before it has them: tables of the source list (manifest) that the list of the target does not enable, such as the
    VSAM tables no data model reads. Tables that are in no list, e.g. created by an FE file, go along. With their partitions, the views that read them and everything that
    belongs to them. Returns ([{s, t, kind}], {(kind, name)} as in the inventory).
    """
    from engine.pipeline.sweep_layers import KINDS, manifest_rows
    if tgt.extra or not tgt.manifest_path.exists():
        return [], set()
    listed = lambda lay: manifest_rows(lay, kinds=KINDS, include_disabled=True)      # noqa: E731
    own = listed(tgt)
    keep = {(r["schema"], r["table"]) for r in own if r["enabled"]}
    names = {(r["schema"], r["table"]) for r in listed(src)} | {(r["schema"], r["table"]) for r in own}
    names -= keep
    if not names:
        return [], set()
    given = lit(json.dumps([{"s": s, "t": t} for s, t in sorted(names)]))
    gone = f"""WITH RECURSIVE gone AS (
  SELECT r.oid FROM json_to_recordset({given}::json) x(s text, t text) JOIN pg_namespace n ON n.nspname = x.s JOIN pg_class r ON r.relnamespace = n.oid AND r.relname = x.t AND r.relkind IN ('r', 'p')
  UNION
  SELECT z.oid FROM gone, LATERAL (SELECT i.inhrelid AS oid FROM pg_inherits i WHERE i.inhparent = gone.oid
                                   UNION ALL SELECT w.ev_class FROM pg_depend d JOIN pg_rewrite w ON w.oid = d.objid WHERE d.classid = 'pg_rewrite'::regclass
                                      AND d.refclassid = 'pg_class'::regclass AND d.refobjid = gone.oid) z)
"""
    rel = "FROM gone JOIN pg_class r ON r.oid = gone.oid JOIN pg_namespace n ON n.oid = r.relnamespace"
    tables = [json.loads(x) for x in query_db_rows(gone + f"SELECT json_build_object('s', n.nspname, 't', r.relname, 'kind', r.relkind) {rel}", dbname=src.database) if x.strip()]
    if not tables:
        return [], set()
    more = [json.loads(x) for x in query_db_rows(gone + """SELECT json_build_object('k', y.k, 'n', y.n) FROM (
  SELECT 'index' AS k, n.nspname || '.' || r.relname AS n FROM gone JOIN pg_index i ON i.indrelid = gone.oid JOIN pg_class r ON r.oid = i.indexrelid JOIN pg_namespace n ON n.oid = r.relnamespace
  UNION ALL SELECT 'sequence', n.nspname || '.' || r.relname FROM gone JOIN pg_depend d ON d.refclassid = 'pg_class'::regclass AND d.refobjid = gone.oid AND d.classid = 'pg_class'::regclass
       AND d.deptype IN ('a', 'i') JOIN pg_class r ON r.oid = d.objid AND r.relkind = 'S' JOIN pg_namespace n ON n.oid = r.relnamespace
  UNION ALL SELECT 'constraint', n.nspname || '.' || r.relname || '.' || k.conname FROM gone JOIN pg_constraint k ON gone.oid IN (k.conrelid, k.confrelid) JOIN pg_class r ON r.oid = k.conrelid
       JOIN pg_namespace n ON n.oid = r.relnamespace
  UNION ALL SELECT 'trigger', n.nspname || '.' || r.relname || '.' || t.tgname FROM gone JOIN pg_trigger t ON t.tgrelid = gone.oid JOIN pg_class r ON r.oid = t.tgrelid
       JOIN pg_namespace n ON n.oid = r.relnamespace) y""", dbname=src.database) if x.strip()]
    return tables, {("view" if r["kind"] in "vm" else "table", f"{r['s']}.{r['t']}") for r in tables} | {(r["k"], r["n"]) for r in more}


# -----------------------------------------------------------------------------
# check first
# -----------------------------------------------------------------------------
def source_problem(src):
    """Text when the source layer is not completely filled, or None: the latest promote of every table must have succeeded."""
    rows = _rows(src.database, "SELECT target_schema || '.' || target_table AS t, status FROM (SELECT DISTINCT ON (target_schema, target_table) target_schema, target_table, status "
                 f"FROM sweep_ctl.promote_log WHERE target_layer = {lit(src.name)} ORDER BY target_schema, target_table, id DESC) x")
    if not rows:
        return f"{src.name} was not filled by promote yet"
    bad = sorted(r["t"] for r in rows if r["status"] == "FAILED")
    if bad:
        return f"the last promote into {src.name} failed for {len(bad)} table(s): {', '.join(bad[:5])}{' ...' if len(bad) > 5 else ''}"
    return None


def _writers(dbname):
    return _rows(dbname, f"SELECT pid, application_name AS app FROM pg_stat_activity WHERE datname = {lit(dbname)} AND {c.SWEEP_SESSIONS} AND backend_xid IS NOT NULL AND pid <> pg_backend_pid()")


def check(src, tgt, replace=False):
    """(facts, notes, blockers) of a copy src -> tgt. Changes nothing."""
    from engine.evolution.sweep_migrate import LATEST_VERSION
    facts, notes, blockers = [], [], []
    if not tgt.extra and tgt.upstream != src.name:
        raise LayerError(f"a copy fills the next layer: {' or '.join(f'{a} to {b}' for a, b in zip(c.MAIN_LAYERS, c.MAIN_LAYERS[1:]))}")
    if tgt.extra and src.name not in c.MAIN_LAYERS[-2:]:
        raise LayerError(f"--from must be {' or '.join(c.MAIN_LAYERS[-2:])}")
    for lay in load_layers():
        if lay.name != tgt.name and lay.database.lower() == tgt.database.lower():
            raise LayerError(f"database {tgt.database} also belongs to layer {lay.name}; every layer needs its own database")
    for lay in (src, tgt):
        try:
            c.run_psql("SELECT 1", dbname=lay.database)
        except RuntimeError as e:
            raise LayerError(f"database {lay.database} (layer {lay.name}) cannot be reached: {clip_error(e)}") from None
    a, b = _rows(src.database, DB_FACTS_SQL)[0], _rows(tgt.database, DB_FACTS_SQL)[0]
    facts.append(("Source", f"{src.name} ({src.database}), {_size(a['bytes'])} in the database (tables, indexes and history)"))
    facts.append(("Target", f"{tgt.name} ({tgt.database})"))
    tools = find_tools(a["major"])
    if tools:
        facts.append(("Tools", f"pg_dump {tools[2]} for PostgreSQL {a['major']} ({tools[0]})"))
    else:
        blockers.append(tools_problem(a["major"]))
    # source
    if not _rows(src.database, "SELECT to_regclass('sweep_ctl.schema_version') IS NOT NULL AS ok")[0]["ok"]:
        blockers.append(f"{src.name} is empty: it was never migrated and filled")
    else:
        done = {r["version"] for r in _rows(src.database, "SELECT version FROM sweep_ctl.schema_version")}
        problem = identity_problem(src, dbname=src.database)
        if problem:
            blockers.append(problem)
        if LATEST_VERSION not in done:
            blockers.append(f"{src.name} is not migrated to this version: run `python3 sweep.py migrate --layer {src.name}` first")
        else:
            problem = source_problem(src) if tgt.extra else None if layer_fill(src) == "filled" else f"{src.name} has no tables yet"
            if problem:
                blockers.append(problem)
        if _writers(src.database):
            blockers.append(f"a SWEEP job is writing to {src.name}; wait until it has finished")
    # target
    n = _objects_count(tgt.database)
    fill = layer_fill(tgt)
    if fill == "unfinished":
        facts.append(("Target content", "a copy that did not finish: it goes on, or starts again when the source has changed"))
    elif not tgt.extra and fill == "empty":
        facts.append(("Target content", "empty"))
        problem = identity_problem(tgt, dbname=tgt.database)
        if problem:
            blockers.append(problem)
    else:
        facts.append(("Target content", f"{n} object(s): everything in it would be replaced" if n else "empty"))
        if n and tgt.final and not tgt.extra:
            blockers.append(f"{tgt.name} has data: it is the live database and is never overwritten by a copy")
        elif n and not replace:
            blockers.append(f"{tgt.database} is not empty; a new copy replaces everything in it and needs --replace")
    if not tgt.extra:
        gone = left_out(src, tgt)[0]
        if gone:
            facts.append(("Not copied", f"{len(gone)} table(s) and view(s) that the table list of {tgt.name} does not have"))
        elif not tgt.manifest_path.exists():
            notes.append(f"{tgt.name} has no table list ({tgt.manifest_path.name}): every table is copied")
    if _writers(tgt.database):
        blockers.append(f"a SWEEP job is writing to {tgt.name}; wait until it has finished")
    if not b["can_create"]:
        blockers.append(f"{b['me']} may not create schemas in {tgt.database}: GRANT CREATE ON DATABASE {q(tgt.database)} TO {q(b['me'])}")
    if n and (replace or fill == "unfinished" or not tgt.extra and fill == "empty"):
        if not b["mine"]:
            blockers.append(f"{b['me']} is not the owner of {tgt.database} ({b['owner']} is) and cannot empty it")
        other = _rows(tgt.database, f"SELECT n.nspname AS s, pg_get_userbyid(n.nspowner) AS o FROM pg_namespace n WHERE {USER_SCHEMA} AND n.nspname <> 'public' AND "
                      + NOT_EXT.format(oid="n.oid", cls="pg_namespace") + " AND NOT pg_has_role(current_user, n.nspowner, 'USAGE')")
        if other:
            blockers.append(f"schema(s) of another owner in {tgt.database} cannot be dropped: " + ", ".join(f"{r['s']} ({r['o']})" for r in other[:5]))
        users = _rows(tgt.database, f"SELECT count(*) AS n FROM pg_stat_activity WHERE datname = {lit(tgt.database)} AND pid <> pg_backend_pid()")[0]["n"]
        if users:
            notes.append(f"{users} other session(s) are connected to {tgt.database}; a table they use cannot be dropped")
    # differences a copy does not carry over: they belong to the database, not to its content
    if a["encoding"] != b["encoding"]:
        (notes if b["encoding"] == "UTF8" else blockers).append(f"encoding differs: {a['encoding']} in {src.database}, {b['encoding']} in {tgt.database}")
    if (a["collation"], a["ctype"], a["provider"]) != (b["collation"], b["ctype"], b["provider"]):
        notes.append(f"collation differs: {a['collation']} in {src.database}, {b['collation']} in {tgt.database}; texts can sort in another order")
    for what, key, how in (("settings", "settings", "ALTER DATABASE ... SET"), ("rights", "grants", "GRANT ... ON DATABASE")):
        gone = [x for x in a[key] if x not in b[key]]
        if gone:
            notes.append(f"{what} of the database {src.database} that {tgt.database} lacks and a copy does not carry over ({how}): {', '.join(gone[:8])}{' ...' if len(gone) > 8 else ''}")
    extra = _rows(src.database, "SELECT (SELECT count(*) FROM pg_publication) AS pubs, (SELECT count(*) FROM pg_largeobject_metadata) AS los, "
                  f"(SELECT count(*) FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE r.relkind = 'f' AND {IN_SCOPE}) AS ft")[0]
    for k, text in (("pubs", "publication(s)"), ("los", "large object(s)")):
        if extra[k]:
            notes.append(f"{extra[k]} {text} of {src.database} are not copied")
    if extra["ft"]:
        notes.append(f"{extra['ft']} foreign table(s): the definition is copied, the rows stay where they are")
    owners = _foreign_owners(src.database)
    if owners:
        notes.append(f"objects owned by {', '.join(owners[:5])} will belong to {a['me']} in the copy ({a['me']} may not create objects for these owners)")
    return facts, notes, blockers


def _foreign_owners(dbname):
    """Owners of source objects the current user cannot create objects for."""
    return [r["o"] for r in _rows(dbname, "SELECT DISTINCT pg_get_userbyid(o) AS o FROM (SELECT r.relowner AS o FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace "
                                  f"WHERE {IN_SCOPE} UNION SELECT n.nspowner FROM pg_namespace n WHERE {USER_SCHEMA} UNION SELECT f.proowner FROM pg_proc f JOIN pg_namespace n ON n.oid = f.pronamespace "
                                  f"WHERE {IN_SCOPE}) x WHERE NOT pg_has_role(current_user, o, 'MEMBER') ORDER BY 1")]


# -----------------------------------------------------------------------------
# the copy
# -----------------------------------------------------------------------------
def empty_database(dbname):
    """Drops everything of the user in the target (--replace). In small steps: one big DROP needs a lock for every table at once."""
    opts = {"PGOPTIONS": "-c statement_timeout=0 -c lock_timeout=60s"}
    run = lambda sql: c.run_psql(sql, dbname=dbname, extra_env=opts, timeout=0)      # noqa: E731
    for r in _rows(dbname, "SELECT evtname AS e FROM pg_event_trigger e WHERE " + NOT_EXT.format(oid="e.oid", cls="pg_event_trigger")):
        run(f"DROP EVENT TRIGGER {q(r['e'])}")                 # first: SWEEP's own one would record every DROP
    run("SET client_min_messages = warning; DROP TABLE IF EXISTS sweep_ctl.layer_identity")            # from here on the layer guard refuses this database
    tables = _rows(dbname, f"SELECT n.nspname AS s, r.relname AS t FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE r.relkind IN ('r', 'p', 'f') AND {USER_SCHEMA} AND "
                   + NOT_EXT.format(oid="r.oid", cls="pg_class") + " ORDER BY r.relispartition DESC, 1, 2")
    for i in range(0, len(tables), DROP_BATCH):
        run("SET client_min_messages = warning; DROP TABLE IF EXISTS " + ", ".join(f"{q(r['s'])}.{q(r['t'])}" for r in tables[i:i + DROP_BATCH]) + " CASCADE")
    for r in _rows(dbname, f"SELECT n.nspname AS s FROM pg_namespace n WHERE {USER_SCHEMA} AND n.nspname <> 'public' AND " + NOT_EXT.format(oid="n.oid", cls="pg_namespace")):
        run(f"SET client_min_messages = warning; DROP SCHEMA IF EXISTS {q(r['s'])} CASCADE")
    if [r for r in _rows(dbname, inventory_sql()) if r["name"].startswith("public.")]:
        run("SET client_min_messages = warning; DROP SCHEMA public CASCADE; CREATE SCHEMA public AUTHORIZATION pg_database_owner; GRANT USAGE ON SCHEMA public TO PUBLIC")
    return len(tables)


BENIGN = re.compile(r"schema \"public\" already exists|must be owner of extension", re.I)
RIGHTS = re.compile(r"^\s*(GRANT|REVOKE|COMMENT ON|ALTER DEFAULT PRIVILEGES|SET SESSION AUTHORIZATION|ALTER [A-Z ]+ .* OWNER TO)\b", re.I)


def restore_errors(text):
    """(errors, notes) of the output of pg_restore: a right or comment that cannot be set is a note, everything else is an error."""
    errors, notes = [], []
    parts = re.split(r"^pg_restore: error: ", text or "", flags=re.M)[1:]
    for p in parts:
        first = p.strip().splitlines()[0]
        cmd = p.split("Command was:", 1)[1].strip().splitlines()[0] if "Command was:" in p else ""
        if BENIGN.search(first):
            continue
        line = first.replace("could not execute query: ", "") + (f" [{cmd[:160]}]" if cmd else "")
        (notes if RIGHTS.match(cmd) else errors).append(line)
    return errors, notes


def _restore(tool, dbname, archive, section, workers, no_owner):
    args = [tool, "-w", "-h", str(c.PGHOST), "-p", str(c.PGPORT), "-U", str(c.PGUSER), "-d", dbname, f"--section={section}"]
    args += (["-j", str(workers)] if section == "post-data" and workers > 1 else []) + (["--no-owner"] if no_owner else []) + [str(archive)]
    r = subprocess.run(args, capture_output=True, text=True, env=c.psql_env(options=NO_LIMITS))
    errors, notes = restore_errors(r.stderr)
    if r.returncode != 0 and not errors and not notes and "errors ignored" not in r.stderr:
        errors = [(r.stderr or r.stdout).strip()[-500:] or f"pg_restore ended with code {r.returncode}"]
    return errors, notes


class Stopped(RuntimeError):
    """Another worker failed."""


def _copy_piece(snapshot, src_db, tgt_db, piece, stop, progress, mark=None):
    """One transaction in the target: the rows of one table, or of one range of its blocks. Returns the number of rows. The rows sent and stored must be equal.
    With `mark` the piece is noted as done in the same transaction, so a copy that was stopped goes on after it."""
    s, t, cols, lo, hi = piece
    where = "" if lo is None else f" WHERE ctid >= '({lo},0)'::tid" + ("" if hi is None else f" AND ctid < '({hi},0)'::tid")
    names = ", ".join(q(x) for x in cols)
    env = {"PGCLIENTENCODING": "UTF8"}
    src = subprocess.Popen([*c.psql_base_args(src_db), "-q", "-v", "ON_ERROR_STOP=1", "-c", "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                            "-c", f"SET TRANSACTION SNAPSHOT {lit(snapshot)}", "-c", "SET LOCAL row_security = off",
                            "-c", f"COPY (SELECT {names} FROM ONLY {q(s)}.{q(t)}{where}) TO STDOUT", "-c", "COMMIT"],
                           stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=c.psql_env(env, options=NO_LIMITS))
    tgt = subprocess.Popen([*c.psql_base_args(tgt_db), "-v", "ON_ERROR_STOP=1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                           env=c.psql_env(env, options=NO_LIMITS + " -c synchronous_commit=off"))
    sent = 0
    try:
        try:
            tgt.stdin.write(f"BEGIN;\nCOPY {q(s)}.{q(t)} ({names}) FROM STDIN;\n".encode())
            while True:
                chunk = src.stdout.read(1 << 20)
                if not chunk:
                    break
                if stop.is_set():
                    raise Stopped(f"{s}.{t}: stopped")
                n = chunk.count(b"\n")                  # text format: exactly one line per row, a line break inside a value is written as \n
                sent += n
                tgt.stdin.write(chunk)
                progress(len(chunk), n)
            err = src.stderr.read().decode("utf-8", "replace").strip()
            if src.wait() != 0:                         # never commit the first part of a table
                raise RuntimeError(f"{s}.{t}: reading failed: {err[-400:]}")
            note = "" if mark is None else (f"INSERT INTO {STATE_SCHEMA}.done VALUES ({lit(s)}, {lit(t)}, {'NULL' if lo is None else lo}, {'NULL' if hi is None else hi}, {sent}, {lit(mark)});\n")
            tgt.stdin.write(b"\\.\n" + note.encode() + b"COMMIT;\n")
            tgt.stdin.close()
        except OSError:                                 # psql of the target ended: its message is in the output
            pass
        out = tgt.stdout.read().decode("utf-8", "replace")
        if tgt.wait() != 0:
            raise RuntimeError(f"{s}.{t}: writing failed: {out.strip()[-400:]}")
        m = re.search(r"^COPY (\d+)$", out, re.M)
        stored = int(m.group(1)) if m else -1
        if stored != sent or "COMMIT" not in out:
            raise RuntimeError(f"{s}.{t}: {sent} row(s) read, {stored} stored")
        return stored
    finally:
        for p in (src, tgt):
            if p.poll() is None:
                p.kill()
                p.wait()
        for f in (src.stdout, src.stderr, tgt.stdout, tgt.stdin):
            try:
                f.close()
            except OSError:
                pass


def pieces(tables, piece_mb=None):
    """[(schema, table, columns, first block, end block)], the big ones first. A table above the piece size is split by its blocks."""
    size, out = max(8192, int((piece_mb or PIECE_MB) * 1024 * 1024)), []
    for r in tables:
        if r["kind"] != "r":
            continue
        if not r["cols"]:
            raise LayerError(f"{r['s']}.{r['t']} has no columns that can be copied")
        n = r["bytes"] // size + 1
        if n <= 1:
            out.append((r["bytes"], (r["s"], r["t"], r["cols"], None, None)))
            continue
        step = -(-(r["bytes"] // 8192) // n)
        for i in range(n):                              # the last piece has no end: the file may have grown since
            out.append((size, (r["s"], r["t"], r["cols"], i * step, None if i == n - 1 else (i + 1) * step)))
    return [p for _, p in sorted(out, key=lambda x: -x[0])]


def _parallel(jobs, workers):
    """Runs the callables; the first error stops the rest and is raised."""
    stop = threading.Event()
    results = []
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures = [pool.submit(job, stop) for job in jobs]
        first = None
        for f in as_completed(futures):
            try:
                results.append(f.result())
            except Exception as e:  # noqa: BLE001 - reported below
                if first is None or isinstance(first, Stopped):
                    first = e
                stop.set()
                for x in futures:
                    x.cancel()
    if first is not None:
        raise first
    return results


def _changed(src_db, tables):
    """Tables of the source that were dropped, rewritten, truncated or altered since the start: their copy may not be the state of the snapshot."""
    now = {r["oid"]: r for r in _rows(src_db, TABLES_SQL)}
    return [f"{r['s']}.{r['t']}" for r in tables if r["oid"] not in now or (now[r["oid"]]["node"], now[r["oid"]]["cols"]) != (r["node"], r["cols"])]


def copy_layer(from_layer, to_layer, workers=4, dry_run=False, replace=False):
    """`layers copy`. Returns the exit code. A target that is not empty needs `replace`; the web UI asks for the typed database name first."""
    src, tgt = get_layer(from_layer), get_layer(to_layer)
    for lay in (src, tgt):
        if not lay.database:
            raise LayerError(f"no database name for layer {lay.name} in {c.settings_label()}")
    if not tgt.extra and tgt.upstream == src.name and not dry_run and not tgt.manifest_path.exists() and layer_fill(src) == "filled":
        from engine.pipeline.sweep_newtables import ensure_lists
        ensure_lists(lambda _state, stage, text, detail="": logger.info(f"{stage}: {text}. {detail}"))      # without a list every table would be copied
    facts, notes, blockers = check(src, tgt, replace)
    print(f"Copy {src.name} -> {tgt.name}")
    for k, v in facts:
        print(f"  {k:<15} {v}")
    for n in notes:
        print(f"  NOTE            {n}")
    for b in blockers:
        print(f"  NOT POSSIBLE    {b}")
    if blockers:
        print("Nothing was changed.")
        return 1
    if dry_run:
        print("The copy can start. Nothing was changed (check only).")
        return 0
    return _run(src, tgt, workers, _objects_count(tgt.database) > 0)


class _Progress:
    """The state of a running copy in PROGRESS_FILE, written at most every 2 seconds."""

    def __init__(self, src, tgt, tables=0, total=0):
        self.d = {"from": src.name, "to": tgt.name, "pid": os.getpid(), "started": time.time(), "status": "RUNNING", "step": 1, "text": "reading the definitions",
                  "tables": 0, "tables_total": tables, "rows": 0, "bytes": 0, "bytes_total": total, "error": ""}
        self.at, self.lock = 0.0, threading.Lock()

    def set(self, now=True, **kw):
        with self.lock:
            self.d.update(kw)
            if not now and time.time() - self.at < 2:
                return
            self.at = time.time()
            path = c.ORACLE_REPORTS_DIR / PROGRESS_FILE
            tmp = path.with_name(f".{path.name}.{os.getpid()}")
            try:
                tmp.write_text(json.dumps({**self.d, "updated": self.at}), encoding="utf-8")
                os.replace(tmp, path)
            except OSError:                                     # the picture in the web UI is not worth a failed copy
                pass


def _marks(dbname):
    """{(schema, table): text} that changes with every change of a table: its file, its size and the counters of inserted, updated and deleted rows."""
    return {(r["s"], r["t"]): r["m"] for r in _rows(dbname, "SELECT n.nspname AS s, r.relname AS t, concat_ws(':', r.relfilenode, pg_relation_size(r.oid), pg_stat_get_tuples_inserted(r.oid), "
            f"pg_stat_get_tuples_updated(r.oid), pg_stat_get_tuples_deleted(r.oid)) AS m FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE r.relkind = 'r' AND {IN_SCOPE}")}


def _digest(dbname, gone):
    """Changes when the structure of the source changes, or the tables that are left out."""
    from engine.evolution.sweep_fe_ddl import snapshot_sql
    have = _rows(dbname, f"SELECT md5(string_agg(md5(concat_ws('|', kind, schema, object, detail::text)), '' ORDER BY kind, schema, object)) AS m, (SELECT max(version) FROM sweep_ctl.schema_version) AS v FROM ({snapshot_sql()}) x")[0]
    return hashlib.md5(json.dumps([have["m"], have["v"], sorted(map(list, gone)), PIECE_MB]).encode()).hexdigest()


def _unfinished(tgt, src, digest, marks):
    """
    What an earlier copy into the target left: None (start from the beginning) or {(schema, table): {(first block, end block): rows}} of the tables that are complete and have not
    changed in the source since. Everything else is copied (again), so the result is the state of the source now.
    """
    if layer_fill(tgt) != "unfinished":
        return None
    state = (_rows(tgt.database, f"SELECT src, digest, step FROM {STATE_SCHEMA}.state") or [{}])[0]
    if (state.get("src"), state.get("digest")) != (src.name, digest) or state.get("step") not in ("rows", "keys"):
        return None
    done = {}
    for r in _rows(tgt.database, f"SELECT s, t, lo, hi, n, mark FROM {STATE_SCHEMA}.done"):
        done.setdefault((r["s"], r["t"]), {})[(r["lo"], r["hi"])] = r
    out, stale = {}, []
    for key, got in done.items():
        if key[0] != "sweep_ctl" and all(r["mark"] == marks.get(key) for r in got.values()):
            out[key] = {k: r["n"] for k, r in got.items()}
        else:
            stale.append(key)
    if state["step"] == "keys" and any(s != "sweep_ctl" for s, _ in stale):
        return None                                             # its keys exist already and other tables may point to it
    for s, t in stale:
        c.run_psql(f"BEGIN; TRUNCATE {q(s)}.{q(t)}; DELETE FROM {STATE_SCHEMA}.done WHERE s = {lit(s)} AND t = {lit(t)}; COMMIT", dbname=tgt.database)
    return out


RESUMED = re.compile(r"already exists|multiple primary keys for table|is already a partition", re.I)


def _run(src, tgt, workers, filled):
    t0 = time.time()
    dump, restore, _ = find_tools(_rows(src.database, DB_FACTS_SQL)[0]["major"])
    no_owner = bool(_foreign_owners(src.database))
    gone, gone_names = left_out(src, tgt)
    marks = _marks(src.database)                               # before the snapshot: a change in between is seen as a change later
    hold = Session(src.database)
    lock = Session(tgt.database)
    work = Path(tempfile.mkdtemp(prefix="sweep_copy_"))
    all_notes = []
    show = _Progress(src, tgt)
    again = f"{tgt.name} is not usable yet. Run the same command again: it goes on where this one ended"
    try:
        if lock.ask("SELECT pg_try_advisory_lock(hashtext('sweep layers copy'))") != ["t"]:
            raise LayerError(f"another copy into {tgt.database} is running")
        digest = _digest(src.database, gone_names)
        have = _unfinished(tgt, src, digest, marks)
        hold.ask("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        snapshot = hold.ask("SELECT pg_export_snapshot()")[0]
        no = {(r["s"], r["t"]) for r in gone}
        tables = [r for r in hold.rows(TABLES_SQL) if (r["s"], r["t"]) not in no]
        want = {(r["kind"], r["name"]) for r in hold.rows(inventory_sql())} - gone_names
        seqs = [r for r in hold.rows(f"SELECT n.nspname AS s, r.relname AS t FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE r.relkind = 'S' AND {IN_SCOPE} AND "
                                     + NOT_EXT.format(oid="r.oid", cls="pg_class")) if ("sequence", f"{r['s']}.{r['t']}") not in gone_names]
        n_tables, total = sum(1 for r in tables if r["kind"] == "r"), sum(r["bytes"] for r in tables)
        logger.info(f"copy {src.name} -> {tgt.name}: state of {src.database} at {time.strftime('%Y-%m-%d %H:%M:%S')}, {n_tables} table(s), {_size(total)} of rows, {workers} worker(s)"
                    + (f"; {len(gone)} table(s) and view(s) are not in the table list of {tgt.name} and are left out" if gone else ""))
        logger.info("step 1/6: reading the definitions (pg_dump)")
        show.set(tables_total=n_tables, bytes_total=total)
        archive = work / "definitions.dump"
        name = lambda x: '"' + x.replace('"', '""') + '"'      # noqa: E731
        args = [dump, "-w", "-h", str(c.PGHOST), "-p", str(c.PGPORT), "-U", str(c.PGUSER), "-d", src.database, "-Fc", "--section=pre-data", "--section=post-data",
                f"--snapshot={snapshot}", "--no-publications", "--no-subscriptions", *[f"--exclude-table={s}.*" for s in SKIP_DATA],
                *[f"--exclude-table={name(r['s'])}.{name(r['t'])}" for r in gone], "-f", str(archive)]
        r = subprocess.run(args, capture_output=True, text=True, env=c.psql_env(options=NO_LIMITS))
        if r.returncode != 0:
            raise RuntimeError(f"pg_dump failed: {r.stderr.strip()[-600:]}")

        def restored(section, n):
            """Notes instead of errors for what an earlier run created already, and for functions and views that need a table that is left out."""
            errors, notes = _restore(restore, tgt.database, archive, section, n, no_owner)
            soft = [e for e in errors if have is not None and RESUMED.search(e) or gone and "does not exist" in e]
            all_notes.extend(notes + [e for e in soft if not (have is not None and RESUMED.search(e))])
            return [e for e in errors if e not in soft]
        if have is None:
            if filled:
                logger.info(f"emptying {tgt.database}: {empty_database(tgt.database)} table(s) dropped")
            c.run_psql(f"CREATE SCHEMA {STATE_SCHEMA}; CREATE TABLE {STATE_SCHEMA}.state (src text, digest text, step text, started_at timestamp DEFAULT localtimestamp); "
                       f"CREATE TABLE {STATE_SCHEMA}.done (s text, t text, lo bigint, hi bigint, n bigint, mark text); "
                       f"INSERT INTO {STATE_SCHEMA}.state (src, digest, step) VALUES ({lit(src.name)}, {lit(digest)}, 'definitions')", dbname=tgt.database)
            logger.info("step 2/6: creating schemas, types, tables, functions and views")
            show.set(step=2, text="creating schemas, tables, functions and views")
            errors = restored("pre-data", 1)
            if errors:
                raise RuntimeError(f"{len(errors)} object(s) could not be created: " + " | ".join(errors[:5]))
            c.run_psql(f"UPDATE {STATE_SCHEMA}.state SET step = 'rows'", dbname=tgt.database)
        else:
            logger.info(f"step 2/6: an earlier copy did not finish; {len(have)} table(s) of it are used as they are")
        todo = [(p, marks.get((p[0], p[1]), "")) for p in pieces([r for r in tables if (r["s"], r["t"]) != ("sweep_ctl", "layer_identity")])]
        rows = sum(n for (s, t), got in (have or {}).items() for n in got.values())
        left = [(p, m) for p, m in todo if (p[3], p[4]) not in (have or {}).get((p[0], p[1]), {})]
        logger.info(f"step 3/6: copying the rows ({len(left)} piece(s)" + (f", {len(todo) - len(left)} are done already" if len(left) < len(todo) else "") + ")")
        rows += _copy_rows(snapshot, src, tgt, todo, left, workers, {(r["s"], r["t"]): r["bytes"] for r in tables}, show, rows)
        changed = _changed(src.database, tables)
        if changed:
            raise RuntimeError(f"{len(changed)} table(s) of {src.name} were altered, truncated or dropped during the copy: {', '.join(changed[:5])}. {again}")
        script = ["BEGIN;"]
        for x in seqs:
            script += [f"SELECT setval({lit(q(x['s']) + '.' + q(x['t']))}::regclass, {v['v']}, {'true' if v['called'] else 'false'});"
                       for v in hold.rows(f"SELECT last_value::text AS v, is_called AS called FROM {q(x['s'])}.{q(x['t'])}")]
        script += [f"UPDATE sweep_ctl.{t} SET {col} = {lit(tgt.name)} WHERE {col} = {lit(src.name)};"            # the history now belongs to the new layer
                   for t, col in (("promote_log", "target_layer"), ("load_history", "layer"), ("object_log", "layer"))]
        if not tgt.extra:                                       # rows that bronze refused are the business of bronze (load-rejects)
            script.append("DELETE FROM sweep_ctl.load_rejects;")
            if gone:                                            # a table that is left out was never in this layer: when its list enables it later, it arrives completely
                names = lit(json.dumps([[r["s"], r["t"]] for r in gone]))
                script += [f"DELETE FROM sweep_ctl.{t} x USING json_array_elements({names}::json) g WHERE x.target_schema = g->>0 AND x.target_table = g->>1;"
                           for t in ("delta_registry", "promote_log", "load_history")]
        script += ["UPDATE sweep_ctl.delta_registry SET delta_table = NULL WHERE delta_table IS NOT NULL;",      # the delta rows are not copied
                   f"UPDATE {STATE_SCHEMA}.state SET step = 'keys';", "COMMIT;"]
        c.run_psql("\n".join(script), dbname=tgt.database, timeout=0, extra_env={"PGOPTIONS": NO_LIMITS})
        hold.ask("COMMIT")
        logger.info("step 4/6: creating keys, indexes, foreign keys and triggers")
        show.set(step=4, text="creating keys, indexes, foreign keys and triggers", tables=n_tables, rows=rows, bytes=total)
        errors = restored("post-data", workers)
        if errors:
            raise RuntimeError(f"{len(errors)} key(s), index(es) or trigger(s) could not be created: " + " | ".join(errors[:5]) + f". {again}")
        logger.info("step 5/6: statistics (ANALYZE)")
        show.set(step=5, text="collecting statistics")
        _parallel([lambda stop, r=r: c.run_psql(f"ANALYZE {q(r['s'])}.{q(r['t'])}", dbname=tgt.database, timeout=0, extra_env={"PGOPTIONS": NO_LIMITS}) for r in tables], workers)
        logger.info("step 6/6: comparing with the source")
        show.set(step=6, text="comparing with the source")
        now = {(r["kind"], r["name"]) for r in _rows(tgt.database, inventory_sql())} - {("schema", STATE_SCHEMA)}
        missing = sorted(want - now)
        soft = [x for x in missing if gone and x[0] in ("view", "function", "trigger")]      # it needs a table that is left out: named in the notes
        if len(soft) < len(missing):
            raise RuntimeError(f"{len(missing)} object(s) of {src.name} are missing in the copy: " + ", ".join(f"{k} {n}" for k, n in missing[:8]) + f". {again}")
        more = sorted(now - want)
        if more:
            all_notes.append(f"{len(more)} object(s) that {src.name} does not have: " + ", ".join(f"{k} {n}" for k, n in more[:8]))
        c.run_psql(f"BEGIN; DELETE FROM sweep_ctl.layer_identity; INSERT INTO sweep_ctl.layer_identity (layer, copied_from, copied_at, copied_tables, copied_rows, copied_seconds) "
                   f"VALUES ({lit(tgt.name)}, {lit(src.name)}, localtimestamp, {n_tables}, {rows}, {round(time.time() - t0) if have is None else 'NULL'}); DROP SCHEMA {STATE_SCHEMA} CASCADE; COMMIT", dbname=tgt.database)
        show.set(status="DONE", text="finished")
    except (RuntimeError, LayerError) as e:
        logger.error(f"copy {src.name} -> {tgt.name} failed: {e}")
        show.set(status="FAILED", error=str(e)[:400])
        if again not in str(e) and "another copy" not in str(e):
            logger.error(again)
        return 1
    finally:
        hold.close()
        lock.close()
        shutil.rmtree(work, ignore_errors=True)
    for n in all_notes[:50]:
        logger.warning(f"note: {n}")
    kinds = {}
    for k, _ in want:
        kinds[k] = kinds.get(k, 0) + 1
    logger.info(f"copy {src.name} -> {tgt.name} finished in {(time.time() - t0) / 60:.1f} min: {n_tables} table(s), {rows:,} row(s) read and stored, no object missing "
                f"({', '.join(f'{v} {k}(s)' for k, v in sorted(kinds.items()))})")
    return 0


def _copy_rows(snapshot, src, tgt, todo, left, workers, size, show, before):
    """Copies the pieces of `left`; returns the number of rows. todo = all pieces (for the picture of the progress), size = {(schema, table): bytes}."""
    count = {}
    for p, _m in todo:
        count[(p[0], p[1])] = count.get((p[0], p[1]), 0) + 1
    part = lambda p: size.get((p[0], p[1]), 0) / count[(p[0], p[1])]      # noqa: E731 - the bytes of one piece in the source
    open_ = dict(count)
    for key, n in count.items():
        open_[key] = sum(1 for p, _m in left if (p[0], p[1]) == key)
    mutex = threading.Lock()
    state = {"sent": 0, "done": 0, "pct": 0, "at": time.time(), "rows": before, "bytes": sum(part(p) for p, _m in todo) - sum(part(p) for p, _m in left)}

    def report(now=False):
        show.set(now, step=3, text="copying the rows", tables=sum(1 for n in open_.values() if not n), rows=state["rows"], bytes=int(state["bytes"]))

    def progress(n, rows):
        with mutex:
            state["sent"] += n
            state["rows"] += rows
            if time.time() - state["at"] >= 60:
                state["at"] = time.time()
                logger.info(f"  {state['done']}/{len(left)} piece(s), {_size(state['sent'])} sent")
            report()

    def job(piece, mark):
        def run(stop):
            if stop.is_set():
                raise Stopped("stopped")
            n = _copy_piece(snapshot, src.database, tgt.database, piece, stop, progress, mark)
            with mutex:
                state["done"] += 1
                state["bytes"] += part(piece)
                open_[(piece[0], piece[1])] -= 1
                pct = state["done"] * 100 // len(left)
                if pct >= state["pct"] + 10:
                    state["pct"], state["at"] = pct, time.time()
                    logger.info(f"  {pct}% of the pieces ({state['done']}/{len(left)}), {_size(state['sent'])} sent")
                report()
            return n
        return run
    report(True)
    return sum(_parallel([job(p, m) for p, m in left], workers))
