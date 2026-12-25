#!/usr/bin/env python3
"""
sweep_copy.py - extra layers after diamond (8.36): add / remove them in the settings file and fill one with a complete copy of gold or diamond.

  python3 sweep.py layers add    --name diamond_1 --database <name>
  python3 sweep.py layers copy   --from diamond --to diamond_1 [--dry-run] [--workers 4] [--replace] [--bg]
  python3 sweep.py layers remove --name diamond_1

The copy is one point in time: one session exports a snapshot of the source and pg_dump and every COPY session read that snapshot. No data touches the
disk of this machine: the definitions go through pg_dump / pg_restore (a small file), the rows are streamed psql -> psql, big tables in several pieces.
Order: types, tables, functions, views (pre-data) -> rows and sequence values -> keys, indexes, foreign keys, triggers (post-data) -> ANALYZE ->
comparison with the source -> sweep_ctl.layer_identity. The layer guard accepts an extra layer only with that last row, so an unfinished copy
is never used.
"""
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
SKIP_DATA = ("sweep_delta", "sweep_stage")      # staging and delta rows: an extra layer never hands data on, so it needs neither
NO_LIMITS = "-c statement_timeout=0 -c idle_in_transaction_session_timeout=0"
USER_SCHEMA = "n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'"
NOT_EXT = "NOT EXISTS (SELECT 1 FROM pg_depend dep WHERE dep.objid = {oid} AND dep.classid = '{cls}'::regclass AND dep.deptype = 'e')"
IN_SCOPE = USER_SCHEMA + " AND n.nspname NOT IN (" + ", ".join(lit(s) for s in SKIP_DATA) + ")"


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
    return None if find_tools(server_major) else (f"pg_dump and pg_restore {server_major} or newer are needed on this machine for `layers copy` "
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
    if not tgt.extra:
        raise LayerError(f"--to must be an extra layer: {tgt.name} is one of the four main layers and is never overwritten by a copy")
    if src.name not in c.MAIN_LAYERS[-2:]:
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
            problem = source_problem(src)
            if problem:
                blockers.append(problem)
        if _writers(src.database):
            blockers.append(f"a SWEEP job is writing to {src.name}; wait until it has finished")
    # target
    n = _objects_count(tgt.database)
    facts.append(("Target content", f"{n} object(s): everything in it would be replaced" if n else "empty"))
    if n and not replace:
        blockers.append(f"{tgt.database} is not empty; a new copy replaces everything in it and needs --replace")
    if _writers(tgt.database):
        blockers.append(f"a SWEEP job is writing to {tgt.name}; wait until it has finished")
    if not b["can_create"]:
        blockers.append(f"{b['me']} may not create schemas in {tgt.database}: GRANT CREATE ON DATABASE {q(tgt.database)} TO {q(b['me'])}")
    if n and replace:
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


def _copy_piece(snapshot, src_db, tgt_db, piece, stop, progress):
    """One transaction in the target: the rows of one table, or of one range of its blocks. Returns the number of rows. The rows sent and stored must be equal."""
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
                sent += chunk.count(b"\n")              # text format: exactly one line per row, a line break inside a value is written as \n
                tgt.stdin.write(chunk)
                progress(len(chunk))
            err = src.stderr.read().decode("utf-8", "replace").strip()
            if src.wait() != 0:                         # never commit the first part of a table
                raise RuntimeError(f"{s}.{t}: reading failed: {err[-400:]}")
            tgt.stdin.write(b"\\.\nCOMMIT;\n")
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


def copy_layer(from_layer, to_layer, workers=4, dry_run=False, replace=False, confirm=None, ask=input):
    """`layers copy`. Returns the exit code."""
    src, tgt = get_layer(from_layer), get_layer(to_layer)
    for lay in (src, tgt):
        if not lay.database:
            raise LayerError(f"no database name for layer {lay.name} in {c.settings_label()}")
    facts, notes, blockers = check(src, tgt, replace)
    print(f"Copy {src.name} -> {tgt.name}")
    for k, v in facts:
        print(f"  {k:<15} {v}")
    for n in notes:
        print(f"  NOTE            {n}")
    for b in blockers:
        print(f"  NOT POSSIBLE    {b}")
    filled = not any(k == "Target content" and v == "empty" for k, v in facts)
    if blockers:
        print("Nothing was changed.")
        return 1
    if dry_run:
        print("The copy can start. Nothing was changed (check only).")
        return 0
    if filled:
        if confirm is None:
            try:
                confirm = ask(f"Everything in database {tgt.database} is deleted and replaced. Type its name to go on: ")
            except EOFError:
                confirm = ""
        if (confirm or "").strip() != tgt.database:
            print("Not confirmed. Nothing was changed.")
            return 1
    return _run(src, tgt, workers, filled)


def _run(src, tgt, workers, filled):
    t0 = time.time()
    dump, restore, _ = find_tools(_rows(src.database, DB_FACTS_SQL)[0]["major"])
    no_owner = bool(_foreign_owners(src.database))
    hold = Session(src.database)
    lock = Session(tgt.database)
    work = Path(tempfile.mkdtemp(prefix="sweep_copy_"))
    all_notes = []
    again = f"{tgt.name} is not usable yet; run the copy again with --replace"
    try:
        if lock.ask("SELECT pg_try_advisory_lock(hashtext('sweep layers copy'))") != ["t"]:
            raise LayerError(f"another copy into {tgt.database} is running")
        hold.ask("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        snapshot = hold.ask("SELECT pg_export_snapshot()")[0]
        tables = hold.rows(TABLES_SQL)
        want = {(r["kind"], r["name"]) for r in hold.rows(inventory_sql())}
        seqs = [r for r in hold.rows(f"SELECT n.nspname AS s, r.relname AS t FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE r.relkind = 'S' AND {IN_SCOPE} AND "
                                     + NOT_EXT.format(oid="r.oid", cls="pg_class"))]
        logger.info(f"copy {src.name} -> {tgt.name}: state of {src.database} at {time.strftime('%Y-%m-%d %H:%M:%S')}, {sum(1 for r in tables if r['kind'] == 'r')} table(s), "
                    f"{_size(sum(r['bytes'] for r in tables))} of rows, {workers} worker(s)")
        logger.info("step 1/6: reading the definitions (pg_dump)")
        archive = work / "definitions.dump"
        args = [dump, "-w", "-h", str(c.PGHOST), "-p", str(c.PGPORT), "-U", str(c.PGUSER), "-d", src.database, "-Fc", "--section=pre-data", "--section=post-data",
                f"--snapshot={snapshot}", "--no-publications", "--no-subscriptions", *[f"--exclude-table={s}.*" for s in SKIP_DATA], "-f", str(archive)]
        r = subprocess.run(args, capture_output=True, text=True, env=c.psql_env(options=NO_LIMITS))
        if r.returncode != 0:
            raise RuntimeError(f"pg_dump failed: {r.stderr.strip()[-600:]}")
        if filled:
            logger.info(f"emptying {tgt.database}: {empty_database(tgt.database)} table(s) dropped")
        logger.info("step 2/6: creating schemas, types, tables, functions and views")
        errors, notes = _restore(restore, tgt.database, archive, "pre-data", 1, no_owner)
        all_notes += notes
        if errors:
            raise RuntimeError(f"{len(errors)} object(s) could not be created: " + " | ".join(errors[:5]))
        todo = pieces([r for r in tables if (r["s"], r["t"]) != ("sweep_ctl", "layer_identity")])
        logger.info(f"step 3/6: copying the rows ({len(todo)} piece(s))")
        rows = _copy_rows(snapshot, src, tgt, todo, workers, sum(r["bytes"] for r in tables))
        changed = _changed(src.database, tables)
        if changed:
            raise RuntimeError(f"{len(changed)} table(s) of {src.name} were altered, truncated or dropped during the copy: {', '.join(changed[:5])}. {again}")
        script = ["BEGIN;"]
        for x in seqs:
            script += [f"SELECT setval({lit(q(x['s']) + '.' + q(x['t']))}::regclass, {v['v']}, {'true' if v['called'] else 'false'});"
                       for v in hold.rows(f"SELECT last_value::text AS v, is_called AS called FROM {q(x['s'])}.{q(x['t'])}")]
        script += [f"UPDATE sweep_ctl.{t} SET {col} = {lit(tgt.name)} WHERE {col} = {lit(src.name)};"            # the history now belongs to the new layer
                   for t, col in (("promote_log", "target_layer"), ("load_history", "layer"), ("object_log", "layer"))]
        script += ["UPDATE sweep_ctl.delta_registry SET delta_table = NULL WHERE delta_table IS NOT NULL;", "COMMIT;"]        # the delta rows are not copied
        c.run_psql("\n".join(script), dbname=tgt.database, timeout=0, extra_env={"PGOPTIONS": NO_LIMITS})
        hold.ask("COMMIT")
        logger.info("step 4/6: creating keys, indexes, foreign keys and triggers")
        errors, notes = _restore(restore, tgt.database, archive, "post-data", workers, no_owner)
        all_notes += notes
        if errors:
            raise RuntimeError(f"{len(errors)} key(s), index(es) or trigger(s) could not be created: " + " | ".join(errors[:5]) + f". {again}")
        logger.info("step 5/6: statistics (ANALYZE)")
        _parallel([lambda stop, r=r: c.run_psql(f"ANALYZE {q(r['s'])}.{q(r['t'])}", dbname=tgt.database, timeout=0, extra_env={"PGOPTIONS": NO_LIMITS}) for r in tables], workers)
        logger.info("step 6/6: comparing with the source")
        have = {(r["kind"], r["name"]) for r in _rows(tgt.database, inventory_sql())}
        missing = sorted(want - have)
        if missing:
            raise RuntimeError(f"{len(missing)} object(s) of {src.name} are missing in the copy: " + ", ".join(f"{k} {n}" for k, n in missing[:8]) + f". {again}")
        more = sorted(have - want)
        if more:
            all_notes.append(f"{len(more)} object(s) that {src.name} does not have: " + ", ".join(f"{k} {n}" for k, n in more[:8]))
        n_tables = sum(1 for r in tables if r["kind"] == "r")
        c.run_psql(f"DELETE FROM sweep_ctl.layer_identity; INSERT INTO sweep_ctl.layer_identity (layer, copied_from, copied_at, copied_tables, copied_rows) "
                   f"VALUES ({lit(tgt.name)}, {lit(src.name)}, localtimestamp, {n_tables}, {rows})", dbname=tgt.database)
    except (RuntimeError, LayerError) as e:
        logger.error(f"copy {src.name} -> {tgt.name} failed: {e}")
        if again not in str(e) and "another copy" not in str(e):
            logger.error(again)
        return 1
    finally:
        hold.close()
        lock.close()
        shutil.rmtree(work, ignore_errors=True)
    for n in all_notes:
        logger.warning(f"note: {n}")
    kinds = {}
    for k, _ in want:
        kinds[k] = kinds.get(k, 0) + 1
    logger.info(f"copy {src.name} -> {tgt.name} finished in {(time.time() - t0) / 60:.1f} min: {n_tables} table(s), {rows:,} row(s) read and stored, no object missing "
                f"({', '.join(f'{v} {k}(s)' for k, v in sorted(kinds.items()))})")
    return 0


def _copy_rows(snapshot, src, tgt, todo, workers, total):
    """Copies all pieces; returns the number of rows. Logs the progress about every 10 percent and at least every minute."""
    state, mutex = {"bytes": 0, "done": 0, "pct": 0, "at": time.time()}, threading.Lock()

    def progress(n):
        with mutex:
            state["bytes"] += n
            if time.time() - state["at"] >= 60:
                state["at"] = time.time()
                logger.info(f"  {state['done']}/{len(todo)} piece(s), {_size(state['bytes'])} sent")

    def job(piece):
        def run(stop):
            if stop.is_set():
                raise Stopped("stopped")
            n = _copy_piece(snapshot, src.database, tgt.database, piece, stop, progress)
            with mutex:
                state["done"] += 1
                pct = state["done"] * 100 // len(todo)
                if pct >= state["pct"] + 10:
                    state["pct"], state["at"] = pct, time.time()
                    logger.info(f"  {pct}% of the pieces ({state['done']}/{len(todo)}), {_size(state['bytes'])} sent")
            return n
        return run
    return sum(_parallel([job(p) for p in todo], workers))
