#!/usr/bin/env python3
"""
sweep_fe_run.py - runs FE files statement by statement (8.53). Used by `sweep.py fe-ddl apply | promote | check` and by `chain`.

  * every statement is a transaction of its own (CREATE INDEX CONCURRENTLY works too); an error does not stop the file;
  * what a statement creates exists already -> SKIPPED; something it needs is missing -> it is tried again after the last file, as long as
    a round solves at least one statement; every other error -> FAILED;
  * the result of every statement is kept in sweep_ctl.fe_ddl_statements (recognised by its text, not by its place in the file): the next run only runs
    new, changed and failed statements;
  * after each file: what it changed in the structure (fe_ddl_changes), the loader rules (fe_ddl_rules), the audit columns of new tables;
  * a rehearsal (dry) does the same in one transaction that is rolled back.

It uses one psql session that stays open: psql reports the SQLSTATE of every statement, and no database driver is needed.
"""
import json
import os
import re
import subprocess
import tempfile
import time
from dataclasses import dataclass, field

import engine.core.sweep_audit as sweep_audit
import engine.core.sweep_common as c
from engine.core.sweep_common import CTL_SCHEMA, get_logger, lit
from engine.core.sweep_platform import group_popen_kwargs, kill_process_group
from engine.evolution.sweep_fe_ddl import (DONE, FeError, candidate_tables, compat_sql, due_statements, fk_parent_warnings, layer_state, registered_rules, rules_of,
                                           snapshot_sql, source_columns, strip_comments)
from engine.pipeline.sweep_layers import use_layer, verify_database

logger = get_logger("sweep_fe_ddl", "sweep_fe_ddl")

EXISTS_STATES = {"42P07", "42710", "42701", "42P06", "42723", "42P04"}      # table / view / index, object, column, schema, function, database exists already
MISSING_STATES = {"42P01", "42703", "42704", "3F000", "42883", "42830"}      # table, column, object, schema, function, unique key of a foreign key: a later file may create it
BUSY_STATES = {"55P03", "40P01", "40001"}                                    # lock timeout, deadlock, serialization failure
MAX_ROUNDS = 10
LOCK_RETRIES = 5
NOT_IN_REHEARSAL = "25001"                                                    # cannot run inside a transaction block
LOCK_NAME = "sweep fe-ddl"
MARK = "@@SWEEP_FE@@"
_ERROR = re.compile(r"^(?:psql:.*?:\d+: )?(?:ERROR|FATAL|PANIC):\s+(.*)$")


class SessionLost(FeError):
    """The database connection ended in the middle of a run."""


class Psql:
    """One psql session that stays open and does not stop at an error."""

    def __init__(self, dbname):
        args = [*c.psql_base_args(dbname), "-qAt", "-v", "ON_ERROR_STOP=0"]
        self.p = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
                                  env=c.psql_env({"PGCLIENTENCODING": "UTF8"}, options="-c statement_timeout=0"), **group_popen_kwargs())

    def run(self, text):
        """(sqlstate, error text, output lines). sqlstate "" = no error."""
        lines, state = [], None
        try:
            self.p.stdin.write(f"{text}\n\\echo {MARK} :ERROR :SQLSTATE\n")
            self.p.stdin.flush()
        except OSError:
            pass
        for line in self.p.stdout:
            line = line.rstrip("\n")
            if MARK in line:
                bad, _, code = line.split(MARK, 1)[1].strip().partition(" ")
                state = code if bad == "true" else ""
                break
            if len(lines) < 5000 or _ERROR.match(line):
                lines.append(line)
        if state is None:
            raise SessionLost("the connection to the database was lost: " + " ".join(lines)[-300:].strip())
        at = next((i for i, x in enumerate(lines) if _ERROR.match(x)), None)
        error = "" if at is None else "\n".join([_ERROR.match(lines[at]).group(1), *lines[at + 1:]]).strip()
        return state or ("XX000" if error else ""), error, lines if at is None else lines[:at]

    def sql(self, text):
        """Output lines of a statement of SWEEP itself; an error raises."""
        state, error, lines = self.run(text)
        if state:
            raise RuntimeError(error or state)
        return lines

    def rows(self, sql):
        return [json.loads(x) for x in self.sql(f"SELECT row_to_json(x) FROM ({sql}) x;") if x]

    def close(self):
        try:
            self.p.stdin.close()
            self.p.wait(timeout=15)
        except (OSError, subprocess.TimeoutExpired):
            kill_process_group(self.p)
            self.p.wait()
        self.p.stdout.close()


@dataclass
class Outcome:
    file: str
    statement: object                      # FeStatement
    status: str = ""                       # PASSED | SKIPPED | FAILED | HELD (failed in the layer before) | NOT_TRIED (not possible in a rehearsal)
    state: str = ""                        # SQLSTATE
    message: str = ""
    seconds: float = 0.0
    rounds: int = 1


@dataclass
class RunResult:
    layer: object
    dry: bool = False
    files: list = field(default_factory=list)          # names of the files that had something to do
    outcomes: list = field(default_factory=list)
    changes: dict = field(default_factory=dict)        # file -> [{kind, action, schema, object, detail}]
    checks: dict = field(default_factory=dict)         # file -> [{schema, t, status, reason}]
    notes: list = field(default_factory=list)

    def of(self, name, *status):
        return [o for o in self.outcomes if o.file == name and (not status or o.status in status)]

    @property
    def failed(self):
        return [o for o in self.outcomes if o.status in ("FAILED", "HELD")]


# -----------------------------------------------------------------------------
# one statement
# -----------------------------------------------------------------------------
class _Runner:
    def __init__(self, layer, dry):
        self.layer, self.dry = layer, dry
        self.work = tempfile.mkdtemp(prefix="sweep_fe_")
        self.path = os.path.join(self.work, "statement.sql")
        self.db = Psql(layer.database)
        self.ctl = self.db if dry else Psql(layer.database)            # what SWEEP writes itself does not depend on SET ROLE / search_path of a file

    def close(self):
        for s in {self.db, self.ctl}:
            s.close()
        try:
            os.unlink(self.path)
        except OSError:
            pass
        os.rmdir(self.work)

    def execute(self, st):
        """(status, sqlstate, message) of one statement; waits and tries again when a lock is held by somebody else."""
        if st.problem:
            return "FAILED", "42601", st.problem
        with open(self.path, "w", encoding="utf-8") as fh:              # \i: the quotes of a broken statement cannot reach the next one, and nothing is replaced in it
            fh.write(st.text + "\n")
        for attempt in range(LOCK_RETRIES):
            state, message, _ = self.db.run(f"\\i '{self.path}'")
            if state not in BUSY_STATES or attempt == LOCK_RETRIES - 1:
                break
            wait = min(2 ** attempt, 30)
            logger.warning(f"{self.layer.name}: {message.splitlines()[0]}; try {attempt + 2} of {LOCK_RETRIES} in {wait} s")
            time.sleep(wait)
        if not state:
            return "PASSED", "", ""
        if state in EXISTS_STATES or re.search(r"\balready exists\b", message.splitlines()[0]) and state != "23505":
            return "SKIPPED", state, message
        if self.dry and state == NOT_IN_REHEARSAL:
            return "NOT_TRIED", state, "cannot be tried in a rehearsal, because it runs outside a transaction"
        return "FAILED", state, message

    def reset(self):
        """A SET of one file must not reach the next one."""
        self.db.run("RESET ROLE; RESET SESSION AUTHORIZATION; RESET ALL;")


def _save_statement(run, name, o):
    run.ctl.sql(f"INSERT INTO {CTL_SCHEMA}.fe_ddl_statements (file_name, stmt_hash, nth, line_no, status, sqlstate, message, attempts, duration_ms, statement) VALUES "
                f"({lit(name)}, {lit(o.statement.hash)}, {o.statement.nth}, {o.statement.line}, {lit('FAILED' if o.status == 'HELD' else o.status)}, {lit(o.state)}, {lit(o.message[:4000])}, "
                f"{0 if o.status == 'HELD' else 1}, {int(o.seconds * 1000)}, {lit(o.statement.text[:20000])}) ON CONFLICT (file_name, stmt_hash, nth) DO UPDATE SET line_no = EXCLUDED.line_no, "
                f"status = EXCLUDED.status, sqlstate = EXCLUDED.sqlstate, message = EXCLUDED.message, attempts = fe_ddl_statements.attempts + EXCLUDED.attempts, "
                f"duration_ms = EXCLUDED.duration_ms, applied_by = CURRENT_USER, applied_at = localtimestamp;")


# -----------------------------------------------------------------------------
# what a file changed
# -----------------------------------------------------------------------------
_TOUCHED = "(n.nspname, c.relname) IN (SELECT schema, tbl FROM _fd0 WHERE tbl IS NOT NULL)"


def _start_snapshot(run):
    """The structure before the first file. An earlier run that ended in the middle of a file left its snapshot: what that file changed is written now."""
    if run.dry:
        run.ctl.sql(f"CREATE TEMP TABLE _before AS {snapshot_sql()};")
        return
    left = run.ctl.sql(f"SELECT file_name FROM {CTL_SCHEMA}.fe_ddl_log WHERE status = 'RUNNING' AND EXISTS (SELECT 1 FROM {CTL_SCHEMA}.fe_ddl_before) ORDER BY applied_at DESC LIMIT 1;")
    if left:
        logger.info(f"{run.layer.name}: an earlier run ended while it worked on {left[0]}; its changes are recorded first")
        _changes_of(run, left[0], None, {}, [], None)
    else:
        run.ctl.sql(f"TRUNCATE {CTL_SCHEMA}.fe_ddl_before; INSERT INTO {CTL_SCHEMA}.fe_ddl_before {snapshot_sql()};")


def _changes_of(run, name, f, src_cols, rules, done):
    """Compares the structure with the one before the file; stores the difference and gives new and changed tables the audit columns. Returns (changes, checks, problem)."""
    before = "_before" if run.dry else f"{CTL_SCHEMA}.fe_ddl_before"
    run.ctl.sql("DROP TABLE IF EXISTS _fa0, _fd0, _src0, _rl0, _tg0, _touched0, _chk0;")
    run.ctl.sql(f"CREATE TEMP TABLE _fa0 AS {snapshot_sql()};")
    run.ctl.sql(f"""CREATE TEMP TABLE _fd0 AS
SELECT coalesce(a.kind, b.kind) AS kind, coalesce(a.schema, b.schema) AS schema, coalesce(a.object, b.object) AS object, coalesce(a.tbl, b.tbl) AS tbl,
       CASE WHEN b.kind IS NULL THEN 'added' WHEN a.kind IS NULL THEN 'dropped' ELSE 'changed' END AS action, jsonb_build_object('before', b.detail, 'after', a.detail) AS detail
  FROM _fa0 a FULL JOIN {before} b ON a.kind = b.kind AND a.schema = b.schema AND a.object = b.object
 WHERE b.kind IS NULL OR a.kind IS NULL OR a.detail IS DISTINCT FROM b.detail;""")
    changes = run.ctl.rows("SELECT kind, action, schema, object, detail FROM _fd0 ORDER BY kind, schema, object")
    if not changes and f is None:
        return [], [], ""
    if not run.dry:
        run.ctl.sql(f"INSERT INTO {CTL_SCHEMA}.fe_ddl_changes (file_name, kind, action, schema_name, object_name, detail) SELECT {lit(name)}, kind, action, schema, object, detail FROM _fd0;")
    checks = []
    if f is not None and changes:
        checks = [json.loads(x[len("@@FECHK@@"):]) for x in run.ctl.sql(compat_sql(src_cols, rules)) if x.startswith("@@FECHK@@")]
    problem = ""
    touched = sorted({(ch["schema"], ch["object"].split(".")[0]) for ch in changes if ch["kind"] in ("table", "column") and ch["action"] != "dropped"})
    if touched:
        # the audit columns come after the comparison, so they are not listed as changes of the file; silver: an existing audit-named column is brought to the standard
        add = lambda tabs: run.ctl.run(sweep_audit.ensure_for_query_sql("SELECT * FROM (VALUES " + ", ".join(f"({lit(a)}, {lit(b)})" for a, b in tabs) + ") v(s, t)",      # noqa: E731
                                                                        normalize=run.layer.name == "silver"))[:2]
        if add(touched)[0]:                                    # one table is the reason: the others still get theirs
            bad = [(t, e.split("\n")[0]) for t in touched for state, e in [add([t])] if state]
            problem = "; ".join(f"no audit columns for {a}.{b}: {e}" for (a, b), e in bad)
    run.ctl.sql(f"DELETE FROM {before} b USING _fd0 d WHERE b.kind = d.kind AND b.schema = d.schema AND b.object = d.object;")
    run.ctl.sql(f"DELETE FROM {before} WHERE tbl IS NOT NULL AND (schema, tbl) IN (SELECT schema, tbl FROM _fd0 WHERE tbl IS NOT NULL);")
    run.ctl.sql(f"INSERT INTO {before} SELECT a.* FROM _fa0 a JOIN _fd0 d USING (kind, schema, object) WHERE a.tbl IS NULL;")
    run.ctl.sql(f"INSERT INTO {before} {snapshot_sql(_TOUCHED)};")
    return changes, checks, problem


def _save_file(run, x, seconds, done):
    """The log row and the loader rules of a file. x = its FileState with the results of this run in x.rows."""
    f, failed = x.file, len(x.failed)
    ok = sum(1 for s in f.statements if x.done(s))
    status = "APPLIED" if not failed else "PARTLY" if ok else "FAILED"
    sql = [f"INSERT INTO {CTL_SCHEMA}.fe_ddl_log (file_name, order_no, checksum, status, message, duration_sec) VALUES ({lit(f.name)}, {f.order}, {lit(f.checksum)}, {lit(status)}, "
           f"{lit(f'{failed} of {len(f.statements)} statement(s) failed') if failed else 'NULL'}, {seconds:.3f}) ON CONFLICT (file_name) DO UPDATE SET order_no = EXCLUDED.order_no, "
           f"checksum = EXCLUDED.checksum, status = EXCLUDED.status, message = EXCLUDED.message, applied_by = CURRENT_USER, applied_at = localtimestamp, duration_sec = EXCLUDED.duration_sec;",
           f"DELETE FROM {CTL_SCHEMA}.fe_ddl_rules WHERE file_name = {lit(f.name)};", f"DELETE FROM {CTL_SCHEMA}.fe_ddl_changes WHERE file_name = {lit(f.name)} AND kind = 'rule';"]
    for r in rules_of(f, done):
        sql.append(f"INSERT INTO {CTL_SCHEMA}.fe_ddl_rules (file_name, rule, schema_name, table_name, column_name, new_name, expression) "
                   f"VALUES ({lit(f.name)}, {lit(r[0])}, {lit(r[1])}, {lit(r[2])}, {lit(r[3])}, {lit(r[4])}, {lit(r[5])});")
        sql.append(f"INSERT INTO {CTL_SCHEMA}.fe_ddl_changes (file_name, kind, action, schema_name, object_name, detail) VALUES ({lit(f.name)}, 'rule', 'added', {lit(r[1])}, "
                   f"{lit(r[2] + ('.' + r[3] if r[3] else ''))}, {lit(json.dumps({'rule': r[0], 'new_name': r[4], 'expression': r[5]}))}::jsonb);")
    run.ctl.sql("DO $sweep$ BEGIN\n" + "\n".join(sql) + "\nEND $sweep$;")            # all or nothing


# -----------------------------------------------------------------------------
# the run
# -----------------------------------------------------------------------------
def _migrated(layer):
    """The tables of 8.53 exist, or are created now."""
    from engine.evolution.sweep_migrate import migrate_current_database, pending_migrations
    if pending_migrations():
        logger.info(f"{layer.name}: updating the control tables (sweep.py migrate --layer {layer.name})")
        migrate_current_database(layer=layer.name)


def run_files(layer, files, *, source=None, again=False, dry=False):
    """
    Runs what is due of `files` in a layer: new and failed statements, with `again` all of them. `source` = the layer before: only statements that are done there run, the ones
    that failed there are HELD. Returns a RunResult; raises FeError when nothing could be started or the connection was lost (the next run goes on where this one ended).
    """
    res = RunResult(layer, dry)
    before = {x.file.name: x for x in layer_state(source, files) or []} if source is not None else {}
    if source is not None and not before and files:
        raise FeError(f"the FE files of {source.name} cannot be read: run `python3 sweep.py migrate --layer {source.name}`")
    with use_layer(layer):
        verify_database(layer)
        if not dry:
            _migrated(layer)
        states = layer_state(layer, files)
        if states is None:
            raise FeError(f"the control tables of {layer.name} are missing: run `python3 sweep.py migrate --layer {layer.name}`")
        todo = []
        for x in states:
            src = before.get(x.file.name)
            if not x.applicable:
                if x.log is None or (x.log["checksum"] != x.file.checksum and not dry):
                    todo.append((x, []))
                continue
            due = [s for s in x.file.statements if src is None or src.done(s)] if again else due_statements(x, src)
            held = [s for s in x.waiting if src is not None and s.key in src.rows and not src.done(s)]
            if due or held or not x.file.statements and x.log is None or x.state == "APPLIED" and x.log and x.log["checksum"] != x.file.checksum:
                todo.append((x, due))
                res.outcomes += [Outcome(x.file.name, s, "HELD", "", f"not run: it failed in {source.name}") for s in held]
        if not todo:
            return res
        for w in fk_parent_warnings([x.file for x, due in todo if due], layer):
            logger.warning(w)
        run = _Runner(layer, dry)
        try:
            if run.ctl.sql(f"SELECT pg_try_advisory_lock(hashtext({lit(LOCK_NAME)}));") != ["t"]:
                raise FeError(f"another run works on the FE files of {layer.name}")
            if dry:
                run.db.sql("\\set ON_ERROR_ROLLBACK on")
                run.db.sql("BEGIN;")
            _run_all(run, todo, res, again)
            run.ctl.sql("ROLLBACK;" if dry else f"TRUNCATE {CTL_SCHEMA}.fe_ddl_before;")
        finally:
            run.close()
    return res


def _run_all(run, todo, res, again):
    _start_snapshot(run)
    rules = set(registered_rules())
    waiting, spent = {}, {}                                    # file -> outcomes that are tried again
    for n, (x, due) in enumerate(todo, 1):
        f = x.file
        res.files.append(f.name)
        if not x.applicable:
            res.notes.append(f"{f.name}: not for {run.layer.name} (layers pragma: {', '.join(f.layers) or 'none'})")
            if not run.dry:
                why = f"not applicable: layers pragma ({', '.join(f.layers)}) does not include {run.layer.name}"
                run.ctl.sql(f"INSERT INTO {CTL_SCHEMA}.fe_ddl_log (file_name, order_no, checksum, status, message, duration_sec) VALUES ({lit(f.name)}, {f.order}, {lit(f.checksum)}, 'APPLIED', "
                            f"{lit(why)}, 0) ON CONFLICT (file_name) DO UPDATE SET checksum = EXCLUDED.checksum, status = 'APPLIED', message = EXCLUDED.message, applied_at = localtimestamp;")
            continue
        if not run.dry and any(r.get("old") for r in x.rows.values()):        # applied by 8.52 or older: from now on its statements are known
            for s in f.statements:
                _save_statement(run, f.name, Outcome(f.name, s, "PASSED", "", "applied before 8.53", 0))
        for o in res.of(f.name, "HELD"):
            x.rows[o.statement.key] = {"status": "FAILED"}
            if not run.dry:
                _save_statement(run, f.name, o)
        rules |= set(rules_of(f))
        retry = _run_group(run, x, due, res, rules, spent, 1, again)
        if retry:
            waiting[f.name] = (x, retry)
        got = {k: len(res.of(f.name, k)) for k in ("PASSED", "SKIPPED", "FAILED")}
        if due:
            logger.info(f"{run.layer.name} {n}/{len(todo)} {f.name}: {got['PASSED']} passed, {got['SKIPPED']} skipped, {got['FAILED']} failed" + (f", {len(retry)} are tried again later" if retry else ""))
    for rnd in range(2, MAX_ROUNDS + 2):
        if not waiting:
            break
        tried, solved = sum(len(v[1]) for v in waiting.values()), 0
        for name, (x, retry) in list(waiting.items()):
            left = _run_group(run, x, [o.statement for o in retry], res, rules, spent, rnd, again)
            solved += len(retry) - len(left)
            waiting[name] = (x, left)
            if not left:
                del waiting[name]
        logger.info(f"{run.layer.name}: round {rnd}: {tried} statement(s) tried again, {solved} solved")
        if not solved:
            break


def _run_group(run, x, due, res, rules, spent, rnd, again):
    """Runs statements of one file, then records what the file changed. Returns the outcomes that are worth another try."""
    f, retry, worked = x.file, [], False
    keys, known = {s.key for s in due}, {o.statement.key: o for o in res.of(f.name)}
    if not run.dry and due:
        run.ctl.sql(f"INSERT INTO {CTL_SCHEMA}.fe_ddl_log (file_name, order_no, checksum, status, message) VALUES ({lit(f.name)}, {f.order}, {lit(f.checksum)}, 'RUNNING', NULL) "
                    f"ON CONFLICT (file_name) DO UPDATE SET status = 'RUNNING', applied_at = localtimestamp;")
    for s in f.statements if due else []:
        if s.key not in keys and s.kind != "session":           # a SET belongs to the statements after it: it runs whenever the file runs
            continue
        t0 = time.time()
        status, state, message = run.execute(s)
        took = time.time() - t0
        spent[f.name] = spent.get(f.name, 0) + took
        if s.key not in keys:
            continue
        if again and status == "FAILED" and s.kind != "data" and (x.rows.get(s.key) or {}).get("status") in DONE:
            status, message = "SKIPPED", f"done before; this time: {message}"             # e.g. a column that was renamed the first time
        o = known.get(s.key)
        if o is None:
            o = Outcome(f.name, s)
            res.outcomes.append(o)
        o.status, o.state, o.message, o.rounds = status, state, message, rnd
        o.seconds += took
        x.rows[s.key] = {"status": status}
        worked = worked or status == "PASSED" and s.kind in ("ddl", "data")
        if status == "FAILED" and state in MISSING_STATES:
            retry.append(o)
        if not run.dry:
            _save_statement(run, f.name, o)
    if due:
        run.reset()
    if worked and not all(re.match(r"(?:INSERT|UPDATE|DELETE|MERGE|COPY|TRUNCATE|WITH)\b", s.text, re.I) for s in due):
        changes, checks, problem = _changes_of(run, f.name, f, source_columns(candidate_tables(f)), list(rules), x.done)
        res.changes.setdefault(f.name, []).extend(changes)
        if checks:
            res.checks[f.name] = checks
        if problem:
            res.notes.append(f"{f.name}: {problem}")
    if not run.dry:
        _save_file(run, x, spent.get(f.name, 0), x.done)
    return retry


# -----------------------------------------------------------------------------
# what to do about an error
# -----------------------------------------------------------------------------
_STARTS = ("ALTER", "CREATE", "INSERT", "UPDATE", "DELETE", "DROP", "COMMENT", "GRANT", "REVOKE", "TRUNCATE", "DO", "SET", "WITH", "MERGE", "ANALYZE", "VACUUM")
_OTHER_TYPES = {"varchar2": "varchar", "nvarchar": "varchar", "nvarchar2": "varchar", "number": "numeric", "datetime": "timestamp", "datetime2": "timestamp", "clob": "text", "blob": "bytea",
                "tinyint": "smallint", "double": "double precision", "raw": "bytea"}


def _full_name(text, table):
    """bcs.broker for the "broker" of an error message, when the statement says so."""
    m = re.search(r'"?([\w$]+)"?\s*\.\s*"?' + re.escape(table) + r'"?(?![\w$])', strip_comments(text), re.I)
    return f"{m.group(1)}.{table}" if m else table


def _made_by(what, name, others):
    """The failed statement that should have created `name` (schema.table, table or column): 'line 1' or 'line 1 of FE18_x.sql'."""
    parts = [re.escape(x.strip('"')) for x in name.split(".")]
    for full in ([r'"?\s*\.\s*"?'.join(parts)] if len(parts) > 1 else []) + [parts[-1]]:
        pattern = what + r'(?<![\w$])"?' + full + r'"?(?![\w$])'
        hit = next((f"line {s.line}" + (f" of {f}" if f else "") for f, s in others if re.search(pattern, strip_comments(s.text), re.I)), "")
        if hit:
            return hit
    return ""


def solution(s, state, message, others=()):
    """What the FE team can do about a failed statement. s = FeStatement; others = [(file name, "" for the same file, FeStatement)] of the other failed statements."""
    text, first = s.text, (message or "").split("\n")[0]
    has = lambda pat: re.search(pat, message or "", re.I)      # noqa: E731
    if s.problem:
        what = re.match(r"the (.+) that opens in line (\d+)", s.problem)
        if what and what.group(1) == "quote":
            return _open_quote(s) + " Everything after it counts as one text."
        return f"Close the {what.group(1)} that opens in line {what.group(2)}. Until then everything after it counts as one text." if what else "Remove the backslash, or the psql command."
    m = has(r'^not run: it failed in (\w+)')
    if m:
        return f"Correct it for {m.group(1)}. It then moves on by itself."
    m = has(r'column "([^"]+)" of relation "([^"]+)" contains null values')
    if m:
        t = _full_name(text, m.group(2))
        return f"Rows without a value exist. Fill them first: `UPDATE {t} SET {m.group(1)} = ... WHERE {m.group(1)} IS NULL;` or add a default value."
    m = has(r'null value in column "([^"]+)"')
    if m:
        return f"The statement writes no value into `{m.group(1)}`, which must have one. Give it a value, or give the column a default."
    if state == "42830" or has("no unique constraint matching given keys"):
        k = re.search(r"REFERENCES\s+[\w$.\"]+\s*\(([^)]*)\)", strip_comments(text), re.I)
        return f"A foreign key needs a unique column. Make {f'`{k.group(1).strip()}`' if k else 'the referenced column'} unique or remove the foreign key."
    m = has(r'^(?:relation|type) "([^"]+)" does not exist')
    by = m and _made_by(r"^\s*CREATE\b[^;(]*?", m.group(1), others)
    if m and (by or m.group(0).startswith("relation")):
        return f"This table was not created, because the statement in {by} failed. Correct that one first." if by else f"`{m.group(1)}` does not exist in this layer. Check the name, or create it in an earlier file."
    m = has(r'^column "?([^"\s]+)"?(?: of relation "([^"]+)")? does not exist')
    if m:
        name = m.group(1).split(".")[-1]
        by = _made_by(r"\bADD\s+(?:COLUMN\s+)?(?:IF\s+NOT\s+EXISTS\s+)?", name, others)
        hint = has(r'Perhaps you meant to reference the column "([^"]+)"')
        return (f"This column was not added, because the statement in {by} failed. Correct that one first." if by
                else f"The column `{name}` does not exist" + (f". Is `{hint.group(1)}` meant?" if hint else ": check the name, or whether another file renamed or dropped it."))
    m = has(r'^schema "([^"]+)" does not exist')
    if m:
        return f"Create the schema first: `CREATE SCHEMA {m.group(1)};`"
    m = has(r'^type "([^"]+)" does not exist')
    if m:
        new = _OTHER_TYPES.get(m.group(1).split(".")[-1].lower())
        return f"PostgreSQL has no type `{m.group(1)}`. Use `{new}`." if new else f"PostgreSQL has no type `{m.group(1)}`. Check the name, or create it first."
    if state == "42601":
        return _syntax(s, message)
    m = has(r'^column "([^"]+)" cannot be cast automatically to type (.+)')
    if m:
        return f"Say how the old values are converted: `ALTER COLUMN {m.group(1)} TYPE {m.group(2)} USING {m.group(1)}::{m.group(2)};`"
    if state == "42804":
        return "The two data types do not fit together. Use the same type on both sides, or convert the value with `::type`."
    if state == "23505" or has("could not create unique index"):
        k = has(r"Key \(([^)]*)\)=\(([^)]*)\)")
        return ("Rows with the same key exist" + (f": {k.group(1)} = {k.group(2)}" if k else "") + ". Remove or change the duplicates first"
                + (", or add `ON CONFLICT DO NOTHING` to skip rows that exist." if s.kind == "data" else "."))
    if state == "23503":
        k = has(r'Key \(([^)]*)\)=\(([^)]*)\) is not present in table "([^"]+)"')
        return (f"No row with {k.group(1)} = {k.group(2)} exists in `{k.group(3)}`. Add it first, or correct the value." if k
                else "Other rows still point to these rows, or the row they point to is missing. Correct the rows first.")
    if state == "23514" or has("violated by some row"):
        return "Rows exist that break the rule. Correct them first, or change the rule."
    if has("multiple primary keys"):
        return "The table has a primary key already. Drop it first (`ALTER TABLE ... DROP CONSTRAINT ...;`), or leave this statement out."
    if state == "2BP01":
        k = has(r"DETAIL:\s+(.*)")
        return "Other objects need it" + (f": {k.group(1).strip().rstrip('.')}" if k else "") + ". Drop them first, or add `CASCADE` when they may go too."
    if state == "22001":
        k = has(r"character varying\((\d+)\)|character\((\d+)\)")
        return f"A value is longer than the column{f' ({k.group(1) or k.group(2)} characters)' if k else ''}. Make the column wider first, or shorten the value."
    if state in ("22P02", "22007", "22008", "22003"):
        return "A value does not fit the data type. Correct the value named in the message."
    if state == "42P10":
        return "`ON CONFLICT` needs a primary key or a unique constraint on exactly these columns. Add one first, or name other columns."
    if state == "42501":
        return "The database user of SWEEP may not do this. Give it the right, or let the owner run the statement."
    if state == "42883":
        return "No function or operator with these data types exists. Check the name and the types of the values (convert with `::type`)."
    if state == "42704":
        return "It does not exist. Check the name, or write `IF EXISTS` when it may be missing."
    if state in BUSY_STATES:
        return "Another session used the table for too long. Run the failed statements again later."
    if state == "42P16":
        return "The table definition does not allow this. Correct the statement as the message says."
    return f"Correct the statement as the message says: {first}" if first else "Correct the statement."


def _open_quote(s, upto=None):
    """The first line with an odd number of quotes ('' when there is none): there a quote is missing, not where the last one opens."""
    for i, x in enumerate(s.text.split("\n")[:upto]):
        if re.sub(r"--.*", "", x).count("'") % 2:
            return f"A quote is not closed. Check line {s.line + i}: `{x.strip()[:80]}`"
    return ""


def _syntax(s, message):
    """The usual reasons of a syntax error: a missing semicolon, quote, data type or comma."""
    m, at = re.search(r'at or near "([^"]*)"', message), re.search(r"^LINE (\d+):", message, re.M)
    word, n = (m.group(1) if m else ""), int(at.group(1)) if at else 1
    lines = s.text.split("\n")
    if _open_quote(s, n) and (not word or word.upper() not in _STARTS):
        return _open_quote(s, n)
    here = lines[n - 1] if n <= len(lines) else ""
    if word.upper() in _STARTS and n > 1 and here.strip().upper().startswith(word.upper()):
        return f"A semicolon is missing before {word} in line {s.line + n - 1}."
    k = re.match(r'\s*(?:ALTER\s+TABLE\s+\S+\s+)?(?:ADD\s+(?:COLUMN\s+)?(?:IF\s+NOT\s+EXISTS\s+)?)?"?([A-Za-z_][\w$]*)"?\s+(?:NOT|NULL|DEFAULT|PRIMARY|UNIQUE|REFERENCES|CHECK)\b', here, re.I)
    if k and word.upper() in ("NOT", "NULL", "DEFAULT", "PRIMARY", "UNIQUE", "REFERENCES", "CHECK") and k.group(1).upper() not in ("CONSTRAINT", "SET", "DROP", "ALTER", "ADD"):
        return f"The column `{k.group(1)}` has no data type. Add one, for example `bigint`."
    if word in (")", ""):
        return "A bracket or the end of the statement is not where it should be. Check the commas and brackets before line " + f"{s.line + n - 1}."
    return f"Check line {s.line + n - 1} near `{word}`: `{here.strip()[:80]}`"


# -----------------------------------------------------------------------------
# lists for the terminal, the Excel report and the web UI
# -----------------------------------------------------------------------------
def failures(states, layer_name=""):
    """[{layer, file, lines, line, error, detail, solution, state, statement}] of the failed statements of a layer."""
    out, bad = [], [(x.file.name, s) for x in states for s in x.failed]
    for x in states:
        for s in x.failed:
            r = x.rows[s.key]
            message = (r.get("message") or "").strip()
            others = [("" if n == x.file.name else n, o) for n, o in bad if o is not s]
            out.append({"layer": layer_name, "file": x.file.name, "line": s.line, "lines": s.lines, "error": message.split("\n")[0], "detail": message, "state": r.get("sqlstate") or "",
                        "solution": solution(s, r.get("sqlstate") or "", message, others), "statement": s.text})
    return out


def write_report(layers, files, path=None):
    """Excel: summary, files, failed statements with a solution, skipped and all statements, changes of the structure. Returns the path."""
    from engine.core.sweep_common import ORACLE_REPORTS_DIR, generate_excel_report, get_timestamp, query_db_dicts
    sheets = {k: [] for k in ("Summary", "Files", "Failed", "Skipped", "Statements", "Changes")}
    for lay in layers:
        states = layer_state(lay, files)
        if states is None:
            sheets["Summary"].append({"layer": lay.name, "files": "cannot be read"})
            continue
        n = lambda k: sum(x.count(k) for x in states)      # noqa: E731,B023
        sheets["Summary"].append({"layer": lay.name, "files": len(states), "applied": sum(1 for x in states if x.state == "APPLIED"), "with failed statements": sum(1 for x in states if x.failed),
                                  "waiting": sum(1 for x in states if x.waiting), "statements passed": n("PASSED"), "skipped": n("SKIPPED"), "failed": n("FAILED")})
        for x in states:
            log = x.log or {}
            sheets["Files"].append({"layer": lay.name, "file": x.file.name, "state": x.state if x.applicable else "NOT FOR THIS LAYER", "statements": len(x.file.statements), "passed": x.count("PASSED"),
                                    "skipped": x.count("SKIPPED"), "failed": x.count("FAILED"), "waiting": len(x.waiting), "last run": log.get("applied_at", ""), "by": log.get("applied_by", ""),
                                    "seconds": log.get("duration_sec", ""), "notes": "; ".join(x.file.problems)})
            for s in x.file.statements:
                r = x.rows.get(s.key)
                if r is None or not x.applicable:
                    continue
                row = {"layer": lay.name, "file": x.file.name, "lines": s.lines, "status": r["status"], "message": (r.get("message") or "").split("\n")[0], "runs": r.get("attempts", ""),
                       "ms": r.get("duration_ms", ""), "at": r.get("applied_at", ""), "statement": s.text[:2000]}
                sheets["Statements"].append(row)
                if r["status"] == "SKIPPED":
                    sheets["Skipped"].append({k: row[k] for k in ("layer", "file", "lines", "message", "statement")})
        sheets["Failed"] += [{"layer": f["layer"], "file": f["file"], "lines": f["lines"], "error": f["error"], "what to do": f["solution"], "SQLSTATE": f["state"],
                              "full message": f["detail"], "statement": f["statement"][:2000]} for f in failures(states, lay.name)]
        try:
            sheets["Changes"] += [{"layer": lay.name, **r} for r in query_db_dicts(
                f"SELECT file_name AS file, action, kind, schema_name AS schema, object_name AS object FROM {CTL_SCHEMA}.fe_ddl_changes ORDER BY id", dbname=lay.database)]
        except RuntimeError:
            pass
    clean = lambda v: re.sub(r"^=", " =", re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", " ", v)) if isinstance(v, str) else v      # noqa: E731 - Excel takes no control characters, and "=" starts a formula
    sheets = {k: [{h: clean(v) for h, v in r.items()} for r in rows] for k, rows in sheets.items()}
    for k, empty in (("Failed", "no statement failed"), ("Skipped", "nothing was skipped"), ("Statements", "no statement ran yet"), ("Changes", "no changes yet"), ("Files", "no FE files")):
        sheets[k] = sheets[k] or [{"result": empty}]
    path = path or ORACLE_REPORTS_DIR / f"{layers[0].database.lower() if len(layers) == 1 else 'all_layers'}_fe_ddl_{get_timestamp()}.xlsx"
    return generate_excel_report(path, sheets) or path
