#!/usr/bin/env python3
"""
sweep_fe_ddl.py - `sweep.py fe-ddl`: the forward-engineering (FE) SQL files, applied by the Database team in SILVER and then moved on to gold and diamond. They never run in bronze,
which stays the raw mirror of the source; `promote` bridges the difference (the rules below are applied while bronze deltas enter silver).

FE asks for tables to be created and Oracle / VSAM tables to be altered (add / drop / rename columns, retype ...). The changes are SQL files in `fe_ddl/` named
`FE<number>_<description>.sql`; they run in numeric order. This module reads the files, knows their state in every layer and holds the commands; sweep_fe_run.py runs them.

  * SWEEP remembers every STATEMENT of a file (its text, 8.53): each runs once per database. A corrected file runs only its new, changed and failed statements;
  * a file may also change rows (INSERT / UPDATE / DELETE / COPY / TRUNCATE / MERGE, CREATE TABLE AS with data);
  * the structure of the database is compared before and after a file, the difference is stored in sweep_ctl.fe_ddl_changes;
  * pragmas (`-- sweep:layers`, `ignore-column`, `rename-column`, `default-column`, `skip-table`) register the rules `promote` reads from
    sweep_ctl.fe_ddl_rules of the target layer, so a bronze delta keeps loading into silver after the change. The rules for dropped tables and columns and
    for `ALTER TABLE ... RENAME COLUMN` need no pragma (8.52);
  * the compatibility check compares, for every table the file touches, the SOURCE columns (Oracle: the Step 01 metadata; VSAM: the Step 02 column map) with the
    table after the file and WARNS when the next delta load would fail;
  * `fe-ddl apply --layer gold` (or diamond) applies what the layer before has done (the layers are separate databases); `fe-ddl promote` is its name before 8.56.
"""
import bisect
import hashlib
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

import engine.core.sweep_common as c
from engine.core.sweep_common import EXCLUDED_SCHEMAS, CTL_SCHEMA, get_logger, lit, norm_col, q, query_db_dicts
from engine.pipeline.sweep_layers import LayerError, chain, ensure_layer, get_layer
from engine.core.sweep_targeting import Selector

logger = get_logger("sweep_fe_ddl", "sweep_fe_ddl")

FE_DIR = Path(os.environ.get("SWEEP_FE_DDL_DIR") or os.environ.get("SWEEP_FWD_DDL_DIR") or (c.BASE_DIR / "fe_ddl"))      # SWEEP_FWD_DDL_DIR: the name before 8.12
FILE_RE = re.compile(r"^FE(\d+)_(.+)\.sql$")      # FE<number>_<description>.sql (6.3.1; capital FE only; was V<number>__<description>.sql)
PRAGMA_RE = re.compile(r"^\s*--\s*sweep:([\w-]+)\s*(.*?)\s*$")
DATA_WORDS = {"INSERT", "UPDATE", "DELETE", "COPY", "TRUNCATE", "MERGE"}
TX_WORDS = {"BEGIN", "COMMIT", "ROLLBACK", "END", "START", "SAVEPOINT", "RELEASE", "ABORT"}
SYSTEM_SCHEMAS = EXCLUDED_SCHEMAS            # the ONE shared list (sweep_common.EXCLUDED_SCHEMAS, 7.4.2)
RULE_KINDS = ("ignore-column", "rename-column", "default-column", "skip-table")


class FeError(RuntimeError):
    """A refused or failed FE operation (the message says why)."""


# -----------------------------------------------------------------------------
# parsing a file
# -----------------------------------------------------------------------------
_TOKEN = re.compile(r"--[^\n]*|/\*|'|\"|\$(?:[A-Za-z_\u0080-\uffff][\w\u0080-\uffff]*)?\$|;")
_COPY_STDIN = re.compile(r"\s*COPY\b.*\bFROM\s+STDIN\b", re.I | re.S)


def _next(text, i):
    """The next piece that is not plain code: (kind, start, end), kind = comment | string | ident | dollar | end (;) | open (never closed). None = only code follows."""
    n = len(text)
    while True:
        m = _TOKEN.search(text, i)
        if not m:
            return None
        a, tok, b = m.start(), m.group(0), m.end()
        if tok == ";":
            return "end", a, b
        if tok.startswith("--"):
            return "comment", a, b
        if tok == "/*":                                       # block comments may be nested
            depth = 1
            for c_ in re.compile(r"/\*|\*/").finditer(text, b):
                depth += 1 if c_.group(0) == "/*" else -1
                if not depth:
                    return "comment", a, c_.end()
            return "open", a, n
        word = lambda k: k >= 0 and (text[k].isalnum() or text[k] in "_$")      # noqa: E731
        if tok[0] == "$":
            if word(a - 1):                                   # part of a name such as a$b$c
                i = a + 1
                continue
            e = text.find(tok, b)
            return ("dollar", a, e + len(tok)) if e >= 0 else ("open", a, n)
        escapes = tok == "'" and a and text[a - 1] in "eE" and not word(a - 2)      # E'it\\'s'
        k = b
        while k < n:
            if escapes and text[k] == "\\":
                k += 2
            elif text[k] != tok:
                k += 1
            elif text[k + 1:k + 2] == tok:
                k += 2
            else:
                return ("string" if tok == "'" else "ident"), a, k + 1
        return "open", a, n


def _skip_lead(text, i):
    """The position of the next statement: after blanks, comments and psql commands (\\set, \\c ...)."""
    while True:
        i = re.compile(r"\s*").match(text, i).end()
        if text.startswith(("--", "/*"), i) and _next(text, i)[0] == "comment":
            i = _next(text, i)[2]
        elif text.startswith("\\", i) and not text.startswith("\\.", i):
            i = text.find("\n", i) + 1 or len(text)
        else:
            return i


def _rewrite(text, change):
    """The text with every piece of _next() replaced by change(kind, piece)."""
    out, i = [], 0
    while True:
        t = _next(text, i)
        if t is None:
            return "".join(out) + text[i:]
        out += [text[i:t[1]], change(t[0], text[t[1]:t[2]])]
        i = t[2]


def strip_comments(text):
    """The statement without comments (string contents are kept)."""
    return _rewrite(text, lambda kind, x: "" if kind == "comment" else x)


def blank_strings(text):
    """Comments and the CONTENT of quoted strings / dollar quotes removed: what is left is code only."""
    return _rewrite(text, lambda kind, x: {"comment": "", "string": "''", "dollar": "''", "ident": '""', "open": "'"}.get(kind, x))


def normal_text(text):
    """What identifies a statement: without comments and the last semicolon, blanks outside quotes reduced to one."""
    keep = []

    def hide(kind, x):
        if kind in ("comment", "end"):
            return " " if kind == "comment" else ";"
        keep.append(x)
        return f"\x00{len(keep) - 1}\x00"
    code = re.sub(r"\s+", " ", _rewrite(text, hide)).strip(" ;")
    return re.sub(r"\x00(\d+)\x00", lambda m: keep[int(m.group(1))], code)


@dataclass
class FeStatement:
    text: str
    line: int                                      # first and last line in the file
    end_line: int
    kind: str = "ddl"                              # ddl | data (inserts or changes rows) | session (SET ...) | transaction (BEGIN ...)
    hash: str = ""                                 # with `nth` (1 = the first statement of the file with this text) what SWEEP remembers a statement by
    nth: int = 1
    problem: str = ""                              # why it cannot be sent to the database at all

    @property
    def key(self):
        return self.hash, self.nth

    @property
    def lines(self):
        return str(self.line) if self.line == self.end_line else f"{self.line} to {self.end_line}"


def split_statements(text):
    """[FeStatement] - splits on ';' outside comments, quotes and dollar quotes. A statement whose quote is never closed reaches to the end of the file."""
    out, start, n = [], 0, len(text)
    starts = [0] + [m.end() for m in re.finditer("\n", text)]
    line_of = lambda pos: bisect.bisect_right(starts, pos)      # noqa: E731
    seen = {}

    def add(a, b, problem=""):
        chunk = text[a:b].rstrip()
        code = blank_strings(chunk)
        if not problem and "\\" in code and not _COPY_STDIN.match(code):
            problem = "a backslash outside quotes: psql commands cannot be used here"
        if code.strip(" ;\n\r\t"):
            st = FeStatement(chunk, line_of(a), line_of(a + len(chunk) - 1), classify_statement(chunk)[0], hashlib.md5(normal_text(chunk).encode()).hexdigest(), 1, problem)
            seen[st.hash] = st.nth = seen.get(st.hash, 0) + 1
            out.append(st)

    while True:
        start = i = _skip_lead(text, start)
        while True:
            t = _next(text, i)
            if t is None:
                add(start, n)
                return out
            kind, a, b = t
            if kind == "open":
                what = {"'": "quote", '"': "double quote", "/": "comment", "$": f"dollar quote {text[a:text.find('$', a + 1) + 1]}"}[text[a]]
                add(start, n, f"the {what} that opens in line {line_of(a)} is never closed")
                return out
            i = b
            if kind != "end":
                continue
            code = blank_strings(text[start:b])
            if re.search(r"\bBEGIN\s+ATOMIC\b", code, re.I) and not re.search(r"\bEND\s*;$", code, re.I):
                continue                                      # the body of a SQL function: its statements belong together
            if _COPY_STDIN.match(code):                       # the rows follow in the file, up to a line with \\.
                m = re.compile(r"^\\\.[ \t]*\r?$", re.M).search(text, b)
                b = m.end() if m else n
            add(start, b)
            start = b
            break


def classify_statement(stmt):
    """('data' | 'transaction' | 'session' | 'ddl', warnings). Destructive DDL only produces a warning."""
    code = blank_strings(stmt).strip()
    words = re.findall(r"[A-Za-z_]+", code.upper())
    first = words[0] if words else ""
    warns = []
    if first in TX_WORDS:
        return "transaction", warns
    if first in ("SET", "RESET"):
        return "session", warns
    if first in DATA_WORDS:
        return "data", warns
    if first == "WITH" and re.search(r"\b(INSERT|UPDATE|DELETE|MERGE)\b", code, re.I):
        return "data", warns
    if first == "SELECT" and re.search(r"\bINTO\s+(?!STRICT\b)[\w\"]", code, re.I):
        return "data", warns                                   # SELECT ... INTO creates a table with data
    if first == "CREATE" and re.search(r"\bAS\s+(SELECT|WITH|VALUES|TABLE)\b", code, re.I) and not re.search(r"WITH\s+NO\s+DATA", code, re.I) \
            and re.search(r"\bCREATE\s+(\w+\s+)*TABLE\b", code, re.I):
        return "data", warns
    if first == "DO" and re.search(r"\b(INSERT\s+INTO|UPDATE\s+\S+\s+SET|DELETE\s+FROM|TRUNCATE|COPY)\b", strip_comments(stmt), re.I):
        return "data", warns
    if first == "DROP":
        warns.append("destructive: DROP " + " ".join(words[1:3]).lower())
    elif first == "ALTER" and re.search(r"\bDROP\s+(COLUMN|CONSTRAINT)\b", code, re.I):
        warns.append("destructive: ALTER ... DROP " + re.search(r"\bDROP\s+(COLUMN|CONSTRAINT)\b", code, re.I).group(1).lower())
    if first == "ALTER" and re.search(r"\bALTER\s+(COLUMN\s+)?\S+\s+(SET\s+DATA\s+)?TYPE\b", code, re.I):
        warns.append("type change: existing values must convert (a USING clause may be needed)")
    if first == "ALTER" and re.search(r"\bTABLE\b.*\bRENAME\s+TO\b", code, re.I | re.S):
        warns.append("rename: the table gets no more rows from the source under its new name")
    return "ddl", warns


def _name_parts(text, expect):
    parts = [p.strip().strip('"').lower() for p in text.strip().split(".")]
    if len(parts) != expect or any(not p for p in parts):
        raise FeError(f"expected {expect} dotted names (schema.table{'.column' if expect == 3 else ''}), got {text!r}")
    return parts


@dataclass
class FeFile:
    name: str
    order: int
    path: Path
    text: str
    checksum: str
    layers: tuple = ("silver", "gold", "diamond")
    rules: list = field(default_factory=list)          # (rule, schema, table, column, new_name, expression)
    statements: list = field(default_factory=list)     # [FeStatement]
    problems: list = field(default_factory=list)       # pragmas that could not be read, ...


def _pragma(f, kind, arg):
    if kind == "layers":
        names = tuple(x.strip().lower() for x in arg.split(",") if x.strip())
        if "gold_backup" in names:                 # a file written before 8.35: gold_backup is now gold, gold is now diamond
            names = tuple({"gold_backup": "gold", "gold": "diamond"}.get(x, x) for x in names)
        names = tuple("diamond" if x == "app" else x for x in names)          # 8.35 to 8.39
        known = [l.name for l in chain()]
        bad = [x for x in names if x not in known]
        f.layers = tuple(x for x in names if x in known)
        if not names or bad:
            raise FeError(f"unknown layer(s) {', '.join(bad) or arg!r}: choose from {', '.join(known)}")
    elif kind == "ignore-column":
        s, t, col = _name_parts(arg, 3)
        f.rules.append(("ignore-column", s, t, col, None, None))
    elif kind == "rename-column":
        left, sep, new = arg.partition("->")
        if not sep or not new.strip():
            raise FeError("use: -- sweep:rename-column schema.table.old_name -> new_name")
        s, t, col = _name_parts(left, 3)
        f.rules.append(("rename-column", s, t, col, new.strip().strip('"').lower(), None))
    elif kind == "default-column":
        left, sep, expr = arg.partition("=")
        if not sep or not expr.strip():
            raise FeError("use: -- sweep:default-column schema.table.column = <SQL expression>")
        s, t, col = _name_parts(left, 3)
        f.rules.append(("default-column", s, t, col, None, expr.strip()))
    elif kind == "skip-table":
        s, t = _name_parts(arg, 2)
        f.rules.append(("skip-table", s, t, None, None, None))
    elif kind != "no-transaction":                 # 8.52 and older: every statement is a transaction of its own now
        raise FeError(f"unknown pragma sweep:{kind}")


def parse_file(path):
    """One FE file. Nothing in it stops the run: a pragma that cannot be read is a problem of the file (a warning), a broken statement fails on its own."""
    path = Path(path)
    m = FILE_RE.match(path.name)
    if not m:
        raise FeError(f"{path.name}: file names must be FE<number>_<description>.sql")
    raw, problems = path.read_bytes(), []
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("cp1252", errors="replace")
        problems.append("not saved as UTF-8: read as Windows text, check special characters")
    text = text.replace("\r\n", "\n")
    f = FeFile(path.name, int(m.group(1)), path, text, hashlib.sha256(raw).hexdigest(), problems=problems)
    for ln, line in enumerate(text.splitlines(), 1):
        pm = PRAGMA_RE.match(line)
        if pm:
            try:
                _pragma(f, pm.group(1), pm.group(2))
            except FeError as e:
                problems.append(f"line {ln}: {e}")
    for st in split_statements(text):
        if st.kind == "transaction":
            problems.append(f"line {st.lines}: BEGIN / COMMIT is left out, every statement is a transaction of its own")
        else:
            f.statements.append(st)
    for ln, line in enumerate(text.splitlines(), 1):
        if re.match(r"\\(?!\.)", line) and not any(s.line <= ln <= s.end_line for s in f.statements):
            problems.append(f"line {ln}: the psql command {line.split()[0]} is left out")
    return f


def list_files(directory=None):
    """Parsed FE files in numeric order; two files with the same number run in the order of their names."""
    d = Path(directory or FE_DIR)
    if not d.is_dir():
        return []
    skipped = [p.name for p in sorted(d.glob("*.sql")) if not FILE_RE.match(p.name)]
    if skipped:                       # never silently: an old-style V1__x.sql or a misspelt name is not an FE file
        logger.warning(f"{len(skipped)} .sql file(s) in {d} are not FE files and are ignored (names must be FE<number>_<description>.sql, capital FE): "
                       + ", ".join(skipped[:5]) + (" ..." if len(skipped) > 5 else ""))
    files = [parse_file(p) for p in sorted(d.glob("*.sql")) if FILE_RE.match(p.name)]
    digits = lambda f: FILE_RE.match(f.name).group(1)
    files.sort(key=lambda f: (f.order, digits(f), f.name))        # numeric order; FE0001 and FE1 are different numbers that sort side by side
    for a, b in zip(files, files[1:]):
        if digits(a) == digits(b):
            logger.warning(f"{a.name} and {b.name} have the same number: they run in this order")
    return files


# -----------------------------------------------------------------------------
# state of a layer
# -----------------------------------------------------------------------------
DONE = ("PASSED", "SKIPPED")                       # SKIPPED = what the statement creates exists already


@dataclass
class FileState:
    """One FE file in one layer. state: PENDING (nothing ran yet) | APPLIED | PARTLY (some statements failed) | FAILED (all failed) | CHANGED (it has new statements)."""
    file: FeFile
    state: str = "PENDING"
    rows: dict = field(default_factory=dict)       # (hash, nth) -> row of sweep_ctl.fe_ddl_statements
    log: dict = None                               # row of sweep_ctl.fe_ddl_log
    applicable: bool = True                        # False: the layers pragma leaves this layer out

    def done(self, st):
        return not self.applicable or (self.rows.get(st.key) or {}).get("status") in DONE

    def count(self, status):
        return sum(1 for s in self.file.statements if (self.rows.get(s.key) or {}).get("status") == status)

    @property
    def waiting(self):
        """The statements that never ran in this layer."""
        return [s for s in self.file.statements if s.key not in self.rows] if self.applicable else []

    @property
    def failed(self):
        return [s for s in self.file.statements if (self.rows.get(s.key) or {}).get("status") == "FAILED"] if self.applicable else []


def layer_log(layer):
    """{file_name: row} of sweep_ctl.fe_ddl_log of the layer's database; None when the database is not migrated to version 2."""
    try:
        rows = query_db_dicts(f"SELECT file_name, order_no, checksum, status, applied_by, applied_at, duration_sec, message FROM {CTL_SCHEMA}.fe_ddl_log",
                              dbname=layer.database)
    except RuntimeError:
        return None
    return {r["file_name"]: r for r in rows}


def file_state(f, layer, log, rows):
    """FileState of one file from its log row and its statement rows."""
    st = FileState(f, rows=rows, log=log, applicable=layer.profile in f.layers)
    if not st.applicable:
        st.state = "APPLIED" if log else "PENDING"
        return st
    if log and not rows and not (log.get("message") or "").startswith("not applicable") and log["checksum"] == f.checksum and log["status"] == "APPLIED":
        st.rows = {s.key: {"status": "PASSED", "message": "", "sqlstate": "", "old": True} for s in f.statements}      # applied by 8.52 or older, which kept no list of statements
    if not log and not st.rows:
        return st
    failed, waiting = st.failed, st.waiting
    if waiting:
        st.state = "CHANGED" if st.rows or log["status"] == "APPLIED" else "PENDING"
        if log and log["status"] == "FAILED" and not st.rows:
            st.state = "FAILED"
    elif failed:
        st.state = "PARTLY" if any(st.done(s) for s in f.statements) else "FAILED"
    else:
        st.state = "APPLIED"
    return st


def layer_state(layer, files):
    """[FileState] of every file in a layer. None = not migrated."""
    log = layer_log(layer)
    if log is None:
        return None
    rows = {}
    try:
        for r in query_db_dicts(f"SELECT file_name, stmt_hash, nth, status, sqlstate, message, attempts, duration_ms, applied_at::timestamp(0) AS applied_at FROM {CTL_SCHEMA}.fe_ddl_statements",
                                dbname=layer.database):
            rows.setdefault(r["file_name"], {})[(r["stmt_hash"], int(r["nth"]))] = r
    except RuntimeError:
        pass                                                   # the database was not migrated since 8.52: only the log of the files
    return [file_state(f, layer, log.get(f.name), rows.get(f.name, {})) for f in files]


def pending_files(layer, files=None):
    """The files that are not completely applied in a layer."""
    files = list_files() if files is None else files
    st = layer_state(layer, files)
    if st is None:
        raise FeError(f"layer {layer.name} ({layer.database}) is not migrated to schema version 2: run `python3 sweep.py migrate --layer {layer.name}`")
    return [x.file for x in st if x.state != "APPLIED"]


def pending_count(layer_name):
    """Number of pending FE files of a layer (None when the layer cannot be read) - used by promote, chain and the monitor."""
    try:
        return len(pending_files(get_layer(layer_name)))
    except (FeError, LayerError):
        return None


def due_statements(tgt, src=None):
    """The statements of a FileState that run now: new ones and failed ones; with `src` (the state in the layer before) only those that are done there."""
    return [s for s in tgt.file.statements if not tgt.done(s) and (src is None or src.done(s))]


# -----------------------------------------------------------------------------
# source columns (Oracle: Step 01 metadata, VSAM: Step 02 column map) for the compatibility check
# -----------------------------------------------------------------------------
def candidate_tables(f):
    """(schema, table) names a file mentions (qualified names; unqualified ones are not resolved)."""
    code = strip_comments("\n".join(s.text for s in f.statements))                 # quoted identifiers stay (blank_strings would blank them), text literals go
    code = re.sub(r"'(?:[^']|'')*'", "''", code)
    found = {(a.lower(), b.lower()) for a, b in re.findall(r'"?([A-Za-z_][\w$]*)"?\s*\.\s*"?([A-Za-z_][\w$]*)"?', code)}
    found |= {(r[1], r[2]) for r in f.rules}
    return found


_FK_REF = re.compile(r'\bREFERENCES\s+"?([A-Za-z_][\w$]*)"?\s*\.\s*"?([A-Za-z_][\w$]*)"?', re.I)


def fk_parents(f):
    """(schema, table) of every table a FOREIGN KEY of the file REFERENCES (qualified names; unqualified ones are not resolved)."""
    code = strip_comments("\n".join(s.text for s in f.statements))                 # quoted identifiers stay (blank_strings would blank them), text literals go
    code = re.sub(r"\$(\w*)\$.*?\$\1\$", "''", code, flags=re.S)
    code = re.sub(r"'(?:[^']|'')*'", "''", code)
    return sorted({(a.lower(), b.lower()) for a, b in _FK_REF.findall(code)})


def fk_parent_warnings(files, layer):
    """
    7.4.2: before pending FE files are applied to a layer, every table a FOREIGN KEY of a file references must have a primary / unique key in that layer
    (a layer whose keys are not created yet - gold / diamond right after the DDL - cannot take the foreign key). Returns one text per missing key, naming
    the file, the table and the command. A parent that does not exist yet is created by an earlier file or by this one: it is not checked.
    """
    have, out = {}, []
    for f in files:
        if layer.profile not in f.layers:
            continue
        for s, t in fk_parents(f):
            if (s, t) not in have:
                ex = query_db_dicts(f"SELECT to_regclass({lit(q(s) + '.' + q(t))}) IS NOT NULL AS ex")
                exists = bool(ex) and str(ex[0]["ex"]).lower() in ("t", "true")
                keyed = exists and bool(query_db_dicts(
                    f"SELECT 1 AS k FROM pg_constraint WHERE conrelid = to_regclass({lit(q(s) + '.' + q(t))}) AND contype IN ('p', 'u') LIMIT 1"))
                have[(s, t)] = (exists, keyed)
            exists, keyed = have[(s, t)]
            if exists and not keyed:
                out.append(f"{f.name}: a FOREIGN KEY references {s}.{t}, which has no primary / unique key in {layer.name} yet. "
                           f"Create the keys first: python3 sweep.py oracle load-obj --layer {layer.name} --stage pk")
    return out


def source_columns(candidates):
    """{(schema, table): {column}} for the candidate tables that are loaded from source files."""
    import csv
    out = {}
    try:
        with open(c.META_TABLES_CSV, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                key = ((r.get("owner") or "").strip().lower(), norm_col(r.get("table_name", "")))
                if key in candidates:
                    out.setdefault(key, set()).add(norm_col(r.get("column_name", "")))
    except OSError:
        pass
    try:
        from track_vsam.common_colmap import COLMAP_FILE
        lm_path = c.VSAM_OUTPUTS_DIR / "vsam_02_load_matrix.csv"
        by_source, tables = {}, set()
        with open(lm_path, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                by_source.setdefault(((r.get("source_company") or "").upper(), (r.get("source_filename") or "").upper()), set()).add(
                    (r.get("target_table") or "").strip().lower())
                tables.add((r.get("target_table") or "").strip().lower())
        cols_of = {}
        with open(COLMAP_FILE, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                col = (r.get("table_column") or "").strip().lower()
                if col:
                    for t in by_source.get(((r.get("source_company") or "").upper(), (r.get("source_filename") or "").upper()), ()):
                        cols_of.setdefault(t, set()).add(col)
        for (s, t) in candidates:
            if t in cols_of:
                out.setdefault((s, t), set()).update(cols_of[t])
    except OSError:
        pass
    return out


# -----------------------------------------------------------------------------
# the script that applies / rehearses a file
# -----------------------------------------------------------------------------
# ::text on the first object: without it the UNION has the type `name` and cuts "table.column" at 63 characters
_SNAP = """
SELECT 'table' AS kind, n.nspname AS schema, c.relname::text AS object, c.relname AS tbl, jsonb_build_object('relkind', c.relkind::text) AS detail
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition AND {sf}
UNION ALL
SELECT 'column', n.nspname, c.relname || '.' || a.attname, c.relname,
       jsonb_build_object('type', format_type(a.atttypid, a.atttypmod), 'notnull', a.attnotnull, 'default', pg_get_expr(d.adbin, d.adrelid),
                          'identity', a.attidentity::text, 'generated', a.attgenerated::text)
  FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
 WHERE a.attnum > 0 AND NOT a.attisdropped AND c.relkind IN ('r', 'p') AND NOT c.relispartition AND {sf}
UNION ALL
SELECT 'constraint', n.nspname, c.relname || '.' || k.conname, c.relname,
       jsonb_build_object('type', k.contype::text, 'definition', pg_get_constraintdef(k.oid))
  FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE NOT c.relispartition AND {sf}
UNION ALL
SELECT 'index', n.nspname, c.relname || '.' || ic.relname, c.relname, jsonb_build_object('definition', pg_get_indexdef(i.indexrelid))
  FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE NOT c.relispartition AND {sf}
UNION ALL
SELECT 'view', n.nspname, c.relname, NULL, jsonb_build_object('definition_md5', md5(pg_get_viewdef(c.oid)))
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('v', 'm') AND {sf}
UNION ALL
SELECT 'trigger', n.nspname, c.relname || '.' || t.tgname, c.relname, jsonb_build_object('definition', pg_get_triggerdef(t.oid))
  FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE NOT t.tgisinternal AND {sf}
UNION ALL
SELECT 'sequence', n.nspname, c.relname, NULL, '{{}}'::jsonb
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind = 'S' AND {sf};
"""
_SF = ("n.nspname NOT IN (" + ", ".join(f"'{s}'" for s in SYSTEM_SCHEMAS) + ") AND n.nspname NOT LIKE 'pg\\_%'")


def snapshot_sql(only=""):
    """SELECT of the structure of the database: one row per table, column, constraint, index, view, trigger and sequence. `only` = a condition on n (schema) and c (table)."""
    return _SNAP.format(sf=_SF + (f" AND {only}" if only else "")).rstrip().rstrip(";")


def _values(rows, width):
    return ", ".join("(" + ", ".join(lit(v) for v in r) + ")" for r in rows)


def compat_sql(src_cols, rules, n=0):
    """
    Statements that run AFTER the file inside its transaction and emit one @@FECHK@@ line per touched table that is loaded from
    source files: OK, or WARN with the reason (a) a source column is not in the table, no FE file dropped it and no rule covers it,
    (b) a NOT NULL column without default is absent from the source and has no default-column rule. A dropped table or column needs no rule.
    """
    src_rows = [(s, t, col) for (s, t), cols in sorted(src_cols.items()) for col in sorted(cols)]
    rule_rows = [(r[0], r[1], r[2], r[3] or "", r[4] or "", r[5] or "") for r in rules]
    out = [f"CREATE TEMP TABLE _src{n} (s text, t text, col text);\nCREATE TEMP TABLE _rl{n} (rule text, s text, t text, col text, newname text, expr text);\n"]
    if src_rows:
        out.append(f"INSERT INTO _src{n} VALUES {_values(src_rows, 3)};\n")
    if rule_rows:
        out.append(f"INSERT INTO _rl{n} VALUES {_values(rule_rows, 6)};\n")
    out.append(f"""
CREATE TEMP TABLE _tg{n} AS
SELECT n.nspname AS s, c.relname AS t, a.attname AS col, a.attnotnull AS nn, a.atthasdef AS hd, a.attidentity::text AS idn, a.attgenerated::text AS gen
  FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE a.attnum > 0 AND NOT a.attisdropped AND c.relkind IN ('r', 'p') AND (n.nspname, c.relname) IN (SELECT s, t FROM _src{n});
CREATE TEMP TABLE _touched{n} AS
SELECT DISTINCT s.s, s.t FROM (SELECT DISTINCT s, t FROM _src{n}) s
  JOIN _fd{n} d ON d.schema = s.s AND d.tbl = s.t;
CREATE TEMP TABLE _chk{n} AS
SELECT t.s, t.t, 'WARN'::text AS status, ('source column ' || sc.col || ' is not in the table: the next promote of this table fails. Add an ignore-column or rename-column rule')::text AS reason
  FROM _touched{n} t JOIN _src{n} sc ON sc.s = t.s AND sc.t = t.t
 WHERE EXISTS (SELECT 1 FROM _tg{n} g WHERE g.s = t.s AND g.t = t.t)
   AND NOT EXISTS (SELECT 1 FROM _tg{n} g WHERE g.s = t.s AND g.t = t.t AND g.col = sc.col)
   AND NOT EXISTS (SELECT 1 FROM _fd{n} d WHERE d.kind = 'column' AND d.action = 'dropped' AND d.schema = t.s AND lower(d.object) = t.t || '.' || sc.col)
   AND NOT EXISTS (SELECT 1 FROM {CTL_SCHEMA}.fe_ddl_changes d WHERE d.kind = 'column' AND d.action = 'dropped' AND lower(d.schema_name) = t.s AND lower(d.object_name) = t.t || '.' || sc.col)
   AND NOT EXISTS (SELECT 1 FROM _rl{n} r WHERE r.rule IN ('ignore-column', 'rename-column') AND r.t = t.t AND r.col = sc.col AND r.s IN (t.s, '*'))
UNION ALL
SELECT t.s, t.t, 'WARN', 'NOT NULL column ' || g.col || ' has no default and the source does not have it: the next promote of this table fails. Add a default, or a default-column rule'
  FROM _touched{n} t JOIN _tg{n} g ON g.s = t.s AND g.t = t.t
 WHERE g.nn AND NOT g.hd AND g.idn = '' AND g.gen = ''
   AND NOT EXISTS (SELECT 1 FROM _src{n} sc WHERE sc.s = t.s AND sc.t = t.t AND sc.col = g.col)
   AND NOT EXISTS (SELECT 1 FROM _rl{n} r JOIN _src{n} sc ON sc.s = t.s AND sc.t = t.t AND sc.col = r.col
                    WHERE r.rule = 'rename-column' AND r.t = t.t AND r.newname = g.col AND r.s IN (t.s, '*'))
   AND NOT EXISTS (SELECT 1 FROM _rl{n} r WHERE r.rule = 'default-column' AND r.t = t.t AND r.col = g.col AND r.s IN (t.s, '*'));
INSERT INTO _chk{n} SELECT t.s, t.t, 'OK', '' FROM _touched{n} t
 WHERE NOT EXISTS (SELECT 1 FROM _chk{n} k WHERE k.s = t.s AND k.t = t.t);
SELECT '@@FECHK@@' || json_build_object('schema', s, 't', t, 'status', status, 'reason', reason) FROM _chk{n} ORDER BY s, t, status;
""")
    return "".join(out)


def registered_rules():
    """Rules already registered in the connected database (used together with the pragmas of the file being applied)."""
    try:
        rows = query_db_dicts(f"SELECT rule, schema_name, table_name, column_name, new_name, expression FROM {CTL_SCHEMA}.fe_ddl_rules")
    except RuntimeError:
        return []
    return [(r["rule"], r["schema_name"], r["table_name"], r["column_name"] or None, r["new_name"] or None, r["expression"] or None) for r in rows]


def is_data_file(f):
    """True when the file inserts or changes rows."""
    return any(s.kind == "data" for s in f.statements)


_RENAME = re.compile(r'^\s*ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?"?([\w$]+)"?\s*\.\s*"?([\w$]+)"?\s+RENAME\s+(?:COLUMN\s+)?"?([\w$]+)"?\s+TO\s+"?([\w$]+)"?\s*;?\s*$', re.I)


def rules_of(f, done=None):
    """
    The loader rules of a file: its pragmas, and a rename-column rule for every plain `ALTER TABLE schema.table RENAME [COLUMN] a TO b` (which wins over a pragma);
    with done(statement) only for the statements that worked.
    """
    renames = []
    for st in f.statements:
        m = _RENAME.match(strip_comments(st.text).strip())
        if m and (done is None or done(st)):
            s, t, a, b = (x.lower() for x in m.groups())
            if a != "constraint":
                renames.append(("rename-column", s, t, a, b, ""))
    changed = {r[:4] for r in renames}
    return [r for r in f.rules if tuple(r[:4]) not in changed] + renames


def warnings_of(f, statements=None):
    out = [f"{f.name}: {p}" for p in f.problems]
    for st in f.statements if statements is None else statements:
        out += [f"{f.name}:{st.line}: {w}" for w in classify_statement(st.text)[1]]
    return out


# -----------------------------------------------------------------------------
# commands
# -----------------------------------------------------------------------------
NOT_IN_BRONZE = ("FE files are never applied in {name}: bronze is the raw mirror of the source. Apply them in silver "
                 "(`python3 sweep.py fe-ddl apply --layer silver`), then in gold and diamond")


def fe_layers():
    """The layers that get FE files: every layer except the first (bronze)."""
    return [l for l in chain() if l.upstream is not None]


WAITS = ("PENDING", "CHANGED")


def _numbers(names, limit=8):
    """FE8, FE14 and 3 more"""
    short = [n.split("_")[0] for n in names]
    return ", ".join(short[:limit]) + (f" and {len(short) - limit} more" if len(short) > limit else "")


def _all_files(args):
    """(files on disk, those that --file / --filename chose)."""
    files, sel = list_files(), Selector.from_args(args)
    chosen = [f for f in files if sel.matches_file(f.name)] if sel.files else files
    if sel.files and not chosen:
        raise FeError(f"no FE file matches {', '.join(sel.files)}")
    return files, chosen


def cmd_status(args):
    """Read-only. Without --layer: every FE layer (silver, gold, diamond), and which layers are behind."""
    if getattr(args, "layer", None) and get_layer(args.layer).upstream is None:
        print(NOT_IN_BRONZE.format(name=get_layer(args.layer).name))
        return 0
    layers = [get_layer(args.layer)] if getattr(args, "layer", None) else fe_layers()
    files = list_files()
    print(f"{len(files)} FE file(s) in {FE_DIR}")
    behind = []
    for lay in layers:
        st = layer_state(lay, files)
        if st is None:
            print(f"== {lay.name} ({lay.database}): not reachable or not migrated to version 2")
            continue
        n = lambda *k: sum(1 for x in st if x.state in k)      # noqa: E731,B023
        print(f"== {lay.name} ({lay.database}): applied {n('APPLIED')}, pending {n('PENDING')}, with failed statements {n('PARTLY', 'FAILED')}, changed {n('CHANGED')}")
        for x in st:
            if x.state != "APPLIED":
                bad, new = len(x.failed), len(x.waiting)
                print(f"     {x.state:<8} {x.file.name}" + (f"  {bad} statement(s) failed" if bad else "") + (f"  {new} new statement(s) wait" if x.state == "CHANGED" else ""))
        if n("PENDING", "CHANGED"):
            behind.append(lay.name)
    print("layers behind: " + (", ".join(behind) if behind else "none"))
    return 0


def print_result(res, changes_max=40):
    """The result of a run: one line per file, the failed statements with what to do, the changes of the structure."""
    from engine.evolution.sweep_fe_run import solution
    name, by = res.layer.name, {}
    for o in res.outcomes:
        by.setdefault(o.file, []).append(o)
    bad = [(o.file, o.statement) for o in res.failed]
    for f in res.files:
        mine = by.get(f, [])
        n = lambda *k: sum(1 for o in mine if o.status in k)      # noqa: E731,B023
        print(f"[{name}] {'REHEARSED' if res.dry else 'FAILED' if n('FAILED', 'HELD') else 'OK':<10} {f}  {n('PASSED')} passed, {n('SKIPPED')} skipped, {n('FAILED', 'HELD')} failed"
              + (f", {n('NOT_TRIED')} not tried" if n("NOT_TRIED") else ""))
        for o in mine:
            if o.status in ("FAILED", "HELD"):
                print(f"    line {o.statement.lines}: {o.message.splitlines()[0] if o.message else o.state}")
                print(f"        -> {solution(o.statement, o.state, o.message, [('' if n_ == f else n_, s) for n_, s in bad if s is not o.statement])}")
            elif o.status == "SKIPPED" and res.dry or o.status == "NOT_TRIED":
                print(f"    line {o.statement.lines}: {o.status.lower().replace('_', ' ')}: {o.message.splitlines()[0]}")
        ch = res.changes.get(f, [])
        for x in ch[:changes_max]:
            print(f"    {x['action']:<8} {x['kind']:<10} {x['schema']}.{x['object']}")
        if len(ch) > changes_max:
            print(f"    ... and {len(ch) - changes_max} more changes")
        for k in res.checks.get(f, []):
            if k["status"] != "OK":
                print(f"    WARNING {k['schema']}.{k['t']}: {k['reason']}")
    for x in res.notes:
        print(f"    NOTE {x}")


def _not_there_yet(layer, source, files):
    """The files with statements that the layer before has not done (they never ran there, or they failed), and this one neither."""
    if source is None:
        return []
    here = {x.file.name: x for x in layer_state(layer, files) or []}
    return [x.file.name for x in layer_state(source, files) or [] if x.file.name in here and any(not x.done(s) and not here[x.file.name].done(s) for s in x.file.statements)]


def _run(args, layer, source=None):
    """apply: runs, prints, writes the Excel report. `source` = the layer before (none for silver). Returns the exit code."""
    from engine.evolution import sweep_fe_run as fr
    dry, again = bool(getattr(args, "dry_run", False)), bool(getattr(args, "again", False))
    files, chosen = _all_files(args)
    if again and len(chosen) == len(files) and not (getattr(args, "file", None) or getattr(args, "filename", None)):
        raise FeError("--again needs --file: it runs every statement of the file again, also those that insert or change rows")
    if getattr(args, "released", False) and source is None:
        from engine.evolution.sweep_fe_release import split
        chosen, left = split(layer, chosen)
        if left:
            print(f"[{layer.name}] {len(left)} file(s) are not released for scheduled runs and wait: {_numbers(left)}. Release them in the web UI (FE Files) or with fe-ddl release --file")
    res = fr.run_files(layer, chosen, source=source, again=again, dry=dry)
    late = _not_there_yet(layer, source, chosen)
    if late:
        print(f"[{layer.name}] {len(late)} file(s) wait for {source.name}: {_numbers(late)}. Apply or correct them there first (python3 sweep.py fe-ddl apply --layer {source.name})")
    if not res.files:
        print(f"layer {layer.name}: " + ("nothing to apply" if late else "no pending FE files"))
        return 0
    if dry:
        for f in chosen:
            for w in warnings_of(f, [o.statement for o in res.of(f.name)]) if f.name in res.files else []:
                print(f"    WARNING {w}")
    else:
        for f in chosen:
            for p in f.problems if f.name in res.files else []:
                print(f"    WARNING {f.name}: {p}")
    print_result(res)
    bad = sorted({o.file for o in res.failed}, key=[f.name for f in chosen].index)
    print(f"[{layer.name}] {len(res.files)} file(s): {len(res.outcomes) - len(res.failed)} statement(s) ok or skipped, {len(res.failed)} failed" + (f" in {_numbers(bad)}" if bad else "")
          + (" (rehearsal, nothing was changed)" if dry else ""))
    if not dry:
        print(f"Excel report: {fr.write_report([layer], files)}")
        if bad:
            print("Correct the files and run the same command again: only failed, new and changed statements run.")
    return 1 if bad else 0


def cmd_apply(args):
    """Applies what is due in one layer. Silver: every new, changed and failed statement. Gold, diamond and extra layers: only what the layer before has done, in the same order;
    statements that failed there are left out until they are corrected."""
    layer = ensure_layer(args, logger, default="silver", db=False)
    if layer.upstream is None:
        print(f"Error: {NOT_IN_BRONZE.format(name=layer.name)}")
        return 2
    try:
        before = get_layer(layer.upstream)
        return _run(args, layer, before if before.upstream is not None else None)      # silver has no layer before it that gets FE files
    except (FeError, LayerError, RuntimeError) as e:
        print(f"Error: {e}")
        return 1


def cmd_promote(args):
    """The name before 8.56: the same as `apply --layer <to>`."""
    try:
        src, tgt = get_layer(args.from_layer), get_layer(args.to_layer)
        if tgt.upstream != src.name:
            raise LayerError(f"fe-ddl promote moves ONE hop: {tgt.name!r} follows {tgt.upstream!r}, not {src.name!r}")
        if src.upstream is None:
            print(f"Error: {NOT_IN_BRONZE.format(name=src.name)}")
            return 2
        return _run(args, tgt, src)
    except (FeError, LayerError, RuntimeError) as e:
        print(f"Error: {e}")
        return 1


def cmd_check(args):
    """Rehearses every pending file in each layer (one transaction that is rolled back); nothing is written."""
    if getattr(args, "layer", None) and get_layer(args.layer).upstream is None:
        print(f"Error: {NOT_IN_BRONZE.format(name=get_layer(args.layer).name)}")
        return 2
    from engine.evolution import sweep_fe_run as fr
    layers = [get_layer(args.layer)] if getattr(args, "layer", None) else fe_layers()
    bad = 0
    for lay in layers:
        try:
            _files, chosen = _all_files(args)
            res = fr.run_files(lay, chosen, dry=True)
        except (FeError, LayerError, RuntimeError, SystemExit) as e:
            print(f"== {lay.name}: {e}")
            bad += 1
            continue
        if not res.files:
            print(f"== {lay.name}: no pending FE files")
            continue
        print(f"== {lay.name}: {len(res.files)} pending file(s)")
        for f in chosen:
            for w in warnings_of(f, [o.statement for o in res.of(f.name)]) if f.name in res.files else []:
                print(f"    WARNING {w}")
        print_result(res)
        bad += len(res.failed)
    return 1 if bad else 0


def cmd_release(args):
    """Releases FE files for scheduled runs, or takes the release back (--withdraw). Without --file: the list. No database is used."""
    from engine.evolution import sweep_fe_release as rel
    files, chosen = _all_files(args)
    if getattr(args, "file", None) or getattr(args, "filename", None):
        rel.change(chosen, not args.withdraw, f"{os.environ.get('USER') or os.environ.get('USERNAME') or 'terminal'} (terminal)")
        print(f"{len(chosen)} file(s) {'not released any more' if args.withdraw else 'released for scheduled runs'}: {', '.join(f.name for f in chosen)}")
        return 0
    table = rel.released()
    for f in files:
        x = table.get(f.name)
        print(f"{'released' if rel.is_released(f, table) else 'changed since' if x else '-':<14} {f.name}" + (f"   by {x['by']}" if x else ""))
    return 0


def cmd_report(args):
    """Writes the Excel report of every FE layer (or of --layer): files, failed statements with a solution, skipped statements, changes."""
    from engine.evolution.sweep_fe_run import write_report
    layers = [get_layer(args.layer)] if getattr(args, "layer", None) else fe_layers()
    print(f"Excel report: {write_report(layers, list_files())}")
    return 0


# -----------------------------------------------------------------------------
# what applied FE files changed (read by Steps 05 / 07, the validation steps and `layers`)
# -----------------------------------------------------------------------------
@dataclass
class FeIndex:
    rows: list = field(default_factory=list)                 # fe_ddl_changes rows (dicts), oldest first
    dropped_tables: dict = field(default_factory=dict)       # (schema, table) -> file
    added_tables: dict = field(default_factory=dict)
    changed_tables: dict = field(default_factory=dict)       # any change on the table -> last file
    dropped_columns: dict = field(default_factory=dict)      # (schema, table) -> {column: file}
    added_columns: dict = field(default_factory=dict)
    changed_columns: dict = field(default_factory=dict)
    objects: dict = field(default_factory=dict)              # (kind, schema, object) -> (action, file) for constraints / indexes / views / triggers

    def table_dropped(self, schema, table):
        return (schema.lower(), table.lower()) in self.dropped_tables

    def table_touched(self, schema, table):
        return (schema.lower(), table.lower()) in self.changed_tables


def load_fe_changes(dbname=None):
    """FeIndex of the connected (or named) database; empty when the FE tables do not exist yet. A table dropped and added again is not dropped."""
    try:
        rows = query_db_dicts(f"SELECT file_name, kind, action, schema_name, object_name, detail::text AS detail FROM {CTL_SCHEMA}.fe_ddl_changes "
                              f"WHERE kind <> 'rule' ORDER BY id", dbname=dbname)
    except RuntimeError:
        return FeIndex()
    idx = FeIndex(rows=rows)
    for r in rows:
        s, o, kind, action, f = (r["schema_name"] or "").lower(), (r["object_name"] or "").lower(), r["kind"], r["action"], r["file_name"]
        tbl = o.split(".")[0]
        if kind != "view" and kind != "sequence":
            idx.changed_tables[(s, tbl)] = f
        if kind == "table":
            if action == "dropped":
                idx.dropped_tables[(s, o)] = f
                idx.added_tables.pop((s, o), None)
            elif action == "added":
                idx.dropped_tables.pop((s, o), None)
                idx.added_tables[(s, o)] = f
        elif kind == "column":
            t, _, col = o.partition(".")
            if action == "dropped":
                idx.dropped_columns.setdefault((s, t), {})[col] = f
            elif action == "added":
                idx.dropped_columns.get((s, t), {}).pop(col, None)
                idx.added_columns.setdefault((s, t), {})[col] = f
            else:
                idx.changed_columns.setdefault((s, t), {})[col] = f
        else:
            idx.objects[(kind, s, o)] = (action, f)
    return idx


def fe_reason(fe, block):
    """Why a generated post-load statement is obsolete because of an applied FE file ('' = still valid)."""
    s, t, o, typ = (block.get("schema") or "").lower(), (block.get("table") or "").lower(), (block.get("object_name") or "").lower(), block.get("object_type", "")
    if t and fe.table_dropped(s, t):
        return f"table {s}.{t} was dropped by {fe.dropped_tables[(s, t)]}"
    kind = {"PK": "constraint", "UNIQUE": "constraint", "FK": "constraint", "CHECK": "constraint", "CONSTRAINT": "constraint",
            "FK_VALIDATE": "constraint", "CHECK_VALIDATE": "constraint", "INDEX": "index", "INDEX_ATTACH": "index", "VIEW": "view",
            "TRIGGER": "trigger"}.get(typ)
    if kind:
        key = (kind, s, (f"{t}.{o}" if kind in ("constraint", "index", "trigger") and t else o))
        hit = fe.objects.get(key)
        if hit and hit[0] == "dropped":
            return f"{kind} {o} was dropped by {hit[1]}"
    if t and fe.dropped_columns.get((s, t)):
        sql = block.get("sql", "")
        for col, f in fe.dropped_columns[(s, t)].items():
            if f'"{col}"' in sql.lower() or re.search(rf"\b{re.escape(col)}\b", blank_strings(sql).lower()):
                return f"column {col} of {s}.{t} was dropped by {f}"
    return ""
