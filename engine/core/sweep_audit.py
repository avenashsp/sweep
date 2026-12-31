#!/usr/bin/env python3
"""
sweep_audit.py - the SIX canonical audit columns of every table in every layer (single source of truth; sweep_common re-exports it).

    createdby      varchar(40)  NOT NULL  DEFAULT SESSION_USER
    createddate    timestamp    NOT NULL  DEFAULT now()
    modifiedby     varchar(40)  NULL      DEFAULT SESSION_USER
    modifieddate   timestamp    NULL      DEFAULT now()
    createddate_m  timestamp    NULL      DEFAULT <now() only in a loader / model session, else NULL>
    createdby_m    varchar(40)  NULL      DEFAULT nullif(current_setting('sweep.loader', true), '')

Rules (docs/audit_columns.md): createdby / modifiedby are ALWAYS SESSION_USER (never CURRENT_USER, never a literal); only createdby_m may carry a
hard-coded literal - `dcc_migration` (rows the Oracle / VSAM loaders load and promote copies) or `fe_migration` (rows data models create). createdby and
createddate are NOT NULL in every table and always filled, the other four are nullable in every table, whatever Oracle or an FE file says (8.67). The loaders and
the models fill all six, the trigger the first four; a row that anybody else inserts has NULL in the two `_m` columns. First insert: createddate = modifieddate. An update changes ONLY
modifiedby / modifieddate. The session setting `sweep.loader` ('dcc_migration' / 'fe_migration') is what tells the database that the code - not a
person - is writing: loader, promote and model sessions set it, nothing else does.

This module has no dependencies (the data models import it without the rest of the tool).
"""
LOADER_SETTING = "sweep.loader"          # session setting: 'dcc_migration' (loaders, promote of oracle / vsam tables) or 'fe_migration' (data models)
CAPTURE_SETTING = "sweep.capture"        # session setting: '<run id>:<model>' - the DDL of this session is recorded in sweep_ctl.ddl_history
TAG_LOADER = "dcc_migration"
TAG_MODEL = "fe_migration"
TAGS = (TAG_LOADER, TAG_MODEL)
# a SOURCE column named like an audit column (7.0.0): kept with its data in the canonical column; see docs/audit_columns.md
MAX_LENGTH = {"createdby": 40, "modifiedby": 40}          # a longer source value is REJECTED (load_rejects), never truncated
DISCARD_COLUMNS = ("createddate_m", "createdby_m")        # the code is the only writer of the two _m columns: source values are discarded
REJECT_TOO_LONG = "AUDIT_VALUE_TOO_LONG"                  # reason in sweep_ctl.load_rejects
AUDIT_NAME_CLASH = "AUDIT_NAME_CLASH"                     # informational validator status: the source type of one of the six differs from the canonical one

TRIGGER_NAME = "trg_sweep_audit"
FUNCTION = "sweep_ctl.fn_audit_cols"
SETTING_EXPR = f"nullif(current_setting('{LOADER_SETTING}', true), '')"

TS = "timestamp without time zone"
VC = "character varying(40)"

# (name, type, not null, default expression)
AUDIT_COLUMNS = (
    ("createdby", VC, True, "SESSION_USER"),
    ("createddate", TS, True, "now()"),
    ("modifiedby", VC, False, "SESSION_USER"),
    ("modifieddate", TS, False, "now()"),
    ("createddate_m", TS, False, f"CASE WHEN {SETTING_EXPR} IS NOT NULL THEN now() END"),
    ("createdby_m", VC, False, SETTING_EXPR),
)
AUDIT_NAMES = tuple(c[0] for c in AUDIT_COLUMNS)
AUDIT_SET = frozenset(AUDIT_NAMES)
AUDIT_TYPES = {c[0]: c[1] for c in AUDIT_COLUMNS}
REQUIRED = {c[0]: c[3] for c in AUDIT_COLUMNS if c[2]}          # {NOT NULL column: its default}: createdby, createddate. An empty value is filled, never rejected
# the columns a loader / model never overwrites on an update of an existing row
CREATED_NAMES = ("createdby", "createddate", "createdby_m", "createddate_m")
# legacy variants of the audit columns: never touched by the DDL code; models that still carry them fill them with CURRENT_TIMESTAMP / SESSION_USER
LEGACY_VARIANTS = {
    "created_by": "SESSION_USER", "created_date": "CURRENT_TIMESTAMP", "created_at": "CURRENT_TIMESTAMP",
    "modified_by": "SESSION_USER", "modified_date": "CURRENT_TIMESTAMP", "modified_at": "CURRENT_TIMESTAMP",
    "updated_by": "SESSION_USER", "updated_date": "CURRENT_TIMESTAMP", "updated_at": "CURRENT_TIMESTAMP",
}


def q(name):
    return '"' + str(name).replace('"', '""') + '"'


def column_def(spec):
    name, typ, notnull, default = spec
    return f"{q(name)} {typ}{' NOT NULL' if notnull else ''} DEFAULT {default}"


def create_table_lines(skip=(), indent="  "):
    """The six column definitions for a CREATE TABLE (a name in `skip` is left out)."""
    return [indent + column_def(c) for c in AUDIT_COLUMNS if c[0] not in skip]


def add_columns_sql(schema, table):
    """Idempotent: ADD COLUMN IF NOT EXISTS for the six columns (the rows a table already has get the DEFAULT)."""
    tgt = f"{q(schema)}.{q(table)}"
    return "".join(f"ALTER TABLE {tgt} ADD COLUMN IF NOT EXISTS {column_def(c)};\n" for c in AUDIT_COLUMNS)


def trigger_sql(schema, table):
    """Idempotent: the audit trigger of one table (only valid when the table carries all six columns)."""
    tgt = f"{q(schema)}.{q(table)}"
    return (f"DROP TRIGGER IF EXISTS {TRIGGER_NAME} ON {tgt};\n"
            f"CREATE TRIGGER {TRIGGER_NAME} BEFORE INSERT OR UPDATE ON {tgt} FOR EACH ROW EXECUTE FUNCTION {FUNCTION}();\n")


FUNCTION_SQL = f"""CREATE OR REPLACE FUNCTION {FUNCTION}() RETURNS trigger LANGUAGE plpgsql AS $fn$
DECLARE loader text := {SETTING_EXPR};
BEGIN
    IF TG_OP = 'INSERT' THEN
        NEW.createdby := coalesce(NEW.createdby, SESSION_USER);
        NEW.modifiedby := coalesce(NEW.modifiedby, SESSION_USER);
        NEW.createddate := coalesce(NEW.createddate, now());
        NEW.modifieddate := coalesce(NEW.modifieddate, NEW.createddate);
    ELSE
        NEW.createdby := OLD.createdby;
        NEW.createddate := OLD.createddate;
        IF loader IS NULL THEN                       -- only a loader / model session may set the _m columns of an existing row
            NEW.createdby_m := OLD.createdby_m;
            NEW.createddate_m := OLD.createddate_m;
        END IF;
        NEW.modifiedby := SESSION_USER;
        NEW.modifieddate := now();
    END IF;
    RETURN NEW;
END
$fn$;
"""


def insert_exprs(tag):
    """Explicit values of an INSERT written by the code (loaders, promote, models): {column: SQL expression}. One now() per statement, so created = modified."""
    return {"createdby": "SESSION_USER", "createddate": "now()", "modifiedby": "SESSION_USER", "modifieddate": "now()",
            "createddate_m": "now()", "createdby_m": "'" + tag + "'"}


def update_assignments():
    """What an UPDATE written by the code sets: ONLY modifiedby / modifieddate."""
    return {"modifiedby": "SESSION_USER", "modifieddate": "now()"}


def session_options(tag, capture=None):
    """PGOPTIONS text that makes a session a loader / model session (a custom setting works with `-c name=value`)."""
    opts = f"-c {LOADER_SETTING}={tag}"
    if capture:
        opts += f" -c {CAPTURE_SETTING}={capture}"
    return opts


def assert_loader_sql():
    """For a fast-bulk COPY, which relies on the column defaults: refuse to run in a session that did not set sweep.loader."""
    return (f"DO $a$ BEGIN IF {SETTING_EXPR} IS NULL THEN RAISE EXCEPTION "
            f"'{LOADER_SETTING} is not set: a loader session must set it (createdby_m would be NULL)'; END IF; END $a$;\n")


def _normalise_block():
    """PL/pgSQL (inside the table loop of ensure_for_query_sql, variables r and a): an EXISTING column with the name of one of the six is brought to
    the canonical definition instead of being skipped. createdby / modifiedby: type varchar(40) (a value longer than 40 characters STOPS with an error
    naming table, column and number of rows - never truncated); createddate / modifieddate: timestamp; then SET DEFAULT. NULLs are filled
    with the default as long as the table has no audit trigger, i.e. once: later the trigger fills them, and a big table is not read again. createddate_m / createdby_m:
    only the canonical default (a different type is reported with a WARNING). NOT NULL is the work of _not_null_block. Idempotent."""
    defaults = {c[0]: c[3] for c in AUDIT_COLUMNS}
    return f"""
    FOR a IN SELECT att.attname::text AS n, format_type(att.atttypid, att.atttypmod) AS t, att.attnotnull AS nn
               FROM pg_attribute att WHERE att.attrelid = to_regclass(format('%I.%I', r.s, r.t)) AND att.attnum > 0 AND NOT att.attisdropped
                AND att.attname IN ('createdby', 'modifiedby', 'createddate', 'modifieddate', 'createddate_m', 'createdby_m')
    LOOP
      IF a.n IN ('createddate_m', 'createdby_m') THEN
        IF a.t <> (CASE a.n WHEN 'createdby_m' THEN '{VC}' ELSE '{TS}' END) THEN
          RAISE WARNING 'audit column %.%.% has type % (canonical: %): not changed, the type conflict is only reported', r.s, r.t, a.n, a.t,
                        (CASE a.n WHEN 'createdby_m' THEN '{VC}' ELSE '{TS}' END);
        END IF;
        EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN %I SET DEFAULT %s', r.s, r.t, a.n, (CASE a.n WHEN 'createdby_m' THEN $d${defaults['createdby_m']}$d$ ELSE $d${defaults['createddate_m']}$d$ END));
      ELSE
        IF a.n IN ('createdby', 'modifiedby') THEN
          IF a.t <> '{VC}' THEN
            EXECUTE format('SELECT count(*) FROM %I.%I WHERE char_length(%I::text) > 40', r.s, r.t, a.n) INTO n_bad;
            IF n_bad > 0 THEN
              RAISE EXCEPTION 'audit column %.%.%: % value(s) are longer than 40 characters; the column is not changed (never truncated)', r.s, r.t, a.n, n_bad;
            END IF;
            EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN %I TYPE {VC} USING %I::text::{VC}', r.s, r.t, a.n, a.n);
          END IF;
        ELSIF a.t <> '{TS}' THEN
          EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN %I TYPE {TS} USING %I::text::{TS}', r.s, r.t, a.n, a.n);
        END IF;
        EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN %I SET DEFAULT %s', r.s, r.t, a.n,
                       (CASE WHEN a.n IN ('createdby', 'modifiedby') THEN $d$SESSION_USER$d$ ELSE $d$now()$d$ END));
        IF NOT a.nn AND NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass(format('%I.%I', r.s, r.t)) AND tgname = '{TRIGGER_NAME}') THEN
          EXECUTE format('UPDATE %I.%I SET %I = %s WHERE %I IS NULL', r.s, r.t, a.n,
                         (CASE WHEN a.n IN ('createdby', 'modifiedby') THEN $d$SESSION_USER$d$ ELSE $d$now()$d$ END), a.n);
        END IF;
      END IF;
    END LOOP;
"""


def _names(names):
    return ", ".join(f"'{n}'" for n in names)


# an audit column that does not follow the rule (`att` = its pg_attribute row): createdby / createddate without NOT NULL, or another one with it. A column of the
# primary key cannot be nullable and stays as it is
NOT_NULL_DIFF = (f"att.attnum > 0 AND NOT att.attisdropped AND ((att.attname IN ({_names(REQUIRED)}) AND NOT att.attnotnull) OR "
                 f"(att.attname IN ({_names(n for n in AUDIT_NAMES if n not in REQUIRED)}) AND att.attnotnull AND NOT EXISTS "
                 "(SELECT 1 FROM pg_index i WHERE i.indrelid = att.attrelid AND i.indisprimary AND att.attnum = ANY(i.indkey::int2[]))))")


def _not_null_block():
    """PL/pgSQL (inside a loop with the table in r.s, r.t): createdby / createddate become NOT NULL, empty values are filled first (audit trigger off: it would keep them empty and
    change modifieddate); NOT NULL is taken off the other four, also when an FE file or the Oracle dump set it. A table that follows the rule is not read."""
    return f"""
    FOR a IN SELECT att.attname::text AS n, att.attnotnull AS nn FROM pg_attribute att WHERE att.attrelid = to_regclass(format('%I.%I', r.s, r.t)) AND {NOT_NULL_DIFF}
    LOOP
      IF a.nn THEN
        EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN %I DROP NOT NULL', r.s, r.t, a.n);
      ELSE
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM %I.%I WHERE %I IS NULL)', r.s, r.t, a.n) INTO has_null;
        IF has_null THEN
          has_trg := EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass(format('%I.%I', r.s, r.t)) AND tgname = '{TRIGGER_NAME}');
          IF has_trg THEN EXECUTE format('ALTER TABLE %I.%I DISABLE TRIGGER {TRIGGER_NAME}', r.s, r.t); END IF;
          EXECUTE format('UPDATE %I.%I SET %I = %s WHERE %I IS NULL', r.s, r.t, a.n,
                         (CASE a.n WHEN 'createdby' THEN $d${REQUIRED['createdby']}$d$ ELSE $d${REQUIRED['createddate']}$d$ END), a.n);
          IF has_trg THEN EXECUTE format('ALTER TABLE %I.%I ENABLE TRIGGER {TRIGGER_NAME}', r.s, r.t); END IF;
        END IF;
        EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN %I SET NOT NULL', r.s, r.t, a.n);
      END IF;
    END LOOP;
"""


def not_null_sql(schema, table):
    """The DO block that brings ONE existing table to the NOT NULL rule (`migrate`)."""
    s, t = (str(x).replace("'", "''") for x in (schema, table))
    return (f"DO $audit$ DECLARE r record; a record; has_null boolean; has_trg boolean; BEGIN\n  FOR r IN SELECT '{s}' AS s, '{t}' AS t LOOP{_not_null_block()}"
            "  END LOOP;\nEND $audit$;\n")


def ensure_for_query_sql(query, normalize=False):
    """
    An idempotent DO block that gives every table returned by `query` (columns: s = schema, t = table; duplicates and tables that do not exist,
    views, partition children and sweep_ctl / sweep_delta / system schemas are skipped) the six audit columns and the audit trigger. The
    post-step of fe-ddl (tables an FE file created or altered) and of the models runner (tables a model wrote) is built from it.
    normalize=True (silver, where FE files and models run): a column that ALREADY has the name of one of the six is first brought to the canonical
    definition (see _normalise_block); otherwise an existing column keeps its type and default. The NOT NULL rule is applied in every layer (8.67).
    """
    from engine.core.sweep_common import EXCLUDED_SCHEMAS_SQL as excluded      # imported here: sweep_common imports this module
    alters = "".join(f"ALTER TABLE %I.%I ADD COLUMN IF NOT EXISTS {column_def(c)};\n" for c in AUDIT_COLUMNS)
    trig = (f"DROP TRIGGER IF EXISTS {TRIGGER_NAME} ON %I.%I;\n"
            f"CREATE TRIGGER {TRIGGER_NAME} BEFORE INSERT OR UPDATE ON %I.%I FOR EACH ROW EXECUTE FUNCTION {FUNCTION}();")
    n_alter = len(AUDIT_COLUMNS)
    args_alter = ", ".join(["r.s, r.t"] * n_alter)
    norm = _normalise_block() if normalize else ""
    return (f"DO $audit$ DECLARE r record; a record; n_bad bigint; has_null boolean; has_trg boolean; BEGIN\n"
            f"  FOR r IN SELECT DISTINCT x.s, x.t FROM ({query}) x\n"
            f"    JOIN pg_class c ON c.oid = to_regclass(format('%I.%I', x.s, x.t))\n"
            f"   WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition AND x.s NOT IN {excluded}\n"
            f"  LOOP\n"
            f"{norm}{_not_null_block()}"
            f"    EXECUTE format($q${alters}$q$, {args_alter});\n"
            f"    EXECUTE format($q${trig}$q$, r.s, r.t, r.s, r.t);\n"
            f"  END LOOP;\nEND $audit$;\n")
