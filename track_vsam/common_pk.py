"""
track_vsam/common_pk.py - the primary key rules of VSAM Step 06 (load-obj).

Step 04 only PLANS the keys (a `pk` fragment per table: ALTER TABLE ... ADD CONSTRAINT pk_<table> PRIMARY KEY (...)); the key comes from the
korg_overrides sheet (wins) or from the `pkey` column of the copybook_mapping sheet. Step 05 creates the tables only. Step 06 creates the keys, for the
tables you choose (--tables / --exclude); skip it and every table stays keyless. A key the data cannot carry (duplicates or NULLs in the key columns)
is not created: the table stays keyless, the reason is reported, the other tables continue.
"""
import re

from engine.core.sweep_common import clip_error, q, get_logger, query_db_rows, run_object_sql
from track_vsam.vsam_common import OUT, load_csv_safe, read_json

PK_COLS_RE = re.compile(r"PRIMARY\s+KEY\s*\(([^)]*)\)", re.I)


def planned_key_columns(fragment):
    """['col', ...] of the PRIMARY KEY (...) of a Step 04 key fragment ([] when it has none)."""
    m = PK_COLS_RE.search(fragment or "")
    return [c.strip().strip('"').lower() for c in m.group(1).split(",") if c.strip()] if m else []


def table_pk_errors():
    """{target table (lower case): first Step 03 `pk_error` of a source that loads into it} - the tables whose key the S3 data cannot carry."""
    lm_file = OUT / "vsam_02_load_matrix.csv" if (OUT / "vsam_02_load_matrix.csv").exists() else OUT / "load_matrix.csv"
    lm = load_csv_safe(lm_file)
    tg_prof = read_json(OUT / "vsam_03_type_gate.json", default={})
    errors = {}
    if lm is None or lm.empty:
        return errors
    for r in lm.to_dict("records"):
        key = f"{r.get('source_company', '')}|{r.get('source_filename', r.get('source_file', ''))}"
        err = (tg_prof.get(key) or {}).get("pk_error")
        if err:
            errors.setdefault(str(r.get("target_table", "")).lower(), err)
    return errors


def existing_primary_keys():
    """{(schema, table): [key columns]} of every table of the connected database that has a primary key."""
    rows = query_db_rows(
        "SELECT n.nspname || '|' || c.relname || '|' || (SELECT string_agg(a.attname, ',' ORDER BY k.ord) FROM unnest(i.indkey::int2[]) WITH ORDINALITY k(attnum, ord) "
        "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE i.indisprimary")
    out = {}
    for r in rows:
        parts = r.strip().split("|")
        if len(parts) == 3:
            out[(parts[0], parts[1])] = [c.lower() for c in parts[2].split(",")]
    return out


def tables_with_primary_key():
    """{(schema, table)} of every table of the connected database that has a primary key."""
    return set(existing_primary_keys())


def table_exists(schema, table):
    rows = query_db_rows(f"SELECT to_regclass('{q(schema)}.{q(table)}') IS NOT NULL")
    return bool(rows) and rows[0].strip() == "t"


def key_blockers(schema, table, cols):
    """Why the key cannot be created: the NULL key rows and duplicated key values the table holds now ('' when there are none or it cannot be told)."""
    try:
        tgt = f"{q(schema)}.{q(table)}"
        nulls = query_db_rows(f"SELECT count(*) FROM {tgt} WHERE " + " OR ".join(f"{q(c)} IS NULL" for c in cols))
        dup = query_db_rows(f"SELECT count(*) || '|' || coalesce(sum(n), 0) FROM (SELECT count(*) AS n FROM {tgt} WHERE "
                            + " AND ".join(f"{q(c)} IS NOT NULL" for c in cols) + f" GROUP BY {', '.join(q(c) for c in cols)} HAVING count(*) > 1) d")
        n_null = int(nulls[0].strip()) if nulls else 0
        n_dup, n_rows = (dup[0].strip().split("|") + ["0"])[:2] if dup else ("0", "0")
    except (RuntimeError, ValueError):
        return ""
    parts = []
    if n_null:
        parts.append(f"{n_null} row(s) with a NULL key column")
    if int(n_dup):
        parts.append(f"{n_dup} duplicated key value(s) in {n_rows} row(s)")
    return "; ".join(parts)


def apply_primary_keys(store, targets, run_sql=None, dry_run=False):
    """
    Applies the Step 04 key fragment of every (schema, table) of `targets`. Returns [{"schema", "table", "columns", "status", "message"}] with status
      APPLIED        the key was added (dry run: it would be)
      EXISTS         the table already has the planned key (nothing changed)
      DIFFERENT_KEY  the table has another primary key: reported, never changed
      BLOCKED        the data holds duplicates / NULLs in the key columns (the message says how many): the table stays keyless (a warning, not a failure)
      FAILED         the database refused the key
      TABLE_MISSING  the table does not exist (run Step 05)
    A table with no key fragment (no key planned) is not listed: it is a keyless table. The other tables always continue.
    """
    log = get_logger("vsam_06_load_obj", "vsam_06_load_obj")
    have = existing_primary_keys()
    errors = table_pk_errors()          # Step 03: the S3 data of the table holds duplicates / blank keys, or lacks a key column
    out = []
    for sc, t in targets:
        fragment = store.read(sc, t, "pk")
        if not fragment.strip():
            continue
        cols = planned_key_columns(fragment)
        row = {"schema": sc, "table": t, "columns": ", ".join(cols), "status": "", "message": ""}
        out.append(row)
        if not table_exists(sc, t):
            row.update(status="TABLE_MISSING", message=f"{sc}.{t} does not exist: run Step 05 (apply-ddl) first")
        elif (sc, t) in have:
            if have[(sc, t)] == cols:
                row["status"] = "EXISTS"
            else:
                row.update(status="DIFFERENT_KEY", message=f"the table has the key ({', '.join(have[(sc, t)])}), the planned key is ({', '.join(cols)}); not changed")
        else:
            why = errors.get(t.lower()) or key_blockers(sc, t, cols)
            if why:
                row.update(status="BLOCKED", message=f"the data cannot carry the key ({', '.join(cols)}): {why}; the table stays keyless")
            elif dry_run:
                row["status"] = "APPLIED"
            else:
                try:
                    run_sql(fragment) if run_sql else run_object_sql(fragment, f"primary key of {sc}.{t}", log)
                    row["status"] = "APPLIED"
                except RuntimeError as e:
                    row.update(status="FAILED", message=clip_error(f"Primary key of {q(sc)}.{q(t)} cannot be created: {e}"))
    return out
