"""
track_vsam/common_pk.py - the primary key rules shared by VSAM Step 05 (applies the keys) and Step 06 (only loads).

Two modes:
  default      a copybook key is applied only when Step 03 found that the data can carry it. A source whose key failed the
               profile (`pk_error` in vsam_03_type_gate.json: duplicates, key column missing) gets NO key and Step 06 refuses it.
  --force-pk   every copybook key is applied, whatever the data looks like. Step 06 then loads the eligible records of each file
               and rejects the records that violate the key to sweep_ctl.load_rejects (blank / sentinel key, duplicate key: the last
               record wins); a file that has no key column at all is skipped; a table WITHOUT a copybook key is not loaded.
"""
from engine.core.sweep_common import q, query_db_rows
from track_vsam.vsam_common import OUT, load_csv_safe, read_json


def table_pk_errors():
    """{target table (lower case): first Step 03 `pk_error` of a source that loads into it} - the tables whose key the data cannot carry."""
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


def tables_with_primary_key():
    """{(schema, table)} of every table of the connected database that has a primary key."""
    rows = query_db_rows("SELECT n.nspname || '|' || c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid "
                         "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE i.indisprimary")
    return {tuple(r.strip().split("|", 1)) for r in rows if "|" in r}


def apply_primary_keys(store, targets, force_pk=False, errors=None, run_sql=None, dry_run=False):
    """
    Applies the Step 04 key fragment (ALTER TABLE ... ADD CONSTRAINT pk_<table> PRIMARY KEY) of every (schema, table) of `targets`.
    Returns [{"schema", "table", "status", "message"}] with status
      APPLIED     the key was added
      EXISTS      the table already has a primary key (nothing changed)
      PK_SKIPPED  default mode: Step 03 found the data cannot carry the key, so no key is applied (message = the Step 03 error)
      FAILED      the database refused the key (message = its error); the table stays without a key
    A table with no key fragment (no copybook key) is not listed: it is a keyless table.
    """
    from engine.core.sweep_common import clip_error, run_psql
    run_sql = run_sql or run_psql
    errors = errors if errors is not None else table_pk_errors()
    have = tables_with_primary_key()
    out = []
    for sc, t in targets:
        fragment = store.read(sc, t, "pk")
        if not fragment.strip():
            continue
        row = {"schema": sc, "table": t, "status": "", "message": ""}
        out.append(row)
        if (sc, t) in have:
            row["status"] = "EXISTS"
        elif not force_pk and t.lower() in errors:
            row.update(status="PK_SKIPPED", message=errors[t.lower()])
        elif dry_run:
            row["status"] = "APPLIED"
        else:
            try:
                run_sql(fragment)
                row["status"] = "APPLIED"
            except RuntimeError as e:
                row.update(status="FAILED", message=clip_error(f"Primary key of {q(sc)}.{q(t)} cannot be applied: {e}"))
    return out
