#!/usr/bin/env python3
"""
sweep_insert_only.py - which Oracle tables only ever get NEW rows (8.62; the setting SWEEP_INSERT_ONLY_TABLES, before: a name in the code).

Day 2 loads and promote insert the rows of such a table in committed batches: never an upsert, a sort, a search for duplicates or a TRUNCATE. A row whose key exists goes to
load_rejects (DUPLICATE_KEY). `table` counts in every schema, `schema.table` in this schema only. VSAM tables, and tables that have no key in Oracle (every file replaces
them), are loaded the normal way even when they are in the list.
"""
import csv
import os
import re

SETTING = "SWEEP_INSERT_ONLY_TABLES"
DEFAULT_TABLES = "brokeraccountdetail"         # also when the setting is not in the settings file; an empty value = no table
_NAME = re.compile(r"^[a-z_][\w$#]*(\.[a-z_][\w$#]*)?$")


def entries(env=None):
    """The names of the setting, lower case, in their order."""
    raw = (os.environ if env is None else env).get(SETTING)
    out = [x.strip().strip('"').lower() for x in re.split(r"[,;\s]+", DEFAULT_TABLES if raw is None else str(raw)) if x.strip()]
    return list(dict.fromkeys(out))


def is_insert_only(schema, table, track="oracle"):
    schema, table = str(schema).strip().lower(), str(table).strip().lower()
    names = entries()
    if str(track or "oracle").lower() == "vsam" or not (table in names or f"{schema}.{table}" in names):
        return False
    from track_oracle.oracle_06_order import KEYLESS, oracle_key_state
    return oracle_key_state(schema, table) != KEYLESS


def _oracle_tables():
    """{(schema, table)} of the Oracle dump (Step 01); empty before Step 01."""
    from track_oracle import oracle_06_order as order
    try:
        with open(order.META_TABLES_CSV, "r", encoding="utf-8", newline="") as fh:
            return {((r.get("owner") or "").strip().lower(), (r.get("table_name") or "").strip().lower()) for r in csv.DictReader(fh)}
    except OSError:
        return set()


def _model_tables():
    from engine.evolution.sweep_models import discover
    from engine.pipeline.sweep_layers import LayerError
    try:
        return {tuple(o.split(".")): m.name for m in discover() for o in m.outputs}
    except (LayerError, OSError):
        return {}


def problems():
    """What is wrong with the list, as texts. Warnings only: nothing here stops a load."""
    names = entries()
    if not names:
        return [f"{SETTING} is empty: no table is loaded with inserts only, {DEFAULT_TABLES} is loaded with updates, which is slow for a table of its size"]
    from track_oracle.oracle_06_order import KEYLESS, oracle_key_state
    known, made, out = _oracle_tables(), _model_tables(), []
    for n in names:
        if not _NAME.match(n):
            out.append(f"{n} is not a table name: use table or schema.table")
            continue
        schema, table = n.split(".") if "." in n else ("", n)
        mine = lambda pairs: sorted(k for k in pairs if k[1] == table and schema in ("", k[0]))      # noqa: B023
        hits = mine(known)
        if known and not hits:
            out.append(f"{n} is not a table of the Oracle dump: check the name (the setting does nothing for a VSAM table)")
        bare = [k for k in hits if oracle_key_state(*k) == KEYLESS]
        if bare:
            out.append(f"{n}: no key in Oracle in {', '.join(k[0] for k in bare[:5])}{' ...' if len(bare) > 5 else ''}; every file replaces the table there, as for other tables")
        for k in mine(made):
            out.append(f"{'.'.join(k)} is also filled by the data model {made[k]}: what the model changes there does not reach the next layer")
    return out
