#!/usr/bin/env python3
"""
sweep_validate.py - the checks shared by Oracle Step 08, VSAM Step 07, `layers reconcile` / `layers check` and `sweep.py validate`.

  * ledger check (I2): count(table) == rows_before + sum(rows_inserted) of sweep_ctl.load_history, so a row that was deleted or
    added outside the loaders shows up. A keyless VSAM table is replaced by every run: its ledger is the rows of the latest run.
  * FE overlay (I3): a difference that an applied FE file explains is classified FE_ADDED / FE_CHANGED / FE_DROPPED, counts as PASS
    and is listed in the `FE_Changes` sheet. Nothing else is ever hidden.
"""
import re
from collections import defaultdict

from engine.core.sweep_common import EXCLUDED_SCHEMAS_SQL
from engine.core.sweep_common import CTL_SCHEMA, lit, q, query_db_dicts

LEDGER_MATCH, LEDGER_MISMATCH = "LEDGER_MATCH", "LEDGER_MISMATCH"
LEDGER_BASELINE_UNKNOWN = "LEDGER_BASELINE_UNKNOWN"      # informational: no empty-table baseline was recorded (a fast-bulk load into a non-empty table)
FE_STATUSES = ("FE_ADDED", "FE_CHANGED", "FE_DROPPED")


# -----------------------------------------------------------------------------
# I2: ledger
# -----------------------------------------------------------------------------
def _in_filter(schemas, tables):
    def ok(s, t):
        if schemas and s not in schemas:
            return False
        return not (tables and not tables.matches(s, t))
    return ok


def ledger_expected(dbname=None):
    """{(schema, table): {"expected", "track", "files", "last_run"}} from load_history (SUCCESS rows only)."""
    try:
        rows = query_db_dicts(f"""
            WITH ok AS (SELECT * FROM {CTL_SCHEMA}.load_history WHERE status = 'SUCCESS'),
            base AS (SELECT DISTINCT ON (target_schema, target_table) target_schema, target_table, id, COALESCE(rows_before, 0) AS b
                     FROM ok WHERE rows_before IS NOT NULL ORDER BY target_schema, target_table, id DESC),
            last_run AS (SELECT DISTINCT ON (target_schema, target_table) target_schema, target_table, run_id, track
                         FROM ok ORDER BY target_schema, target_table, id DESC)
            SELECT o.target_schema AS s, o.target_table AS t, l.track,
                   (b.b + sum(o.rows_inserted))::text AS since_base,
                   sum(o.rows_inserted) FILTER (WHERE o.run_id = l.run_id)::text AS last_run_rows,
                   count(*)::text AS loads
            FROM ok o JOIN base b ON (b.target_schema, b.target_table) = (o.target_schema, o.target_table) AND o.id >= b.id
                      JOIN last_run l ON (l.target_schema, l.target_table) = (o.target_schema, o.target_table)
            GROUP BY o.target_schema, o.target_table, l.track, b.b""", dbname=dbname)
    except RuntimeError:
        return {}
    return {(r["s"].lower(), r["t"].lower()): {"since_base": int(r["since_base"] or 0), "last_run_rows": int(r["last_run_rows"] or 0),
                                              "track": r["track"], "loads": int(r["loads"] or 0)} for r in rows}


def ledger_unknown(dbname=None):
    """{(schema, table): track} of the tables that have load history but NO baseline row (rows_before is NULL on every SUCCESS row)."""
    try:
        rows = query_db_dicts(f"""
            SELECT DISTINCT ON (o.target_schema, o.target_table) o.target_schema AS s, o.target_table AS t, o.track
            FROM {CTL_SCHEMA}.load_history o WHERE o.status = 'SUCCESS' AND NOT EXISTS (
                SELECT 1 FROM {CTL_SCHEMA}.load_history b WHERE b.target_schema = o.target_schema AND b.target_table = o.target_table
                AND b.status = 'SUCCESS' AND b.rows_before IS NOT NULL)
            ORDER BY o.target_schema, o.target_table, o.id DESC""", dbname=dbname)
    except RuntimeError:
        return {}
    return {(r["s"].lower(), r["t"].lower()): r["track"] for r in rows}


def _keyed_tables(dbname=None):
    rows = query_db_dicts("SELECT DISTINCT n.nspname AS s, c.relname AS t FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid "
                          "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE i.indisunique AND i.indisvalid AND n.nspname NOT IN " + EXCLUDED_SCHEMAS_SQL, dbname=dbname)
    return {(r["s"].lower(), r["t"].lower()) for r in rows}


def _existing_tables(dbname=None):
    rows = query_db_dicts("SELECT table_schema AS s, table_name AS t FROM information_schema.tables "
                          "WHERE table_type = 'BASE TABLE' AND table_schema NOT IN " + EXCLUDED_SCHEMAS_SQL, dbname=dbname)
    return {(r["s"].lower(), r["t"].lower()) for r in rows}


def exact_counts(pairs, dbname=None, chunk=40):
    out = {}
    pairs = sorted(pairs)
    for i in range(0, len(pairs), chunk):
        part = pairs[i:i + chunk]
        sql = " UNION ALL ".join(f"SELECT {lit(s)} AS s, {lit(t)} AS t, count(*) AS n FROM {q(s)}.{q(t)}" for s, t in part)
        for r in query_db_dicts(sql, dbname=dbname):
            out[(r["s"], r["t"])] = int(r["n"])
    return out


def ledger_check(schemas=None, tables=None, fe=None, dbname=None):
    """
    One row per table that has load_history rows: expected (ledger) vs actual (exact count) and LEDGER_MATCH / LEDGER_MISMATCH.
    A table an FE file dropped is reported FE_DROPPED (not a mismatch). Returns a list of dicts.
    """
    ok = _in_filter(schemas, tables)
    expected = {k: v for k, v in ledger_expected(dbname).items() if ok(*k)}
    unknown = {k: v for k, v in ledger_unknown(dbname).items() if ok(*k)}
    if not expected and not unknown:
        return []
    existing = _existing_tables(dbname)
    keyed = _keyed_tables(dbname)
    counts = exact_counts([k for k in expected if k in existing], dbname)
    out = []
    for (s, t), e in sorted(expected.items()):
        snapshot = e["track"] == "vsam" and (s, t) not in keyed
        want = e["last_run_rows"] if snapshot else e["since_base"]
        row = {"target_schema": s, "target_table": t, "track": e["track"], "ledger_rule": "latest snapshot" if snapshot else "rows before + inserted",
               "ledger_loads": e["loads"], "ledger_rows": want, "actual_rows": counts.get((s, t), ""), "ledger_status": "", "note": ""}
        if (s, t) not in existing:
            if fe is not None and fe.table_dropped(s, t):
                row.update(ledger_status="FE_DROPPED", note=f"table dropped by {fe.dropped_tables[(s, t)]}")
            else:
                row.update(ledger_status=LEDGER_MISMATCH, note="table does not exist")
        elif counts[(s, t)] == want:
            row["ledger_status"] = LEDGER_MATCH
        else:
            diff = counts[(s, t)] - want
            row.update(ledger_status=LEDGER_MISMATCH, note=f"{diff:+d} row(s) not explained by the load history"
                       + (f" (table touched by {fe.changed_tables[(s, t)]})" if fe is not None and fe.table_touched(s, t) else ""))
        out.append(row)
    for (s, t), track in sorted(unknown.items()):             # not counted (never a count(*) of a big table), only reported
        if (s, t) in existing:
            out.append({"target_schema": s, "target_table": t, "track": track, "ledger_rule": "no baseline", "ledger_loads": "", "ledger_rows": "",
                        "actual_rows": "", "ledger_status": LEDGER_BASELINE_UNKNOWN,
                        "note": "informational: the table held rows before its first recorded load, so the history cannot predict its row count"})
    return sorted(out, key=lambda r: (r["target_schema"], r["target_table"]))


# -----------------------------------------------------------------------------
# I3: FE overlay
# -----------------------------------------------------------------------------
class FeLog:
    """Collects the differences that applied FE files explain; becomes the FE_Changes sheet."""

    def __init__(self, fe):
        self.fe, self.rows = fe, []

    def add(self, status, schema, table, column="", file="", was="", detail=""):
        if any((r["fe_status"], r["target_schema"], r["target_table"], r["column_name"], r["fe_file"]) == (status, schema, table, column, file)
               for r in self.rows):
            return                      # the same explained difference seen by two checks is listed once
        self.rows.append({"fe_status": status, "target_schema": schema, "target_table": table, "column_name": column,
                          "fe_file": file, "was": was, "detail": detail})

    def table(self, schema, table, status):
        """FE status explaining a table level difference ('' = not explained)."""
        fe = self.fe
        if status in ("MISSING_IN_PG", "MISSING", "MISSING_IN_TARGET") and fe.table_dropped(schema, table):
            f = fe.dropped_tables[(schema, table)]
            self.add("FE_DROPPED", schema, table, file=f, was=status, detail="table dropped by an applied FE file")
            return "FE_DROPPED"
        if status in ("EXTRA_IN_PG", "EXTRA", "EXTRA_IN_TARGET") and (schema, table) in fe.added_tables:
            self.add("FE_ADDED", schema, table, file=fe.added_tables[(schema, table)], was=status, detail="table added by an applied FE file")
            return "FE_ADDED"
        return ""

    def column(self, schema, table, column, status):
        fe = self.fe
        key = (schema, table)
        if status in ("MISSING_IN_PG", "MISSING", "MISSING_IN_TARGET"):
            if fe.table_dropped(schema, table):
                f = fe.dropped_tables[key]
            elif column in fe.dropped_columns.get(key, {}):
                f = fe.dropped_columns[key][column]
            else:
                return ""
            self.add("FE_DROPPED", schema, table, column, f, status, "column dropped (or its table) by an applied FE file")
            return "FE_DROPPED"
        if status in ("EXTRA_IN_PG", "EXTRA", "EXTRA_IN_TARGET") and column in fe.added_columns.get(key, {}):
            self.add("FE_ADDED", schema, table, column, fe.added_columns[key][column], status, "column added by an applied FE file")
            return "FE_ADDED"
        if status in ("TYPE_MISMATCH", "NULLABILITY_MISMATCH", "TYPE_DIFFERS", "DEFAULT_MISMATCH") and column in fe.changed_columns.get(key, {}):
            self.add("FE_CHANGED", schema, table, column, fe.changed_columns[key][column], status, "column changed by an applied FE file")
            return "FE_CHANGED"
        return ""

    def sheet(self):
        if self.rows:
            return self.rows
        applied = sorted({r["file_name"] for r in self.fe.rows})
        return [{"fe_status": "NONE", "detail": "no difference is explained by FE files"
                 + (f" (applied FE files: {', '.join(applied)})" if applied else " (no FE file applied)")}]

    def counts(self):
        c = defaultdict(int)
        for r in self.rows:
            c[r["fe_status"]] += 1
        return dict(c)


def drop_discrepancies(discrepancies, schema, table, column=None, categories=None):
    """Removes explained entries from the discrepancy list (in place)."""
    keep = [d for d in discrepancies
            if not (d.get("Target_Schema") == schema and d.get("Target_Table") == table
                    and (column is None or d.get("Object_Name") == column)
                    and (categories is None or d.get("Object_Category") in categories))]
    discrepancies[:] = keep


# -----------------------------------------------------------------------------
# 7.0.0: partitions (Partitions sheet), inventory totals, index comparison
# -----------------------------------------------------------------------------
PART_OK, PART_ROWCOUNT, PART_MISSING = "OK", "ROWCOUNT_MISMATCH", "MISSING_IN_TARGET"
PART_EXTRA, PART_INDEX, PART_DEFAULT_ROWS = "EXTRA_IN_TARGET", "INDEX_MISMATCH", "DEFAULT_PARTITION_ROWS"
PART_FAILURES = (PART_ROWCOUNT, PART_MISSING, PART_EXTRA, PART_INDEX)       # DEFAULT_PARTITION_ROWS is a warning, OK is OK
PARTITION_COLUMNS = ["parent", "partition", "rows_source", "rows_target", "indexes_source", "indexes_target", "status", "note"]
_NOT_USER_SCHEMAS = EXCLUDED_SCHEMAS_SQL


def partition_children(dbname=None):
    """[{parent: 'schema.table', child: (schema, table), is_default}] every partition (any depth, direct parent) of the database."""
    rows = query_db_dicts(
        "SELECT pn.nspname AS ps, p.relname AS pt, cn.nspname AS cs, c.relname AS ct, "
        "coalesce(pg_get_expr(c.relpartbound, c.oid), '') = 'DEFAULT' AS is_default "
        "FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_namespace cn ON cn.oid = c.relnamespace "
        "JOIN pg_class p ON p.oid = i.inhparent JOIN pg_namespace pn ON pn.oid = p.relnamespace "
        f"WHERE p.relkind = 'p' AND c.relispartition AND cn.nspname NOT IN {_NOT_USER_SCHEMAS} ORDER BY 1, 2, 3, 4", dbname=dbname)
    return [{"parent": f"{r['ps'].lower()}.{r['pt'].lower()}", "child": (r["cs"].lower(), r["ct"].lower()),
             "is_default": r["is_default"] in ("t", "true")} for r in rows]


def index_signatures(pairs, dbname=None):
    """{(schema, table): {index name: definition without the schema qualification of the table}} for the given tables."""
    pairs = sorted(set(pairs))
    out = {p: {} for p in pairs}
    for i in range(0, len(pairs), 200):
        part = pairs[i:i + 200]
        cond = " OR ".join(f"(schemaname = {lit(s)} AND tablename = {lit(t)})" for s, t in part)
        for r in query_db_dicts(f"SELECT schemaname AS s, tablename AS t, indexname AS n, indexdef AS d FROM pg_indexes WHERE {cond}", dbname=dbname):
            d = re.sub(r'\bON\s+(?:ONLY\s+)?(?:"?[\w$]+"?\.)?("?[\w$]+"?)', r"ON \1", r["d"], count=1, flags=re.I)
            out[(r["s"].lower(), r["t"].lower())][r["n"].lower()] = re.sub(r"\s+", " ", d).strip().lower()
    return out


def partition_comparison(src_db, tgt_db, manifest_children=None, parents=None, superset=False):
    """
    The rows of the Partitions sheet: one per partition child of `parents` (default: every partitioned parent) found in the manifest (`manifest_children`
    = [(parent 'schema.table', (schema, table))]) or in either database. Counts are EXACT counts of the child tables. status (the first that applies):
    MISSING_IN_TARGET, EXTRA_IN_TARGET, ROWCOUNT_MISMATCH, INDEX_MISMATCH, DEFAULT_PARTITION_ROWS (a warning: the rows mean a child partition is missing), OK.
    A parent whose children sum differs from the parent's own count gets an extra row `(sum of children)` with ROWCOUNT_MISMATCH.
    superset=True (diamond, where the application adds rows): a target with MORE rows than the source is not a mismatch.
    """
    src_kids = {(k["parent"], k["child"]): k["is_default"] for k in partition_children(src_db)}
    tgt_kids = {(k["parent"], k["child"]): k["is_default"] for k in partition_children(tgt_db)}
    wanted = set(src_kids) | set(tgt_kids) | {(p, tuple(ch)) for p, ch in (manifest_children or [])}
    if parents is not None:
        wanted = {w for w in wanted if w[0] in parents}
    if not wanted:
        return []
    exists_src, exists_tgt = _existing_tables(src_db), _existing_tables(tgt_db)
    pairs = {ch for _, ch in wanted}
    cs = exact_counts([p for p in pairs if p in exists_src], src_db)
    ct = exact_counts([p for p in pairs if p in exists_tgt], tgt_db)
    isg, itg = index_signatures([p for p in pairs if p in exists_src], src_db), index_signatures([p for p in pairs if p in exists_tgt], tgt_db)
    rows = []
    for parent, ch in sorted(wanted):
        in_s, in_t = ch in exists_src, ch in exists_tgt
        rs, rt = cs.get(ch, ""), ct.get(ch, "")
        ns, nt = (len(isg.get(ch, {})) if in_s else ""), (len(itg.get(ch, {})) if in_t else "")
        notes = []
        if not in_t:
            status = PART_MISSING
            notes.append("the partition does not exist in the target layer")
        elif not in_s:
            status = PART_EXTRA
            notes.append("the partition exists only in the target layer")
        elif rs != rt and not (superset and rt > rs):
            status = PART_ROWCOUNT
            notes.append(f"rows {rs} -> {rt}")
        elif isg.get(ch, {}) != itg.get(ch, {}):
            status = PART_INDEX
            a, b = isg.get(ch, {}), itg.get(ch, {})
            diff = sorted(n for n in set(a) & set(b) if a[n] != b[n])
            notes.append("missing in target: " + (", ".join(sorted(set(a) - set(b))) or "-") + "; extra in target: " + (", ".join(sorted(set(b) - set(a))) or "-")
                         + ("; different definition: " + ", ".join(diff) if diff else ""))
        elif (tgt_kids.get((parent, ch)) or src_kids.get((parent, ch))) and rt not in ("", 0):
            status = PART_DEFAULT_ROWS
            notes.append(f"{rt} row(s) in the DEFAULT partition: a child partition is missing")
        else:
            status = PART_OK
        rows.append({"parent": parent, "partition": f"{ch[0]}.{ch[1]}", "rows_source": rs, "rows_target": rt, "indexes_source": ns, "indexes_target": nt,
                     "status": status, "note": "; ".join(notes)})
    for parent in sorted({w[0] for w in wanted}):             # parent count = sum of its children (default partition included), in each database
        ps, pt = tuple(parent.split(".", 1))
        for label, db, kids, ex, counts in (("source", src_db, src_kids, exists_src, cs), ("target", tgt_db, tgt_kids, exists_tgt, ct)):
            if (ps, pt) not in ex or not any(k[0] == parent for k in kids):
                continue
            total = exact_counts([(ps, pt)], db).get((ps, pt), 0)
            kid_sum = sum(counts.get(ch, 0) for (p, ch) in kids if p == parent)
            if total != kid_sum:
                rows.append({"parent": parent, "partition": "(sum of children)", "rows_source": kid_sum if label == "source" else "",
                             "rows_target": kid_sum if label == "target" else "", "indexes_source": "", "indexes_target": "", "status": PART_ROWCOUNT,
                             "note": f"{label}: the parent holds {total} row(s), its partitions {kid_sum}"})
    return rows


def partition_failures(rows):
    return [r for r in rows if r["status"] in PART_FAILURES]


def inventory(dbname=None):
    """{'tables', 'partitioned parents', 'partitions', 'views', 'other objects'} of the database (views are never row-counted)."""
    from engine.pipeline.sweep_objects import db_objects
    r = query_db_dicts(
        "SELECT count(*) FILTER (WHERE c.relkind = 'r' AND NOT c.relispartition) AS tables, count(*) FILTER (WHERE c.relkind = 'p') AS parents, "
        "count(*) FILTER (WHERE c.relispartition AND c.relkind IN ('r', 'p')) AS parts FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"WHERE n.nspname NOT IN {_NOT_USER_SCHEMAS} AND n.nspname NOT LIKE 'pg\\_%'", dbname=dbname)[0]
    objs = db_objects(dbname)
    views = sum(1 for t, _, _ in objs if t in ("view", "materialized_view"))
    return {"tables": int(r["tables"]), "partitioned parents": int(r["parents"]), "partitions": int(r["parts"]), "views": views, "other objects": len(objs) - views}


def inventory_metrics(dbname=None, prefix=""):
    """Summary rows ({Metric, Value}) of the separate totals every report lists."""
    return [{"Metric": f"{prefix}{k}", "Value": v} for k, v in inventory(dbname).items()]
