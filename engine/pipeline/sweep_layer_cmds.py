#!/usr/bin/env python3
"""
sweep_layer_cmds.py - `sweep.py layers ...`: init-manifests, scan-models (F2); reconcile and check live in sweep_reconcile.py.

Manifests (manifest/<layer>_tables.csv) say which tables a layer owns. They are DRAFTED from the inventory and the data-model
scripts and then reviewed by people; nothing here applies a draft on its own.
"""
import ast
import csv
import json
import re
from collections import defaultdict
from pathlib import Path

from engine.core.sweep_common import META_CONSTRAINTS_CSV, META_PARTITIONS_CSV, META_TABLES_CSV, VSAM_OUTPUTS_DIR, get_logger, norm_col, partition_child_names
from engine.pipeline.sweep_layers import LayerError, MANIFEST_FIELDS, manifest_dir, chain, every_layer, get_layer, manifest_rows, read_manifest, write_manifest
from engine.core.sweep_merge import atomic_write_csv, atomic_write_text

logger = get_logger("sweep_layers_cmds", to_file=False)


# -----------------------------------------------------------------------------
# init-manifests
# -----------------------------------------------------------------------------
def oracle_tables():
    """[(schema, table, keyed)] of every Oracle table of the Step 01 metadata."""
    keyed = set()
    try:
        with open(META_CONSTRAINTS_CSV, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                if (r.get("ctype") or "").strip().upper() == "P":
                    keyed.add(((r.get("owner") or "").strip().lower(), norm_col(r.get("table_name", ""))))
    except OSError:
        logger.warning(f"{META_CONSTRAINTS_CSV} not found: Oracle tables are drafted as keyed (run Step 01 first)")
    out = {}
    try:
        with open(META_TABLES_CSV, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                key = ((r.get("owner") or "").strip().lower(), norm_col(r.get("table_name", "")))
                if key[0] and key[1]:
                    out[key] = True
    except OSError as e:
        raise LayerError(f"Oracle metadata {META_TABLES_CSV} not readable ({e}); run Step 01 first")
    return [(s, t, (not keyed) or (s, t) in keyed) for (s, t) in sorted(out)]


def vsam_tables():
    """
    [(schema, table, keyed)] of every VSAM target of the Step 02 load matrix. A table is keyed when ANY of its load-matrix rows carries a key, or - when the
    load matrix has none - when the Step 03 profile of one of its sources found a VALID key (copybook, korg_overrides, or the AUTO_DISCOVERED key of
    `--agile-mode infer`, which Step 04 applies): the manifest draft then says `upsert`, not `replace`.
    """
    lm = VSAM_OUTPUTS_DIR / "vsam_02_load_matrix.csv"
    if not lm.exists():
        lm = VSAM_OUTPUTS_DIR / "load_matrix.csv"
    profile = {}
    for name in ("vsam_03_type_gate.json", "type_gate.json"):
        try:
            profile = json.loads((VSAM_OUTPUTS_DIR / name).read_text(encoding="utf-8"))
            break
        except (OSError, ValueError):
            continue
    out = {}
    try:
        with open(lm, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                key = ((r.get("target_schema") or "").strip().lower(), (r.get("target_table") or "").strip().lower())
                if key[0] and key[1]:
                    keyed = bool((r.get("key_columns") or "").strip())
                    if not keyed:
                        tg = profile.get(f"{r.get('source_company', '')}|{r.get('source_filename', r.get('source_file', ''))}") or {}
                        keyed = bool(tg.get("pk_valid") and tg.get("pk_cols"))
                    out[key] = out.get(key, False) or keyed
    except OSError:
        logger.warning(f"{lm} not found: no VSAM tables in the drafts (run VSAM Steps 02-03 first)")
    return [(s, t, k) for (s, t), k in sorted(out.items())]


def vsam_destination_tables():
    """
    [(schema, table, keyed)] of every table Step 04 generates, Step 05 provisions and Step 06 requires: every VSAM table of the load matrix in EVERY active
    schema of the schema_mapping sheet + bcs (rows are routed by korg to any active schema, so each of them needs the table). The schema list is the SAME
    function Step 04 uses (get_all_active_schemas); the keyed flag is the one of the table's load-matrix rows (upsert / replace as before).
    """
    from track_vsam.common_mapping import get_all_active_schemas
    keyed = {}
    for _s, t, k in vsam_tables():
        keyed[t] = keyed.get(t, False) or k
    schemas = [str(x).strip().lower() for x in get_all_active_schemas() if str(x).strip()]
    return [(sc, t, keyed[t]) for sc in sorted(dict.fromkeys(schemas)) for t in sorted(keyed)]


def oracle_partitions():
    """{(schema, table): [child names]} of every partitioned Oracle table, the names from the ONE naming function Step 04 uses (partition_child_names:
    one child per metadata row + the DEFAULT partition of a RANGE table without MAXVALUE)."""
    groups = {}
    try:
        with open(META_PARTITIONS_CSV, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                o, t = (r.get("owner") or "").strip(), (r.get("table_name") or "").strip()
                if o and t:
                    groups.setdefault((o.lower(), norm_col(t)), []).append(r)
    except OSError:
        return {}
    return {key: partition_child_names(key[1], rows) for key, rows in groups.items()}


def _row(track, schema, table, keyed, enabled=True, kind="table", parent=""):
    mode = "upsert" if keyed else ("replace" if track == "vsam" else "insert_only")
    return {"track": track, "schema": schema, "table": table, "promote_mode": mode, "conflict_policy": "source_wins", "enabled": enabled,
            "kind": kind, "parent": parent}


def draft_manifests(need_oracle=True):
    """{layer: [rows]} per the layout (need_oracle=False: without the Oracle metadata only the VSAM tables, for an installation that has no Oracle track): bronze = all Oracle + every VSAM (active schema x table) pair; silver = all Oracle (VSAM / outputs come from review);
    gold and diamond = all Oracle (model outputs come from review)."""
    without = not need_oracle and not META_TABLES_CSV.exists()
    parts = {} if without else oracle_partitions()
    ora = []
    for s, t, k in [] if without else oracle_tables():
        if (s, t) in parts:             # a partitioned parent + one row per child (same track, promote_mode and conflict_policy as the parent)
            ora.append(_row("oracle", s, t, k, kind="partitioned"))
            ora += [_row("oracle", s, child, k, kind="partition", parent=f"{s}.{t}") for child in parts[(s, t)]]
        else:
            ora.append(_row("oracle", s, t, k))
    vsm = [_row("vsam", s, t, k) for s, t, k in vsam_destination_tables()]        # bronze: every (active schema x table) pair, as Step 04 generates it
    layers = [l.name for l in chain()]
    drafts = {}
    for name in layers:
        drafts[name] = list(ora) + (vsm if name == layers[0] else [])
    return drafts


def planned_lists():
    """
    {layer: [rows]} of the table lists that do not exist yet, as init-manifests and accept-drafts would write them (nothing is written): the drafts, silver also with the VSAM tables the
    data models read, and every later layer with the tables they write.
    """
    drafts = {n: [dict(r) for r in rows] for n, rows in draft_manifests(need_oracle=False).items() if not get_layer(n).manifest_path.exists()}
    first = chain()[0]
    try:
        _report, vsam_rows, out_rows = scan_models(write=False, bronze_rows=drafts.get(first.name))
    except LayerError:                                    # no data models
        vsam_rows, out_rows = [], []
    for name, rows in drafts.items():
        if name != first.name:
            _accept(name, rows, vsam_rows, [r for r in out_rows if r["schema"]])
    return drafts


def init_manifests(force=False):
    """Writes the draft manifests. Existing manifests are kept unless force. Returns {layer: (path or None, rows)}."""
    result = {}
    for name, rows in draft_manifests().items():
        layer = next(l for l in chain() if l.name == name)
        if layer.manifest_path.exists() and not force:
            logger.warning(f"{layer.manifest_path} exists and is kept (reviewed by people); use --force to replace it")
            result[name] = (None, rows)
            continue
        path = write_manifest(layer, rows, force=True)
        logger.info(f"Drafted {path}: {len(rows)} table(s)")
        result[name] = (path, rows)
    try:                                           # views and other schema-level objects (manifest/<layer>_objects.csv)
        from engine.pipeline.sweep_objects import draft_objects
        for name, (opath, n) in draft_objects(chain(), force=force).items():
            if opath:
                logger.info(f"Drafted {opath}: {n} object(s)")
    except (LayerError, OSError, RuntimeError) as e:
        logger.warning(f"objects not drafted: {e}")
    try:                                           # the SWEEP_MODEL headers of data_models/ draft the silver VSAM tables and the model_output rows
        from engine.evolution.sweep_models import models_dir
        if models_dir().is_dir() and any(models_dir().glob("*.py")):
            scan_models(models_dir())
    except LayerError as e:
        logger.warning(f"data models not scanned: {e}")
    logger.info("Review the drafts: silver also needs the VSAM tables the data models read and the model output tables "
                "(manifest/silver_vsam_tables.draft.csv, manifest/model_output_tables.draft.csv from the data_models/ headers); "
                "gold / diamond need the model output tables. Accept them with: python3 sweep.py layers accept-drafts [--layers silver,gold,diamond] [--dry-run]")
    return result


# -----------------------------------------------------------------------------
# scan-models
# -----------------------------------------------------------------------------
_IDENT = r'"?[A-Za-z_][\w$]*"?'
_NAME = rf"({_IDENT}(?:\s*\.\s*{_IDENT})?)"
READ_RE = re.compile(rf"\b(?:FROM|JOIN)\s+(?!\(|LATERAL\b|UNNEST\b|ONLY\b){_NAME}", re.I)
WRITE_RE = re.compile(
    rf"\b(?:INSERT\s+INTO|MERGE\s+INTO|UPDATE(?!\s+SET)|DELETE\s+FROM|TRUNCATE(?:\s+TABLE)?(?:\s+ONLY)?|"
    rf"CREATE\s+(?:UNLOGGED\s+)?TABLE(?:\s+IF\s+NOT\s+EXISTS)?|CREATE\s+(?:OR\s+REPLACE\s+)?(?:MATERIALIZED\s+)?VIEW|"
    rf"ALTER\s+TABLE(?:\s+IF\s+EXISTS)?(?:\s+ONLY)?)\s+{_NAME}", re.I)
TEMP_RE = re.compile(rf"\bCREATE\s+(?:GLOBAL\s+|LOCAL\s+)?TEMP(?:ORARY)?\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+{_NAME}", re.I)
CTE_RE = re.compile(rf"(?:\bWITH\s+(?:RECURSIVE\s+)?|,\s*){_NAME}\s+AS\s*(?:NOT\s+)?(?:MATERIALIZED\s*)?\(", re.I)
SQL_WORDS = {"select", "lateral", "unnest", "generate_series", "values", "set", "only", "dual", "information_schema", "pg_catalog", "table"}


def _clean(name):
    n = re.sub(r"\s+", "", name).replace('"', "").lower()
    return n


def _split(name):
    n = _clean(name)
    return tuple(n.split(".", 1)) if "." in n else ("", n)


def _string_parts(node):
    """Text of a string literal / f-string / concatenation with '{}' standing in for every interpolated expression."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(v.value if isinstance(v, ast.Constant) else "x" for v in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = _string_parts(node.left), _string_parts(node.right)
        if left is not None and right is not None:
            return left + right
    return None


def sql_strings(source):
    """[(line, text)] of every string in a Python source that looks like SQL, plus pandas to_sql / read_sql_table calls."""
    tree = ast.parse(source)
    found, calls = [], []
    for node in ast.walk(tree):
        if isinstance(node, (ast.Constant, ast.JoinedStr, ast.BinOp)):
            text = _string_parts(node)
            if text and re.search(r"\b(select|insert|update|delete|create|merge|truncate|alter|with)\b", text, re.I) and len(text) > 12:
                found.append((getattr(node, "lineno", 0), text))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in ("to_sql", "read_sql_table"):
            name = _string_parts(node.args[0]) if node.args else None
            schema = next((_string_parts(k.value) for k in node.keywords if k.arg == "schema"), "") or ""
            if name:
                calls.append((node.lineno, node.func.attr, schema, name))
    return found, calls


_COMMENT_RE = re.compile(r"'(?:[^']|'')*'|\"[^\"]*\"|--[^\n]*|/\*.*?\*/", re.S)


def strip_sql_comments(text):
    """The SQL text without `-- ...` and `/* ... */` comments; quoted strings and "quoted identifiers" are kept as they are
    (a comment such as `-- Translated from Oracle` must not read as `FROM oracle`)."""
    return _COMMENT_RE.sub(lambda m: m.group(0) if m.group(0)[0] in "'\"" else " ", text)


def scan_text(text):
    """(reads, writes) of one SQL text as sets of (schema, table); comments, CTE and temporary table names are removed."""
    text = strip_sql_comments(text)
    ctes = {_clean(m.group(1)) for m in CTE_RE.finditer(text)} | {_clean(m.group(1)) for m in TEMP_RE.finditer(text)}
    reads = {_split(m.group(1)) for m in READ_RE.finditer(text)}
    writes = {_split(m.group(1)) for m in WRITE_RE.finditer(text)}
    ok = lambda s, t: t and t not in SQL_WORDS and not (not s and t in ctes) and s not in ("pg_catalog", "information_schema")
    return {(s, t) for s, t in reads if ok(s, t)}, {(s, t) for s, t in writes if ok(s, t)}


def scan_models(models_dir=None, write=True, bronze_rows=None):
    """
    Reads the data-model Python scripts (default: data_models/) and drafts, for HUMAN review. A script with a SWEEP_MODEL header is
    described by its header (inputs / outputs); only a script without one falls back to scanning the SQL inside its strings:
      manifest/models_scan.json                  what every script reads and writes
      manifest/silver_vsam_tables.draft.csv      VSAM tables the models read (candidates for the silver manifest)
      manifest/model_output_tables.draft.csv     tables the models write (candidates for the model_output rows)
    Nothing is applied to a manifest. The scripts are never run or changed.
    """
    from engine.evolution.sweep_models import ModelError, models_dir as default_models_dir, parse_header
    models_dir = Path(models_dir) if models_dir else default_models_dir()
    if not models_dir.is_dir():
        raise LayerError(f"models directory {models_dir} not found")
    scripts = sorted(p for p in models_dir.rglob("*.py") if p.is_file() and "work" not in p.relative_to(models_dir).parts
                     and not p.name.startswith("_"))              # 7.4.2: a file whose name starts with "_" is a helper (_dm_support.py), skipped silently
    if not scripts:
        raise LayerError(f"no Python scripts under {models_dir}")
    detail, reads_by, writes_by, unparsed = {}, defaultdict(set), defaultdict(set), []
    for path in scripts:
        rel = str(path.relative_to(models_dir))
        try:
            header = parse_header(path)
        except ModelError as e:
            unparsed.append({"script": rel, "problem": str(e)})
            continue
        if header is not None:                    # the header is the truth: no guessing from SQL strings
            split = lambda names: {tuple(n.strip().lower().split(".", 1)) for n in (names or []) if "." in n}
            reads, writes, how = split(header.get("inputs")), split(header.get("outputs")), "header"
        else:
            try:
                strings, calls = sql_strings(path.read_text(encoding="utf-8", errors="replace"))
            except SyntaxError as e:
                unparsed.append({"script": rel, "problem": f"syntax error: {e}"})
                continue
            reads, writes, how = set(), set(), "scan"
            for _, text in strings:
                r, w = scan_text(text)
                reads |= r
                writes |= w
            for _, fn, schema, name in calls:
                (writes if fn == "to_sql" else reads).add((schema.lower(), name.lower()))
            reads -= writes                       # a table a script writes and then reads is its own working table
            unparsed.append({"script": rel, "problem": "no SWEEP_MODEL header: inputs / outputs guessed from the SQL strings (add a header)"})
        detail[rel] = {"source": how, "reads": sorted(f"{s}.{t}" if s else t for s, t in reads), "writes": sorted(f"{s}.{t}" if s else t for s, t in writes)}
        for k in reads:
            reads_by[k].add(rel)
        for k in writes:
            writes_by[k].add(rel)

    bronze = chain()[0]
    bronze_rows = manifest_rows(bronze, include_disabled=True) if bronze_rows is None else bronze_rows
    vsam_known = {(r["schema"], r["table"]) for r in bronze_rows if r["track"] == "vsam"}
    vsam_by_name = defaultdict(set)
    for s, t in vsam_known:
        vsam_by_name[t].add(s)
    oracle_known = {(r["schema"], r["table"]) for r in bronze_rows if r["track"] == "oracle"}
    oracle_names = {t for _, t in oracle_known}
    outputs = {k for k in writes_by if not (k in oracle_known or (not k[0] and k[1] in oracle_names))}
    colliding = sorted(f"{s}.{t}" if s else t for (s, t) in writes_by if (s, t) in oracle_known or (s, t) in vsam_known)

    vsam_hits, ambiguous = {}, []
    for (s, t), scripts_ in reads_by.items():
        if (s, t) in outputs:
            continue
        if s and (s, t) in vsam_known:
            vsam_hits[(s, t)] = scripts_
        elif not s and t in vsam_by_name:
            for sch in vsam_by_name[t]:
                vsam_hits[(sch, t)] = scripts_
            if len(vsam_by_name[t]) > 1:
                ambiguous.append(f"{t}: read without a schema, exists in {', '.join(sorted(vsam_by_name[t]))} (all drafted)")

    root = manifest_dir()
    report = {"models_dir": str(models_dir), "scripts": detail, "unparsed": unparsed, "ambiguous": ambiguous, "outputs_colliding_with_loaded_tables": colliding,
              "vsam_read": {f"{s}.{t}": sorted(v) for (s, t), v in sorted(vsam_hits.items())},
              "outputs_written": {f"{s}.{t}" if s else t: sorted(v) for (s, t), v in sorted(writes_by.items()) if (s, t) in outputs},
              "note": "DRAFTS for human review - nothing here is applied to a manifest"}
    vsam_rows = [{"track": "vsam", "schema": s, "table": t, "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": "false"}
                 for (s, t) in sorted(vsam_hits)]
    out_rows = [{"track": "model_output", "schema": s or "", "table": t, "promote_mode": "upsert", "conflict_policy": "source_wins",
                 "enabled": "false"} for (s, t) in sorted(outputs)]
    if write:
        root.mkdir(parents=True, exist_ok=True)
        atomic_write_text(root / "models_scan.json", json.dumps(report, indent=2))
        atomic_write_csv(root / "silver_vsam_tables.draft.csv", vsam_rows, MANIFEST_FIELDS)
        atomic_write_csv(root / "model_output_tables.draft.csv", out_rows, MANIFEST_FIELDS)
        logger.info(f"Scanned {len(scripts)} script(s): {len(vsam_rows)} VSAM table(s) read, {len(out_rows)} output table(s) written. "
                    f"Drafts in {root} (enabled=false): review them, then copy the rows you accept into the manifests.")
        for item in unparsed + [{"script": "-", "problem": a} for a in ambiguous]:
            logger.warning(f"{item['script']}: {item['problem']}")
    return report, vsam_rows, out_rows


# -----------------------------------------------------------------------------
# accept-drafts (7.4.2)
# -----------------------------------------------------------------------------
def _read_draft(path):
    if not path.exists():
        return []
    with open(path, newline="", encoding="utf-8") as fh:
        return [r for r in csv.DictReader(fh) if (r.get("table") or "").strip()]


def _accept(name, rows, vsam_draft, out_draft):
    """Takes the drafts over into `rows`, the table list of layer `name` (changed in place). Returns [(action, "schema.table")]."""
    idx = {(r["track"], r["schema"], r["table"]): r for r in rows}
    by_table = defaultdict(list)
    for r in rows:
        by_table[(r["schema"], r["table"])].append(r)
    actions = []

    def accept(track, d):
        schema, table = d["schema"].strip().lower(), d["table"].strip().lower()
        key = (track, schema, table)
        if key in idx:
            if not idx[key]["enabled"]:
                idx[key]["enabled"] = True
                actions.append(("enabled", f"{track}: {schema}.{table}"))
            return
        others = by_table.get((schema, table), [])
        if track == "model_output" and name == "silver" and any(o["track"] == "oracle" for o in others):
            o = next(o for o in others if o["track"] == "oracle")
            idx.pop(("oracle", schema, table), None)
            o["track"], o["enabled"] = "model_output", True
            idx[("model_output", schema, table)] = o
            actions.append(("changed to model_output", f"{schema}.{table} (was an Oracle row)"))
            return
        if others:
            actions.append(("kept (the table is already a row of track " + others[0]["track"] + ")", f"{schema}.{table}"))
            return
        new = {"track": track, "schema": schema, "table": table, "promote_mode": (d.get("promote_mode") or "upsert").strip().lower(),
               "conflict_policy": (d.get("conflict_policy") or "source_wins").strip().lower(), "enabled": True, "kind": "table", "parent": ""}
        rows.append(new)
        idx[key] = new
        by_table[(schema, table)].append(new)
        actions.append(("added", f"{track}: {schema}.{table}"))

    for d in vsam_draft if name == "silver" else []:
        accept("vsam", d)
    for d in out_draft:
        accept("model_output", d)
    return actions


def accept_drafts(layers=None, dry_run=False):
    """
    Accepts the drafts of `layers scan-models` into the manifests (a .bak of every manifest is kept): enabled=true for the rows of
    silver_vsam_tables.draft.csv (silver only) and model_output_tables.draft.csv (every layer), the missing rows are appended, and a model output whose
    table is also an Oracle row of the SILVER manifest turns THAT row into track model_output (DM02 writes bcs.bank, which is also an Oracle table).
    Returns {layer: [(action, "schema.table")]}.
    """
    from engine.pipeline.sweep_layers import KINDS
    root = manifest_dir()
    known = [l.name for l in chain() if l.upstream is not None]            # bronze has no model drafts
    names = [n.strip() for n in (layers or known) if n.strip()]
    bad = [n for n in names if n not in known]
    if bad:
        raise LayerError(f"unknown or non-draft layer(s) {', '.join(bad)}: choose from {', '.join(known)}")
    vsam_draft = _read_draft(root / "silver_vsam_tables.draft.csv")
    out_draft = [r for r in _read_draft(root / "model_output_tables.draft.csv") if (r.get("schema") or "").strip()]
    if not vsam_draft and not out_draft:
        raise LayerError(f"no drafts in {root}: run `python3 sweep.py layers scan-models` first")
    result = {}
    for name in names:
        layer = get_layer(name)
        if not layer.manifest_path.exists():
            logger.warning(f"{layer.manifest_path} does not exist: run `layers init-manifests` first ({name} skipped)")
            continue
        rows = read_manifest(layer, include_disabled=True, kinds=KINDS)
        actions = _accept(name, rows, vsam_draft, out_draft)
        if actions and not dry_run:
            write_manifest(layer, rows, force=True)                       # keeps a .bak
        result[name] = actions
        n_add = sum(1 for a, _ in actions if a == "added")
        n_chg = sum(1 for a, _ in actions if a != "added")
        logger.info(f"{name}: {n_add} row(s) added, {n_chg} changed{' (dry run: nothing written)' if dry_run else ''}")
        for a, t in actions:
            logger.info(f"  {a}: {t}")
    return result


# -----------------------------------------------------------------------------
# cleanup-stage
# -----------------------------------------------------------------------------
def cleanup_stage(lay, dry_run=False, lock_timeout="2s"):
    """
    Drops the leftovers in schema sweep_stage of one layer's database. A staging table VISIBLE to another session was committed, so it is a leftover
    (a running load's tables are created in its open transaction and are not visible yet): every table found is dropped (lock timeout: one that
    cannot be locked is reported and skipped). Returns [{"table", "bytes", "status"}] with status FOUND / DROPPED / LOCKED.
    """
    from engine.core.sweep_common import lit, q, query_db_dicts, run_psql
    from engine.pipeline.sweep_layers import use_layer, verify_database
    out = []
    with use_layer(lay):
        verify_database(lay)
        if not query_db_dicts("SELECT 1 AS x FROM pg_namespace WHERE nspname = 'sweep_stage'"):
            return out
        for r in query_db_dicts("SELECT c.relname AS t FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                                "WHERE n.nspname = 'sweep_stage' AND c.relkind IN ('r', 'p') ORDER BY c.relname"):
            try:             # the size needs a lock too: a table another session holds is listed with an unknown size (0), never blocks the command
                size = run_psql(f"SET lock_timeout = {lit(lock_timeout)}; SELECT pg_total_relation_size({lit(q('sweep_stage') + '.' + q(r['t']))}::regclass);",
                                tuples_only=True, unaligned=True).strip().splitlines()[-1]
                size = int(size)
            except (RuntimeError, ValueError, IndexError):
                size = 0
            row = {"table": r["t"], "bytes": size, "status": "FOUND"}
            if not dry_run:
                try:
                    run_psql(f"SET lock_timeout = {lit(lock_timeout)}; DROP TABLE IF EXISTS {q('sweep_stage')}.{q(r['t'])};")
                    row["status"] = "DROPPED"
                except RuntimeError as e:
                    row["status"] = "LOCKED"
                    row["error"] = str(e)[:200]
            out.append(row)
    return out


def cleanup_stage_cmd(layer=None, all_layers=False, dry_run=False, lock_timeout="2s"):
    """CLI of `layers cleanup-stage`: lists, drops, prints the freed space; 0 when nothing is left behind (a dry run always 0)."""
    layers = every_layer() if all_layers else [get_layer(layer)]
    left = 0
    for lay in layers:
        rows = cleanup_stage(lay, dry_run, lock_timeout)
        print(f"== {lay.name} ({lay.database}): sweep_stage ==")
        if not rows:
            print("   nothing in sweep_stage")
            continue
        for r in rows:
            print(f"   {r['status']:<8} {r['table']:<44} {r['bytes'] / (1024 * 1024):>10,.1f} MB" + (f"  {r['error']}" if r.get("error") else ""))
        freed = sum(r["bytes"] for r in rows if r["status"] == "DROPPED")
        print(f"   {'would free' if dry_run else 'freed'} {(sum(r['bytes'] for r in rows) if dry_run else freed) / (1024 * 1024):,.1f} MB in {len(rows)} table(s)")
        left += sum(1 for r in rows if r["status"] == "LOCKED")
    return 1 if left else 0
