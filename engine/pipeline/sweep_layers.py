#!/usr/bin/env python3
"""
sweep_layers.py - the four medallion layers (bronze -> silver -> gold -> diamond), their databases and manifests, and the extra layers after diamond.

  * sweep_layers.json lists the layers in chain order with their rules (upstream, manifest, trigger_mode, lock/statement timeouts,
    default conflict policy). The database names, host, user and password are in ONE git-ignored file, settings/sweep_settings.env (PGDATABASE_1 ... _4).
  * Extra layers (8.36): LAYER_<n>=<name> + PGDATABASE_<n>=<database> in the settings file, n > 4. They follow the rules and the manifest of diamond and are
    filled by `layers copy`, then by `promote --from gold`. An entry {"name": "diamond_1", ...} without "upstream" in sweep_layers.json changes single rules.
  * `--layer` is REQUIRED on every step that touches a database. `ensure_layer` selects the layer and REFUSES to
    run when the connected database is not the one configured for the layer or was set up as another layer (sweep_ctl.layer_identity; so a bronze command can
    never touch diamond by accident).
  * manifest/<layer>_tables.csv is the manifest of a layer: a layer only ever touches the tables listed in its own manifest
    (tables created by the application or the FE team are never touched).
"""
import argparse
import csv
import json
import os
import sys
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path

import engine.core.sweep_common as c
from engine.core.sweep_common import BASE_DIR, get_logger, lit, norm_col
from engine.core.sweep_merge import atomic_write_csv

logger = get_logger("sweep_layers", to_file=False)

DEFAULT_LAYERS_FILE = BASE_DIR / "settings" / "sweep_layers.json"
LAYERS_FILE = Path(os.environ.get("SWEEP_LAYERS_FILE") or DEFAULT_LAYERS_FILE)
MANIFEST_DIR = "manifest"                          # folder of the table and object lists
OLD_LAYER, NEW_LAYER = "app", "diamond"            # the last main layer was called app up to 8.39 (migration 10)
MANIFEST_FIELDS = ["track", "schema", "table", "promote_mode", "conflict_policy", "enabled", "kind", "parent"]
KINDS = ("table", "partitioned", "partition")           # kind of a manifest row (7.0.0); an old manifest without the column = table
DATA_KINDS = ("table", "partitioned")                   # what every consumer sees by default: tables and partitioned parents, never the children
OBJECT_FIELDS = ["object_type", "schema", "name", "reads", "source", "enabled", "note"]
OBJECT_TYPES = ("view", "materialized_view", "sequence", "function", "procedure", "type")      # schema-level objects; triggers are table-level (Step 07)
OBJECT_SOURCES = ("oracle_dump", "fe", "model", "manual")
OBJECTS_MODES = ("apply", "report")
TRACKS = ("oracle", "vsam", "model_output")
PROMOTE_MODES = ("upsert", "replace", "insert_only")
CONFLICT_POLICIES = ("source_wins", "keep_target")
EXTRA_FIELDS = ("trigger_mode", "lock_timeout", "statement_timeout", "conflict_policy", "objects")      # what an extra layer may change
EXIT_NO_LAYER = 2
EXIT_GUARD = 3


class LayerError(RuntimeError):
    """Bad layer configuration or a refused layer operation."""


@dataclass
class Layer:
    name: str
    database: str = ""                   # from the settings file, never from sweep_layers.json
    upstream: str = None
    manifest: str = ""
    trigger_mode: str = "auto"
    lock_timeout: str = "30s"
    statement_timeout: str = "0"
    conflict_policy: str = "source_wins"
    objects: str = ""                    # "apply" (schema-obj creates the layer's views and other objects) | "report" (only reports them)
    downstream: str = field(default=None)
    base: str = ""                       # extra layer: the main layer whose rules and manifest it uses

    @property
    def extra(self):
        """A layer after diamond that the settings file adds."""
        return bool(self.base)

    @property
    def profile(self):
        """The main layer whose rules apply: the layer itself, or diamond for an extra layer."""
        return self.base or self.name

    @property
    def final(self):
        """diamond or a copy of it: an application may change the data, so the layer can hold more than gold."""
        return self.profile == c.MAIN_LAYERS[-1]

    @property
    def manifest_path(self):
        p = Path(self.manifest or f"{MANIFEST_DIR}/{self.profile}_tables.csv")
        return p if p.is_absolute() else _root() / p

    @property
    def objects_path(self):
        """manifest/<layer>_objects.csv: the schema-level objects (views, sequences, functions ...) of the layer (7.0.0)."""
        return manifest_dir() / f"{self.profile}_objects.csv"

    @property
    def number(self):
        """The <n> of PGDATABASE_<n>."""
        return c.layer_numbers().get(self.name)


def _root():
    """The manifests are resolved against the repository root, or against the folder of the file SWEEP_LAYERS_FILE names."""
    return BASE_DIR if LAYERS_FILE.resolve() == DEFAULT_LAYERS_FILE.resolve() else LAYERS_FILE.parent


def manifest_dir():
    """The folder of the manifests and their drafts."""
    return _root() / MANIFEST_DIR


def load_layers(path=None):
    """The main layers in chain order, then the extra ones. Raises LayerError for a malformed file."""
    path = Path(path or LAYERS_FILE)
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        raise LayerError(f"cannot read the layer profiles {path}: {e}")
    layers, values, single = [], c.read_settings(), {}
    for raw in doc.get("layers", []):
        if "upstream" not in raw:                  # the own rules of an extra layer
            single[raw.get("name")] = raw
            continue
        known = {k: raw[k] for k in Layer.__dataclass_fields__ if k in raw and k not in ("database", "downstream", "base")}
        known["database"] = c.layer_database(raw.get("name"), values)
        try:
            layers.append(Layer(**known))
        except TypeError as e:
            raise LayerError(f"layer entry {raw.get('name', raw)!r} in {path} is incomplete: {e}")
    if not layers:
        raise LayerError(f"no layers defined in {path}")
    names = [l.name for l in layers]
    if OLD_LAYER in names:
        raise LayerError(f"{path} still has the layer \"{OLD_LAYER}\", which is called \"{NEW_LAYER}\" since 8.40: change its \"name\" to \"{NEW_LAYER}\" and "
                         f"its \"manifest\" to \"{MANIFEST_DIR}/{NEW_LAYER}_tables.csv\"")
    if len(set(names)) != len(names):
        raise LayerError(f"duplicate layer names in {path}")
    for i, l in enumerate(layers):
        expected = names[i - 1] if i else None
        if l.upstream != expected:
            raise LayerError(f"layer {l.name!r}: upstream must be {expected!r} (layers are listed in chain order), got {l.upstream!r}")
        if i:
            layers[i - 1].downstream = l.name
        if l.objects and l.objects not in OBJECTS_MODES:
            raise LayerError(f"layer {l.name!r}: \"objects\" must be one of {', '.join(OBJECTS_MODES)} (got {l.objects!r})")
    for l in layers:
        l.objects = l.objects or "apply"
    model = next((l for l in layers if l.name == c.MAIN_LAYERS[-1]), None)
    if model is None:
        return layers
    for name in [n for n in c.layer_numbers(values) if n not in names and n not in c.MAIN_LAYERS]:
        own = {k: v for k, v in single.get(name, {}).items() if k in EXTRA_FIELDS}
        if own.get("objects", "apply") not in OBJECTS_MODES:
            raise LayerError(f"layer {name!r}: \"objects\" must be one of {', '.join(OBJECTS_MODES)} (got {own['objects']!r})")
        layers.append(replace(model, name=name, database=c.layer_database(name, values), downstream=None, base=model.name, **own))
    return layers


def layer_names():
    return [l.name for l in load_layers()]


def get_layer(name):
    name = str(name or "").strip().lower()
    for l in load_layers():
        if l.name == name:
            return l
    raise LayerError(f"unknown layer {name!r}: choose one of {', '.join(layer_names())}{c.old_name_hint(name)}")


def chain(from_layer=None, to_layer=None):
    """The main layers in chain order, optionally from `from_layer` to `to_layer` (inclusive). Extra layers are not part of the chain."""
    layers = [l for l in load_layers() if not l.extra]
    names = [l.name for l in layers]
    i = names.index(get_layer(from_layer).name) if from_layer else 0
    j = names.index(get_layer(to_layer).name) if to_layer else len(layers) - 1
    return layers[i:j + 1]


def every_layer():
    """The main layers and the extra layers a copy has filled (for --all-layers). Names the others on the screen."""
    out = chain()
    for l in load_layers():
        if l.extra:
            try:
                problem = identity_problem(l, dbname=l.database) if l.database else no_database(l)
            except RuntimeError as e:
                problem = c.clip_error(e)
            if problem:
                print(f"{l.name}: skipped, {problem}")
            else:
                out.append(l)
    return out


# -----------------------------------------------------------------------------
# Connections
# -----------------------------------------------------------------------------
@dataclass
class LayerConn:
    layer: str
    host: str
    port: str
    user: str
    password: str
    sslmode: str
    dbname: str


def layer_conn(layer):
    """
    Connection of a layer: host / port / user / password / SSL mode are shared by all layers (settings file, else the environment), the database is
    the layer's PGDATABASE_<n>. Read at every call, so a change made in the UI counts at once.
    """
    layer = layer if isinstance(layer, Layer) else get_layer(layer)
    if not layer.database:
        raise LayerError(no_database(layer))
    values = c.read_settings()
    get = lambda name, default="": values.get(name) or os.environ.get(name) or default      # noqa: E731
    return LayerConn(layer.name, get("PGHOST", "localhost"), get("PGPORT", "5432"), get("PGUSER", "postgres"),
                     get("PGPASSWORD") or get("PG_PASSWORD") or get("DB_PASSWORD"), get("PGSSLMODE", "prefer"), layer.database)


def no_database(layer):
    return f"no database name for layer {layer.name}: set PGDATABASE_{layer.number} in {c.settings_label()}"


@contextmanager
def use_layer(layer):
    """Points the process-wide psql helpers (sweep_common.run_psql & co.) at `layer` for the duration of the block."""
    conn = layer_conn(layer)
    saved = {k: getattr(c, k) for k in ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGSSLMODE")}
    saved_env = {k: os.environ.get(k) for k in ("PGPASSWORD", "PGDATABASE")}
    saved_opts = c.EXTRA_PGOPTIONS
    c.PGHOST, c.PGPORT, c.PGDATABASE, c.PGUSER, c.PGPASSWORD, c.PGSSLMODE = conn.host, conn.port, conn.dbname, conn.user, conn.password, conn.sslmode
    lay = layer if isinstance(layer, Layer) else get_layer(layer)
    opts = []
    if lay.lock_timeout and str(lay.lock_timeout) != "0":
        opts.append(f"-c lock_timeout={lay.lock_timeout}")       # no statement of ours waits for a lock longer than this (diamond: 5s)
    if lay.statement_timeout and str(lay.statement_timeout) != "0":
        opts.append(f"-c statement_timeout={lay.statement_timeout}")
    c.EXTRA_PGOPTIONS = " ".join(opts)
    if conn.password:
        os.environ["PGPASSWORD"] = conn.password
    os.environ["PGDATABASE"] = conn.dbname
    try:
        yield conn
    finally:
        for k, v in saved.items():
            setattr(c, k, v)
        c.EXTRA_PGOPTIONS = saved_opts
        for k, v in saved_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def same_credentials(a, b):
    """Cross-database transport spawns psql for the source with the target's credentials: they must be the same."""
    return (a.host, str(a.port), a.user, a.password) == (b.host, str(b.port), b.user, b.password)


# -----------------------------------------------------------------------------
# --layer handling for the steps
# -----------------------------------------------------------------------------
def add_layer_arg(parser):
    """`--layer` (falls back to SWEEP_LAYER); steps that touch a database call ensure_layer after parsing."""
    if "--layer" not in {o for a in parser._actions for o in a.option_strings}:
        parser.add_argument("--layer", default=None,
                            help="Layer to work on: bronze, silver, gold, diamond or an extra layer (required for steps that touch a database)")
    retired_flags(parser, "--allow-ddl")


def retired_flags(parser, *flags, value=False):
    """Flags of 8.51 and older that switched off a restriction which no longer exists (8.52): accepted, so old commands still run, without any effect."""
    have = {o for a in parser._actions for o in a.option_strings}
    for f in flags:
        if f not in have:
            parser.add_argument(f, help=argparse.SUPPRESS, **({} if value else {"action": "store_true"}))


def _fail(message, code, log=None):
    (log or logger).error(message)
    sys.exit(code)


def current_database():
    return (c.query_db_rows("SELECT current_database()") or [""])[0].strip()


def ensure_layer(args, log=None, *, required=True, db=True, default=None):
    """
    Selects the layer for a step: --layer, else SWEEP_LAYER, else `default` (the steps of the Oracle and VSAM tracks: bronze). Returns the Layer (None
    when no layer was given and none is required).
    `db=True` also verifies the connected database is the one configured for the layer; a mismatch ends the process.
    """
    name = (getattr(args, "layer", None) or os.environ.get("SWEEP_LAYER") or default or "").strip().lower()
    if not name:
        if required:
            _fail("--layer is required for steps that touch a database: choose one of "
                  + ", ".join(layer_names()) + " (or set SWEEP_LAYER)", EXIT_NO_LAYER, log)
        return None
    try:
        layer = get_layer(name)
    except LayerError as e:
        _fail(str(e), EXIT_NO_LAYER, log)
    if layer.downstream is None and not getattr(args, "layer", None):
        _fail(f"layer {layer.name!r} (the live database the application works in) must be selected explicitly with --layer {layer.name}; "
              f"SWEEP_LAYER alone is not enough", EXIT_NO_LAYER, log)
    if c.LAYER and c.LAYER != layer.name:
        _fail(f"internal error: environment was loaded for layer {c.LAYER!r} but --layer is {layer.name!r}", EXIT_GUARD, log)
    if db and not layer.database:
        _fail(no_database(layer), EXIT_GUARD, log)
    if db:
        verify_database(layer, log)
    return layer


def verify_database(layer, log=None, migrating=False):
    """Refuses to continue when the connected database is not the layer's configured database. migrating: `migrate` may see the old name of the layer."""
    try:
        actual = current_database()
    except RuntimeError as e:
        _fail(f"cannot connect to the database of layer {layer.name} ({layer.database}): {e}", EXIT_GUARD, log)
    if actual.lower() != layer.database.lower():
        _fail(f"layer guard: connected to database {actual!r}, but layer {layer.name!r} is configured as {layer.database!r}. "
              f"Check PGDATABASE_{layer.number} in {c.settings_label()}; nothing was changed.", EXIT_GUARD, log)
    problem = identity_problem(layer, migrating=migrating)
    if problem:
        _fail(f"layer guard: {problem}. Nothing was changed.", EXIT_GUARD, log)
    (log or logger).info(f"Layer {layer.name}: database {actual} verified")


def identity_problem(layer, dbname=None, migrating=False):
    """
    Text when the database was set up as ANOTHER layer (`migrate` records the layer in sweep_ctl.layer_identity), e.g. after two names were swapped in
    the settings file, or when it was filled with the layer names of 8.34 and older; else None. dbname: default the connected database.
    """
    have = c.query_db_rows("SELECT concat_ws('|', (to_regclass('sweep_ctl.layer_identity') IS NOT NULL)::int, (to_regclass('sweep_ctl.promote_log') IS NOT NULL)::int, "
                           "(to_regclass('sweep_copy.state') IS NOT NULL)::int)", dbname=dbname)
    ident, log, part = (have or ["0|0|0"])[0].strip().split("|")
    where = f"database {layer.database!r}"
    if part == "1" and not layer.extra:                          # sweep_copy.py removes the schema with its last step
        return f"the copy into {where} of layer {layer.name} did not finish; run `python3 sweep.py layers copy --from {layer.upstream} --to {layer.name}` again, it goes on where it ended"
    if ident == "1":
        was = (c.query_db_rows("SELECT layer FROM sweep_ctl.layer_identity", dbname=dbname) or [""])[0].strip()
        if (was, layer.name) == (OLD_LAYER, NEW_LAYER):
            return None if migrating else (f"{where} still has the layer name {OLD_LAYER!r}, which is {NEW_LAYER!r} since 8.40; run "
                                           f"`python3 sweep.py migrate --all-layers` first (it changes the stored names, no data)")
        if was and was != layer.name:
            return (f"{where} was set up as layer {was!r}, but {c.settings_label()} names it as PGDATABASE_{layer.number} ({layer.name}): "
                    f"two database names are probably swapped")
        if was:
            return None
    if layer.extra:                          # only the last step of a copy writes the row
        return (f"{where} of layer {layer.name} is not filled yet, or its last copy did not finish; run "
                f"`python3 sweep.py layers copy --from {layer.base} --to {layer.name}`")
    if log == "1" and c.query_db_rows(f"SELECT 1 FROM sweep_ctl.promote_log WHERE {lit('gold_backup')} IN (source_layer, target_layer) LIMIT 1", dbname=dbname):
        return (f"{where} was filled by SWEEP 8.34 or older, where the layers had other names (gold_backup is now gold, gold is now diamond). "
                f"Use new, empty databases with this version")
    return None


def require_bronze(layer, log=None, what="Step 06"):
    """S3 files are read ONCE, into bronze only; the other layers are filled by `sweep.py promote`."""
    if layer is not None and layer.upstream is not None:
        _fail(f"{what} reads S3 and only loads the first layer ({load_layers()[0].name}); layer {layer.name!r} is filled from "
              f"{layer.upstream!r} with: python3 sweep.py promote --from {layer.upstream} --to {layer.name}", EXIT_NO_LAYER, log)


# -----------------------------------------------------------------------------
# Manifests
# -----------------------------------------------------------------------------
def _truthy(v):
    return str(v).strip().lower() in ("1", "true", "t", "yes", "y")


def _manifest_row(r, conflict_policy):
    """One line of a tables manifest with its defaults."""
    return {
        "track": (r.get("track") or "oracle").strip().lower(),
        "schema": r["schema"].strip().lower(),
        "table": r["table"].strip().lower(),
        "promote_mode": (r.get("promote_mode") or "upsert").strip().lower(),
        "conflict_policy": (r.get("conflict_policy") or conflict_policy).strip().lower(),
        "enabled": _truthy(r.get("enabled", "true")),
        "kind": (r.get("kind") or "table").strip().lower(),
        "parent": (r.get("parent") or "").strip().lower(),
    }


def read_manifest(layer, include_disabled=False, kinds=DATA_KINDS):
    """
    Rows of manifest/<layer>_tables.csv (schema / table lower-cased). [] when the manifest does not exist.
    `kinds` (default: tables and partitioned parents) says which rows the caller wants; the partition children (kind=partition) are only
    returned to a caller that asks for them (`manifest_rows`). An old manifest without the kind / parent columns means kind=table.
    """
    layer = layer if isinstance(layer, Layer) else get_layer(layer)
    path = layer.manifest_path
    if not path.exists():
        return []
    with open(path, newline="", encoding="utf-8") as fh:
        rows = []
        for r in csv.DictReader(fh):
            if not (r.get("schema") or "").strip() or not (r.get("table") or "").strip():
                continue
            row = _manifest_row(r, layer.conflict_policy)
            if (include_disabled or row["enabled"]) and (row["kind"] in kinds or row["kind"] not in KINDS):     # an unknown kind is never hidden: validation reports it
                rows.append(row)
    return rows


def manifest_rows(layer, kinds=DATA_KINDS, include_disabled=False):
    """The ONE helper every consumer of the tables manifest uses to say which kinds of rows it wants (default: tables + partitioned parents)."""
    return read_manifest(layer, include_disabled=include_disabled, kinds=kinds)


def validate_manifest_rows(rows, name="manifest"):
    problems = [text for _, text in manifest_row_problems(rows)]
    if problems:
        raise LayerError(f"{name}: " + "; ".join(problems))


def manifest_row_problems(rows):
    """[(position of the row, what is wrong)]"""
    problems = []
    seen = set()
    listed = {(r["schema"], r["table"]) for r in rows}
    for i, r in enumerate(rows):
        key = (r["track"], r["schema"], r["table"])
        if key in seen:
            problems.append((i, f"{r['schema']}.{r['table']}: duplicate row (track {r['track']})"))
        seen.add(key)
        kind = r.get("kind", "table")
        if kind not in KINDS:
            problems.append((i, f"{r['schema']}.{r['table']}: unknown kind {kind!r} (one of {', '.join(KINDS)})"))
        elif kind == "partition":
            parent = r.get("parent", "")
            if not parent or "." not in parent:
                problems.append((i, f"{r['schema']}.{r['table']}: a partition row needs parent = schema.table of its parent"))
            elif tuple(parent.split(".", 1)) not in listed:
                problems.append((i, f"{r['schema']}.{r['table']}: parent {parent} is not in the same manifest"))
        if r["track"] not in TRACKS:
            problems.append((i, f"{r['schema']}.{r['table']}: unknown track {r['track']!r}"))
        if r["promote_mode"] not in PROMOTE_MODES:
            problems.append((i, f"{r['schema']}.{r['table']}: unknown promote_mode {r['promote_mode']!r}"))
        if r["conflict_policy"] not in CONFLICT_POLICIES:
            problems.append((i, f"{r['schema']}.{r['table']}: unknown conflict_policy {r['conflict_policy']!r}"))
    return problems


def manifest_tables(layer):
    """{(schema, table): row} of the ENABLED tables and partitioned parents of a layer (partition children are not listed)."""
    return {(r["schema"], r["table"]): r for r in read_manifest(layer)}


def write_manifest(layer, rows, *, force=False):
    """Writes manifest/<layer>_tables.csv; an existing manifest is only replaced with force (a .bak is kept)."""
    layer = layer if isinstance(layer, Layer) else get_layer(layer)
    path = layer.manifest_path
    if path.exists() and not force:
        raise LayerError(f"{path} exists: it is reviewed by people, so it is not overwritten (use --force to replace it; a .bak is kept)")
    if path.exists():
        (path.with_name(path.name + ".bak")).write_bytes(path.read_bytes())
    ordered = sorted(rows, key=lambda r: (r["track"], r["schema"], r["table"]))
    atomic_write_csv(path, [{**r, "kind": r.get("kind", "table"), "parent": r.get("parent", ""),
                             "enabled": "true" if r.get("enabled", True) else "false"} for r in ordered], MANIFEST_FIELDS)
    return path


def switched_off(layer):
    """{(schema, table)} that the manifest of a layer has with enabled=false."""
    return {(r["schema"], r["table"]) for r in manifest_rows(layer, kinds=KINDS, include_disabled=True) if not r["enabled"]}


def restrict_to_manifest(layer, pairs, log=None, what="DDL"):
    """
    Keeps only the (schema, table) pairs the layer's manifest lists. A missing manifest means "no restriction" (with a warning).
    Bronze gets everything the source has: its manifest only leaves out rows with enabled=false (8.55), so a track that is loaded after the lists were made is complete.
    """
    pairs = list(pairs)
    if layer is None:
        return pairs
    if layer.upstream is None and layer.manifest_path.exists():
        off = switched_off(layer)
        kept = [(s, t) for s, t in pairs if (str(s).lower(), norm_col(t)) not in off]
        if len(kept) < len(pairs):
            (log or logger).info(f"layer {layer.name}: {len(pairs) - len(kept)} table(s) have enabled=false in the manifest and are left alone")
        return kept
    listed = manifest_tables(layer)
    if not layer.manifest_path.exists():
        (log or logger).warning(f"layer {layer.name}: no manifest {layer.manifest_path}; {what} is not restricted to a table list")
        return pairs
    kept = [(s, t) for s, t in pairs if (str(s).lower(), norm_col(t)) in listed]
    dropped = len(pairs) - len(kept)
    if dropped:
        (log or logger).info(f"layer {layer.name}: {dropped} table(s) are not in the manifest and are left alone")
    return kept


# -----------------------------------------------------------------------------
# objects manifest (7.0.0): manifest/<layer>_objects.csv - views and other schema-level objects
# -----------------------------------------------------------------------------
def _object_row(r):
    """One line of an objects manifest with its defaults."""
    return {"object_type": (r.get("object_type") or "").strip().lower(), "schema": r["schema"].strip().lower(), "name": r["name"].strip().lower(),
            "reads": [x.strip().lower() for x in (r.get("reads") or "").split(";") if x.strip()],
            "source": (r.get("source") or "manual").strip().lower(), "enabled": _truthy(r.get("enabled", "true")), "note": (r.get("note") or "").strip()}


def read_objects(layer, include_disabled=False):
    """Rows of manifest/<layer>_objects.csv: {object_type, schema, name, reads [schema.name], source, enabled, note}. [] when the file does not exist."""
    layer = layer if isinstance(layer, Layer) else get_layer(layer)
    path = layer.objects_path
    if not path.exists():
        return []
    rows = []
    with open(path, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if not (r.get("name") or "").strip() or not (r.get("schema") or "").strip():
                continue
            row = _object_row(r)
            if include_disabled or row["enabled"]:
                rows.append(row)
    return rows


def validate_object_rows(rows, name="objects manifest"):
    problems = [text for _, text in object_row_problems(rows)]
    if problems:
        raise LayerError(f"{name}: " + "; ".join(problems))


def object_row_problems(rows):
    """[(position of the row, what is wrong)]"""
    problems, seen = [], set()
    for i, r in enumerate(rows):
        key = (r["object_type"], r["schema"], r["name"])
        if key in seen:
            problems.append((i, f"{r['schema']}.{r['name']}: duplicate {r['object_type']} row"))
        seen.add(key)
        if r["object_type"] not in OBJECT_TYPES:
            problems.append((i, f"{r['schema']}.{r['name']}: unknown object_type {r['object_type']!r} (one of {', '.join(OBJECT_TYPES)})"))
        if r["source"] not in OBJECT_SOURCES:
            problems.append((i, f"{r['schema']}.{r['name']}: unknown source {r['source']!r} (one of {', '.join(OBJECT_SOURCES)})"))
    return problems


def list_problems(kind, lines):
    """What is wrong in the lines (dicts of text) of a tables or objects manifest, for the editor of the UI: [(position, text)]. kind: tables | objects."""
    name = "table" if kind == "tables" else "name"
    out, good = [], []
    for i, r in enumerate(lines):
        if not (r.get("schema") or "").strip() or not (r.get(name) or "").strip():
            out.append((i, f"schema and {name} must be filled in"))
            continue
        if "enabled" in r and r["enabled"].strip().lower() not in ("1", "0", "true", "false", "t", "f", "yes", "no", "y", "n"):
            out.append((i, f"enabled must be true or false (it is {r['enabled']!r})"))
        good.append((i, _manifest_row(r, "source_wins") if kind == "tables" else _object_row(r)))
    found = (manifest_row_problems if kind == "tables" else object_row_problems)([row for _, row in good])
    return sorted(out + [(good[k][0], text) for k, text in found])


def write_objects(layer, rows, *, path=None, force=False):
    """Writes manifest/<layer>_objects.csv (or `path`); an existing file is only replaced with force (a .bak is kept)."""
    layer = layer if isinstance(layer, Layer) else get_layer(layer)
    path = Path(path) if path else layer.objects_path
    if path.exists() and not force:
        raise LayerError(f"{path} exists: it is reviewed by people, so it is not overwritten (use --force to replace it; a .bak is kept)")
    if path.exists():
        (path.with_name(path.name + ".bak")).write_bytes(path.read_bytes())
    ordered = sorted(rows, key=lambda r: (r["object_type"], r["schema"], r["name"]))
    atomic_write_csv(path, [{**r, "reads": ";".join(r.get("reads") or []), "enabled": "true" if r.get("enabled", True) else "false",
                             "note": r.get("note", "")} for r in ordered], OBJECT_FIELDS)
    return path
