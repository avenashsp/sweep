"""Whitelisted actions: structured request -> argv of `python3 sweep.py ...` (never a shell string).

Every value is validated here. An action that touches gold needs the admin role AND the typed phrase GOLD_PHRASE.
"""
import re
import sys

LAYERS = ("bronze", "silver", "gold_backup", "gold")
GOLD_PHRASE = "PROMOTE GOLD"
STEPS = {
    "oracle": {"extract": "extract", "inventory": "inventory", "gate": "gate", "gen-ddl": "gen-ddl", "apply-ddl": "apply-ddl",
               "load-data": "load-data", "load-obj": "load-obj", "validate": "validate"},
    "vsam": {"extract": "extract", "inventory": "inventory", "type-gate": "type-gate", "gen-ddl": "gen-ddl", "apply-ddl": "apply-ddl",
             "apply-obj": "apply-obj", "load-data": "load-data", "validate": "validate"},
}
_LIST = re.compile(r"^[A-Za-z0-9_.,*-]{1,2000}$")
_NAME = re.compile(r"^[A-Za-z0-9_.-]{1,120}$")


class ActionError(ValueError):
    pass


def _layer(v, field="layer"):
    if v not in LAYERS:
        raise ActionError(f"{field}: must be one of {', '.join(LAYERS)}")
    return v


def _list(v, field):
    if v in (None, ""):
        return None
    if not isinstance(v, str) or not _LIST.match(v):
        raise ActionError(f"{field}: letters, digits, _ . , * - only")
    return v


def _workers(v):
    if v in (None, ""):
        return None
    try:
        n = int(v)
    except (TypeError, ValueError):
        raise ActionError("workers: integer 1-64")
    if not 1 <= n <= 64:
        raise ActionError("workers: integer 1-64")
    return str(n)


def _opt(argv, p, key, flag, kind="flag"):
    v = p.get(key)
    if kind == "flag":
        if v is True:
            argv.append(flag)
    elif kind == "list":
        v = _list(v, key)
        if v:
            argv += [flag, v]
    elif kind == "workers":
        v = _workers(v)
        if v:
            argv += [flag, v]
    elif kind == "choice":
        if v:
            if v not in ("auto", "cluster", "temp"):
                raise ActionError(f"{key}: auto|cluster|temp")
            argv += [flag, v]


def build(kind, p):
    """Returns (argv_after_sweep_py, touches_gold, mutating, label). Raises ActionError."""
    p = p or {}
    a, gold, mut = [], False, True
    if kind == "step":
        track, step = p.get("track"), p.get("step")
        if track not in STEPS or step not in STEPS[track]:
            raise ActionError("track/step not allowed")
        a = [track, STEPS[track][step], "--layer", _layer(p.get("layer", "bronze"))]
        gold = p.get("layer") == "gold"
        for k, f, t in (("workers", "--workers", "workers"), ("tables", "--tables", "list"), ("schemas", "--schemas", "list"),
                        ("exclude_tables", "--exclude-tables", "list"), ("company", "--company", "list"),
                        ("dry_run", "--dry-run", "flag"), ("reload", "--reload", "flag"), ("force_truncate", "--force-truncate", "flag"),
                        ("staging", "--staging", "choice")):
            if k == "force_truncate" and track != "vsam":
                continue
            if step == "load-data" or k in ("tables", "schemas", "dry_run", "workers"):
                _opt(a, p, k, f, t)
        mut = not p.get("dry_run")
        label = f"{track} {step} --layer {p.get('layer','bronze')}"
    elif kind == "run_all":
        track = p.get("track")
        if track not in ("oracle", "vsam", "all"):
            raise ActionError("track: oracle|vsam|all")
        a = ["run-all", "--track", track, "--layer", _layer(p.get("layer", "bronze")), "--bg"]
        gold = p.get("layer") == "gold"
        _opt(a, p, "workers", "--workers", "workers")
        label = f"run-all {track}"
    elif kind == "promote":
        frm, to = _layer(p.get("from"), "from"), _layer(p.get("to"), "to")
        if LAYERS.index(to) != LAYERS.index(frm) + 1:
            raise ActionError("promote moves ONE hop: to must be the layer after from")
        a = ["promote", "--from", frm, "--to", to]
        gold = to == "gold"
        for k, f, t in (("tables", "--tables", "list"), ("schemas", "--schemas", "list"), ("workers", "--workers", "workers"),
                        ("dry_run", "--dry-run", "flag"), ("full", "--full", "flag"), ("allow_ddl", "--allow-ddl", "flag"),
                        ("staging", "--staging", "choice")):
            _opt(a, p, k, f, t)
        mut = not p.get("dry_run")
        label = f"promote {frm}->{to}"
    elif kind == "chain":
        until = p.get("until", "gold_backup")
        if until not in ("bronze", "silver", "models", "gold_backup", "gold"):
            raise ActionError("until: bronze|silver|models|gold_backup|gold")
        a = ["chain", "--until", until]
        gold = until == "gold"
        for k, f, t in (("skip_models", "--skip-models", "flag"), ("skip_load", "--skip-load", "flag"), ("dry_run", "--dry-run", "flag"),
                        ("workers", "--workers", "workers"), ("tables", "--tables", "list"), ("schemas", "--schemas", "list"),
                        ("models", "--models", "list"), ("allow_ddl", "--allow-ddl", "flag"), ("staging", "--staging", "choice")):
            _opt(a, p, k, f, t)
        mut = not p.get("dry_run")
        label = f"chain --until {until}"
    elif kind == "fwd":
        op = p.get("op")
        if op not in ("status", "check", "apply", "promote"):
            raise ActionError("op: status|check|apply|promote")
        a = ["fwd-ddl", op]
        if op == "promote":
            frm, to = _layer(p.get("from"), "from"), _layer(p.get("to"), "to")
            a += ["--from", frm, "--to", to]
            gold = to == "gold"
        elif p.get("layer"):
            a += ["--layer", _layer(p["layer"])]
            gold = p["layer"] == "gold"
        if op in ("apply", "promote") and (gold or p.get("layer") in ("gold_backup",) or p.get("to") == "gold_backup"):
            a.append("--allow-ddl")
        mut = op in ("apply", "promote")
        label = "fwd-ddl " + op
    elif kind == "models":
        op = p.get("op", "run")
        if op == "status":
            a, mut = ["models", "status"], False
        elif op == "run":
            a = ["models", "run"]
            for k, f, t in (("models", "--models", "list"), ("with_deps", "--with-deps", "flag"), ("full", "--full", "flag"),
                            ("force", "--force", "flag"), ("dry_run", "--dry-run", "flag"), ("workers", "--workers", "workers")):
                _opt(a, p, k, f, t)
            mut = not p.get("dry_run")
        else:
            raise ActionError("op: run|status")
        label = "models " + op
    elif kind == "validate":
        a = ["validate", "--layer", _layer(p.get("layer"))]
        _opt(a, p, "tables", "--tables", "list")
        _opt(a, p, "exact", "--exact", "flag")
        mut, label = False, f"validate {p.get('layer')}"
    elif kind == "reconcile":
        frm, to = _layer(p.get("from"), "from"), _layer(p.get("to"), "to")
        a = ["layers", "reconcile", "--from", frm, "--to", to]
        _opt(a, p, "tables", "--tables", "list")
        _opt(a, p, "exact", "--exact", "flag")
        mut, label = False, f"reconcile {frm}->{to}"
    elif kind == "check":
        a, mut, label = ["check"], False, "check"
    else:
        raise ActionError("unknown action")
    return a, gold, mut, label


def stop_args(name=None, kill_db=False):
    a = ["stop"]
    if name:
        if not _NAME.match(name):
            raise ActionError("job name not allowed")
        a += ["--name", name]
    if kill_db:
        a.append("--kill-db")
    return a


def argv(after):
    return [sys.executable, "sweep.py"] + after
