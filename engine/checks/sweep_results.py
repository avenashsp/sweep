#!/usr/bin/env python3
"""
sweep_results.py - the result of the last validation of each layer and of the last reconcile of each pair of layers, for the web UI.

Small JSON files beside the Excel reports, one per layer or pair, so that two runs at the same time never overwrite each other:
    validate_last_<layer>.json, validate_last_<layer>_<track>.json (bronze: Oracle step 8 / VSAM step 8), reconcile_last_<from>_to_<to>.json
Only runs over ALL tables are kept: a run for single tables says nothing about the layer. Writing them can never fail a validation.

A check is {k, label, have, want, state, open}: `have` of `want` are right (want None = only `open` counts), state ok | warn | err, open = how many are not right.
"""
import json
import time

import engine.core.sweep_common as common
from engine.core.sweep_platform import atomic_write_json

TRACKS = ("oracle", "vsam")
MAX_ROWS = 200                    # tables listed per result; the Excel report has all


def check(k, label, have, want, bad="err"):
    """One line of the result; bad = the state when something is not right."""
    have, want = int(have), int(want)
    n = max(0, want - have)
    return {"k": k, "label": label, "have": min(have, want), "want": want, "open": n, "state": bad if n else "ok"}


def count(k, label, n, bad="err"):
    """A check that only knows how many are wrong."""
    return {"k": k, "label": label, "have": None, "want": None, "open": int(n), "state": bad if n else "ok"}


def save(name, data, logger=None):
    try:
        common.ORACLE_REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        data = {"at": time.strftime("%Y-%m-%d %H:%M:%S"), **data, "rows": data.get("rows", [])[:MAX_ROWS], "listed": len(data.get("rows", []))}
        atomic_write_json(common.ORACLE_REPORTS_DIR / f"{name}.json", data)
    except (OSError, TypeError, ValueError) as e:
        if logger:
            logger.warning(f"The result for the web UI could not be saved ({name}.json): {e}")


def read(name):
    try:
        d = json.loads((common.ORACLE_REPORTS_DIR / f"{name}.json").read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else None
    except (OSError, ValueError):
        return None


def _merge(parts):
    """The checks of both tracks as one list: `have` and `want` are added up; both tracks look at the same load history, so there the larger number counts."""
    out = {}
    for track, p in parts.items():
        for c in p.get("checks", []):
            x = out.setdefault(c["k"], {**c, "have": None, "want": None, "open": 0, "state": "ok", "tracks": {}})
            x["tracks"][track] = {k: c.get(k) for k in ("have", "want", "open")}
            if c.get("want") is not None:
                x["have"], x["want"] = (x["have"] or 0) + c["have"], (x["want"] or 0) + c["want"]
            x["open"] = max(x["open"], c["open"]) if c["k"] == "ledger" else x["open"] + c["open"]
            x["state"] = max(x["state"], c["state"], key=("ok", "warn", "err").index)
    return list(out.values())


def validate_last(layer):
    """The last full validation of a layer, or None. For bronze the parts of both tracks are put together; `parts` says when each one ran."""
    d = read(f"validate_last_{layer}")
    parts = {t: p for t in TRACKS for p in [read(f"validate_last_{layer}_{t}")] if p}
    if not d and not parts:
        return None
    d = d or {"layer": layer, "checks": [], "rows": [], "listed": 0, "at": "", "report": "", "exact": False}
    d["checks"] = _merge(parts) + d["checks"]
    rows, seen = [], set()
    for t, r in [(t, r) for t, p in parts.items() for r in p.get("rows", [])] + [("", r) for r in d["rows"]]:
        if r["k"] != "ledger" or ("ledger", r["table"]) not in seen:
            seen.add((r["k"], r["table"]))
            rows.append({**r, "track": t})
    d["rows"], d["listed"] = rows, int(d.get("listed") or 0) + sum(int(p.get("listed") or 0) for p in parts.values())
    d["parts"] = {t: {"at": p.get("at", ""), "report": p.get("report", ""), "exact": bool(p.get("exact"))} for t, p in parts.items()}
    d["at"] = max([d["at"]] + [p["at"] for p in d["parts"].values()])
    d["open"] = sum(1 for c in d["checks"] if c["state"] != "ok")
    d["state"] = max([c["state"] for c in d["checks"]] or ["ok"], key=("ok", "warn", "err").index)
    return d


def reconcile_last(frm, to):
    d = read(f"reconcile_last_{frm}_to_{to}")
    if d is None:                                              # written by a version before 8.64: one file, the last pair only
        old = read("layers_reconcile_last") or {}
        d = {**old, "bad": sum(1 for x in old["rows"] if x["state"] == "err"), "warn": sum(1 for x in old["rows"] if x["state"] == "warn")} if (old.get("from"), old.get("to")) == (frm, to) and "rows" in old else None
    if d:
        d["state"] = "err" if d["bad"] else "warn" if d["warn"] else "ok"
    return d
