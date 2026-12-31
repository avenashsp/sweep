#!/usr/bin/env python3
"""
sweep_fe_release.py - FE files a person has released for scheduled runs (8.71).

A chain applies every FE file that waits. At night nobody looks at the result, so a scheduled run takes only files that were released: `chain --released-fe`, `fe-ddl apply --released`.
The release belongs to the content of a file: when the file is changed afterwards it has to be released again. Only silver, the first layer of the FE files, asks for it: gold and diamond
take what the layer before did, as always.

settings/fe_released.json: {"files": {name: {"checksum", "by", "at" (seconds)}}}
"""
import json
import time

from engine.core.sweep_common import BASE_DIR
from engine.core.sweep_platform import atomic_write_json, file_lock

STORE = BASE_DIR / "settings" / "fe_released.json"


def released():
    """{file name: {checksum, by, at}}"""
    try:
        data = json.loads(STORE.read_text(encoding="utf-8")).get("files")
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError, AttributeError):
        return {}                                              # nothing is released: the safe side


def is_released(f, table=None):
    return ((released() if table is None else table).get(f.name) or {}).get("checksum") == f.checksum


def change(files, on, who):
    """Releases FeFiles (or takes the release back)."""
    with file_lock(STORE):
        table = released()
        for f in files:
            if on:
                table[f.name] = {"checksum": f.checksum, "by": who, "at": int(time.time())}
            else:
                table.pop(f.name, None)
        atomic_write_json(STORE, {"files": table})


def split(layer, files):
    """(the files a scheduled run may apply in silver, the names of those that have something to do there but were not released)."""
    from engine.evolution.sweep_fe_ddl import due_statements, layer_state
    table = released()
    due = {x.file.name for x in layer_state(layer, files) or [] if x.applicable and due_statements(x)}
    return [f for f in files if is_released(f, table)], [f.name for f in files if f.name in due and not is_released(f, table)]
