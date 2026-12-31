#!/usr/bin/env python3
"""
sweep_heartbeat.py - what every worker of a load does right now, for the Workers card of the web UI and the live monitor.

The Oracle and the VSAM loader keep one entry per busy worker in <track>/logs/active_workers.json: the file, its table, the batches that
are loaded and how much of the file is read. A small thread looks every two seconds how many bytes the stream (sweep_stream.sh) of each file
has read (Linux: /proc; elsewhere the share stays unknown). Nothing here can stop or slow down a load: every problem is ignored.
"""
import json
import math
import os
import re
import threading
import time
from pathlib import Path

from engine.core.sweep_common import STALL_WARN_MIN
from engine.core.sweep_platform import atomic_write_json, pid_alive

EVERY = 2.0                       # seconds between two looks at the streams
_IO = re.compile(r"^(rchar|wchar): (\d+)$", re.M)


def stream_bytes(proc="/proc"):
    """{uri: bytes of the (compressed) source read so far} of the running sweep_stream.sh processes; {} where /proc does not exist."""
    kids, streams = {}, {}
    try:
        pids = [p for p in os.listdir(proc) if p.isdigit()]
    except OSError:
        return {}
    for pid in pids:
        try:
            base = Path(proc) / pid
            stat = (base / "stat").read_text(encoding="utf-8", errors="replace")
            name, rest = stat[stat.index("(") + 1:stat.rindex(")")], stat[stat.rindex(")") + 2:].split()
            kids.setdefault(rest[1], []).append((pid, name))
            if name in ("bash", "sh"):
                arg = (base / "cmdline").read_bytes().decode("utf-8", "replace").split("\0")
                if len(arg) > 2 and arg[1].endswith("sweep_stream.sh"):
                    streams[pid] = arg[2]
        except (OSError, ValueError, IndexError):
            continue                                           # the process ended meanwhile, or belongs to someone else
    out = {}
    for pid, uri in streams.items():
        todo = [k for k in kids.get(pid, []) if k[0] not in streams]
        # `aws ... | gzip -dc`: gzip reads the compressed file; a plain file is written by aws / cat as it is
        pick = next((k for k in todo if k[1] == "gzip"), None) or next(iter(todo), None)
        if pick is None:
            continue
        try:
            io = dict(_IO.findall((Path(proc) / pick[0] / "io").read_text(encoding="utf-8")))
            out[uri] = max(out.get(uri, 0), int(io["rchar" if pick[1] == "gzip" else "wchar"]))
        except (OSError, KeyError, ValueError):
            continue
    return out


class Heartbeat:
    """The busy workers of one loader process."""

    def __init__(self, path, logger):
        self.path, self.logger = Path(path), logger
        self.items, self.lock, self.thread = {}, threading.RLock(), None

    # ---- what the loader tells
    def start(self, worker_id, files, **item):
        """files: [(uri, bytes)] in load order."""
        now = time.time()
        with self.lock:
            self.items[worker_id] = {"pid": os.getpid(), "worker_id": worker_id, "rows": 0, "start_time": now, "uri": files[0][0] if files else "", "moved": now,
                                     "files": [u for u, _ in files], "bytes": sum(int(b or 0) for _, b in files), "read": None, "read_end": False, **item,
                                     "_sizes": [int(b or 0) for _, b in files], "_last": False, "_gone": 0}
            self._flush()
            if self.thread is None or not self.thread.is_alive():
                self.thread = threading.Thread(target=self._watch, name="heartbeat", daemon=True)
                self.thread.start()

    def end(self, worker_id=None):
        with self.lock:
            if worker_id is None:
                self.items.clear()
            else:
                self.items.pop(worker_id, None)
            self._flush()

    def progress(self, worker_id):
        return Progress(self, worker_id)

    def loading(self, worker_id, mode="one", staging="", why=""):
        """The load itself begins (what the worker read before was only the header of the file). mode: one = the file in one piece, chunks = batches of ONE
        transaction, delta = the file is read first, then committed in batches, insert = every batch is committed while the file is read.
        staging: cluster | temp | none (a direct COPY), why = the text of the log line."""
        self._set(worker_id, mode=mode, staging=staging, staging_why=why.replace("staging: ", "", 1), read=None, read_end=False, _last=False, _gone=0, moved=time.time())

    def step(self, worker_id):
        self._set(worker_id, moved=time.time())

    def batch(self, worker_id, done, total=None, rows=None, skipped=0):
        """`done` batches are loaded. Without `total` (the file is still being read) the number of batches is estimated from the share that is read."""
        try:
            with self.lock:
                it = self.items.get(worker_id)
                if it is None:
                    return
                exact = total is not None
                if not exact:
                    seen = stream_bytes()
                    self._look({worker_id: it}, seen)
                    over = it["read_end"] or (it["_last"] and not any(u in seen for u in it["files"]))      # nothing is streamed any more: this was the last batch
                    share = 1.0 if over else (it["read"] or 0) / it["bytes"] if it["bytes"] else 0
                    total = max(done, math.ceil(done / min(1.0, share) - 0.05)) if share > 0 else None
                it.update(done=done, total=total, exact=exact, skipped=skipped, moved=time.time())
                if rows is not None:
                    it["rows"] = int(rows)
                self._flush()
        except Exception as e:  # noqa: BLE001 - only a display
            self.logger.debug(f"heartbeat: {e}")

    # ---- inside
    def _set(self, worker_id, **kw):
        with self.lock:
            if worker_id in self.items:
                self.items[worker_id].update(kw)

    @staticmethod
    def _look(items, seen):
        now = time.time()
        for it in items.values():
            i = next((i for i, u in enumerate(it["files"]) if u in seen), None)
            if i is not None:
                size = it["_sizes"][i]
                n = sum(it["_sizes"][:i]) + (min(size, seen[it["files"][i]]) if size else seen[it["files"][i]])
                if n != it["read"]:
                    it["moved"] = now
                it.update(read=n, read_end=False, _last=i == len(it["files"]) - 1, _gone=0)
            elif it["_last"] and not it["read_end"]:            # the last file is not streamed any more: twice in a row, so it is really read
                it["_gone"] += 1
                if it["_gone"] >= 2:
                    it.update(read=it["bytes"] or it["read"], read_end=True, moved=now)

    def _watch(self):
        while True:
            time.sleep(EVERY)
            try:
                with self.lock:
                    if not self.items:
                        self.thread = None
                        return
                seen = stream_bytes()
                with self.lock:
                    self._look(self.items, seen)
                    if self.items:
                        self._flush()
            except Exception as e:  # noqa: BLE001
                self.logger.debug(f"heartbeat: {e}")

    def _flush(self):
        """Writes the entries of this process, and keeps those of another load that runs at the same time."""
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            now, me = time.time(), os.getpid()
            try:
                other = [w for w in json.loads(self.path.read_text(encoding="utf-8")) if isinstance(w, dict) and w.get("pid") != me and pid_alive(int(w.get("pid") or 0))]
            except (OSError, ValueError, TypeError):
                other = []
            mine = [{**{k: v for k, v in it.items() if k[0] != "_"}, "seconds": max(1, int(now - it["start_time"])), "idle": int(now - it["moved"]), "stall": int(STALL_WARN_MIN * 60)}
                    for it in list(self.items.values())]
            atomic_write_json(self.path, other + mine)
        except Exception as e:  # noqa: BLE001
            self.logger.debug(f"Could not write active worker state: {e}")


class Progress:
    """What run_delta_load / run_insert_only_load get to report one worker. Without a heartbeat (hb=None) it does nothing."""

    def __init__(self, hb=None, worker_id=None):
        self.hb, self.worker_id = hb, worker_id

    def step(self):
        if self.hb:
            self.hb.step(self.worker_id)

    def batch(self, done, total=None, rows=None, skipped=0):
        if self.hb:
            self.hb.batch(self.worker_id, done, total, rows, skipped)
