"""8.64: the loaders report the file, the batches and the share that is read of every busy worker (engine/pipeline/sweep_heartbeat.py)."""
import gzip
import json
import logging
import os
import random
import subprocess
import sys
import time

import pytest

import engine.core.sweep_common as c
import engine.monitor.sweep_metrics as sm
from engine.pipeline import sweep_heartbeat as hb
from engine.pipeline.sweep_loadpipe import csv_chunks
from track_oracle import oracle_06_load_data as o6
from track_oracle import oracle_06_pipeline as pl

LOG = logging.getLogger("test_load_progress")


@pytest.fixture
def beat(tmp_path):
    b = hb.Heartbeat(tmp_path / "active_workers.json", LOG)
    b.saved = lambda: json.loads((tmp_path / "active_workers.json").read_text())
    return b


@pytest.mark.skipif(not os.path.exists("/proc/self/io"), reason="needs /proc")
def test_the_number_of_batches_is_estimated_from_the_share_that_is_read(tmp_path, beat):
    f = tmp_path / "a b's file.csv.gz"                                                # the name needs no quoting
    rnd = random.Random(1)
    with gzip.open(f, "wt", compresslevel=1) as fh:
        fh.write("id,v\n" + "".join(f"{i},{rnd.getrandbits(60)}\n" for i in range(400_000)))
    beat.start(1, [(str(f), f.stat().st_size)], filename=f.name, table="s.t", mb=1)
    beat.loading(1, "insert")
    p = subprocess.Popen(["bash", str(c.STREAM_SCRIPT), str(f), "us-east-2"], stdout=subprocess.PIPE)
    seen, n = [], 0
    for kind, _ in csv_chunks(p.stdout, 100_000):
        if kind == "end":
            n += 1
            if n == 4:
                p.wait()                                                                 # the stream is over: the real number is known
            beat.batch(1, n, rows=n * 100_000)
            seen.append(beat.saved()[0]["total"])
    p.wait()
    assert n == 4 and seen[1:] == [4, 4, 4] and seen[0] in (3, 4, 5)
    assert beat.saved()[0]["rows"] == 400_000 and beat.saved()[0]["mode"] == "insert" and not beat.saved()[0]["exact"]
    beat.end(1)
    assert beat.saved() == []


def test_read_share_over_several_files_and_the_end_of_reading(beat, monkeypatch):
    beat.start(3, [("a", 100), ("b", 300)], filename="2 files", table="s.t")
    it = beat.items[3]
    look = lambda seen: (beat._look(beat.items, seen), it["read"], it["read_end"])[1:]      # noqa: E731
    assert look({"a": 50}) == (50, False) and look({"b": 150}) == (250, False)
    assert look({}) == (250, False) and look({}) == (400, True)                              # gone twice in a row: read to the end
    beat.loading(3)
    assert (it["read"], it["read_end"]) == (None, False)                                     # a new attempt starts again
    beat.end()


def test_entries_of_other_loads_stay_and_those_of_dead_ones_go(beat):
    other = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        beat.path.write_text(json.dumps([{"pid": other.pid, "worker_id": 9}, {"pid": 2 ** 22 + 1, "worker_id": 8}]))
        beat.start(1, [("x", 5)], filename="x", table="s.t")
        assert [w["worker_id"] for w in beat.saved()] == [9, 1]
        beat.end(1)
        assert [w["worker_id"] for w in beat.saved()] == [9]
    finally:
        other.kill()
        other.wait()


def test_a_problem_of_the_heartbeat_never_reaches_the_load(tmp_path):
    (tmp_path / "file").write_text("x")
    b = hb.Heartbeat(tmp_path / "file" / "active_workers.json", LOG)                          # the folder cannot be created
    b.start(1, [("x", 5)], filename="x", table="s.t")
    b.batch(1, 1)
    b.batch(77, 1)                                                                              # unknown worker
    b.end(1)
    hb.Progress().batch(1, 2, 3)
    assert hb.stream_bytes("/nowhere") == {}


def test_what_the_web_ui_gets_for_each_worker(tmp_path, monkeypatch):
    now, me = time.time(), os.getpid()
    w = {"pid": me, "filename": "f.gz", "uri": "s3://b/f.gz", "files": ["s3://b/f.gz"], "table": "s.t", "mb": 2.0, "start_time": now - 60, "bytes": 200, "stall": 1200}
    (tmp_path / "active_workers.json").write_text(json.dumps([
        {**w, "worker_id": 10, "done": 3, "total": 12, "rows": 9, "read": 60, "idle": 1300, "mode": "insert", "staging": "cluster", "staging_why": "cluster (forced)"}, {**w, "worker_id": 2, "read": 50, "idle": 60},
        {**w, "worker_id": 4, "pid": 2 ** 22 + 1}, {k: v for k, v in w.items() if k not in ("files", "bytes", "stall")}]))      # a dead load; an entry of a version before 8.64
    monkeypatch.setattr(sm, "ORACLE_LOGS_DIR", tmp_path)
    monkeypatch.setattr(sm, "VSAM_LOGS_DIR", tmp_path / "none")
    old, two, ten = sm.loading_workers()
    assert (ten["worker"], ten["pct"], ten["read"], ten["idle"], ten["mode"]) == (10, 25, 30, 1300, "insert")
    assert (two["worker"], two["pct"], two["done"], two["idle"], two["mode"]) == (2, 25, None, 0, "one") and 60 <= two["seconds"] <= 65
    assert (ten["staging"], ten["staging_why"], two["staging"]) == ("cluster", "cluster (forced)", "")
    assert old["pct"] is None and old["files"] == ["s3://b/f.gz"]


@pytest.mark.integration
def test_the_loaders_report_their_batches(pg_db, gz_file, monkeypatch, tmp_path):
    o6.META_CACHE.clear()
    pl.ensure_reject_table()
    c.run_psql("CREATE SCHEMA IF NOT EXISTS sweep_stage; CREATE SCHEMA hb; CREATE TABLE hb.t (id int primary key, v text); CREATE TABLE hb.brokeraccountdetail (id int primary key, v text)")
    calls, stagings = [], []

    class Spy(hb.Heartbeat):
        def loading(self, w, mode="one", staging="", why=""):
            calls.append(mode)
            stagings.append((staging, why))
            super().loading(w, mode, staging, why)

        def batch(self, w, done, total=None, rows=None, skipped=0):
            calls.append((done, total, rows, skipped))
            super().batch(w, done, total, rows, skipped)
    spy = Spy(tmp_path / "logs" / "active_workers.json", LOG)
    monkeypatch.setattr(o6, "HEARTBEAT", spy)
    f = gz_file("a.csv.gz", "id,v\n" + "".join(f"{i},v{i}\n" for i in range(1, 13)))

    def load(table, **kw):
        calls.clear()
        c.run_psql("DELETE FROM sweep_ctl.oracle_load_log; DELETE FROM sweep_ctl.load_history")
        r = o6.load_single_file({"uri": str(f), "target_schema": "hb", "target_table": table, "size_bytes": f.stat().st_size, "filename": f.name}, worker_id=1, **kw)
        assert r.status == "SUCCESS", r.error
        assert spy.items == {} and json.loads(spy.path.read_text()) == []
        return list(calls)
    assert load("t") == ["one"] and stagings[-1] == ("temp", "staging: temp")
    assert load("t", staging="cluster") == ["one"] and stagings[-1][0] == "cluster"
    c.run_psql("CREATE TABLE hb.bare (id int, v text)")
    assert load("bare", fast_bulk=True) == ["one"] and stagings[-1][0] == "none"
    assert load("t", chunk_rows=5, chunk_min_mb=0, delta_rows=0) == ["chunks", (1, None, 5, 0), (2, None, 10, 0), (3, None, 12, 0)]
    assert load("t", chunk_rows=5, chunk_min_mb=0, delta_rows=4) == ["delta", (0, 3, 0, 0), (1, 3, 4, 0), (2, 3, 8, 0), (3, 3, 12, 0)]
    assert load("t", chunk_rows=5, chunk_min_mb=0, delta_rows=4, skip_batches=1)[1:] == [(1, 3, 0, 1), (2, 3, 4, 1), (3, 3, 8, 1)]
    monkeypatch.setenv("SWEEP_INSERT_ONLY_TABLES", "brokeraccountdetail")
    assert load("brokeraccountdetail", delta_rows=5) == ["insert", (1, None, 5, 0), (2, None, 10, 0), (3, None, 12, 0)]
