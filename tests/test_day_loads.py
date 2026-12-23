"""8.20: Day 1 / Day 2 load rules - insert-only table (brokeraccountdetail), keyless snapshots, one worker per table, and their promote."""
import csv
import gzip
import threading
import time

import pytest

import engine.pipeline.sweep_layers as sl
import engine.pipeline.sweep_promote as sp
from chain_support import LAYERS, psql
from engine.checks.sweep_validate import ledger_check
from track_oracle import oracle_06_load_data as o6
from track_oracle import oracle_06_order as order
from track_oracle import oracle_06_plain as plain

BAD = "app.brokeraccountdetail"
COLS = "id int NOT NULL, part int NOT NULL, v text NOT NULL"


# ---------------------------------------------------------------- pure
def test_files_of_a_table_load_in_filename_order_with_numbers_as_numbers():
    names = ["T_part10.csv.gz", "T_part2.csv.gz", "T_part1.csv.gz", "2.csv", "a.csv"]
    assert [j["filename"] for j in sorted(({"filename": n} for n in names), key=order.filename_key)] == \
        ["2.csv", "a.csv", "T_part1.csv.gz", "T_part2.csv.gz", "T_part10.csv.gz"]


def test_one_worker_per_table_and_a_free_worker_takes_another_table():
    busy, seen, clash, lock = set(), [], [], threading.Lock()

    def load(job, wid):
        with lock:
            if job["t"] in busy:
                clash.append(job)
            busy.add(job["t"])
            seen.append((job["t"], job["n"]))
        time.sleep(0.02)
        with lock:
            busy.discard(job["t"])
        return o6.LoadOutcome("SUCCESS", 1, 0.0, "")
    units = [{"mode": "files", "error": "", "jobs": [{"t": t, "n": i} for i in range(4)]} for t in "abc"]
    out = list(o6.run_units(units, 4, load, None))
    assert len(out) == 12 and not clash
    assert all([n for t, n in seen if t == x] == [0, 1, 2, 3] for x in "abc")
    assert {t for t, _ in seen[:3]} == {"a", "b", "c"}                    # the tables start side by side


def test_parallel_units_do_run_side_by_side():
    gate = threading.Barrier(3, timeout=10)

    def load(job, wid):
        gate.wait()                                                        # passes only when three files are loading at once
        return o6.LoadOutcome("SUCCESS", 1, 0.0, "")
    assert len(list(o6.run_units([{"mode": "parallel", "error": "", "jobs": [1, 2, 3]}], 3, load, None))) == 3


@pytest.mark.parametrize("cons,expected", [("APP,T,PK_T,P", "keyed"), ("APP,T,UQ_T,U", "keyed"), ("APP,T,NN,NOT_NULL", "keyless"), ("APP,OTHER,PK,P", "keyless")])
def test_oracle_key_state(tmp_path, monkeypatch, cons, expected):
    (tmp_path / "t.csv").write_text("owner,table_name\nAPP,T\n")
    (tmp_path / "c.csv").write_text(f"owner,table_name,constraint_name,ctype\n{cons}\n")
    monkeypatch.setattr(order, "META_TABLES_CSV", tmp_path / "t.csv")
    monkeypatch.setattr(order, "META_CONSTRAINTS_CSV", tmp_path / "c.csv")
    assert order.oracle_key_state("app", "t") == expected
    assert order.oracle_key_state("app", "never_extracted") == "unknown"
    monkeypatch.setattr(order, "META_CONSTRAINTS_CSV", tmp_path / "missing.csv")
    assert order.oracle_key_state("app", "t") == "unknown"


# ---------------------------------------------------------------- against PostgreSQL
@pytest.fixture()
def env(chain_env, monkeypatch, tmp_path):
    """The four layers + `load(files, keyless=(), **options)` = one Step 06 run into bronze over a file map of {table: {file name: text}}."""
    out = tmp_path / "outputs"
    out.mkdir(exist_ok=True)
    (tmp_path / "data").mkdir()
    monkeypatch.setattr(o6, "ORACLE_OUTPUTS_DIR", out)
    monkeypatch.setenv("SWEEP_FILE_RETRIES", "0")
    monkeypatch.setenv("SWEEP_DELTA_BATCH_ROWS", "4")
    from engine.pipeline.sweep_s3meta import head_object

    def load(files, keyless=(), ok=True, workers=3, **kw):
        rows = []
        for table, parts in files.items():
            for name, text in parts.items():
                p = tmp_path / "data" / name
                if text is not None:
                    p.write_bytes(text if isinstance(text, bytes) else gzip.compress(text.encode()))
                m = head_object(str(p))
                rows.append({"load_order_rank": 1, "owner": "APP", "table_name": table.upper(), "target_schema": "app", "target_table": table, "file_format": "gzip",
                             "size_bytes": p.stat().st_size, "size_mb": 0.01, "uri": str(p), "filename": name, "s3_last_modified": m["last_modified"],
                             "s3_etag": m["etag"], "s3_size": m["size"]})
        with open(out / "oracle_02_s3_file_map.csv", "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
        monkeypatch.setattr(o6, "oracle_key_state", lambda s, t: "keyless" if t.lower() in keyless else "keyed")
        with sl.use_layer("bronze"):
            assert o6.run_stream_load(workers=workers, **kw) is ok
    chain_env.load = load
    chain_env.b = lambda sql: psql(chain_env.dbs["bronze"], sql)
    chain_env.tables = lambda *rows: [chain_env.manifest(l, [{"schema": "app", **r} for r in rows]) for l in LAYERS]
    return chain_env


def _csv(ids, tag="v", head="id,part,v"):
    return head + "\n" + "".join(f"{i},{i % 3},{tag}{i}\n" for i in ids)


def _key(env, layers=LAYERS):
    for l in layers:
        psql(env.dbs[l], f"ALTER TABLE {BAD} ADD PRIMARY KEY (id, part)")


def _detail(env):
    env.everywhere(f"CREATE SCHEMA app; CREATE TABLE {BAD} ({COLS}) PARTITION BY LIST (part);" +
                   "".join(f"CREATE TABLE {BAD}_p{i} PARTITION OF {BAD} FOR VALUES IN ({i});" for i in range(3)))
    env.tables({"table": "brokeraccountdetail", "kind": "partitioned"})


def _promote_all(env, code=0, **kw):
    for a, b in zip(LAYERS, LAYERS[1:]):
        res, rc = env.promote(a, b, **kw)
        assert rc == code, res
    return res


def _ledger(env, layer):
    with sl.use_layer(layer):
        return {r["target_table"]: r["ledger_status"] for r in ledger_check()}


@pytest.mark.integration
@pytest.mark.parametrize("transport", ["program", "stream"])
def test_brokeraccountdetail_day1_then_day2_through_all_layers(env, transport):
    _detail(env)
    env.load({"brokeraccountdetail": {"d1_part1.csv.gz": _csv(range(0, 10)), "d1_part2.csv.gz": _csv(range(10, 25))}}, fast_bulk=True)
    _key(env)                                                                   # the keys come after the Day 1 load, before promote
    _promote_all(env, transport=transport)
    assert {psql(env.dbs[l], f"SELECT count(*), sum(id) FROM {BAD}") for l in LAYERS} == {"25|300"}

    # Day 2: 10 rows, 3 of them clash (one with the table, one inside a chunk, one with an earlier chunk of the same file), one bad value, one NULL
    day2 = "id,part,v\n" + "100,1,n\n3,0,CLASH\n101,2,n\n101,2,twin\n" + "102,0,n\n100,1,late\nx1,1,bad\n103,1,n\n" + "104,2,\n105,0,n\n"
    env.load({"brokeraccountdetail": {"d2_part1.csv.gz": day2, "d2_part2.csv.gz": _csv(range(200, 209))}})
    assert env.b(f"SELECT count(*) FROM {BAD}") == str(25 + 5 + 9)
    assert env.b(f"SELECT v FROM {BAD} WHERE id = 3") == "v3"                     # never an update
    assert env.b(f"SELECT v FROM {BAD} WHERE id = 101") == "n"
    assert env.b("SELECT string_agg(row_no || ':' || reason, ',' ORDER BY row_no) FROM sweep_ctl.load_rejects") == \
        "2:DUPLICATE_KEY,4:DUPLICATE_KEY,6:DUPLICATE_KEY,7:BAD_VALUE,9:NOT_NULL"
    assert env.b("SELECT count(*) FROM sweep_ctl.delta_registry WHERE NOT full_copy") == "6"      # 3 + 3 committed chunks
    _promote_all(env, transport=transport)
    assert {psql(env.dbs[l], f"SELECT count(*), sum(id) FROM {BAD}") for l in LAYERS} == {env.b(f"SELECT count(*), sum(id) FROM {BAD}")}
    assert psql(env.dbs["gold"], "SELECT count(*) FROM sweep_ctl.load_rejects") == "0"
    for l in LAYERS:
        assert _ledger(env, l) == {"brokeraccountdetail": "LEDGER_MATCH"}, l
    assert all(r["status"] == "UP_TO_DATE" for r in env.promote("bronze", "silver")[0])
    assert env.b("SELECT count(*) FROM pg_class WHERE relnamespace = to_regnamespace('sweep_stage') AND relkind = 'r'") == "0"


@pytest.mark.integration
def test_day1_and_day2_promoted_together_do_not_insert_a_row_twice(env):
    _detail(env)
    env.load({"brokeraccountdetail": {"d1.csv.gz": _csv(range(10))}}, fast_bulk=True)
    _key(env)
    env.load({"brokeraccountdetail": {"d2.csv.gz": _csv(range(10, 19))}})
    _promote_all(env)
    for l in LAYERS:
        assert psql(env.dbs[l], f"SELECT count(*) FROM {BAD}") == "19"
        assert psql(env.dbs[l], "SELECT count(*) FROM sweep_ctl.load_rejects") == "0"


@pytest.mark.integration
def test_keyed_empty_table_loads_and_promotes_as_deltas_without_a_baseline(env):
    _detail(env)
    _key(env)
    env.load({"brokeraccountdetail": {"a.csv.gz": _csv(range(10))}}, staging="cluster")
    _promote_all(env, staging="cluster")
    assert psql(env.dbs["gold"], f"SELECT count(*) FROM {BAD}") == "10"
    assert _ledger(env, "gold") == {"brokeraccountdetail": "LEDGER_MATCH"}


@pytest.mark.integration
def test_broken_stream_keeps_whole_chunks_only_and_skip_batches_resumes(env, monkeypatch):
    _detail(env)
    _key(env)
    import random
    rnd = random.Random(1)
    n = 6000
    text = "id,part,v\n" + "".join(f"{i},{i % 3},{rnd.random()}\n" for i in range(n))
    whole = gzip.compress(text.encode())
    monkeypatch.setenv("SWEEP_DELTA_BATCH_ROWS", "1000")
    env.load({"brokeraccountdetail": {"a.csv.gz": whole[:len(whole) * 6 // 10]}}, ok=False)
    have = int(env.b(f"SELECT count(*) FROM {BAD}"))
    assert 0 < have < n and have % 1000 == 0                                      # never the half chunk at the break
    done = have // 1000
    assert f"--skip-batches {done} " in env.b("SELECT message FROM sweep_ctl.load_history WHERE status = 'FAILED'")      # the resume command
    assert env.b("SELECT count(*) FROM sweep_ctl.oracle_load_log") == "0"
    env.load({"brokeraccountdetail": {"a.csv.gz": whole}}, skip_batches=done)
    assert env.b(f"SELECT count(*), count(DISTINCT id) FROM {BAD}") == f"{n}|{n}"
    assert env.b("SELECT count(*) FROM sweep_ctl.load_rejects") == "0"
    _promote_all(env)
    assert psql(env.dbs["gold"], f"SELECT count(*) FROM {BAD}") == str(n)
    assert _ledger(env, "bronze") == {"brokeraccountdetail": "LEDGER_MATCH"}


@pytest.mark.integration
def test_lost_connection_is_retried_after_the_last_committed_chunk(env, monkeypatch):
    _detail(env)
    _key(env)
    monkeypatch.setenv("SWEEP_FILE_RETRIES", "1")
    monkeypatch.setenv("SWEEP_FILE_RETRY_PAUSE", "0")
    real, calls = plain.feed_chunks, []

    def flaky(argv, batch, skip, *a):
        calls.append(skip)
        for i, piece in enumerate(real(argv, batch, skip, *a)):
            if len(calls) == 1 and isinstance(piece, str) and piece.startswith("BEGIN") and i > 6:
                time.sleep(1.5)                                                   # the chunks before this one reach the server first
                raise RuntimeError("source stream failed (exit 1): connection reset")
            yield piece
    monkeypatch.setattr(plain, "feed_chunks", flaky)
    env.load({"brokeraccountdetail": {"a.csv.gz": _csv(range(18))}})
    assert calls[0] == 0 and calls[1] > 0
    assert env.b(f"SELECT count(*), count(DISTINCT id) FROM {BAD}") == "18|18"
    assert env.b("SELECT count(*) FROM sweep_ctl.load_rejects") == "0"
    assert env.b("SELECT loaded_rows FROM sweep_ctl.oracle_load_log") == "18"


@pytest.mark.integration
def test_reject_limit_counts_the_whole_file_and_stop_after_batches(env):
    _detail(env)
    _key(env)
    bad = "id,part,v\n" + "".join(f"{i},1,v\n" if i % 4 else f"x{i},1,v\n" for i in range(16))      # one bad row per chunk of 4
    env.load({"brokeraccountdetail": {"a.csv.gz": bad}}, ok=False, max_rejects=3)
    assert env.b(f"SELECT count(*) FROM {BAD}") == "6"                              # the third chunk reached the limit
    env.b(f"TRUNCATE {BAD}")
    env.load({"brokeraccountdetail": {"b.csv.gz": _csv(range(10))}}, stop_after_batches=1)
    assert env.b(f"SELECT count(*) FROM {BAD}") == "4"
    env.load({"brokeraccountdetail": {"b.csv.gz": None}}, skip_batches=1, reload=True)
    assert env.b(f"SELECT count(*), count(DISTINCT id) FROM {BAD}") == "10|10"


@pytest.mark.integration
def test_day2_without_the_key_is_refused(env):
    _detail(env)
    env.load({"brokeraccountdetail": {"a.csv.gz": _csv(range(4))}}, ok=False)
    assert env.b(f"SELECT count(*) FROM {BAD}") == "0"


@pytest.mark.integration
def test_interrupted_full_copy_resumes_and_a_changed_source_is_refused(env, monkeypatch):
    _detail(env)
    env.load({"brokeraccountdetail": {"d1.csv.gz": _csv(range(30))}}, fast_bulk=True)
    real, n = sp.run_apply_script, []

    def dies(*a, **k):
        n.append(1)
        if len(n) == 2:
            raise RuntimeError("connection lost")
        return real(*a, **k)
    monkeypatch.setattr(sp, "run_apply_script", dies)
    assert env.promote("bronze", "silver")[1] == 1
    assert psql(env.dbs["silver"], f"SELECT count(*) FROM {BAD}") == "10"            # the first piece is committed
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.delta_registry") == "0"      # but the delta does not count as applied
    assert env.promote("bronze", "silver")[1] == 0
    assert psql(env.dbs["silver"], f"SELECT count(*), count(DISTINCT id) FROM {BAD}") == "30|30"
    n.clear()
    assert env.promote("silver", "gold_backup")[1] == 1
    psql(env.dbs["silver"], f"CREATE TABLE app.x AS TABLE {BAD}; TRUNCATE {BAD}; INSERT INTO {BAD} TABLE app.x")      # rewritten in between
    res, rc = env.promote("silver", "gold_backup")
    assert rc == 1 and "cannot be resumed" in res[0]["message"]
    psql(env.dbs["gold_backup"], f"TRUNCATE {BAD}")
    assert env.promote("silver", "gold_backup")[1] == 0
    assert psql(env.dbs["gold_backup"], f"SELECT count(*) FROM {BAD}") == "30"
    assert _ledger(env, "gold_backup") == {"brokeraccountdetail": "LEDGER_MATCH"}
    res, rc = env.promote("bronze", "silver", full=True, force_full_without_delta=True)
    assert rc == 1 and "insert them twice" in res[0]["message"]


SNAP = {"table": "snap", "promote_mode": "insert_only"}


@pytest.mark.integration
def test_keyless_snapshot_replaces_the_table_in_every_layer(env):
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.snap (id int, v text);")
    env.tables(SNAP)
    env.load({"snap": {"s_part1.csv.gz": "id,v\n1,a\n1,a\n", "s_part2.csv.gz": "id,v\n2,b\n"}}, keyless=("snap",), fast_bulk=True)
    _promote_all(env)
    assert psql(env.dbs["gold"], "SELECT string_agg(id || v, ',' ORDER BY id) FROM app.snap") == "1a,1a,2b"
    # Day 2: 2 changed, 1 gone, 3 new, one bad row -> rejected, the rest loads; only part 2 is new, but the replaced table needs both files
    env.load({"snap": {"s_part1.csv.gz": None, "s_part2.csv.gz": "id,v\n2,B\n3,c\nx,y\n"}}, keyless=("snap",))
    assert env.b("SELECT string_agg(id || v, ',' ORDER BY id) FROM app.snap") == "1a,1a,2B,3c"
    assert env.b("SELECT row_no || reason FROM sweep_ctl.load_rejects") == "3BAD_VALUE"
    _promote_all(env)
    for l in LAYERS:
        assert psql(env.dbs[l], "SELECT string_agg(id || v, ',' ORDER BY id) FROM app.snap") == "1a,1a,2B,3c", l
        assert _ledger(env, l) == {"snap": "LEDGER_MATCH"}, l
    env.load({"snap": {"s_part1.csv.gz": None, "s_part2.csv.gz": None}}, keyless=("snap",))         # nothing new: nothing replaced
    assert env.b("SELECT count(*) FROM sweep_ctl.delta_registry") == "3"


@pytest.mark.integration
@pytest.mark.parametrize("second", ["id,v\n", "id,w\n9,z\n", b"not gzip at all"])
def test_a_failed_snapshot_keeps_the_old_rows(env, second):
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.snap (id int, v text);")
    env.load({"snap": {"a.csv.gz": "id,v\n1,a\n"}}, keyless=("snap",), fast_bulk=True)
    first = "id,v\n" if second == "id,v\n" else "id,v\n7,q\n"                     # both files empty, or a good file followed by a bad one
    env.load({"snap": {"b.csv.gz": first, "c.csv.gz": second}}, keyless=("snap",), ok=False)
    assert env.b("SELECT string_agg(id || v, ',') FROM app.snap") == "1a"
    assert env.b("SELECT count(*) FROM sweep_ctl.oracle_load_log") == "1"


@pytest.mark.integration
def test_a_key_that_is_only_missing_in_postgresql_never_leads_to_a_truncate(env):
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.keyed (id int, v text);")
    env.load({"keyed": {"a.csv.gz": "id,v\n1,a\n"}}, fast_bulk=True)
    env.load({"keyed": {"b.csv.gz": "id,v\n2,b\n"}}, ok=False)
    assert env.b("SELECT string_agg(id || v, ',') FROM app.keyed") == "1a"


@pytest.mark.integration
def test_day1_staged_file_with_an_audit_column_is_all_or_nothing_and_a_full_copy(env):
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.t (id int NOT NULL, modifieddate timestamp NOT NULL DEFAULT now());")
    env.load({"t": {"ok1.csv.gz": "id,modifieddate\n1,\n2,2020-01-01\n", "ok2.csv.gz": "id,modifieddate\n3,\n"}}, fast_bulk=True, chunk_min_mb=0, chunk_rows=1)
    env.load({"t": {"zbad.csv.gz": "id,modifieddate\n4,\nx,\n"}}, fast_bulk=True, ok=False)
    assert env.b("SELECT count(*), count(modifieddate) FROM app.t") == "3|3"
    assert env.b("SELECT bool_and(full_copy), count(*) FROM sweep_ctl.delta_registry") == "t|2"
    assert env.b("SELECT reason || file_status FROM sweep_ctl.load_rejects") == "BAD_VALUEFILE_FAILED"
