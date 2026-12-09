"""8.00 delta batches x promote: every committed batch registers its own delta, the ledger still balances (needs PostgreSQL)."""
import pytest

import engine.core.sweep_common as c
from track_oracle import oracle_06_delta as d
from track_oracle import oracle_06_load_data as o6
from track_oracle import oracle_06_pipeline as pl
from engine.checks.sweep_validate import ledger_check
from test_delta_load import _break_batch, _job

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _fresh(pg_db):
    o6.META_CACHE.clear()
    o6.PK_CACHE.clear()
    o6.FULL_LOAD = False
    pl.ensure_reject_table()
    c.run_psql("CREATE SCHEMA IF NOT EXISTS sweep_stage")
    yield


def _t(table, seed=()):
    c.run_psql(f'CREATE SCHEMA IF NOT EXISTS dc; DROP TABLE IF EXISTS dc.{table} CASCADE; CREATE TABLE dc.{table} (id int primary key, v text);')
    if seed:
        c.run_psql("INSERT INTO dc." + table + " VALUES " + ", ".join(f"({i}, 'old{i}')" for i in seed))


def _q(sql):
    return c.run_psql(sql, tuples_only=True)


def _load(gz_file, name, text, table, **kw):
    o6.META_CACHE.clear()
    kw = {"chunk_rows": 3, "chunk_min_mb": 0, "delta_rows": 4, **kw}
    return o6.load_single_file(_job(gz_file(name, text), "dc", table), worker_id=1, **kw)


def _registry(table):
    return _q(f"SELECT string_agg(seq || ':' || rows_inserted || ':' || rows_updated || ':' || full_copy, ',' ORDER BY seq) "
              f"FROM sweep_ctl.delta_registry WHERE target_table = '{table}'")


def _ledger():
    return ledger_check()


def test_every_batch_registers_its_own_delta_with_its_own_sequence_number(gz_file):
    _t("t", seed=(1, 2, 3))
    body = "id,v\n" + "".join(f"{i},new{i}\n" for i in range(1, 13))                   # 12 rows, 3 batches of 4; ids 1-3 are updates
    o = _load(gz_file, "a.csv.gz", body, "t")
    assert o.status == "SUCCESS", o.error
    assert _registry("t").count(",") == 2 and _registry("t").endswith(":false")
    seqs = [int(x) for x in _q("SELECT string_agg(seq::text, ',' ORDER BY seq) FROM sweep_ctl.delta_registry WHERE target_table = 't'").split(",")]
    assert seqs == sorted(set(seqs)) and len(seqs) == 3                                 # strictly increasing, one per batch
    # the delta holds every applied row exactly once, ordered for promote by _row_no
    assert _q("SELECT count(*) FROM sweep_delta.dc__t") == "12"
    assert _q("SELECT count(*) FILTER (WHERE _op = 'U') FROM sweep_delta.dc__t") == "3"
    # promote reads one sequence number at a time ORDER BY _row_no, so _row_no only has to be unique inside a batch
    assert _q("SELECT count(DISTINCT (_seq, _row_no)) FROM sweep_delta.dc__t") == "12"
    assert _q("SELECT count(DISTINCT _seq) FROM sweep_delta.dc__t") == "3"


def test_the_ledger_matches_after_a_delta_load(gz_file):
    _t("l", seed=(1, 2))
    o = _load(gz_file, "a.csv.gz", "id,v\n" + "".join(f"{i},n{i}\n" for i in range(1, 10)), "l")
    assert o.status == "SUCCESS", o.error
    assert _q("SELECT count(*) FROM sweep_ctl.load_history WHERE target_table = 'l'") == "1"            # ONE ledger row per file, not per batch
    rows = [r for r in _ledger() if r["target_table"] == "l"]
    assert rows and all(r["ledger_status"] == "LEDGER_MATCH" for r in rows), rows


def test_the_first_batch_into_an_empty_table_is_registered_as_a_full_copy(gz_file):
    _t("e")
    o = _load(gz_file, "a.csv.gz", "id,v\n" + "".join(f"{i},v{i}\n" for i in range(1, 10)), "e")
    assert o.status == "SUCCESS", o.error
    first = _q("SELECT full_copy FROM sweep_ctl.delta_registry WHERE target_table = 'e' ORDER BY seq LIMIT 1")
    assert first == "t"
    assert _q("SELECT count(*) FROM sweep_ctl.delta_registry WHERE target_table = 'e'") == "3"


def test_a_failed_batch_leaves_the_earlier_deltas_registered_and_a_rerun_adds_the_rest(gz_file, monkeypatch):
    _t("f", seed=(1,))
    body = "id,v\n" + "".join(f"{i},n{i}\n" for i in range(1, 13))
    real = d.batch_sql
    _break_batch(monkeypatch, 2)
    o = _load(gz_file, "a.csv.gz", body, "f")
    assert o.status == "FAILED" and "already committed" in o.error
    assert _q("SELECT count(*) FROM sweep_ctl.delta_registry WHERE target_table = 'f'") == "1"     # batch 1 only; nothing committed is missing
    assert _q("SELECT count(*) FROM sweep_ctl.load_history WHERE target_table = 'f' AND status = 'SUCCESS'") == "0"  # no success row
    monkeypatch.setattr(d, "batch_sql", real)
    o = _load(gz_file, "a.csv.gz", body, "f")
    assert o.status == "SUCCESS", o.error
    assert _q("SELECT count(*) FROM dc.f") == "12"
    # every row ends up in some delta: the union of the registered deltas covers the table
    assert _q("SELECT count(DISTINCT id) FROM sweep_delta.dc__f") == "12"


def test_plain_insert_batches_capture_their_inserts(gz_file):
    _t("p", seed=(2,))
    body = "id,v\n" + "".join(f"{i},n{i}\n" for i in range(1, 11))
    o = _load(gz_file, "a.csv.gz", body, "p", plain_insert=True)
    assert o.status == "SUCCESS", o.error
    assert _q("SELECT count(DISTINCT id) FROM sweep_delta.dc__p") == "10"
    assert _q("SELECT count(*) FILTER (WHERE _op = 'I') FROM sweep_delta.dc__p") == "9"           # id 2 existed: an update
    assert _q("SELECT count(*) FILTER (WHERE _op = 'U') FROM sweep_delta.dc__p") == "1"


def test_a_partial_load_registers_a_separate_delta_per_run(gz_file):
    _t("s", seed=(100,))
    body = "id,v\n" + "".join(f"{i},n{i}\n" for i in range(1, 13))
    a = _load(gz_file, "a.csv.gz", body, "s", stop_after_batches=1)
    assert a.status == "SUCCESS" and a.skipped == 8, a
    n1 = int(_q("SELECT count(*) FROM sweep_ctl.delta_registry WHERE target_table = 's'"))
    b = _load(gz_file, "a.csv.gz", body, "s", skip_batches=1)
    assert b.status == "SUCCESS", b.error
    assert int(_q("SELECT count(*) FROM sweep_ctl.delta_registry WHERE target_table = 's'")) == n1 + 2
    assert _q("SELECT count(*) FROM dc.s") == "13"
