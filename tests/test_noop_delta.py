"""8.22: a delta that changes nothing in the next layer keeps its number (before: the table's next delta failed with "sequence gap")."""
import pytest

import engine.evolution.sweep_models as sm
import engine.pipeline.sweep_layers as sl
from chain_support import LAYERS, chain_env, psql  # noqa: F401 - fixture
from test_day_loads import _ledger, env  # noqa: F401 - fixture

SEQS = "SELECT string_agg(seq || ':' || rows_total, ',' ORDER BY seq) FROM sweep_ctl.delta_registry WHERE target_table = 't'"


def _noop_setup(env):
    """Two loads into an empty table before the first promote: the full copy of delta 1 already holds what delta 2 brings."""
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.t (id int PRIMARY KEY, code varchar(3) NOT NULL);")
    env.tables({"table": "t"})
    env.load({"t": {"a.csv.gz": "id,code\n1,a\n2,b\n"}})
    env.load({"t": {"b.csv.gz": "id,code\n2,c\n"}})


def _all_hops(env, **kw):
    for a, b in zip(LAYERS, LAYERS[1:]):
        res, code = env.promote(a, b, **kw)
        assert code == 0, (b, res)


@pytest.mark.integration
def test_a_delta_without_changes_is_recorded_and_the_next_one_follows(env):
    _noop_setup(env)
    _all_hops(env)
    assert [psql(env.dbs[l], SEQS) for l in LAYERS] == ["1:2,2:1", "1:2,2:0", "1:2,2:0", "1:2,2:0"]
    _all_hops(env)                                                             # nothing pending: nothing is applied twice
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.promote_log") == "2"
    env.load({"t": {"c.csv.gz": "id,code\n1,z\n3,d\n"}})
    _all_hops(env)
    for l in LAYERS:
        assert psql(env.dbs[l], "SELECT string_agg(id || code, ',' ORDER BY id) FROM app.t") == "1z,2c,3d", l
        assert psql(env.dbs[l], SEQS).endswith("3:2") and _ledger(env, l) == {"t": "LEDGER_MATCH"}, l


@pytest.mark.integration
def test_a_table_stuck_by_the_old_version_goes_on_by_itself(env):
    _noop_setup(env)
    _all_hops(env)
    for l in LAYERS[1:]:                                                       # what 8.20 / 8.21 left behind
        psql(env.dbs[l], "DELETE FROM sweep_ctl.delta_registry WHERE seq = 2")
    env.load({"t": {"c.csv.gz": "id,code\n3,d\n"}})
    _all_hops(env)
    assert {psql(env.dbs[l], "SELECT string_agg(id || code, ',' ORDER BY id) FROM app.t") for l in LAYERS} == {"1a,2c,3d"}
    assert psql(env.dbs["diamond"], SEQS) == "1:2,2:0,3:1"


@pytest.mark.integration
def test_a_full_promote_without_changes_and_a_fully_rejected_delta_do_not_block(env):
    _noop_setup(env)
    _all_hops(env)
    env.load({"t": {"c.csv.gz": "id,code\n3,d\n"}})
    env.load({"t": {"d.csv.gz": "id,code\n3,e\n"}})
    for a, b in zip(LAYERS, LAYERS[1:]):
        psql(env.dbs[b], "INSERT INTO app.t VALUES (3, 'e')")                  # the layer already holds everything
        assert env.promote(a, b, full=True)[1] == 0
    env.everywhere("ALTER TABLE app.t ADD CHECK (true)")
    psql(env.dbs["silver"], "ALTER TABLE app.t ALTER COLUMN code TYPE varchar(1)")
    env.load({"t": {"e.csv.gz": "id,code\n4,xyz\n"}})
    env.promote("bronze", "silver")                                            # the only row is rejected in silver
    env.load({"t": {"f.csv.gz": "id,code\n5,f\n"}})
    for a, b in zip(LAYERS, LAYERS[1:]):
        res, _ = env.promote(a, b)
        assert res[0]["status"] == "SUCCESS", (b, res)
    assert psql(env.dbs["diamond"], "SELECT string_agg(id || code, ',' ORDER BY id) FROM app.t") == "1a,2c,3e,5f"


@pytest.mark.integration
def test_a_delta_without_changes_starts_no_data_model(env):
    _noop_setup(env)
    env.promote("bronze", "silver")
    silver = sl.get_layer("silver")
    assert sm.silver_seq("app", "t", silver)[0] == 2
    assert [r["seq"] for r in sm.silver_deltas_since("app", "t", 0, silver)] == ["1"] and sm.silver_deltas_since("app", "t", 1, silver) == []
