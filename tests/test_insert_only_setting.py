"""8.62: SWEEP_INSERT_ONLY_TABLES says which Oracle tables only get new rows (before: a name in the code)."""
import pytest

import engine.pipeline.sweep_insert_only as io
from chain_support import LAYERS, chain_env, psql  # noqa: F401
from test_day_loads import _promote_all, env  # noqa: F401
from track_oracle import oracle_06_load_data as o6
from track_oracle import oracle_06_order as order


@pytest.fixture()
def dump(tmp_path, monkeypatch):
    (tmp_path / "t.csv").write_text("owner,table_name\nBSS1,CASHFLOW\nBSS2,CASHFLOW\nBSS1,BROKERACCOUNTDETAIL\nBSS1,BARE\n")
    (tmp_path / "c.csv").write_text("owner,table_name,constraint_name,ctype\nBSS1,CASHFLOW,P1,P\nBSS2,CASHFLOW,P2,P\nBSS1,BROKERACCOUNTDETAIL,P3,P\n")
    monkeypatch.setattr(order, "META_TABLES_CSV", tmp_path / "t.csv")
    monkeypatch.setattr(order, "META_CONSTRAINTS_CSV", tmp_path / "c.csv")
    monkeypatch.setenv("SWEEP_MODELS_DIR", str(tmp_path))
    return tmp_path


def test_without_the_setting_nothing_changes(dump, monkeypatch):
    monkeypatch.delenv(io.SETTING, raising=False)
    assert io.entries() == ["brokeraccountdetail"] and io.is_insert_only("bss1", "BrokerAccountDetail") and io.is_insert_only("any", "brokeraccountdetail")
    assert not io.is_insert_only("bss1", "cashflow") and io.problems() == []


def test_a_name_counts_in_every_schema_or_in_one(dump, monkeypatch):
    monkeypatch.setenv(io.SETTING, " BSS1.Cashflow, brokeraccountdetail ;bare")
    assert io.entries() == ["bss1.cashflow", "brokeraccountdetail", "bare"]
    assert io.is_insert_only("bss1", "cashflow") and not io.is_insert_only("bss2", "cashflow")
    assert not io.is_insert_only("bss1", "cashflow", "vsam")
    assert not io.is_insert_only("bss1", "bare")                                     # no key in Oracle: every file replaces the table


def test_wrong_entries_are_named(dump, monkeypatch):
    (dump / "DM01_x.py").write_text('SWEEP_MODEL = {"name": "dm01_x", "inputs": [], "outputs": ["bss2.cashflow"]}\n')
    monkeypatch.setenv(io.SETTING, "cashflow,cashflw,bare,a.b.c")
    text = "\n".join(io.problems())
    assert "cashflw is not a table of the Oracle dump" in text and "bare: no key in Oracle in bss1" in text and "a.b.c is not a table name" in text
    assert "bss2.cashflow is also filled by the data model dm01_x" in text and len(io.problems()) == 4
    monkeypatch.setenv(io.SETTING, "")
    assert io.entries() == [] and "is empty" in io.problems()[0] and not io.is_insert_only("bss1", "brokeraccountdetail")


@pytest.mark.integration
@pytest.mark.parametrize("listed", [True, False])
def test_a_second_table_on_day_1_and_day_2_up_to_diamond(env, monkeypatch, caplog, listed):  # noqa: F811
    monkeypatch.setattr(o6.logger, "propagate", True)
    monkeypatch.setenv(io.SETTING, "brokeraccountdetail,app.cashflow" if listed else "brokeraccountdetail,other.cashflow")
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.cashflow (id int NOT NULL, v text NOT NULL)")
    env.tables({"table": "cashflow"})
    env.load({"cashflow": {"d1.csv.gz": "id,v\n1,a\n2,b\n3,c\n"}}, fast_bulk=True)
    for l in LAYERS:
        psql(env.dbs[l], "ALTER TABLE app.cashflow ADD PRIMARY KEY (id)")
    _promote_all(env)
    env.load({"cashflow": {"d2.csv.gz": "id,v\n2,CHANGED\n4,d\n5,e\n6,f\n7,g\n"}})
    _promote_all(env)
    want = "a,b,c,d,e,f,g" if listed else "a,CHANGED,c,d,e,f,g"
    assert {psql(env.dbs[l], "SELECT string_agg(v, ',' ORDER BY id) FROM app.cashflow") for l in LAYERS} == {want}
    assert env.b("SELECT coalesce(string_agg(reason, ','), '') FROM sweep_ctl.load_rejects") == ("DUPLICATE_KEY" if listed else "")
    assert env.b("SELECT count(*) FROM sweep_ctl.delta_registry WHERE NOT full_copy") == ("2" if listed else "1")          # batches of 4 rows
    assert ("take it out of SWEEP_INSERT_ONLY_TABLES" in caplog.text) is listed


@pytest.mark.integration
def test_the_list_can_change_between_two_loads(env, monkeypatch):  # noqa: F811
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.cashflow (id int PRIMARY KEY, v text NOT NULL)")
    env.tables({"table": "cashflow"})
    for n, (value, text) in enumerate((("", "1,a\n2,b\n"), ("cashflow", "3,c\n4,d\n"), ("", "1,NEW\n5,e\n"))):
        monkeypatch.setenv(io.SETTING, value)
        env.load({"cashflow": {f"d{n}.csv.gz": "id,v\n" + text}})
        if n:
            _promote_all(env)                                                        # the first two deliveries are promoted together
    assert {psql(env.dbs[l], "SELECT string_agg(v, ',' ORDER BY id) FROM app.cashflow") for l in LAYERS} == {"NEW,b,c,d,e"}
