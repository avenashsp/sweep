"""8.61: a table that a load and a data model both fill (bcs.bank: Oracle and DM02). What the model changes in silver reaches gold and diamond, and new rows of the load start the model."""
import shutil
import textwrap

import pytest

import engine.evolution.sweep_models as sm
import engine.pipeline.sweep_promote as sp
from chain_support import LAYERS, chain_env, day1, psql, rows  # noqa: F401

pytestmark = pytest.mark.integration
AUDIT = "ALTER TABLE app.customer ADD COLUMN mnem text; UPDATE app.customer SET mnem = 'M' || id;"


@pytest.fixture()
def bank(chain_env, tmp_path, monkeypatch):  # noqa: F811
    d = tmp_path / "models"
    d.mkdir()
    (d / "DM02_bank.py").write_text(textwrap.dedent('''
        SWEEP_MODEL = {"name": "dm02_bank", "inputs": ["app.stg"], "outputs": ["app.customer"], "update_key": ["id"], "output_columns": {"app.customer": ["mnem", "mnem_other_name"]}}'''))
    monkeypatch.setenv("SWEEP_MODELS_DIR", str(d))
    day1(chain_env)
    for l in LAYERS[1:]:
        psql(chain_env.dbs[l], AUDIT)
    chain_env.manifest("silver", [{"schema": "app", "table": "customer", "track": "model_output"}])
    chain_env.show = lambda l: rows(chain_env, l, cols="id, name, coalesce(mnem, '-')")
    chain_env.model = lambda i, v: psql(chain_env.dbs["silver"], f"UPDATE app.customer SET mnem = '{v}' WHERE id = {i}")
    return chain_env


def _hops(env, **kw):
    for a, b in (("silver", "gold"), ("gold", "diamond")):
        res, rc = env.promote(a, b, **kw)
        assert rc == 0, res
    return res


@pytest.mark.parametrize("track", ["oracle", "model_output"])
def test_model_changes_arrive_with_and_without_a_delta(bank, track):
    for l in ("gold", "diamond"):
        bank.manifest(l, [{"schema": "app", "table": "customer", "track": track}])
    bank.bronze_load("id,name,qty\n1,a,10\n2,b2,20\n4,d,40\n")
    assert bank.promote("bronze", "silver")[1] == 0
    bank.model(4, "M4")
    _hops(bank)
    assert bank.show("gold") == bank.show("diamond") == "1:a:M1,2:b2:M2,3:c:M3,4:d:M4"
    bank.model(3, "NEW")                                                              # only the model changed something
    assert _hops(bank)[0]["updated"] == 1 and bank.show("diamond") == "1:a:M1,2:b2:M2,3:c:NEW,4:d:M4"
    assert _hops(bank)[0]["updated"] == 0
    bank.bronze_load("id,name,qty\n5,e,50\n")                                          # the numbers of the deltas go on
    assert bank.promote("bronze", "silver")[1] == 0
    _hops(bank)
    assert bank.show("diamond").endswith("5:e:-")


def test_rows_changed_or_deleted_by_the_application_stay(bank):
    bank.bronze_load("id,name,qty\n2,b2,20\n")
    assert bank.promote("bronze", "silver")[1] == 0
    _hops(bank)
    bank.model(1, "NEW")
    psql(bank.dbs["diamond"], "UPDATE app.customer SET name = 'app' WHERE id IN (1, 2); DELETE FROM app.customer WHERE id = 3")
    assert bank.promote("silver", "gold")[1] == 0
    bank.promote("gold", "diamond")
    assert bank.show("diamond") == "1:app:NEW,2:app:M2"


def test_dry_run_changes_nothing(bank):
    bank.bronze_load("id,name,qty\n2,b2,20\n")
    bank.promote("bronze", "silver")
    bank.model(1, "NEW")
    res, rc = bank.promote("silver", "gold", dry_run=True)
    assert rc == 0 and res[0]["updated"] == 2 and bank.show("gold") == "1:a:M1,2:b:M2,3:c:M3"


def test_other_tables_have_no_second_comparison(bank):
    from engine.pipeline.sweep_layers import get_layer
    bank.bronze_load("id,name,qty\n2,b2,20\n")
    bank.promote("bronze", "silver")
    row = {"schema": "app", "table": "customer"}
    assert sp.filled_twice(get_layer("silver"), row) == ["mnem", "mnem_other_name"] and not sp.filled_twice(get_layer("bronze"), row)
    bank.manifest("silver", [row])
    assert not sp.filled_twice(get_layer("silver"), row)


def test_new_rows_of_the_load_start_the_model(bank, tmp_path):
    from engine.pipeline.sweep_layers import get_layer
    m = sm.model_from_dict(tmp_path / "DM02_bank.py", {"name": "dm02_bank", "inputs": ["app.stg"], "outputs": ["app.customer"], "update_key": ["id"]})
    silver = get_layer("silver")

    def plan():
        return sm.plan_model(m, [m], layer=silver)

    bank.bronze_load("id,name,qty\n2,b2,20\n")
    bank.promote("bronze", "silver")
    with sp.use_layer("silver"):
        sm.record_run(silver, "r", m.name, "SUCCESS", "delta", "2026-01-01", 0, "", plan()["seqs"], None, "")
    assert not plan()["run"]
    bank.bronze_load("id,name,qty\n7,g,70\n")
    bank.promote("bronze", "silver")
    assert plan()["run"] and "output app.customer received delta(s)" in plan()["reasons"][0]


def test_dm02_says_which_column_it_fills():
    m = next(x for x in sm.discover(sm.BASE_DIR / "data_models") if x.name == "dm02_bank")
    assert m.output_columns == {"bcs.bank": ["bank_statement_mnemonic", "bank_statemnt_mnemonic"]} and not m.warnings


def test_a_new_bank_gets_its_mnemonic_in_every_layer(chain_env, tmp_path, monkeypatch):  # noqa: F811
    """The real DM02 in the chain: day 1, then day 2 with a new bank from Oracle and no change of the VSAM table."""
    d = tmp_path / "models"
    d.mkdir()
    for f in ("DM02_bank.py", "_dm_support.py"):
        shutil.copy(sm.BASE_DIR / "data_models" / f, d / f)
    monkeypatch.setenv("SWEEP_MODELS_DIR", str(d))
    psql(chain_env.dbs["bronze"], "CREATE SCHEMA bcs; CREATE TABLE bcs.bank (bankid int PRIMARY KEY, displayname varchar(100)); CREATE TABLE bcs.stg_program_bank_primary_rec_v "
         "(bank_name varchar(100), bank_statemnt_mnemonic varchar(12)); INSERT INTO bcs.stg_program_bank_primary_rec_v VALUES ('Bank A', 'BKA'), ('Bank B', 'BKB')")
    for l in LAYERS:
        chain_env.manifest(l, [{"schema": "bcs", "table": "bank", "track": "model_output" if l == "silver" else "oracle"}]
                           + ([{"schema": "bcs", "table": "stg_program_bank_primary_rec_v", "track": "vsam", "promote_mode": "replace"}] if l in ("bronze", "silver") else []))
    chain = lambda: sp.run_chain(transport="program", workers=2)  # noqa: E731
    show = lambda l: psql(chain_env.dbs[l], "SELECT string_agg(displayname || '=' || coalesce(bank_statement_mnemonic, '-'), ',' ORDER BY bankid) FROM bcs.bank")  # noqa: E731
    chain_env.bronze_load("bankid,displayname\n1,Bank A\n", table="bank", schema="bcs")
    chain()
    assert [show(l) for l in LAYERS[1:]] == ["Bank A=BKA"] * 3
    chain_env.bronze_load("bankid,displayname\n1,Bank A\n2,Bank B\n", table="bank", schema="bcs")
    chain()
    assert [show(l) for l in LAYERS[1:]] == ["Bank A=BKA,Bank B=BKB"] * 3
