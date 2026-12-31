"""8.71: what scheduled runs use of the chain and of FE files: chain --from, chain --released-fe, fe-ddl release."""
import argparse

import pytest

import engine.evolution.sweep_fe_ddl as fd
import engine.evolution.sweep_fe_release as rel
from chain_support import chain_env, psql  # noqa: F401 - fixture
from engine.pipeline.sweep_layers import LayerError
from test_chain_days import _cols, days  # noqa: F401 - fixture

pytestmark = pytest.mark.integration


@pytest.fixture()
def night(days, tmp_path, monkeypatch):  # noqa: F811
    monkeypatch.setattr(rel, "STORE", tmp_path / "fe_released.json")
    assert days.chain() == 0                                                                    # day 1
    days.count = lambda: [psql(days.dbs[l], "SELECT count(*) FROM app.customer") for l in ("bronze", "silver", "gold", "diamond")]
    return days


def _release(*names, on=True):
    rel.change([f for f in fd.list_files() if f.name in names], on, "ann")


def test_chain_from_gold_is_only_the_hop_into_diamond(night):
    env = night
    env.bronze_load("id,name,qty\n4,d,40\n")
    assert env.chain(until="gold") == 0 and env.count() == ["4", "4", "4", "3"]
    env.bronze_load("id,name,qty\n5,e,50\n")                                                    # arrives while gold waits for its approval
    assert env.chain(start="gold", until="diamond", load_cmds=[["false"]], prepare=("oracle",)) == 0
    assert env.count() == ["5", "4", "4", "4"]                                                  # diamond gets what was in gold, and nothing that nobody has looked at
    assert not any("bronze" in r["stage"].lower() or r["stage"].endswith("in silver") for r in env.last()["rows"])
    assert env.chain(until="diamond") == 0 and env.count() == ["5"] * 4


@pytest.mark.parametrize("start,until,text", [("tin", None, "unknown --from"), ("diamond", None, "unknown --from"), ("gold", "silver", "nothing between"), ("gold", "gold", "nothing between")])
def test_a_wrong_start_is_refused(night, start, until, text):
    with pytest.raises(LayerError, match=text):
        night.chain(start=start, until=until)


def test_a_scheduled_chain_leaves_out_fe_files_that_nobody_released(night):
    env = night
    env.fe("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    env.fe("FE2_b.sql", "ALTER TABLE app.customer ADD COLUMN b int;\n")
    _release("FE2_b.sql")
    assert env.chain(released_fe=True) == 0
    assert [_cols(env, l) for l in ("silver", "gold", "diamond")] == ["id,name,qty,b"] * 3
    row = next(r for r in env.last()["rows"] if "not released" in r["text"])
    assert row["state"] == "warn" and row["text"] == "1 file(s) are not released for scheduled runs and wait: FE1"
    env.fe("FE2_b.sql", "ALTER TABLE app.customer ADD COLUMN b int;\nALTER TABLE app.customer ADD COLUMN b2 int;\n")      # changed after the release
    assert env.chain(released_fe=True) == 0 and _cols(env, "silver") == "id,name,qty,b"
    _release("FE1_a.sql", "FE2_b.sql")
    assert env.chain(released_fe=True) == 0 and _cols(env, "diamond") == "id,name,qty,b,a,b2"
    assert env.chain(released_fe=True) == 0 and not any("not released" in r["text"] for r in env.last()["rows"])      # nothing is due: nothing to say


def test_an_fe_file_that_was_applied_by_hand_in_silver_goes_on_with_the_chain(night):
    env = night
    env.fe("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    ns = lambda **k: argparse.Namespace(**{"layer": "silver", "file": None, "filename": None, "tables": None, "schemas": None, "exclude_tables": None, "dry_run": False, "again": False, "released": False, **k})      # noqa: E731
    assert fd.cmd_apply(ns(released=True)) == 0 and _cols(env, "silver") == "id,name,qty"          # fe-ddl apply --released: the same rule
    assert fd.cmd_apply(ns()) == 0 and _cols(env, "silver") == "id,name,qty,a"
    assert env.chain(released_fe=True) == 0 and _cols(env, "diamond") == "id,name,qty,a"            # a person has looked at it there


def test_fe_ddl_release_on_the_command_line(night, capsys, monkeypatch):
    env = night
    env.fe("FE1_a.sql", "SELECT 1;\n")
    env.fe("FE2_b.sql", "SELECT 2;\n")
    ns = lambda **k: argparse.Namespace(**{"file": None, "filename": None, "tables": None, "schemas": None, "exclude_tables": None, "withdraw": False, **k})      # noqa: E731
    assert fd.cmd_release(ns(file="FE1_a.sql")) == 0 and fd.cmd_release(ns()) == 0
    out = capsys.readouterr().out
    assert "1 file(s) released for scheduled runs: FE1_a.sql" in out and "released       FE1_a.sql   by " in out and "-              FE2_b.sql" in out
    env.fe("FE1_a.sql", "SELECT 11;\n")
    fd.cmd_release(ns())
    assert "changed since  FE1_a.sql" in capsys.readouterr().out
    assert fd.cmd_release(ns(file="FE1_a.sql", withdraw=True)) == 0 and rel.released() == {}
    rel.STORE.write_text("{broken")
    assert rel.released() == {}                                                                 # nothing is released: the safe side
