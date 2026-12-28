"""8.55: the chain creates the table lists itself, Oracle Step 07 creates the views and sequences, a later dump brings new ones into every layer (needs PostgreSQL)."""
import csv
import json

import pytest

import engine.core.sweep_common as c
import engine.evolution.sweep_fe_ddl as fd
import engine.pipeline.sweep_copy as sc
import engine.pipeline.sweep_layer_cmds as lc
import engine.pipeline.sweep_layers as sl
import engine.pipeline.sweep_newtables as nt
import engine.pipeline.sweep_objects as so
import engine.pipeline.sweep_promote as sp
from chain_support import CUSTOMER, LAYERS, chain_env, psql  # noqa: F401
from engine.core.sweep_targeting import Selector
from track_oracle import oracle_07_load_objects as o7
from track_oracle import oracle_08_audit as o8

pytestmark = pytest.mark.integration

VIEW = '  CREATE OR REPLACE FORCE EDITIONABLE VIEW "APP"."{}" ("ID") AS \n  SELECT id FROM app.{};\n\n'


def _csv(path, header, rows):
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)


@pytest.fixture()
def fresh(chain_env, tmp_path, monkeypatch):  # noqa: F811
    """Bronze is loaded, with the metadata of the Oracle and VSAM steps and a data model; there are no lists, and the later layers are empty."""
    env = chain_env
    for d in ("inputs", "outputs", "vsam", "models", "fe"):
        (tmp_path / d).mkdir()
    meta, seqs, objs = (tmp_path / f"{x}.csv" for x in ("tables", "sequences", "objects"))
    _csv(meta, ["owner", "table_name", "column_name"], [["APP", t, "ID"] for t in ("CUSTOMER", "ORDERS")])
    _csv(seqs, ["owner", "sequence_name", "min_value", "max_value", "increment_by", "start_with", "cache_size", "cycle_flag"], [["APP", "SEQ_X", 1, 999, 1, 5, 20, "N"]])
    _csv(objs, ["owner", "object_name", "object_type"], [["APP", "V_CUSTOMER", "VIEW"], ["APP", "MV", "MATERIALIZED VIEW"], ["APP", "F_X", "FUNCTION"]])
    for mod, name, val in ((c, "META_TABLES_CSV", meta), (lc, "META_TABLES_CSV", meta), (c, "META_SEQUENCES_CSV", seqs), (c, "META_OBJECTS_CSV", objs), (c, "ORACLE_INPUTS_DIR", tmp_path / "inputs"),
                           (c, "ORACLE_OUTPUTS_DIR", tmp_path / "outputs"), (c, "VSAM_OUTPUTS_DIR", tmp_path / "vsam"), (fd, "FE_DIR", tmp_path / "fe")):
        monkeypatch.setattr(mod, name, val)
    monkeypatch.setattr(lc, "META_CONSTRAINTS_CSV", tmp_path / "none.csv")
    monkeypatch.setattr(lc, "META_PARTITIONS_CSV", tmp_path / "none.csv")
    monkeypatch.setattr(lc, "vsam_destination_tables", lambda: [("app", "raw_a", True), ("app", "raw_b", False)])
    (tmp_path / "vsam" / "vsam_02_load_matrix.csv").write_text("x\n")
    (tmp_path / "models" / "10_m.py").write_text('SWEEP_MODEL = {"name": "m", "inputs": ["app.raw_a"], "outputs": ["app.result"], "depends_on": []}\n')
    monkeypatch.setenv("SWEEP_MODELS_DIR", str(tmp_path / "models"))
    env.dump = tmp_path / "inputs" / "oracle_master_ddl.sql"
    env.dump.write_text(VIEW.format("V_CUSTOMER", "customer"))
    psql(env.dbs["bronze"], CUSTOMER + "CREATE TABLE app.orders (id int PRIMARY KEY); CREATE TABLE app.raw_a (id int PRIMARY KEY); INSERT INTO app.raw_a VALUES (1); CREATE TABLE app.raw_b (id int);")
    env.chain = lambda **kw: sp.run_chain(**{"skip_models": True, "transport": "program", "workers": 2, **kw})
    env.stages = lambda: {r["stage"]: (r["state"], r["text"]) for r in json.loads((tmp_path / "reports" / sp.CHAIN_FILE).read_text())["rows"]}
    env.views = lambda l: psql(env.dbs[l], "SELECT string_agg(relname, ',' ORDER BY relname) FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE n.nspname = 'app' AND relkind IN ('v', 'S')")
    env.tables = lambda l: psql(env.dbs[l], "SELECT string_agg(relname, ',' ORDER BY relname) FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE n.nspname = 'app' AND relkind = 'r'")
    env.listed = lambda l: [(r["track"], r["table"], r["enabled"]) for r in sl.manifest_rows(sl.get_layer(l), include_disabled=True)]
    return env


def _step7(env, **kw):
    lay = sl.get_layer("bronze")
    with sl.use_layer(lay):
        return {f"{r['schema']}.{r['name']}": r["status"] for r in o7.create_schema_objects(lay, Selector(**kw))}


def test_day_1_without_any_list_step(fresh, capsys):
    env = fresh
    assert _step7(env) == {"app.v_customer": "APPLIED", "app.seq_x": "APPLIED", "app.mv": "DISABLED", "app.f_x": "DISABLED"} and env.views("bronze") == "seq_x,v_customer"
    assert _step7(env)["app.v_customer"] == "UP_TO_DATE"
    said = []
    nt.ensure_lists(lambda *a: said.append(a), dry_run=True)
    assert said[0][:2] == ("ok", "Table lists") and said[0][2] == ("would be created: bronze 4 table(s), silver 4 table(s), gold 3 table(s), diamond 3 table(s); 1 VSAM table(s) stay in bronze, "
                                                                 "no data model reads them") and "app.raw_b" in said[0][3]
    assert env.chain(dry_run=True) == 0 and not list((env.tmp / "manifest").glob("*.csv"))
    assert env.chain(until="silver") == 0
    assert env.stages()["Table lists"][1].startswith("created: bronze 4 table(s), silver 4 table(s)")
    assert env.listed("bronze") == [("oracle", "customer", True), ("oracle", "orders", True), ("vsam", "raw_a", True), ("vsam", "raw_b", True)]
    assert env.listed("silver") == [("model_output", "result", True), ("oracle", "customer", True), ("oracle", "orders", True), ("vsam", "raw_a", True)]
    assert env.listed("gold") == env.listed("diamond") == [("model_output", "result", True), ("oracle", "customer", True), ("oracle", "orders", True)]
    assert env.tables("silver") == "customer,orders,raw_a" and env.views("silver") == "seq_x,v_customer"
    assert "Views in silver" not in env.stages()                                   # they came with the copy


def test_existing_lists_stay_and_a_track_that_came_later_is_added(fresh):
    env = fresh
    bronze = sl.get_layer("bronze")
    row = {"track": "oracle", "schema": "app", "promote_mode": "upsert", "conflict_policy": "source_wins", "kind": "table", "parent": ""}
    for l in LAYERS:
        sl.write_manifest(sl.get_layer(l), [{**row, "table": "customer", "enabled": True}, {**row, "table": "orders", "enabled": False}])
    pairs = [("app", "customer"), ("app", "orders"), ("app", "raw_a")]
    assert sl.restrict_to_manifest(bronze, pairs) == [("app", "customer"), ("app", "raw_a")]          # bronze: only enabled=false is left out
    assert sl.restrict_to_manifest(sl.get_layer("silver"), pairs) == [("app", "customer")]
    said = []
    nt.ensure_lists(lambda *a: said.append(a))
    assert said == [("ok", "Table lists", "2 table(s) of bronze were in no list and were added: app.raw_a, app.raw_b")]
    assert env.listed("bronze") == [("oracle", "customer", True), ("oracle", "orders", False), ("vsam", "raw_a", True), ("vsam", "raw_b", True)]
    assert env.listed("silver") == [("oracle", "customer", True), ("oracle", "orders", False), ("vsam", "raw_a", True)] and env.listed("gold") == [("oracle", "customer", True), ("oracle", "orders", False)]
    said.clear()
    nt.ensure_lists(lambda *a: said.append(a))
    assert said == []


def test_a_copy_by_hand_creates_the_lists_too_and_missing_metadata_is_a_warning(fresh, monkeypatch, grab):
    env = fresh
    assert sc.copy_layer("bronze", "silver") == 0 and env.tables("silver") == "customer,orders,raw_a" and sl.get_layer("diamond").manifest_path.exists()
    for l in LAYERS:
        sl.get_layer(l).manifest_path.unlink()
    monkeypatch.setattr(lc, "META_TABLES_CSV", env.tmp / "none.csv")
    assert [r["table"] for r in lc.planned_lists()["bronze"]] == ["raw_a", "raw_b"]                  # an installation without the Oracle track
    monkeypatch.setattr(lc, "vsam_destination_tables", lambda: [])
    said = []
    nt.ensure_lists(lambda *a: said.append(a))
    assert said[0][0] == "warn" and "steps 1 to 3" in said[0][3]


def test_views_of_a_later_dump_reach_every_layer_and_an_fe_file_keeps_its_say(fresh):
    env = fresh
    _step7(env)
    (env.tmp / "models" / "10_m.py").write_text('SWEEP_MODEL = {"name": "m", "inputs": ["app.raw_a"], "outputs": [], "depends_on": []}\n')
    assert env.chain() == 0 and env.views("diamond") == "seq_x,v_customer"
    extra = env.tmp / "inputs" / "more.sql"
    extra.write_text(VIEW.format("V_ORDERS", "orders"))
    env.dump.write_text(VIEW.format("V_CUSTOMER", "customer WHERE id > 1"))
    new = so.extend_object_lists([extra])
    assert [r["name"] for r in new] == ["v_orders"] and nt._new_views(sl.get_layer("bronze"), extra) == []
    (env.tmp / "fe" / "FE1_drop.sql").write_text("DROP VIEW app.v_customer;\n")
    assert env.chain(load_cmds=[["true"]]) == 0
    assert env.views("bronze") == "seq_x,v_customer,v_orders" and psql(env.dbs["bronze"], "SELECT count(*) FROM app.v_customer") == "2"          # the changed definition
    for l in LAYERS[1:]:
        assert env.views(l) == "seq_x,v_orders", l
    assert env.stages()["Views in silver"] == ("ok", "1 view(s) and sequence(s) created or changed: app.v_orders")
    with sl.use_layer("gold"):                                                      # asked for by name: the repair
        assert [r["status"] for r in so.apply_objects("gold", only="app.v_customer")] == ["APPLIED"]


def test_a_view_that_cannot_be_created_is_a_warning_and_single_tables_skip_the_views(fresh, monkeypatch, grab):
    env = fresh
    env.dump.write_text(VIEW.format("V_BAD", "customer WHERE no_such_column = 1") + VIEW.format("V_NONE", "not_here"))
    said = grab(o7.logger)
    monkeypatch.setattr(o7, "ORACLE_POST_LOAD_DIR", env.tmp / "none")
    monkeypatch.setattr(o7, "ORACLE_REPORTS_DIR", env.tmp / "reports")
    lay = sl.get_layer("bronze")
    with sl.use_layer(lay):
        assert o7.apply_post_load(stages_to_run=["views"], layer=lay) is True
        assert any("not created: app.v_bad (view)" in x and "no_such_column" in x for x in said) and any("app.v_none" in x and "not_here" in x for x in said)
        n = len(said)
        assert o7.apply_post_load(selector=Selector(tables=[("app", "customer")]), layer=lay) is True and not any("Views and sequences:" in x for x in said[n:])
    assert _step7(env, schemas={"other"}) == {}


def test_step_8_counts_only_views_that_sweep_creates():
    meta = {"objects": [{"owner": "APP", "object_name": n, "object_type": t} for n, t in (("V1", "VIEW"), ("V2", "VIEW"), ("V3", "VIEW"), ("MV", "MATERIALIZED VIEW"))]}
    pg = {"views": [{"view_schema": "app", "view_name": "v1", "view_type": "VIEW"}], "triggers": []}
    bad = []
    _t, _v, rows = o8.compare_views_and_triggers(True, bad, meta, pg, None, {("app", "v2")})
    assert {r["object_name"]: r["status"] for r in rows} == {"v1": "MATCH", "v2": "NOT_CREATED_BY_SWEEP", "v3": "MISSING_IN_PG", "mv": "NOT_CREATED_BY_SWEEP"} and [b["Object_Name"] for b in bad] == ["v3"]
