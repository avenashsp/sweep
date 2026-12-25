"""Layer profiles, the database guard, manifests and the model scan (F1, F2, F4 refusals)."""
import argparse
import csv
import json

import pytest

import engine.core.sweep_common as c
import engine.pipeline.sweep_layer_cmds as lc
import engine.pipeline.sweep_layers as sl
from conftest import write_layers_file


@pytest.fixture()
def layers_file(tmp_path, monkeypatch):
    f = write_layers_file(tmp_path / "sweep_layers.json", {"bronze": "db_bronze", "silver": "db_silver", "gold": "db_gold", "diamond": "db_app"})
    monkeypatch.setattr(sl, "LAYERS_FILE", f)
    return f


def test_shipped_profile_lists_the_four_layers_in_chain_order(layers_file):
    layers = sl.load_layers(sl.BASE_DIR / "settings" / "sweep_layers.json")
    assert [l.name for l in layers] == ["bronze", "silver", "gold", "diamond"]
    assert [l.database for l in layers] == ["db_bronze", "db_silver", "db_gold", "db_app"]
    assert [l.upstream for l in layers] == [None, "bronze", "silver", "gold"]
    assert [l.downstream for l in layers] == ["silver", "gold", "diamond", None]
    assert [l.allow_ddl for l in layers] == [True, True, False, False]
    assert layers[3].lock_timeout == "5s" and [l.number for l in layers] == [1, 2, 3, 4]
    raw = json.loads((sl.BASE_DIR / "settings" / "sweep_layers.json").read_text())
    assert not any(k.lower() in ("password", "pgpassword", "secret", "user", "database", "env_file") for l in raw["layers"] for k in l)      # no secrets and no database names in the profile


def test_bad_profiles_are_rejected(tmp_path):
    f = tmp_path / "l.json"
    f.write_text(json.dumps({"layers": [{"name": "a", "upstream": None},
                                        {"name": "b", "upstream": "zzz"}]}))
    with pytest.raises(sl.LayerError, match="upstream must be 'a'"):
        sl.load_layers(f)
    f.write_text("{not json")
    with pytest.raises(sl.LayerError, match="cannot read"):
        sl.load_layers(f)
    with pytest.raises(sl.LayerError, match="unknown layer 'platinum'"):
        sl.get_layer("platinum")
    with pytest.raises(sl.LayerError, match="gold_backup is called gold since 8.35"):
        sl.get_layer("gold_backup")


def test_layer_is_required_and_unknown_layers_are_refused(layers_file, grab):
    msgs = grab(sl.logger)
    with pytest.raises(SystemExit) as e:
        sl.ensure_layer(argparse.Namespace(layer=None), required=True, db=False)
    assert e.value.code == sl.EXIT_NO_LAYER and "--layer is required" in msgs[-1]
    with pytest.raises(SystemExit) as e:
        sl.ensure_layer(argparse.Namespace(layer="platinum"), db=False)
    assert e.value.code == sl.EXIT_NO_LAYER
    assert sl.ensure_layer(argparse.Namespace(layer=None), required=False, db=False) is None
    assert sl.ensure_layer(argparse.Namespace(layer="DIAMOND"), db=False).name == "diamond"


@pytest.mark.integration
def test_wrong_database_is_refused_and_the_right_one_accepted(pg_db, tmp_path, monkeypatch, grab):
    msgs = grab(sl.logger)
    f = write_layers_file(tmp_path / "l.json", {"bronze": "SOME_OTHER_DB", "silver": pg_db})
    monkeypatch.setattr(sl, "LAYERS_FILE", f)
    with pytest.raises(SystemExit) as e:
        sl.ensure_layer(argparse.Namespace(layer="bronze"))
    assert e.value.code == sl.EXIT_GUARD
    out = msgs[-1]
    assert "layer guard" in out and "SOME_OTHER_DB" in out and pg_db in out
    assert sl.ensure_layer(argparse.Namespace(layer="silver")).database == pg_db       # case-insensitive match of the right one


@pytest.mark.integration
def test_a_database_that_was_set_up_as_another_layer_is_refused(pg_db, tmp_path, monkeypatch, grab):
    import engine.evolution.sweep_migrate as sm
    msgs = grab(sl.logger)
    monkeypatch.setattr(sl, "LAYERS_FILE", write_layers_file(tmp_path / "l.json", {"bronze": "other", "silver": "other2", "gold": pg_db, "diamond": pg_db}))
    assert sl.ensure_layer(argparse.Namespace(layer="gold")).name == "gold"            # not recorded yet
    assert sm.migrate_current_database(dry_run=True, layer="gold") == [] and c.run_psql("SELECT count(*) FROM sweep_ctl.layer_identity", tuples_only=True).strip() == "0"
    sm.migrate_current_database(layer="gold")
    sm.migrate_current_database(layer="diamond")                                           # the first name stays
    assert sl.ensure_layer(argparse.Namespace(layer="gold")).name == "gold"
    with pytest.raises(SystemExit) as e:
        sl.ensure_layer(argparse.Namespace(layer="diamond"))
    assert e.value.code == sl.EXIT_GUARD and "was set up as layer 'gold'" in msgs[-1] and "PGDATABASE_4 (diamond)" in msgs[-1]


@pytest.mark.integration
def test_a_database_filled_with_the_old_layer_names_is_refused(pg_db, tmp_path, monkeypatch, grab):
    msgs = grab(sl.logger)
    monkeypatch.setattr(sl, "LAYERS_FILE", write_layers_file(tmp_path / "l.json", {"bronze": "other", "gold": pg_db}))
    cols = c.query_db_rows("SELECT string_agg(quote_ident(column_name), ',') FROM information_schema.columns WHERE table_schema = 'sweep_ctl' AND table_name = 'promote_log' "
                           "AND is_nullable = 'NO' AND column_default IS NULL AND is_identity = 'NO' AND column_name NOT IN ('source_layer', 'target_layer') AND data_type IN ('text')")[0].strip()
    names = [x for x in cols.split(",") if x]
    c.run_psql(f"INSERT INTO sweep_ctl.promote_log (source_layer, target_layer{''.join(', ' + n for n in names)}) VALUES ('silver', 'gold_backup'{', $$x$$' * len(names)})")
    with pytest.raises(SystemExit):
        sl.ensure_layer(argparse.Namespace(layer="gold"))
    assert "Use new, empty databases" in msgs[-1]


def test_a_layer_without_a_database_name_is_refused(tmp_path, monkeypatch, grab):
    msgs = grab(sl.logger)
    monkeypatch.setattr(sl, "LAYERS_FILE", write_layers_file(tmp_path / "l.json", {"bronze": "b", "diamond": ""}))
    with pytest.raises(SystemExit) as e:
        sl.ensure_layer(argparse.Namespace(layer="diamond"))
    assert e.value.code == sl.EXIT_GUARD and "set PGDATABASE_4" in msgs[-1]


def test_ddl_is_refused_on_app_unless_allowed_and_s3_loading_only_on_bronze(layers_file, grab):
    msgs = grab(sl.logger)
    app, silver, bronze = sl.get_layer("diamond"), sl.get_layer("silver"), sl.get_layer("bronze")
    with pytest.raises(SystemExit) as e:
        sl.require_ddl(app, argparse.Namespace(allow_ddl=False), what="Step 05")
    assert e.value.code == sl.EXIT_NO_LAYER and "allow_ddl=false" in msgs[-1]
    sl.require_ddl(app, argparse.Namespace(allow_ddl=True))
    sl.require_ddl(silver, argparse.Namespace(allow_ddl=False))
    sl.require_ddl(None, argparse.Namespace(allow_ddl=False))
    sl.require_bronze(bronze)
    with pytest.raises(SystemExit):
        sl.require_bronze(silver)
    assert "promote --from bronze --to silver" in msgs[-1]


def test_manifest_roundtrip_validation_and_no_silent_overwrite(layers_file, tmp_path):
    rows = [{"track": "oracle", "schema": "S1", "table": "A", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": True},
            {"track": "model_output", "schema": "m", "table": "out1", "promote_mode": "insert_only", "conflict_policy": "keep_target", "enabled": False}]
    path = sl.write_manifest("silver", rows)
    assert [r["table"] for r in sl.read_manifest("silver")] == ["a"]                       # disabled rows are not active
    assert len(sl.read_manifest("silver", include_disabled=True)) == 2
    assert sl.manifest_tables("silver") == {("s1", "a"): sl.read_manifest("silver")[0]}
    with pytest.raises(sl.LayerError, match="exists"):
        sl.write_manifest("silver", rows)
    sl.write_manifest("silver", rows[:1], force=True)
    assert path.with_name(path.name + ".bak").exists() and len(sl.read_manifest("silver", include_disabled=True)) == 1
    with pytest.raises(sl.LayerError, match="unknown promote_mode"):
        sl.validate_manifest_rows([{**rows[0], "promote_mode": "delete"}])
    assert sl.read_manifest("diamond") == []                                                  # no manifest file -> nothing is owned


def test_restrict_to_manifest_keeps_only_listed_tables_and_app_needs_a_manifest(layers_file):
    sl.write_manifest("diamond", [{"track": "oracle", "schema": "s1", "table": "a", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": True}])
    kept = sl.restrict_to_manifest(sl.get_layer("diamond"), [("s1", "a"), ("s1", "fe_created_table")])
    assert kept == [("s1", "a")]
    with pytest.raises(SystemExit):
        sl.restrict_to_manifest(sl.get_layer("gold"), [("s1", "a")])                # allow_ddl=false and no manifest
    assert sl.restrict_to_manifest(sl.get_layer("silver"), [("s1", "a")]) == [("s1", "a")]  # no manifest, DDL allowed: warn only


def test_use_layer_switches_the_psql_helpers_and_restores_them(layers_file):
    before = (c.PGDATABASE, c.PGHOST)
    with sl.use_layer("diamond") as conn:
        assert c.PGDATABASE == "db_app" == conn.dbname
    assert (c.PGDATABASE, c.PGHOST) == before


def test_init_manifests_drafts_the_layer_layout(layers_file, tmp_path, monkeypatch):
    meta = tmp_path / "meta"
    meta.mkdir()
    with open(meta / "tables.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["owner", "table_name", "column_name"])
        w.writeheader()
        for o, t in (("BSS01001", "CUSTOMER"), ("BSS01001", "LOG")):
            w.writerow({"owner": o, "table_name": t, "column_name": "ID"})
    with open(meta / "cons.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["owner", "table_name", "ctype"])
        w.writeheader()
        w.writerow({"owner": "BSS01001", "table_name": "CUSTOMER", "ctype": "P"})
    out = tmp_path / "vsam_out"
    out.mkdir()
    with open(out / "vsam_02_load_matrix.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["target_schema", "target_table", "key_columns"])
        w.writeheader()
        w.writerow({"target_schema": "bss01104", "target_table": "stg_ach_v", "key_columns": "acct"})
        w.writerow({"target_schema": "bcs", "target_table": "stg_xref_v", "key_columns": ""})
    monkeypatch.setattr(lc, "META_TABLES_CSV", meta / "tables.csv")
    monkeypatch.setattr(lc, "META_CONSTRAINTS_CSV", meta / "cons.csv")
    monkeypatch.setattr(lc, "VSAM_OUTPUTS_DIR", out)
    import track_vsam.common_mapping as cm
    monkeypatch.setattr(cm, "get_all_active_schemas", lambda: ["bss01104", "bss00098", "bcs"])     # the list Step 04 provisions
    drafts = lc.init_manifests()
    assert set(drafts) == {"bronze", "silver", "gold", "diamond"}
    bronze = {(r["track"], r["schema"], r["table"]): r["promote_mode"] for r in sl.read_manifest("bronze")}
    assert bronze == {("oracle", "bss01001", "customer"): "upsert", ("oracle", "bss01001", "log"): "insert_only",
                      **{("vsam", sc, "stg_ach_v"): "upsert" for sc in ("bss01104", "bss00098", "bcs")},          # EVERY (active schema x table) pair
                      **{("vsam", sc, "stg_xref_v"): "replace" for sc in ("bss01104", "bss00098", "bcs")}}
    for layer in ("silver", "gold", "diamond"):                                        # VSAM only in bronze until reviewed
        assert {r["track"] for r in sl.read_manifest(layer)} == {"oracle"}
    again = lc.init_manifests()                                                            # reviewed manifests are never overwritten
    assert all(path is None for path, _ in again.values())


MODEL = '''
import pandas as pd
SQL = """
    WITH recent AS (SELECT * FROM bss01104.stg_ach_v WHERE b_korg = 104)
    INSERT INTO models.account_summary (acct, total)
    SELECT a.acct, sum(x.amount) FROM recent a JOIN bss01001.customer x ON x.id = a.acct GROUP BY a.acct
"""
def run(con, schema):
    con.execute(SQL)
    df = pd.read_sql("select * from bcs.stg_xref_v", con)
    df.to_sql("xref_copy", con, schema="models")
    con.execute(f"UPDATE models.account_summary SET total = 0 WHERE acct IN (SELECT acct FROM {schema}.skip)")
'''


def test_scan_models_drafts_vsam_reads_and_outputs_for_review(layers_file, tmp_path):
    sl.write_manifest("bronze", [
        {"track": "oracle", "schema": "bss01001", "table": "customer", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": True},
        {"track": "vsam", "schema": "bss01104", "table": "stg_ach_v", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": True},
        {"track": "vsam", "schema": "bcs", "table": "stg_xref_v", "promote_mode": "replace", "conflict_policy": "source_wins", "enabled": True}])
    models = tmp_path / "models"
    models.mkdir()
    (models / "m1.py").write_text(MODEL)
    (models / "broken.py").write_text("def x(:\n")
    report, vsam_rows, out_rows = lc.scan_models(models)
    assert [(r["schema"], r["table"], r["enabled"]) for r in vsam_rows] == [("bcs", "stg_xref_v", "false"), ("bss01104", "stg_ach_v", "false")]
    assert {(r["schema"], r["table"]) for r in out_rows} == {("models", "account_summary"), ("models", "xref_copy")}
    assert all(r["track"] == "model_output" and r["enabled"] == "false" for r in out_rows)       # drafts are never active
    assert "recent" not in {r["table"] for r in out_rows}                                         # CTE names are not tables
    assert report["unparsed"][0]["script"] == "broken.py"
    assert report["scripts"]["m1.py"]["reads"] == ["bcs.stg_xref_v", "bss01001.customer", "bss01104.stg_ach_v", "x.skip"]
    layers_dir = tmp_path / "manifest"
    assert (layers_dir / "silver_vsam_tables.draft.csv").exists() and (layers_dir / "model_output_tables.draft.csv").exists()
    assert not (layers_dir / "silver_tables.csv").exists()                                         # nothing was applied to a manifest


def test_scan_models_prefers_the_header_and_defaults_to_the_data_models_folder(layers_file, tmp_path, monkeypatch):
    sl.write_manifest("bronze", [
        {"track": "oracle", "schema": "bss01001", "table": "customer", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": True},
        {"track": "vsam", "schema": "bss01104", "table": "stg_ach_v", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": True}])
    models = tmp_path / "data_models"
    models.mkdir()
    # the SQL in the string says it reads customer and writes junk; the header is the truth
    (models / "10_h.py").write_text('SWEEP_MODEL = {"name": "h", "inputs": ["bss01104.stg_ach_v"], "outputs": ["models.res"]}\n'
                                    'SQL = "INSERT INTO junk.table_x SELECT * FROM bss01001.customer"\n')
    (models / "20_old.py").write_text('SQL = "INSERT INTO models.res2 SELECT * FROM bss01104.stg_ach_v"\n')
    monkeypatch.setenv("SWEEP_MODELS_DIR", str(models))
    report, vsam_rows, out_rows = lc.scan_models()                                                  # no folder given: data_models/
    assert report["scripts"]["10_h.py"] == {"source": "header", "reads": ["bss01104.stg_ach_v"], "writes": ["models.res"]}
    assert report["scripts"]["20_old.py"]["source"] == "scan"
    assert any(u["script"] == "20_old.py" and "no SWEEP_MODEL header" in u["problem"] for u in report["unparsed"])
    assert {(r["schema"], r["table"]) for r in out_rows} == {("models", "res"), ("models", "res2")} and "junk" not in str(out_rows)
    assert [(r["schema"], r["table"]) for r in vsam_rows] == [("bss01104", "stg_ach_v")]


def test_a_model_output_that_is_also_a_loaded_table_is_reported_by_the_scan(layers_file, tmp_path):
    sl.write_manifest("bronze", [{"track": "oracle", "schema": "bss01001", "table": "customer", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": True}])
    models = tmp_path / "m"
    models.mkdir()
    (models / "10_h.py").write_text('SWEEP_MODEL = {"name": "h", "inputs": [], "outputs": ["bss01001.customer", "models.ok"]}\n')
    report, _, out_rows = lc.scan_models(models)
    assert report["outputs_colliding_with_loaded_tables"] == ["bss01001.customer"]
    assert {(r["schema"], r["table"]) for r in out_rows} == {("models", "ok")}


def test_app_must_be_selected_explicitly_never_by_default(layers_file, monkeypatch, grab):
    msgs = grab(sl.logger)
    monkeypatch.setenv("SWEEP_LAYER", "diamond")
    with pytest.raises(SystemExit) as e:
        sl.ensure_layer(argparse.Namespace(layer=None), db=False)             # SWEEP_LAYER alone does not select app
    assert e.value.code == sl.EXIT_NO_LAYER and "must be selected explicitly with --layer diamond" in msgs[-1]
    assert sl.ensure_layer(argparse.Namespace(layer="diamond"), db=False).name == "diamond"
    monkeypatch.setenv("SWEEP_LAYER", "silver")
    assert sl.ensure_layer(argparse.Namespace(layer=None), db=False).name == "silver"   # the other layers may come from the environment


# ================================================================ 7.0.0: manifest kind / parent, the helper, the objects manifest
def _mrow(**kw):
    return {"track": "oracle", "schema": "s1", "table": "a", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": True, **kw}


def test_kind_and_parent_roundtrip_and_an_old_manifest_without_them_means_table(layers_file, tmp_path):
    rows = [_mrow(table="p", kind="partitioned"), _mrow(table="p_2024", kind="partition", parent="s1.p"), _mrow(table="plain")]
    sl.write_manifest("silver", rows)
    path = sl.get_layer("silver").manifest_path
    assert path.read_text().splitlines()[0] == "track,schema,table,promote_mode,conflict_policy,enabled,kind,parent"
    assert [(r["table"], r["kind"]) for r in sl.read_manifest("silver")] == [("p", "partitioned"), ("plain", "table")]            # children are not in the default view
    assert [r["table"] for r in sl.manifest_rows("silver", kinds=("partition",))] == ["p_2024"]
    assert sl.manifest_rows("silver", kinds=("partition",))[0]["parent"] == "s1.p"
    assert len(sl.manifest_rows("silver", kinds=sl.KINDS)) == 3
    assert set(sl.manifest_tables("silver")) == {("s1", "p"), ("s1", "plain")}
    old = "track,schema,table,promote_mode,conflict_policy,enabled\noracle,s1,a,upsert,source_wins,true\n"            # a 6.x manifest
    path.write_text(old)
    assert [(r["table"], r["kind"], r["parent"]) for r in sl.read_manifest("silver")] == [("a", "table", "")]


def test_manifest_validation_rejects_a_partition_without_its_parent_a_duplicate_and_an_unknown_kind(layers_file):
    ok = [_mrow(table="p", kind="partitioned"), _mrow(table="p_1", kind="partition", parent="s1.p")]
    sl.validate_manifest_rows(ok)
    with pytest.raises(sl.LayerError, match="parent s1.nope is not in the same manifest"):
        sl.validate_manifest_rows([_mrow(table="p_1", kind="partition", parent="s1.nope")])
    with pytest.raises(sl.LayerError, match="needs parent"):
        sl.validate_manifest_rows([_mrow(table="p", kind="partitioned"), _mrow(table="p_1", kind="partition")])
    with pytest.raises(sl.LayerError, match="duplicate row"):
        sl.validate_manifest_rows([_mrow(), _mrow()])
    with pytest.raises(sl.LayerError, match="unknown kind 'view'"):
        sl.validate_manifest_rows([_mrow(kind="view")])


def test_objects_manifest_roundtrip_validation_and_the_objects_key_default(layers_file, tmp_path):
    rows = [{"object_type": "view", "schema": "S1", "name": "V1", "reads": ["s1.a", "s1.b"], "source": "oracle_dump", "enabled": True, "note": ""},
            {"object_type": "function", "schema": "s1", "name": "f", "reads": [], "source": "oracle_dump", "enabled": False, "note": "not translated"}]
    path = sl.write_objects("silver", rows)
    assert path.name == "silver_objects.csv" and path.read_text().splitlines()[0] == "object_type,schema,name,reads,source,enabled,note"
    got = sl.read_objects("silver")
    assert [(r["object_type"], r["schema"], r["name"], r["reads"]) for r in got] == [("view", "s1", "v1", ["s1.a", "s1.b"])]
    assert len(sl.read_objects("silver", include_disabled=True)) == 2
    with pytest.raises(sl.LayerError, match="exists"):
        sl.write_objects("silver", rows)
    with pytest.raises(sl.LayerError, match="unknown object_type 'package'"):
        sl.validate_object_rows([{**rows[0], "object_type": "package"}])
    with pytest.raises(sl.LayerError, match="unknown source 'x'"):
        sl.validate_object_rows([{**rows[0], "source": "x"}])
    assert sl.read_objects("diamond") == []                                                  # no file
    assert [sl.get_layer(n).objects for n in ("bronze", "silver", "gold", "diamond")] == ["apply", "apply", "apply", "report"]      # the LAST layer only reports


def test_the_objects_key_is_read_and_validated(tmp_path, monkeypatch):
    from conftest import write_layers_file
    f = write_layers_file(tmp_path / "l.json", {"bronze": "x"}, diamond={"objects": "apply"}, bronze={"objects": "report"})
    monkeypatch.setattr(sl, "LAYERS_FILE", f)
    assert (sl.get_layer("bronze").objects, sl.get_layer("diamond").objects) == ("report", "apply")
    f = write_layers_file(tmp_path / "l2.json", {"bronze": "x"}, silver={"objects": "create"})
    monkeypatch.setattr(sl, "LAYERS_FILE", f)
    with pytest.raises(sl.LayerError, match='"objects" must be one of apply, report'):
        sl.load_layers()


def test_init_manifests_drafts_partition_children_with_the_step_04_naming(layers_file, tmp_path, monkeypatch):
    meta = tmp_path / "meta"
    meta.mkdir()
    with open(meta / "tables.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["owner", "table_name", "column_name"])
        w.writeheader()
        for t in ("EVENTS", "PLAIN"):
            w.writerow({"owner": "BSS01001", "table_name": t, "column_name": "ID"})
    with open(meta / "parts.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["owner", "table_name", "partition_name", "bound", "method", "key_columns", "partition_position"])
        w.writeheader()
        w.writerow({"owner": "BSS01001", "table_name": "EVENTS", "partition_name": "P2023", "bound": "TO_DATE('2024-01-01', 'YYYY-MM-DD')", "method": "RANGE",
                    "key_columns": "EVENTDATE", "partition_position": 1})
        w.writerow({"owner": "BSS01001", "table_name": "EVENTS", "partition_name": "P2024", "bound": "TO_DATE('2025-01-01', 'YYYY-MM-DD')", "method": "RANGE",
                    "key_columns": "EVENTDATE", "partition_position": 2})
    monkeypatch.setattr(lc, "META_TABLES_CSV", meta / "tables.csv")
    monkeypatch.setattr(lc, "META_CONSTRAINTS_CSV", meta / "none.csv")
    monkeypatch.setattr(lc, "META_PARTITIONS_CSV", meta / "parts.csv")
    monkeypatch.setattr(lc, "VSAM_OUTPUTS_DIR", tmp_path / "no_vsam")
    lc.init_manifests()
    from engine.core.sweep_common import child_name
    for layer in ("bronze", "silver", "gold", "diamond"):
        rows = sl.manifest_rows(layer, kinds=sl.KINDS)
        by = {(r["table"], r["kind"], r["parent"]) for r in rows}
        assert by == {("events", "partitioned", ""), ("plain", "table", ""),
                      (child_name("EVENTS", "P2023"), "partition", "bss01001.events"), (child_name("EVENTS", "P2024"), "partition", "bss01001.events"),
                      (child_name("EVENTS", "pdefault"), "partition", "bss01001.events")}            # + the DEFAULT partition Step 04 adds to a RANGE table without MAXVALUE
        assert {r["promote_mode"] for r in rows if r["table"] != "plain"} == {r["promote_mode"] for r in rows if r["table"] == "events"}
        assert {r["table"] for r in sl.read_manifest(layer)} == {"events", "plain"}                  # every existing consumer still sees parents only
    sl.validate_manifest_rows(sl.manifest_rows("bronze", kinds=sl.KINDS, include_disabled=True))


def test_partition_child_names_are_the_ones_step_04_generates():
    from track_oracle import oracle_04_generate_ddl as o4
    from engine.core.sweep_common import partition_child_names
    rows = [{"partition_name": "P1", "bound": "TO_DATE('2024-01-01','YYYY-MM-DD')", "method": "RANGE", "key_columns": "D"},
            {"partition_name": "P2", "bound": "TO_DATE('2025-01-01','YYYY-MM-DD')", "method": "RANGE", "key_columns": "D"}]
    _, _, step4 = o4.generate_partition_ddl("s", "events", rows)
    assert partition_child_names("events", rows) == step4 and step4[-1].endswith("pdefault")
    rows[1]["bound"] = "MAXVALUE"
    _, _, step4 = o4.generate_partition_ddl("s", "events", rows)
    assert partition_child_names("events", rows) == step4 and not step4[-1].endswith("pdefault")           # a MAXVALUE partition: no extra default


def test_accept_drafts_enables_appends_and_turns_a_colliding_oracle_row_into_model_output(layers_file, tmp_path):
    """7.4.2: layers accept-drafts (a .bak is kept; a model output that is also an Oracle row of silver changes THAT row)."""
    row = lambda t, s, tb, m="upsert", e=True: {"track": t, "schema": s, "table": tb, "promote_mode": m, "conflict_policy": "source_wins", "enabled": e, "kind": "table", "parent": ""}
    sl.write_manifest("silver", [row("oracle", "bcs", "bank"), row("oracle", "bcs", "account")], force=False)
    sl.write_manifest("gold", [row("oracle", "bcs", "account")], force=False)
    (tmp_path / "manifest").mkdir(exist_ok=True)
    fields = sl.MANIFEST_FIELDS
    for name, rows in (("silver_vsam_tables.draft.csv", [{"track": "vsam", "schema": "bss01104", "table": "stg_x_v", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": "false"}]),
                       ("model_output_tables.draft.csv", [{"track": "model_output", "schema": "bcs", "table": "bank", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": "false"},
                                                         {"track": "model_output", "schema": "bcs", "table": "rate_out", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": "false"}])):
        with open(tmp_path / "manifest" / name, "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=fields)
            w.writeheader()
            w.writerows(rows)
    dry = lc.accept_drafts(["silver"], dry_run=True)
    assert [a for a, _ in dry["silver"]].count("added") == 2 and not (tmp_path / "manifest" / "silver_tables.csv.bak").exists()
    got = lc.accept_drafts(["silver", "gold"])
    silver = {(r["track"], r["schema"], r["table"]) for r in sl.read_manifest("silver", include_disabled=True)}
    assert silver == {("model_output", "bcs", "bank"), ("oracle", "bcs", "account"), ("vsam", "bss01104", "stg_x_v"), ("model_output", "bcs", "rate_out")}
    assert any(a == "changed to model_output" for a, _ in got["silver"]) and (tmp_path / "manifest" / "silver_tables.csv.bak").exists()
    gb = {(r["track"], r["schema"], r["table"]) for r in sl.read_manifest("gold", include_disabled=True)}
    assert ("vsam", "bss01104", "stg_x_v") not in gb and ("model_output", "bcs", "rate_out") in gb          # the VSAM draft is silver only
    with pytest.raises(sl.LayerError, match="unknown or non-draft"):
        lc.accept_drafts(["bronze"])


def test_the_lists_are_in_manifest_and_the_rules_in_settings(tmp_path, monkeypatch):
    monkeypatch.setattr(sl, "LAYERS_FILE", sl.DEFAULT_LAYERS_FILE)
    lay = sl.load_layers()[2]
    assert sl.DEFAULT_LAYERS_FILE == c.BASE_DIR / "settings" / "sweep_layers.json" and sl.manifest_dir() == c.BASE_DIR / "manifest"
    assert (lay.manifest_path, lay.objects_path) == (c.BASE_DIR / "manifest/gold_tables.csv", c.BASE_DIR / "manifest/gold_objects.csv")
    monkeypatch.setattr(sl, "LAYERS_FILE", tmp_path / "rules.json")               # SWEEP_LAYERS_FILE: the lists are next to that file
    assert lay.manifest_path == tmp_path / "manifest/gold_tables.csv" and sl.manifest_dir() == tmp_path / "manifest"
