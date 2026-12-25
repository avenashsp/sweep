"""Layer names of older versions: FE files keep working, the error names the new one, migration 10 changes the stored names."""
import subprocess
import sys

import pytest

import engine.core.sweep_common as c
import engine.evolution.sweep_fe_ddl as fd
import engine.evolution.sweep_migrate as sm
import engine.pipeline.sweep_layers as sl
import engine.pipeline.sweep_promote as sp
from chain_support import psql


def test_old_layer_names_are_explained(tmp_path, monkeypatch):
    with pytest.raises(sl.LayerError, match="app is called diamond since 8.40"):
        sl.get_layer("app")
    with pytest.raises(sl.LayerError, match="app is called diamond since 8.40"):
        sp.run_chain(until="app")
    assert "reserved" in c.extra_name_problem("app") and c.extra_name_problem("app_1") is None
    for line, names in (("silver,gold,app", ("silver", "gold", "diamond")), ("silver,gold_backup,gold", ("silver", "gold", "diamond")), ("app", ("diamond",)), ("silver, gold", ("silver", "gold"))):
        f = tmp_path / "FE1_x.sql"
        f.write_text(f"-- sweep:layers {line}\nSELECT 1;\n")
        assert fd.parse_file(f).layers == names
    f = tmp_path / "l.json"
    f.write_text(sl.LAYERS_FILE.read_text().replace('"name": "diamond"', '"name": "app"'))
    with pytest.raises(sl.LayerError, match="diamond_tables.csv"):
        sl.load_layers(f)
    r = subprocess.run([sys.executable, "sweep.py", "layers", "reset-table", "--tables", "a.b", "--layers", "diamond", "--allow-app", "--dry-run"], cwd=c.BASE_DIR, capture_output=True, text=True)
    assert "unrecognized arguments" not in r.stderr                             # the old flag still works


@pytest.mark.integration
def test_migration_10_changes_the_stored_names(chain_env, capsys):
    import sweep
    env, ns = chain_env, __import__("argparse").Namespace
    db = env.dbs["diamond"]
    psql(db, "DELETE FROM sweep_ctl.schema_version WHERE version = 10; DELETE FROM sweep_ctl.layer_identity; INSERT INTO sweep_ctl.layer_identity (layer, copied_from) VALUES ('app', 'app'); "
             "INSERT INTO sweep_ctl.promote_log (run_id, source_layer, target_layer, target_schema, target_table, track, status) VALUES ('r', 'gold', 'app', 'app', 't', 'oracle', 'SUCCESS'); "
             "INSERT INTO sweep_ctl.load_history (track, layer, target_schema, target_table, status) VALUES ('oracle', 'app', 'app', 't', 'SUCCESS')")
    lay = sl.get_layer("diamond")
    assert "migrate --all-layers" in sl.identity_problem(lay, dbname=db)
    with pytest.raises(SystemExit):
        with sl.use_layer(lay):
            sl.verify_database(lay)
    assert sweep.cmd_migrate(ns(all_layers=True, layer=None, dry_run=True)) == 0 and "would apply 10" in capsys.readouterr().out
    assert psql(db, "SELECT layer FROM sweep_ctl.layer_identity") == "app"
    assert sweep.cmd_migrate(ns(all_layers=True, layer=None, dry_run=False)) == 0 and "diamond" in capsys.readouterr().out
    assert psql(db, "SELECT layer || copied_from FROM sweep_ctl.layer_identity") == "diamonddiamond" and sl.identity_problem(lay, dbname=db) is None
    assert psql(db, "SELECT target_layer || target_schema FROM sweep_ctl.promote_log") == "diamondapp"       # the schema app is a schema, not a layer
    assert psql(db, "SELECT layer || target_schema FROM sweep_ctl.load_history") == "diamondapp"
    assert sm.LATEST_VERSION == 10
