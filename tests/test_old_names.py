"""8.40: the layer app is called diamond and the folder app/ is settings/. Files and stored names of an older version are taken over, nothing is overwritten."""
import os
import subprocess
import sys

import pytest

import engine.core.sweep_common as c
import engine.core.sweep_upgrade as up
import engine.evolution.sweep_fe_ddl as fd
import engine.evolution.sweep_migrate as sm
import engine.pipeline.sweep_layers as sl
import engine.pipeline.sweep_promote as sp
from chain_support import psql


def files(base):
    return sorted(p.relative_to(base).as_posix() for p in base.rglob("*") if p.is_file())


@pytest.fixture
def old(tmp_path, monkeypatch):
    """A repository folder of 8.39 after the update."""
    monkeypatch.delenv("SWEEP_SETTINGS_FILE", raising=False)
    for name, text in {"app/sweep_settings.env": "export PGHOST=h\n", "app/sweep_settings.env.bak.1": "b", "app/ui_users.json": "u", "app/sweep_key.pem": "k", "app/README.md": "old",
                       "app/logs/ui_audit.jsonl": "a\n", "app/logs/sweep_ui.pid": "999999999", "settings/README.md": "new", "layers/app_tables.csv": "t", "layers/app_objects.csv": "o",
                       "layers/app_tables.csv.bak": "tb", "layers/app_1_tables.additions.csv": "x", "layers/gold_tables.csv": "g", "track_oracle/outputs/pre_load/app/bcs_ddl.sql": "s",
                       "track_vsam/outputs/ddl_fragments/app/manifest.json": "{}"}.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text)
    (tmp_path / "app/sweep_key.pem").chmod(0o600)
    (tmp_path / "app").chmod(0o700)
    return tmp_path


def test_the_files_of_8_39_get_their_new_names_once(old):
    moved, left = up.take_over(old)
    assert left == [] and files(old) == [
        "app/README.md", "layers/app_1_tables.additions.csv", "layers/diamond_objects.csv", "layers/diamond_tables.csv", "layers/diamond_tables.csv.bak", "layers/gold_tables.csv",
        "settings/README.md", "settings/logs/ui_audit.jsonl", "settings/sweep_key.pem", "settings/sweep_settings.env", "settings/sweep_settings.env.bak.1", "settings/ui_users.json",
        "track_oracle/outputs/pre_load/diamond/bcs_ddl.sql", "track_vsam/outputs/ddl_fragments/diamond/manifest.json"]
    assert (old / "settings/README.md").read_text() == "new" and (old / "settings").stat().st_mode & 0o777 == 0o700
    assert (old / "settings/sweep_key.pem").stat().st_mode & 0o777 == 0o600
    text = "\n".join(up.report(moved))
    assert "Moved 5 file(s) from app/ to settings/" in text and "Renamed layers/app_tables.csv to layers/diamond_tables.csv" in text
    assert up.take_over(old) == ([], []) and not (old / "app/logs").exists()


def test_nothing_is_overwritten(old):
    (old / "settings/sweep_settings.env").write_text("mine")
    (old / "layers/diamond_tables.csv").write_text("mine")
    (old / "track_oracle/outputs/pre_load/diamond").mkdir()
    before = files(old)
    left = "\n".join(up.take_over(old)[1])
    assert (old / "settings/sweep_settings.env").read_text() == "mine" == (old / "layers/diamond_tables.csv").read_text() and (old / "app/sweep_settings.env").exists()
    assert (old / "layers/app_tables.csv").exists() and (old / "track_oracle/outputs/pre_load/app/bcs_ddl.sql").exists() and len(files(old)) == len(before) - 1      # - the pid file
    for name in ("app/sweep_settings.env", "layers/app_tables.csv", "track_oracle/outputs/pre_load/app"):
        assert f"{name} was not moved" in left


def test_a_running_old_ui_and_a_chosen_settings_path_keep_the_folder(old, monkeypatch):
    p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)", "sweep_ui.py"])
    try:
        (old / "app/logs/sweep_ui.pid").write_text(str(p.pid))
        moved, left = up.take_over(old)
        assert (old / "app/sweep_settings.env").exists() and "still running" in left[0] and all(o.startswith(("layers", "track")) for o, _ in moved)
        monkeypatch.setattr(c, "BASE_DIR", old)
        monkeypatch.setattr(c, "UPGRADE_LEFT", left)
        assert "sweep_ui.py --stop" in c.settings_problem()                    # a step must not start with half of its settings
    finally:
        p.kill()
        p.wait()
    monkeypatch.setenv("SWEEP_SETTINGS_FILE", str(old / "app/sweep_settings.env"))
    up.take_over(old)
    assert (old / "app/sweep_settings.env").exists() and (old / "settings/ui_users.json").exists()


def test_several_steps_at_the_same_time_move_every_file_once(old):
    code = f"import engine.core.sweep_upgrade as up; m, l = up.take_over({str(old)!r}); print(len(m), len(l))"
    ps = [subprocess.Popen([sys.executable, "-c", code], cwd=c.BASE_DIR, stdout=subprocess.PIPE, text=True) for _ in range(5)]
    out = [p.communicate(timeout=60)[0].split() for p in ps]
    assert all(p.returncode == 0 for p in ps) and sum(int(m) for m, _ in out) == 10 and all(left == "0" for _, left in out)
    assert (old / "settings/sweep_settings.env").read_text() == "export PGHOST=h\n"


def test_the_first_command_reads_the_moved_settings(old):
    code = ("import sys, pathlib, engine.core.sweep_upgrade as up; real = up.take_over; up.take_over = lambda b: real(sys.argv[1]); "
            "import engine.core.sweep_common as c; print(c.UPGRADED[0], c.UPGRADE_LEFT)")
    env = {k: v for k, v in os.environ.items() if k != "SWEEP_SETTINGS_FILE"}
    r = subprocess.run([sys.executable, "-c", code, str(old)], cwd=c.BASE_DIR, env=env, capture_output=True, text=True)
    assert r.returncode == 0 and "Moved 5 file(s) from app/ to settings/" in r.stderr and "Moved" not in r.stdout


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
