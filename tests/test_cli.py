import subprocess
import sys

import sweep


def test_step_builds_module_command():
    cmd = sweep.step("oracle", "oracle_06_load_data", "--workers", 4)
    assert cmd == [sys.executable, "-m", "track_oracle.oracle_06_load_data", "--workers", "4"]


def test_pipeline_orders_cover_every_script():
    assert len(sweep.ORACLE_STEPS) == 8 and len(sweep.VSAM_STEPS) == 7
    for m in sweep.ORACLE_STEPS + sweep.VSAM_STEPS:
        track = m.split("_")[0]
        assert (sweep.BASE_DIR / f"track_{track}" / f"{m}.py").exists()


def test_run_pipeline_stops_at_first_failure(tmp_path, capsys):
    marker = tmp_path / "ran3"
    ok = [sys.executable, "-c", "pass"]
    bad = [sys.executable, "-c", "import sys; sys.exit(7)"]
    never = [sys.executable, "-c", f"open(r'{marker}', 'w').write('x')"]
    assert sweep.run_pipeline("T", [ok, bad, never]) == 7
    assert not marker.exists()
    assert "Aborting pipeline" in capsys.readouterr().out
    assert sweep.run_pipeline("T", [ok, ok]) == 0


def test_child_env_puts_repo_root_first(monkeypatch):
    monkeypatch.setenv("PYTHONPATH", "/somewhere")
    assert sweep.child_env()["PYTHONPATH"].split(":")[0] == str(sweep.BASE_DIR)


def test_cli_version_and_help_run():
    for args in (["--version"], ["oracle", "--help"], ["vsam", "load-data", "--help"], ["run-all", "--help"]):
        r = subprocess.run([sys.executable, "sweep.py", *args], cwd=sweep.BASE_DIR, capture_output=True, text=True)
        assert r.returncode == 0, (args, r.stderr)
    assert "v7." in subprocess.run([sys.executable, "sweep.py", "--version"], cwd=sweep.BASE_DIR,
                                   capture_output=True, text=True).stdout


def test_vsam_load_flags_are_exposed():
    out = subprocess.run([sys.executable, "sweep.py", "vsam", "load-data", "--help"], cwd=sweep.BASE_DIR,
                         capture_output=True, text=True).stdout
    assert "--force-truncate" in out and "--dry-run" in out


def test_dead_patch_commands_are_gone():
    out = subprocess.run([sys.executable, "sweep.py", "oracle", "--help"], cwd=sweep.BASE_DIR,
                         capture_output=True, text=True).stdout
    assert "patch" not in out


def test_oracle_load_data_forwards_the_chunk_flags_to_the_load_module(monkeypatch):
    seen = []
    monkeypatch.setattr(sweep, "run_or_bg", lambda name, cmd, bg=False: seen.append((name, cmd)))
    monkeypatch.setattr(sys, "argv", ["sweep.py", "oracle", "load-data", "--layer", "bronze", "--chunk-rows", "1000", "--chunk-min-mb", "12.5", "--fast-bulk"])
    monkeypatch.setenv("SWEEP_LAYERS_FILE", str(sweep.BASE_DIR / "sweep_layers.json"))
    try:
        sweep.main()
    except SystemExit:
        pass
    name, cmd = seen[-1]
    assert name == "oracle_06_load_data"
    assert cmd[cmd.index("--chunk-rows") + 1] == "1000" and cmd[cmd.index("--chunk-min-mb") + 1] == "12.5" and "--fast-bulk" in cmd
    seen.clear()
    monkeypatch.setattr(sys, "argv", ["sweep.py", "oracle", "load-data", "--layer", "bronze"])
    try:
        sweep.main()
    except SystemExit:
        pass
    assert "--chunk-rows" not in seen[-1][1] and "--chunk-min-mb" not in seen[-1][1]                  # defaults come from the load module
    out = subprocess.run([sys.executable, "sweep.py", "oracle", "load-data", "--help"], cwd=sweep.BASE_DIR, capture_output=True, text=True).stdout
    assert "--chunk-rows" in out and "--chunk-min-mb" in out


def test_layers_subcommands_sync_manifests_and_apply_objects_parse_and_chain_has_skip_objects(capsys):
    import pytest
    for argv, key in ((["layers", "sync-manifests", "--layer", "silver"], "silver"), (["layers", "sync-manifests", "--all-layers"], None)):
        out = subprocess.run([sys.executable, str(sweep.BASE_DIR / "sweep.py")] + argv + ["--help"], capture_output=True, text=True)
        assert out.returncode == 0 and "sync-manifests" in out.stdout
    out = subprocess.run([sys.executable, str(sweep.BASE_DIR / "sweep.py"), "layers", "apply-objects", "--help"], capture_output=True, text=True)
    assert out.returncode == 0 and "--objects" in out.stdout and "--dry-run" in out.stdout and "--layer" in out.stdout
    out = subprocess.run([sys.executable, str(sweep.BASE_DIR / "sweep.py"), "chain", "--help"], capture_output=True, text=True)
    assert "--skip-objects" in out.stdout
    assert pytest is not None


def test_staging_flags_are_on_load_data_promote_and_chain_and_layers_cleanup_stage_parses():
    for argv in (["oracle", "load-data"], ["vsam", "load-data"], ["promote"], ["chain"]):
        out = subprocess.run([sys.executable, "sweep.py", *argv, "--help"], cwd=sweep.BASE_DIR, capture_output=True, text=True)
        assert out.returncode == 0 and "--staging {auto,cluster,temp}" in out.stdout and "--staging-min-mb" in out.stdout, argv
    out = subprocess.run([sys.executable, "sweep.py", "layers", "cleanup-stage", "--help"], cwd=sweep.BASE_DIR, capture_output=True, text=True)
    assert out.returncode == 0 and "--all-layers" in out.stdout and "--dry-run" in out.stdout and "--lock-timeout" in out.stdout and "--layer" in out.stdout


def test_the_staging_flags_are_forwarded_to_the_load_steps_flag_beats_env_beats_default(monkeypatch):
    import engine.pipeline.sweep_loadpipe as lp
    seen = []
    monkeypatch.setattr(sweep, "run_or_bg", lambda name, cmd, bg=False: seen.append((name, cmd)))
    monkeypatch.setenv("SWEEP_LAYERS_FILE", str(sweep.BASE_DIR / "sweep_layers.json"))
    for track, name in (("oracle", "oracle_06_load_data"), ("vsam", "vsam_06_load_data")):
        monkeypatch.setattr(sys, "argv", ["sweep.py", track, "load-data", "--layer", "bronze", "--staging", "cluster", "--staging-min-mb", "12.5"])
        try:
            sweep.main()
        except SystemExit:
            pass
        n, cmd = seen[-1]
        assert n == name and cmd[cmd.index("--staging") + 1] == "cluster" and cmd[cmd.index("--staging-min-mb") + 1] == "12.5"
    monkeypatch.setattr(sys, "argv", ["sweep.py", "oracle", "load-data", "--layer", "bronze"])
    try:
        sweep.main()
    except SystemExit:
        pass
    assert "--staging" not in seen[-1][1] and "--staging-min-mb" not in seen[-1][1]              # nothing given: env / default are applied inside the step
    monkeypatch.setenv("SWEEP_STAGING", "temp")
    assert lp.staging_settings(None, None)[0] == "temp" and lp.staging_settings("cluster", None)[0] == "cluster"


def test_promote_and_chain_pass_the_staging_options_on(monkeypatch):
    import engine.pipeline.sweep_promote as sp
    got = {}
    monkeypatch.setattr(sp, "promote", lambda *a, **kw: (got.__setitem__("promote", kw), ([], 0))[1])
    monkeypatch.setattr(sp, "run_chain", lambda **kw: got.__setitem__("chain", kw) or 0)
    monkeypatch.setattr(sys, "argv", ["sweep.py", "promote", "--from", "bronze", "--to", "silver", "--staging", "temp", "--staging-min-mb", "3"])
    try:
        sweep.main()
    except SystemExit:
        pass
    assert got["promote"]["staging"] == "temp" and got["promote"]["staging_min_mb"] == 3
    monkeypatch.setattr(sys, "argv", ["sweep.py", "chain", "--skip-load", "--staging", "cluster", "--staging-min-mb", "9"])
    try:
        sweep.main()
    except SystemExit:
        pass
    assert got["chain"]["staging"] == "cluster" and got["chain"]["staging_min_mb"] == 9


def test_force_pk_is_accepted_by_vsam_apply_ddl_load_data_and_both_run_all_commands_and_forwarded(monkeypatch):
    for argv in (["vsam", "apply-ddl"], ["vsam", "load-data"], ["vsam", "run-all"], ["run-all"]):
        out = subprocess.run([sys.executable, "sweep.py", *argv, "--help"], cwd=sweep.BASE_DIR, capture_output=True, text=True)
        assert out.returncode == 0 and "--force-pk" in out.stdout, argv
    seen = []
    monkeypatch.setattr(sweep, "run_or_bg", lambda name, cmd, bg=False: seen.append((name, cmd)))
    monkeypatch.setenv("SWEEP_LAYERS_FILE", str(sweep.BASE_DIR / "sweep_layers.json"))
    for argv, name in ((["vsam", "apply-ddl", "--layer", "bronze", "--force-pk"], "vsam_05_apply_ddl"), (["vsam", "load-data", "--layer", "bronze", "--force-pk"], "vsam_06_load_data")):
        monkeypatch.setattr(sys, "argv", ["sweep.py", *argv])
        try:
            sweep.main()
        except SystemExit:
            pass
        assert seen[-1][0] == name and "--force-pk" in seen[-1][1]
    monkeypatch.setattr(sys, "argv", ["sweep.py", "vsam", "apply-ddl", "--layer", "bronze"])
    try:
        sweep.main()
    except SystemExit:
        pass
    assert "--force-pk" not in seen[-1][1]                                                        # default: today's rule
