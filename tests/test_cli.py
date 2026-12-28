import subprocess
import sys

import sweep


def test_step_builds_module_command():
    cmd = sweep.step("oracle", "oracle_06_load_data", "--workers", 4)
    assert cmd == [sys.executable, "-m", "track_oracle.oracle_06_load_data", "--workers", "4"]


def test_pipeline_orders_cover_every_script():
    assert len(sweep.ORACLE_STEPS) == 8 and len(sweep.VSAM_STEPS) == 8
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
    assert "v8." in subprocess.run([sys.executable, "sweep.py", "--version"], cwd=sweep.BASE_DIR,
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
    monkeypatch.setenv("SWEEP_LAYERS_FILE", str(sweep.BASE_DIR / "settings" / "sweep_layers.json"))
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
    out = subprocess.run([sys.executable, str(sweep.BASE_DIR / "sweep.py"), "layers", "schema-obj", "--help"], capture_output=True, text=True)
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
    monkeypatch.setenv("SWEEP_LAYERS_FILE", str(sweep.BASE_DIR / "settings" / "sweep_layers.json"))
    for track, name in (("oracle", "oracle_06_load_data"), ("vsam", "vsam_07_load_data")):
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


def test_vsam_apply_obj_is_step_06_force_pk_is_gone_and_run_all_can_skip_it(monkeypatch):
    for argv in (["vsam", "apply-ddl"], ["vsam", "load-data"], ["vsam", "run-all"], ["run-all"]):
        out = subprocess.run([sys.executable, "sweep.py", *argv, "--help"], cwd=sweep.BASE_DIR, capture_output=True, text=True)
        assert out.returncode == 0 and "--force-pk" not in out.stdout, argv
    for argv in (["vsam", "run-all"], ["run-all"]):
        out = subprocess.run([sys.executable, "sweep.py", *argv, "--help"], cwd=sweep.BASE_DIR, capture_output=True, text=True)
        assert "--skip-load-obj" in out.stdout, argv
    out = subprocess.run([sys.executable, "sweep.py", "vsam", "load-obj", "--help"], cwd=sweep.BASE_DIR, capture_output=True, text=True)
    assert out.returncode == 0 and "--tables" in out.stdout and "--exclude" in out.stdout
    assert sweep.VSAM_STEPS.index("vsam_06_load_obj") == sweep.VSAM_STEPS.index("vsam_05_apply_ddl") + 1 < sweep.VSAM_STEPS.index("vsam_07_load_data")
    seen = []
    monkeypatch.setattr(sweep, "run_or_bg", lambda name, cmd, bg=False: seen.append((name, cmd)))
    monkeypatch.setenv("SWEEP_LAYERS_FILE", str(sweep.BASE_DIR / "settings" / "sweep_layers.json"))
    monkeypatch.setattr(sys, "argv", ["sweep.py", "vsam", "load-obj", "--layer", "bronze", "--tables", "a", "--exclude", "b"])
    try:
        sweep.main()
    except SystemExit:
        pass
    assert seen[-1][0] == "vsam_06_load_obj" and "--tables" in seen[-1][1] and "--exclude-tables" in seen[-1][1]
    assert "vsam_06_load_obj" not in sweep.vsam_steps(type("A", (), {"skip_load_obj": True})())
    assert "vsam_06_load_obj" in sweep.vsam_steps(type("A", (), {})())


def test_agile_mode_flag_is_on_inventory_type_gate_gen_ddl_and_both_run_all_commands_and_forwarded(monkeypatch):
    for argv in (["vsam", "inventory"], ["vsam", "type-gate"], ["vsam", "gen-ddl"], ["vsam", "run-all"], ["run-all"]):
        out = subprocess.run([sys.executable, "sweep.py", *argv, "--help"], cwd=sweep.BASE_DIR, capture_output=True, text=True)
        assert out.returncode == 0 and "--agile-mode {cpy,infer}" in out.stdout, argv
    seen = []
    monkeypatch.setattr(sweep, "run_or_bg", lambda name, cmd, bg=False: seen.append((name, cmd)))
    monkeypatch.setenv("SWEEP_LAYERS_FILE", str(sweep.BASE_DIR / "settings" / "sweep_layers.json"))
    for argv, name in ((["vsam", "inventory"], "vsam_02_inventory"), (["vsam", "type-gate"], "vsam_03_type_gate"), (["vsam", "gen-ddl", "--layer", "bronze"], "vsam_04_generate_ddl")):
        monkeypatch.setattr(sys, "argv", ["sweep.py", *argv, "--agile-mode", "infer"])
        try:
            sweep.main()
        except SystemExit:
            pass
        assert seen[-1][0] == name and seen[-1][1][seen[-1][1].index("--agile-mode") + 1] == "infer"
        monkeypatch.setattr(sys, "argv", ["sweep.py", *argv])
        try:
            sweep.main()
        except SystemExit:
            pass
        assert "--agile-mode" not in seen[-1][1]                                                  # nothing given: env / default are applied inside the step
    # run-all passes the mode to steps 02, 03 and 04 only
    runs = []
    monkeypatch.setattr(sweep, "pipeline_or_bg", lambda name, label, commands, bg_cmd, bg=False: runs.append((commands, bg_cmd)))
    for argv in (["vsam", "run-all", "--layer", "bronze"], ["run-all", "--track", "vsam", "--layer", "bronze"], ["run-all", "--track", "all"]):
        monkeypatch.setattr(sys, "argv", ["sweep.py", *argv, "--agile-mode", "infer"])
        try:
            sweep.main()
        except SystemExit:
            pass
        commands, bg_cmd = runs[-1]
        with_flag = [next((c for c in cmd if str(c).startswith("track_vsam.")), "") for cmd in commands if "--agile-mode" in cmd]
        assert sorted(with_flag) == ["track_vsam.vsam_02_inventory", "track_vsam.vsam_03_type_gate", "track_vsam.vsam_04_generate_ddl"], (argv, with_flag)
        assert bg_cmd[bg_cmd.index("--agile-mode") + 1] == "infer"
        for cmd in commands:                                                                      # 8.55: `run-all --track all` stopped at step 5 without --layer
            module = next((str(x).split(".")[1] for x in cmd if str(x).startswith("track_")), "")
            assert module not in sweep.DB_STEPS or cmd[cmd.index("--layer") + 1] == "bronze", (argv, module)


def test_agile_mode_env_is_used_by_the_steps_and_a_bad_value_exits_2(tmp_path):
    env = dict(__import__("os").environ, SWEEP_AGILE_MODE="fast", PYTHONPATH=str(sweep.BASE_DIR))
    for module in ("vsam_02_inventory", "vsam_03_type_gate", "vsam_04_generate_ddl"):
        r = subprocess.run([sys.executable, "-m", f"track_vsam.{module}", "--dry-run"], cwd=sweep.BASE_DIR, env=env, capture_output=True, text=True)
        assert r.returncode == 2 and "--agile-mode must be one of cpy, infer" in r.stdout + r.stderr, module
