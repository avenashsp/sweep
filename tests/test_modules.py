import importlib
import subprocess
import sys

import pytest

import sweep

ENGINE = {
    "core": ["sweep_common", "sweep_platform", "sweep_audit", "sweep_targeting", "sweep_merge", "sweep_ddlfrag", "sweep_streaming"],
    "pipeline": ["sweep_layers", "sweep_layer_cmds", "sweep_loadpipe", "sweep_delta", "sweep_promote", "sweep_s3meta", "sweep_objects"],
    "evolution": ["sweep_fe_ddl", "sweep_fe_release", "sweep_fe_rules", "sweep_models", "sweep_migrate"],
    "checks": ["sweep_reconcile", "sweep_validate"],
    "monitor": ["sweep_bg", "sweep_jobs", "sweep_metrics", "sweep_dashboard", "sweep_format", "sweep_schedule"],
}
MODULES = [
    "sweep", "make_package", "engine", *[f"engine.{cat}" for cat in ENGINE], *[f"engine.{cat}.{m}" for cat, mods in ENGINE.items() for m in mods],
    "track_oracle.oracle_07_parser", "track_oracle.oracle_08_audit", "track_oracle.oracle_08_catalog",
    "track_vsam.common_config", "track_vsam.common_mapping", "track_vsam.common_records", "track_vsam.common_copybook",
    "track_vsam.common_schema", "track_vsam.common_files", "track_vsam.common_types", "track_vsam.vsam_common",
] + [f"track_oracle.{m}" for m in sweep.ORACLE_STEPS] + [f"track_vsam.{m}" for m in sweep.VSAM_STEPS]


@pytest.mark.parametrize("name", MODULES)
def test_module_imports(name):
    importlib.import_module(name)


@pytest.mark.parametrize("name", sweep.ORACLE_STEPS + sweep.VSAM_STEPS)
def test_step_runs_as_module_and_shows_help(name):
    track = name.split("_")[0]
    r = subprocess.run([sys.executable, "-m", f"track_{track}.{name}", "--help"], cwd=sweep.BASE_DIR,
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


def test_vsam_common_facade_still_exports_what_the_steps_import():
    import ast
    import glob
    import track_vsam.vsam_common as facade
    needed = set()
    for f in glob.glob(str(sweep.BASE_DIR / "**" / "*.py"), recursive=True):
        for node in ast.walk(ast.parse(open(f).read())):
            if isinstance(node, ast.ImportFrom) and node.module == "track_vsam.vsam_common":
                needed |= {a.name for a in node.names}
    assert needed and not [n for n in needed if not hasattr(facade, n)]


def test_sweep_bg_facade_exports():
    import engine.monitor.sweep_bg as sweep_bg
    for n in ("start_background_job", "list_jobs", "stop_jobs", "tail_logs", "print_status", "monitor_live",
              "render_dashboard", "is_pid_alive"):
        assert callable(getattr(sweep_bg, n))


def test_the_repository_layout_engine_tracks_and_root_files():
    root = sweep.BASE_DIR
    for cat, mods in ENGINE.items():
        assert (root / "engine" / cat / "__init__.py").exists()
        for m in mods:
            assert (root / "engine" / cat / f"{m}.py").exists() and not (root / f"{m}.py").exists()        # moved, not copied
    for p in ("sweep.py", "make_package.py", "sweep_stream.sh", "settings/sweep_layers.json", "manifest/README.md", "README.md", "pyproject.toml", "engine/__init__.py",
              "track_oracle/__init__.py", "track_vsam/__init__.py"):
        assert (root / p).exists(), p
    for gone in ("oracle", "vsam", "tools"):
        assert not (root / gone).exists(), gone
    from engine.core import sweep_common
    assert sweep_common.BASE_DIR == root and sweep_common.STREAM_SCRIPT == root / "sweep_stream.sh" and sweep_common.STREAM_SCRIPT.exists()
    assert sweep_common.ORACLE_DIR == root / "track_oracle" and sweep_common.VSAM_DIR == root / "track_vsam"
    import engine.monitor.sweep_jobs as jobs
    assert jobs.RUNNER_SCRIPT == root / "engine" / "monitor" / "sweep_bg.py" and jobs.RUNNER_SCRIPT.exists()


def test_make_package_reads_the_version_from_the_engine():
    import make_package
    from engine.core import sweep_common
    assert make_package.version() == sweep_common.__version__
