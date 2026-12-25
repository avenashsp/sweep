"""Shared pytest fixtures. Integration tests need a reachable PostgreSQL (PG* env vars) and psql."""
import os
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

pytest_plugins = ["chain_support"]     # the multi-database chain_env fixture

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

os.environ["SWEEP_SETTINGS_FILE"] = str(ROOT / "settings" / "absent_in_tests.env")      # before the first import: the tests never read the real settings file
os.environ.setdefault("PGDATABASE", "postgres")
import engine.core.sweep_common as sweep_common  # noqa: E402  (after sys.path setup)


def _pg_reachable():
    if not shutil.which(sweep_common.PSQL_BIN):
        return False
    if not sweep_common.has_db_auth():
        return False
    try:
        sweep_common.run_psql("SELECT 1", timeout=15, dbname="postgres")
        return True
    except RuntimeError:
        return False


@pytest.fixture(scope="session")
def pg_available():
    return _pg_reachable()


@pytest.fixture()
def pg_db(pg_available, monkeypatch):
    """A throw-away database with the SWEEP control schema applied; dropped afterwards."""
    if not pg_available:
        pytest.skip("PostgreSQL not reachable (set PGHOST/PGPORT/PGUSER/PGPASSWORD)")
    name = f"sweep_test_{uuid.uuid4().hex[:10]}"
    sweep_common.run_psql(f'CREATE DATABASE "{name}"', dbname="postgres")
    monkeypatch.setattr(sweep_common, "PGDATABASE", name)
    meta = ROOT / "sweep_meta.sql"
    sweep_common.run_psql(meta, is_file=True)
    import engine.evolution.sweep_migrate as sweep_migrate
    sweep_migrate.migrate_current_database()       # records schema version 1 like `sweep.py migrate`
    try:
        yield name
    finally:
        monkeypatch.undo()
        subprocess.run(
            [sweep_common.PSQL_BIN, "-X", "-w", "-h", sweep_common.PGHOST, "-p", str(sweep_common.PGPORT),
             "-U", sweep_common.PGUSER, "-d", "postgres", "-c",
             f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'],
            env=sweep_common.psql_env(), capture_output=True, text=True,
        )


@pytest.fixture()
def gz_file(tmp_path):
    """Factory writing a gzip CSV and returning its path."""
    import gzip

    def make(name, text):
        p = tmp_path / name
        with gzip.open(p, "wt", newline="", encoding="utf-8") as fh:
            fh.write(text)
        return p
    return make


def write_layers_file(path, databases, **overrides):
    """
    A sweep_layers.json for tests and a settings file next to it: {layer: database name}; per-layer overrides {layer: {key: value}}.
    SWEEP_SETTINGS_FILE points to it until the end of the test (fixture _settings_file).
    """
    import json
    names = ["bronze", "silver", "gold", "diamond"]
    layers = []
    for i, n in enumerate(names):
        entry = {"name": n, "upstream": names[i - 1] if i else None, "manifest": str(Path(path).parent / "manifest" / f"{n}_tables.csv"),
                 "allow_ddl": n in ("bronze", "silver"), "trigger_mode": "auto", "lock_timeout": "5s", "statement_timeout": "0",
                 "conflict_policy": "source_wins"}
        entry.update(overrides.get(n, {}))
        layers.append(entry)
    Path(path).write_text(json.dumps({"layers": layers}))
    settings = Path(path).parent / "sweep_settings.env"
    settings.write_text("".join(f"export PGDATABASE_{i}={databases.get(n, databases.get('bronze', 'x'))}\n" for i, n in enumerate(names, 1)))
    os.environ["SWEEP_SETTINGS_FILE"] = str(settings)
    return Path(path)


def layer_env(tmp_path, db_name, layer="bronze"):
    """Environment variables that make a step subprocess run on `layer` of a one-database test setup."""
    f = write_layers_file(tmp_path / "sweep_layers.json", {"bronze": db_name, "silver": db_name, "gold": db_name, "diamond": db_name})
    return {"SWEEP_LAYERS_FILE": str(f), "SWEEP_LAYER": layer, "SWEEP_SETTINGS_FILE": os.environ["SWEEP_SETTINGS_FILE"]}


_DB_VARS = ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGSSLMODE", "LAYER")


@pytest.fixture(autouse=True)
def _settings_file():
    """Undoes what a test changes in the connection settings (environment and module values), so that the next test on this worker starts clean."""
    mine = ("PG", "SWEEP_SETTINGS", "SWEEP_ENV_")
    before = {k: v for k, v in os.environ.items() if k.startswith(mine)}
    values = {n: getattr(sweep_common, n) for n in _DB_VARS}
    yield
    for k in [k for k in os.environ if k.startswith(mine) and k not in before]:
        del os.environ[k]
    os.environ.update(before)
    for n, v in values.items():
        setattr(sweep_common, n, v)


@pytest.fixture()
def grab():
    """grab(logger) -> list that collects that logger's messages (SWEEP loggers do not propagate to caplog)."""
    import logging
    attached = []

    def attach(logger):
        msgs = []

        class Handler(logging.Handler):
            def emit(self, record):
                msgs.append(record.getMessage())

        h = Handler()
        logger.addHandler(h)
        attached.append((logger, h))
        return msgs

    yield attach
    for lg, h in attached:
        lg.removeHandler(h)


@pytest.fixture(autouse=True)
def _no_real_data_models(tmp_path_factory, monkeypatch):
    """The data models of the repository need their own source tables: tests that do not test models see an empty models folder."""
    empty = tmp_path_factory.mktemp("no_data_models")
    monkeypatch.setenv("SWEEP_MODELS_DIR", str(empty))


@pytest.fixture(autouse=True)
def loader_session():
    """The loaders run as a loader session (sweep.loader = dcc_migration), like `sweep.py` sets it at the start of Step 06.
    A test that needs a plain session calls sweep_common.set_loader_tag("")."""
    sweep_common.set_loader_tag(sweep_common.TAG_LOADER)
    yield
    sweep_common.set_loader_tag("")


@pytest.fixture(autouse=True)
def _objects_ddl_dir(tmp_path, monkeypatch):
    """The per-object DDL files of `layers init-manifests` / `schema-obj` go to a temp folder, never into the repository's outputs."""
    monkeypatch.setenv("SWEEP_OBJECTS_DDL_DIR", str(tmp_path / "objects_ddl"))


@pytest.fixture(autouse=True)
def _no_real_fe_files(tmp_path, monkeypatch):
    """The tests never read the FE files of the repository's own fe_ddl/ folder (it holds the Database team's real files); a test that
    exercises FE files points `sweep_fe_ddl.FE_DIR` at its own folder."""
    import engine.evolution.sweep_fe_ddl as fd
    monkeypatch.setattr(fd, "FE_DIR", tmp_path / "no_fe_files")


def set_pkey(inputs_dir, copybook, pkey):
    """Writes the `pkey` cell of one copybook row of copybook_mapping in the test copy of vsam_master_mapping.xlsx."""
    import openpyxl
    path = Path(inputs_dir) / "vsam_master_mapping.xlsx"
    wb = openpyxl.load_workbook(path)
    ws = wb["copybook_mapping"]
    head = [str(c.value).strip().lower() if c.value is not None else "" for c in ws[1]]
    if "pkey" not in head:
        ws.cell(row=1, column=len(head) + 1, value="pkey")
        head.append("pkey")
    pi, ci = head.index("pkey") + 1, head.index("copybook") + 1
    for row in range(2, ws.max_row + 1):
        if str(ws.cell(row=row, column=ci).value or "").strip().upper() == copybook.upper():
            ws.cell(row=row, column=pi, value=pkey)
    wb.save(path)
