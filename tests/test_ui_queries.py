"""Database reads of the web UI run side by side with the right settings per layer; files are shown by name with the full path behind it."""
import threading
import time
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

import sweep_ui as ui

NAMES = ("bronze", "silver", "gold", "diamond")


@pytest.fixture()
def fake_db(monkeypatch):
    """Every query takes 0.2 s; the settings are process-wide while use_layer is active, as in the engine."""
    now = {"db": None}
    seen = {"calls": [], "running": 0, "most": 0}
    lock = threading.Lock()

    @contextmanager
    def use_layer(ly):
        assert now["db"] is None                              # never two layers at once
        now["db"] = ly.name
        time.sleep(0.005)
        yield
        now["db"] = None

    def run(args, env=None, what="", timeout=None):
        with lock:
            seen["running"] += 1
            seen["most"] = max(seen["most"], seen["running"])
            seen["calls"].append((args[0], env["db"], env["o"], timeout))
        time.sleep(0.2)
        with lock:
            seen["running"] -= 1
        if args[0] == "diamond":
            raise RuntimeError("app is down")
        return SimpleNamespace(stdout="n,schema,table,kind,est_rows,size_bytes\n1,s,t,r,5,6\n")
    monkeypatch.setattr(ui, "_layers", lambda: [SimpleNamespace(extra=False, name=n, database=n, allow_ddl=True, upstream=None) for n in NAMES])
    monkeypatch.setattr(ui, "use_layer", use_layer)
    monkeypatch.setattr(ui, "has_db_auth", lambda: True)
    monkeypatch.setattr(ui, "psql_base_args", lambda db: [now["db"], db])
    monkeypatch.setattr(ui, "psql_env", lambda options=None: {"db": now["db"], "o": options})
    monkeypatch.setattr(ui, "run_subprocess_checked", run)
    return seen


def test_layers_are_read_at_the_same_time_with_their_own_settings(fake_db):
    t0 = time.time()
    d = ui.overview_tables()
    assert time.time() - t0 < 0.6 and fake_db["most"] == 4                # one after the other: 0.8 s
    assert sorted(c[0] for c in fake_db["calls"]) == sorted(NAMES) and all(c[0] == c[1] and "read_only=on" in c[2] and c[3] == 75 for c in fake_db["calls"])
    assert d["errors"] == {"diamond": "app is down"} and d["tables"][0]["silver"] == {"rows": 5, "size": 6}


def test_queries_are_limited(fake_db):
    ui._par(*[lambda: ui.q("bronze", "SELECT 1") for _ in range(12)])
    assert fake_db["most"] == 8 and len(fake_db["calls"]) == 12


def test_files_show_their_name_and_keep_the_full_path():
    for ds in ("load_log", "attempts", "rejects"):
        assert [c["kind"] for c in ui.DATASETS[ds]["cols"] if c["k"] == "uri"] == ["s3"]
    d = ui.demo_loadtime({"by": "file"})
    assert d["cols"][1]["kind"] == "s3" and d["chart"][0]["uri"].startswith("s3://") and "s3://" not in d["chart"][0]["label"]
    assert ui.demo_data_page({"ds": "load_log", "_export": "1"})["rows"][0]["uri"].startswith("s3://")      # CSV
    assert ui.demo_data_page({"ds": "load_log", "q": "vsam-migration-qa/fdicswp"})["rows"]                         # search in the path
