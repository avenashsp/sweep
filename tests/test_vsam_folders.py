"""7.0.0: VSAM Step 02 folder discovery (files directly under the S3 prefix) and the clear stop when nothing is found."""
import os
import subprocess
import sys
import types


import sweep
import track_vsam.common_config as cc
import track_vsam.vsam_02_inventory as inv


class _Paginator:
    def __init__(self, calls, prefixes, keys):
        self.calls, self.prefixes, self.keys = calls, prefixes, keys

    def paginate(self, **kw):
        self.calls.append(kw)
        if kw.get("Delimiter"):
            yield {"CommonPrefixes": [{"Prefix": kw["Prefix"] + p + "/"} for p in self.prefixes]}
        else:
            yield {"Contents": [{"Key": k, "Size": 1, "ETag": "e"} for k in self.keys if k.startswith(kw["Prefix"])]}


def _fake_boto3(monkeypatch, prefixes=(), keys=()):
    calls = []
    client = types.SimpleNamespace(get_paginator=lambda name: _Paginator(calls, prefixes, keys))
    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(client=lambda *a, **k: client))
    return calls


def test_an_s3_path_without_sub_folders_is_scanned_directly_not_replaced_by_the_repo_folders(monkeypatch):
    monkeypatch.delenv("VSAM_FOLDERS", raising=False)
    _fake_boto3(monkeypatch)
    assert cc.get_vsam_folders("s3://bucket/vsam-csv-files/") == [""]               # not data_models, docs, engine, ...


def test_sub_folders_under_the_s3_path_are_used_and_vsam_folders_overrides(monkeypatch):
    monkeypatch.delenv("VSAM_FOLDERS", raising=False)
    _fake_boto3(monkeypatch, prefixes=("batch1", "batch2"))
    assert cc.get_vsam_folders("s3://bucket/vsam-csv-files/") == ["batch1", "batch2"]
    monkeypatch.setenv("VSAM_FOLDERS", "x, y")
    assert cc.get_vsam_folders("s3://bucket/vsam-csv-files/") == ["x", "y"]


def test_without_an_s3_path_the_local_folders_are_still_the_fallback(monkeypatch, tmp_path):
    monkeypatch.delenv("VSAM_FOLDERS", raising=False)
    (tmp_path / "batch").mkdir()
    monkeypatch.setattr(cc, "BASE", tmp_path)
    assert cc.get_vsam_folders(None) == ["batch"]


def test_the_folder_of_the_prefix_itself_lists_the_prefix_without_a_double_slash(monkeypatch):
    calls = _fake_boto3(monkeypatch, keys=["vsam-csv-files/FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", "vsam-csv-files/readme.txt", "other/a.csv"])
    found = inv.discover_s3_files("s3://bucket/vsam-csv-files", [""])
    assert calls[0]["Prefix"] == "vsam-csv-files/"
    assert [f.name for _, f in found] == ["FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv"]
    calls.clear()
    inv.discover_s3_files("s3://bucket/vsam-csv-files/", ["batch"])
    assert calls[0]["Prefix"] == "vsam-csv-files/batch/"


def test_step_02_stops_with_a_clear_message_when_no_vsam_file_exists(tmp_path):
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "bronze_tables.csv").write_text("a,b\n1,2\n")                 # a file that is not a VSAM file (unparseable name)
    env = dict(os.environ, VSAM_BASE=str(tmp_path / "data"), PYTHONPATH=str(sweep.BASE_DIR))
    r = subprocess.run([sys.executable, "-m", "track_vsam.vsam_02_inventory"], cwd=sweep.BASE_DIR, env=env, capture_output=True, text=True)
    out = r.stdout + r.stderr
    assert r.returncode == 1 and "No VSAM CSV files found" in out and "KeyError" not in out and "Traceback" not in out
