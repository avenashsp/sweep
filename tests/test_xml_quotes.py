"""8.04: Oracle writes an XMLTYPE value as a quoted CSV field WITHOUT doubling the inner quotes; the loader repairs such a field (a column named
xmlnode or of type xml) in the stream, for every load path, and leaves every other file untouched."""
import csv
import io
import subprocess
import sys
from pathlib import Path

import pytest

import engine.core.sweep_common as c
from engine.core import sweep_csvfix as fx
from engine.core.sweep_streaming import stream_argv
from track_oracle import oracle_06_load_data as o6
from track_oracle import oracle_06_pipeline as pl

ROOT = Path(__file__).resolve().parent.parent
XML1 = '<?xml version="1.0"?>\n<dataroot>\n  <a b="1">x</a>\n</dataroot>\n'
XML2 = '<r k="v"/>'
BAD = f'"XMLNODE","FILENAME"\n"{XML1}","one.xml"\n"{XML2}","two.xml"\n"<plain/>","three.xml"\n'      # inner quotes NOT doubled, as Oracle sends it


# ------------------------------------------------------------------ the repair itself (no database)
def _rows(text):
    return list(csv.reader(io.StringIO(text, newline="")))


def test_the_inner_quotes_of_the_xml_field_are_doubled_and_the_field_ends_at_the_real_comma():
    out = "".join(fx.filter_lines(BAD.splitlines(True), {0}, 2))
    rows = _rows(out)
    assert rows[1] == [XML1, "one.xml"] and rows[2] == [XML2, "two.xml"] and rows[3] == ["<plain/>", "three.xml"]


def test_a_correct_file_passes_unchanged_whatever_the_columns():
    good = '"a","b ""q"" c","multi\nline"\n1,,"x,y"\n'
    assert "".join(fx.filter_lines(good.splitlines(True), {0, 1, 2}, 3)) == good
    escaped = '"<a b=""1""/>","f"\n'                                             # an exporter that DOES double the quotes
    assert "".join(fx.filter_lines(escaped.splitlines(True), {0}, 2)) == escaped


def test_the_xml_field_in_the_last_column_and_in_the_middle():
    last = '"id","XMLNODE"\n"7","<x a="1"/>"\n'
    assert _rows("".join(fx.filter_lines(last.splitlines(True), {1}, 2)))[1] == ["7", '<x a="1"/>']
    mid = '"id","XMLNODE","n"\n"7","<x a="1"/>","z"\n'
    assert _rows("".join(fx.filter_lines(mid.splitlines(True), {1}, 3)))[1] == ["7", '<x a="1"/>', "z"]


def test_positions_follow_the_name_or_the_type():
    cols = {"xmlnode": {"type": "text"}, "doc": {"type": "xml"}, "other": {"type": "text"}}
    assert fx.xml_field_positions(["xmlnode", "doc", "other"], cols) == [0, 1]
    assert fx.xml_field_positions(["other"], cols) == []
    assert fx.xml_field_positions(["d"], cols, {"doc": "d"}) == [0]                      # renamed by an FE rule: the table column decides


def test_stream_argv_is_the_plain_stream_unless_a_field_is_xml():
    assert stream_argv("s3://b/k")[0] == "bash"
    argv = stream_argv("s3://b/k", xml_cols=[0, 2], ncols=3)
    assert argv[1].endswith("sweep_csvfix.py") and "0,2" in argv and argv[argv.index("--") + 1] == "bash"


def test_the_command_line_filter_returns_the_exit_code_of_the_stream(tmp_path):
    f = tmp_path / "in.csv"
    f.write_bytes(BAD.encode())
    r = subprocess.run([sys.executable, str(ROOT / "engine/core/sweep_csvfix.py"), "--xml-cols", "0", "--ncols", "2", "--", "cat", str(f)], capture_output=True)
    assert r.returncode == 0 and _rows(r.stdout.decode())[1] == [XML1, "one.xml"]
    r = subprocess.run([sys.executable, str(ROOT / "engine/core/sweep_csvfix.py"), "--xml-cols", "0", "--ncols", "2", "--", "false"], capture_output=True)
    assert r.returncode == 1


# ------------------------------------------------------------------ loads (PostgreSQL)
@pytest.fixture()
def db(pg_db):
    o6.META_CACHE.clear()
    o6.PK_CACHE.clear()
    pl.ensure_reject_table()
    c.run_psql("CREATE SCHEMA IF NOT EXISTS sweep_stage")
    yield


def _t(schema, table, ddl):
    c.run_psql(f'CREATE SCHEMA IF NOT EXISTS "{schema}"; DROP TABLE IF EXISTS "{schema}"."{table}" CASCADE; CREATE TABLE "{schema}"."{table}" ({ddl});')


def _job(path, schema, table):
    return {"uri": str(path), "target_schema": schema, "target_table": table, "size_bytes": path.stat().st_size, "size_mb": 0.01,
            "filename": path.name, "file_format": "gzip"}


def _load(gz_file, text, schema, table, **kw):
    o6.META_CACHE.clear()
    return o6.load_single_file(_job(gz_file("audit.csv.gz", text), schema, table), worker_id=1, **kw)


def _check(schema, table):
    got = c.run_psql(f'SELECT count(*), count(*) FILTER (WHERE xmlnode::text LIKE \'<?xml version="1.0"?>%\' AND xmlnode::text LIKE \'%<a b="1">x</a>%\') '
                     f'FROM "{schema}"."{table}"', tuples_only=True, unaligned=True)
    assert got == "3|1", got


@pytest.mark.integration
def test_the_file_of_the_report_loads_into_an_xml_column_staged(db, gz_file):
    _t("xq", "t1", "xmlnode xml, filename text")
    o = _load(gz_file, BAD, "xq", "t1")
    assert o.status == "SUCCESS", o
    _check("xq", "t1")


@pytest.mark.integration
def test_the_same_file_loads_chunked_with_a_key_in_delta_batches_and_fast_bulk(db, gz_file):
    _t("xq", "t2", "xmlnode xml, filename text primary key")
    o = _load(gz_file, BAD, "xq", "t2", chunk_rows=1, chunk_min_mb=0, delta_rows=2)
    assert o.status == "SUCCESS", o
    _check("xq", "t2")
    _t("xq", "t3", "xmlnode xml, filename text")
    o = _load(gz_file, BAD, "xq", "t3", chunk_rows=1, chunk_min_mb=0)                    # chunked, one transaction
    assert o.status == "SUCCESS", o
    _check("xq", "t3")
    _t("xq", "t4", "xmlnode xml, filename text")
    o = _load(gz_file, BAD, "xq", "t4", fast_bulk=True)                                  # direct COPY into a bare table
    assert o.status == "SUCCESS", o
    _check("xq", "t4")


@pytest.mark.integration
def test_a_column_named_xmlnode_of_type_text_is_repaired_too_and_other_files_are_untouched(db, gz_file):
    _t("xq", "t5", "xmlnode text, filename text")
    assert _load(gz_file, BAD, "xq", "t5").status == "SUCCESS"
    assert c.run_psql("SELECT xmlnode FROM xq.t5 WHERE filename = 'two.xml'", tuples_only=True, unaligned=True) == XML2
    _t("xq", "t6", "a text, b text")
    assert _load(gz_file, 'A,B\n"x ""q"" y",2\n', "xq", "t6").status == "SUCCESS"
    assert c.run_psql("SELECT a FROM xq.t6", tuples_only=True, unaligned=True) == 'x "q" y'
