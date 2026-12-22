"""8.17: views of a _code schema - only the base tables of FROM / JOIN get the data schema, never a column that has a table's name."""
import pytest

import engine.core.sweep_common as c
from track_oracle import oracle_04_generate_ddl as o4

TABLES = {"accountaudit", "cusip", "status"}


def _view(body, header='"BSS01001_CODE"."V"'):
    return o4.translate_view_ddl("BSS01001_CODE", "V", f"CREATE OR REPLACE FORCE VIEW {header} AS\n{body};", known_tables=TABLES)


def test_columns_named_like_a_table_are_left_alone_in_the_column_list_and_the_select_list():
    sql = _view('SELECT a.auditid, cusip, a.cusip, status\nFROM accountaudit a, cusip c\nWHERE a.cusip = c.cusip',
                header='"BSS01001_CODE"."V" ("AUDITID", "CUSIP", "ACUSIP", "STATUS")')
    assert '("auditid", "cusip", "acusip", "status")' in sql
    assert "SELECT a.auditid, cusip, a.cusip, status\n" in sql
    assert 'FROM "bss01001".accountaudit a, "bss01001".cusip c\n' in sql
    assert sql.count('"bss01001".') == 2


@pytest.mark.parametrize("body,expected", [
    ('SELECT 1 FROM "CUSIP" c', 'FROM "bss01001"."cusip" c'),
    ('SELECT 1 FROM accountaudit a LEFT OUTER JOIN "STATUS" s ON s.id = a.id', 'JOIN "bss01001"."status" s'),
    ('SELECT 1 FROM (accountaudit a JOIN cusip c ON c.id = a.id), status s', 'FROM ("bss01001".accountaudit a JOIN "bss01001".cusip c ON c.id = a.id), "bss01001".status s'),
    ('SELECT (SELECT max(id) FROM status) m, cusip FROM (SELECT id, cusip FROM cusip) x', 'FROM "bss01001".status) m, cusip FROM (SELECT id, cusip FROM "bss01001".cusip) x'),
    ('SELECT 1 FROM accountaudit a WHERE a.id IN (1, 2) UNION SELECT 2 FROM cusip', 'UNION SELECT 2 FROM "bss01001".cusip'),
])
def test_tables_in_from_and_join_are_qualified(body, expected):
    assert expected in _view(body)


@pytest.mark.parametrize("body", [
    "SELECT EXTRACT(YEAR FROM status) FROM other.t",
    "SELECT 'from cusip, status' FROM other.t",
    "SELECT 1 FROM bss01001.cusip",
    "SELECT 1 FROM other.t WHERE a IS DISTINCT FROM status",
    "SELECT 1 FROM other.t -- from cusip",
    "WITH cusip AS (SELECT 1 AS id FROM other.t) SELECT id FROM cusip",
])
def test_nothing_else_is_qualified(body):
    assert '"bss01001".' not in _view(body)


@pytest.mark.integration
def test_the_translated_view_is_created_by_postgresql(pg_db):
    c.run_psql("CREATE SCHEMA bss01001; CREATE SCHEMA bss01001_code; CREATE TABLE bss01001.accountaudit (auditid int, cusip text, status text); "
               "CREATE TABLE bss01001.cusip (cusip text); CREATE TABLE bss01001.status (status text)")
    sql = _view('SELECT a.auditid, a.cusip, status\nFROM accountaudit a, "CUSIP" c\nWHERE a.cusip = c.cusip',
                header='"BSS01001_CODE"."V" ("AUDITID", "CUSIP", "STATUS")')
    c.run_psql(sql)
    assert c.run_psql("SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns "
                      "WHERE table_schema = 'bss01001_code' AND table_name = 'v'", tuples_only=True) == "auditid,cusip,status"
