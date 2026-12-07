"""7.6.0: Step 01 reads quoted schema-qualified types, inline PRIMARY KEY / UNIQUE / REFERENCES and warns about a column it cannot read."""
import track_oracle.oracle_01_extract_mtd as m

DDL = '''CREATE TABLE "A"."T" (
  "ID" NUMBER PRIMARY KEY,
  "X" "SYS"."XMLTYPE",
  "Y" SYS.XMLTYPE,
  "C" VARCHAR2(5) CONSTRAINT UQ_C UNIQUE NOT NULL,
  "P" NUMBER CONSTRAINT FK_P REFERENCES "A"."PARENT" ("ID"),
  "N" NUMBER NOT NULL,
  "I" NUMBER GENERATED ALWAYS AS IDENTITY NOT NULL
);'''


def test_schema_qualified_type_inline_keys_and_not_null():
    t = m.parse_table_ddl(DDL)
    cols = {c["column_name"]: c for c in t["columns"]}
    assert [cols[x]["data_type"] for x in ("X", "Y")] == ["XMLTYPE", "XMLTYPE"]          # no longer dropped / typed SYS
    assert cols["ID"]["is_pk"] == "Y" and cols["ID"]["nullable"] == "N"
    cons = {(c["ctype"], c["columns"]): c for c in t["constraints"]}
    assert ("P", "ID") in cons and cons[("U", "C")]["constraint_name"] == "UQ_C"
    fk = cons[("R", "P")]
    assert (fk["constraint_name"], fk["ref_owner"], fk["ref_table"], fk["ref_columns"]) == ("FK_P", "A", "PARENT", "ID")
    nn = {r["columns"] for r in m.inline_not_null_rows(t)}
    assert nn == {"C", "N"}                                  # not the primary key column, not the identity column


def test_an_unreadable_column_is_warned_about_not_dropped_silently(grab):
    log = grab(m.logger)
    t = m.parse_table_ddl('CREATE TABLE "A"."T" ("ID" NUMBER, "Z" ??? bad);')
    assert [c["column_name"] for c in t["columns"]] == ["ID"]
    assert any("column definition not understood" in x for x in log)
