"""7.0.0: Step 07 applies the indexes of partition children (kind=partition rows of the manifest) and attaches them to the parent index."""
import csv

import engine.core.sweep_common as sc
import engine.pipeline.sweep_layers as sl
import track_oracle.oracle_07_load_objects as lo
from conftest import layer_env

DDL = """CREATE SCHEMA IF NOT EXISTS bss1;
CREATE TABLE bss1.bad (id int, d date NOT NULL, acct int, PRIMARY KEY (id, d)) PARTITION BY RANGE (d);
CREATE TABLE bss1.bad_p1 PARTITION OF bss1.bad FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE bss1.bad_p2 PARTITION OF bss1.bad FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');
INSERT INTO bss1.bad VALUES (1, '2026-01-05', 7), (2, '2026-02-05', 8);
"""
INDEXES = """CREATE INDEX IF NOT EXISTS "idx_bad_acct" ON ONLY "bss1"."bad" ("acct", "d");
CREATE INDEX CONCURRENTLY IF NOT EXISTS "bad_p1_idx_bad_acct" ON "bss1"."bad_p1" ("acct", "d");
ALTER INDEX "bss1"."idx_bad_acct" ATTACH PARTITION "bss1"."bad_p1_idx_bad_acct";
CREATE INDEX CONCURRENTLY IF NOT EXISTS "bad_p2_idx_bad_acct" ON "bss1"."bad_p2" ("acct", "d");
ALTER INDEX "bss1"."idx_bad_acct" ATTACH PARTITION "bss1"."bad_p2_idx_bad_acct";
"""


def _setup(pg_db, tmp_path, monkeypatch, with_children=True):
    sc.run_psql(DDL)
    for k, v in layer_env(tmp_path, pg_db).items():
        monkeypatch.setenv(k, v)
    rows = [("oracle", "bss1", "bad", "upsert", "source_wins", "true", "partitioned", "")]
    if with_children:
        rows += [("oracle", "bss1", c, "upsert", "source_wins", "true", "partition", "bss1.bad") for c in ("bad_p1", "bad_p2")]
    mp = tmp_path / "manifest" / "bronze_tables.csv"
    mp.parent.mkdir(exist_ok=True)
    with open(mp, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["track", "schema", "table", "promote_mode", "conflict_policy", "enabled", "kind", "parent"])
        w.writerows(rows)
    d = tmp_path / "post_load"
    d.mkdir()
    (d / "bss1_indexes.sql").write_text(INDEXES)
    monkeypatch.setattr(lo, "ORACLE_POST_LOAD_DIR", d)
    return sl.get_layer("bronze")


def _one(sql):
    return sc.query_db_rows(sql)[0][0]


def _state():
    valid = _one("SELECT indisvalid::text FROM pg_index WHERE indexrelid = 'bss1.idx_bad_acct'::regclass")
    attached = int(_one("SELECT count(*) FROM pg_inherits WHERE inhparent = 'bss1.idx_bad_acct'::regclass"))
    return valid, attached


def test_children_listed_in_the_manifest_get_their_indexes_attached_and_the_parent_index_becomes_valid(pg_db, tmp_path, monkeypatch):
    layer = _setup(pg_db, tmp_path, monkeypatch)
    assert lo.apply_post_load(stages_to_run=["index"], layer=layer)
    valid, attached = _state()
    assert valid == "t" and attached == 2
    assert int(_one("SELECT count(*) FROM bss1.bad")) == 2        # no data was touched: the rows are still there once


def test_a_second_run_repairs_children_that_exist_but_were_never_attached(pg_db, tmp_path, monkeypatch):
    layer = _setup(pg_db, tmp_path, monkeypatch)
    sc.run_psql('CREATE INDEX idx_bad_acct ON ONLY bss1.bad (acct, d); CREATE INDEX bad_p1_idx_bad_acct ON bss1.bad_p1 (acct, d);'
                ' CREATE INDEX bad_p2_idx_bad_acct ON bss1.bad_p2 (acct, d);')          # the state of the reported bronze: invalid parent index
    assert _state() == ("f", 0)
    assert lo.apply_post_load(stages_to_run=["index"], layer=layer)
    valid, attached = _state()
    assert valid == "t" and attached == 2
    assert lo.apply_post_load(stages_to_run=["index"], layer=layer)          # idempotent: already attached, nothing to do
    assert _state()[1] == 2


# ---------------------------------------------------------------- 7.0.0: comments are not SQL (the "-- Translated from Oracle" header read as FROM oracle)
def test_a_comment_never_reads_as_a_table():
    from engine.pipeline.sweep_layer_cmds import scan_text, strip_sql_comments
    from engine.pipeline.sweep_objects import parse_reads
    sql = ('-- View: bcs.v_x (Translated from Oracle)\nSET search_path TO "bcs", public;\n'
           'CREATE OR REPLACE VIEW "bcs"."v_x" AS\n  SELECT 1 /* from old_table */\n  FROM "bcs"."customer" "c"\n'
           '  LEFT JOIN "bcs"."account" "a" ON "a"."id" = "c"."id"; -- join other_table\n')
    assert parse_reads(sql, "bcs") == ["bcs.account", "bcs.customer"]
    reads, writes = scan_text("/* multi\nline from hidden */ INSERT INTO s.t SELECT * FROM s.u -- from nowhere")
    assert reads == {("s", "u")} and writes == {("s", "t")}
    assert "from oracle" not in strip_sql_comments("a -- from oracle\nb").lower()


def test_comment_markers_inside_quotes_are_not_comments():
    from engine.pipeline.sweep_layer_cmds import scan_text, strip_sql_comments
    assert strip_sql_comments("SELECT '-- not a comment' FROM s.t") == "SELECT '-- not a comment' FROM s.t"
    assert strip_sql_comments('SELECT "a--b" FROM s.t') == 'SELECT "a--b" FROM s.t'
    assert scan_text("SELECT '/*' AS x FROM s.t WHERE y = 'it''s -- ok' ")[0] == {("s", "t")}


def test_every_object_action_of_step_07_is_a_row_of_the_object_log_skipped_ones_too(pg_db, tmp_path, monkeypatch):
    """7.5.0: applied, already-existing and failed table-level objects are all rows of sweep_ctl.object_log (track oracle, with stage and table)."""
    layer = _setup(pg_db, tmp_path, monkeypatch)
    assert lo.apply_post_load(stages_to_run=["index"], layer=layer)
    first = _one("SELECT count(*) FROM sweep_ctl.object_log WHERE track = 'oracle' AND stage = 'index' AND status = 'APPLIED' AND table_schema = 'bss1' AND layer = 'bronze'")
    assert int(first) >= 3                                               # the parent index and the two child indexes
    assert lo.apply_post_load(stages_to_run=["index"], layer=layer)
    assert int(_one("SELECT count(*) FROM sweep_ctl.object_log WHERE track = 'oracle' AND status = 'SKIPPED_ALREADY_EXISTS'")) >= 3
    assert _one("SELECT count(DISTINCT run_id) FROM sweep_ctl.object_log") == "1"        # one process = one run id
    assert _one("SELECT count(*) FROM sweep_ctl.object_log WHERE applied_at IS NULL") == "0"
