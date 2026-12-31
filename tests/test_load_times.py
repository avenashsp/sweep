"""8.66: load_history / promote_log hold real start and end times, and the UI shows for each layer what the layer got by itself."""
import pytest
import engine.pipeline.sweep_copy as sc
import sweep_ui as ui
from chain_support import LAYERS, chain_env, psql  # noqa: F401  (fixture)
from engine.pipeline.sweep_loadpipe import history_insert_sql, started_sql
from test_day_loads import env  # noqa: F401  (fixture)

SLOW = "CREATE FUNCTION app.slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.4); RETURN NULL; END $$; CREATE TRIGGER slow AFTER INSERT ON app.t FOR EACH STATEMENT EXECUTE FUNCTION app.slow()"
SEC = "SELECT string_agg(round(extract(epoch FROM finished_at - started_at)::numeric, 1)::text, ',' ORDER BY id) FROM sweep_ctl."


def test_the_end_of_a_load_is_not_the_start_of_its_transaction():
    sql = history_insert_sql("oracle", "bronze", "s3", "r", "s3://b/f", "app", "t", read="1", inserted="1", updated="0", unchanged="0", rejected="0", dup="0")
    assert "now(), clock_timestamp() WHERE" in sql
    assert started_sql(12.5) == "LEAST(to_timestamp(12.500), clock_timestamp())" and started_sql("x") == "x" and started_sql() == "now()"


@pytest.fixture()
def live(env, monkeypatch):  # noqa: F811
    monkeypatch.setitem(ui.STATE, "demo", False)
    b, s = env.dbs["bronze"], env.dbs["silver"]
    psql(b, "CREATE SCHEMA app; CREATE TABLE app.t (id int PRIMARY KEY, code varchar(3), n int)")
    for layer in LAYERS:
        env.manifest(layer, [{"schema": "app", "table": "t"}])
    env.load({"t": {"a.csv.gz": "id,code,n\n1,abc,1\n2,b,2\n"}})
    psql(s, "DROP SCHEMA IF EXISTS sweep_ctl CASCADE; DROP SCHEMA IF EXISTS sweep_stage CASCADE; DROP SCHEMA IF EXISTS sweep_delta CASCADE")
    return env


@pytest.mark.integration
def test_a_layer_shows_its_own_promotes_and_their_time(live):
    b, s = live.dbs["bronze"], live.dbs["silver"]
    assert float(psql(b, SEC + "load_history")) >= 0 and psql(b, "SELECT count(*) FROM sweep_ctl.load_history WHERE started_at IS NULL") == "0"
    assert sc.copy_layer("bronze", "silver", 2) == 0 and int(psql(s, "SELECT copied_seconds FROM sweep_ctl.layer_identity")) >= 0
    page = lambda layer, **p: ui.data_page({"ds": "attempts", "layer": layer, "own": "1", **p})      # noqa: E731
    d = page("silver")                                                             # day 1: the copy, and nothing of bronze
    assert d["rows"] == [] and (d["copy"]["from"], d["copy"]["rows"] >= 2, d["copy"]["seconds"] is None or d["copy"]["seconds"] >= 0) == ("bronze", True, True)
    assert ui.loadtime({"layer": "silver"})["rows"] == [] and len(ui.data_page({"ds": "attempts", "layer": "silver"})["rows"]) == 1    # the control table itself is complete
    assert "copy" not in page("bronze") and [r["source"] for r in page("bronze")["rows"]] == ["S3"]

    psql(s, SLOW)                                                                  # day 2: a promote that takes a while
    psql(s, "ALTER TABLE app.t ENABLE ALWAYS TRIGGER slow")
    live.load({"t": {"b.csv.gz": "id,code,n\n3,c,3\n"}})
    assert live.promote("bronze", "silver")[1] == 0
    for table in ("load_history WHERE source = 'promote'", "promote_log"):
        assert float(psql(s, SEC + table)) >= 0.4, table
    r = page("silver")["rows"]
    assert [(x["source"], x["uri"], x["status"]) for x in r] == [("bronze", "promote://bronze/app.t#2", "SUCCESS")] and float(r[0]["seconds"]) >= 0.4
    t = ui.loadtime({"layer": "silver", "by": "table"})
    assert t["totals"]["files"] == "1" and t["totals"]["rows"] == "1" and float(t["totals"]["seconds"]) >= 0.4 and t["copy"]["from"] == "bronze"
    assert "size_bytes" not in {c["k"] for c in t["cols"]} and ui.loadtime({"layer": "silver", "by": "schema", "q": "app.t"})["rows"]
    with pytest.raises(ValueError):
        ui.loadtime({"layer": "silver", "by": "file"})
    assert ui.loadtime({"layer": "bronze", "by": "file"})["totals"]["files"] == "2" and ui.loadtime({"layer": "bronze"})["copy"] is None
    assert ui.export_csv({"ds": "loadtime", "layer": "silver", "by": "table"})[1].startswith("Schema,Table,Promotes,Rows,Promote time")


@pytest.mark.integration
def test_files_refused_before_the_load_are_on_record(live):
    b = live.dbs["bronze"]
    failed = lambda: psql(b, "SELECT string_agg(split_part(uri, '/', -1) || '|' || target_schema || '.' || target_table || '|' || rows_read || '|' || (finished_at >= started_at) || '|' || message, E'\\n' ORDER BY id) "      # noqa: E731
                             "FROM sweep_ctl.load_history WHERE status = 'FAILED'")
    live.load({"t": {"c.csv.gz": "id,code,n,nope\n1,a,1,2\n"}}, ok=False, dry_run=True)
    assert failed() == ""                                                          # a dry run writes nothing
    live.load({"t": {"c.csv.gz": "id,code,n,nope\n1,a,1,2\n"}}, ok=False)            # a column the table does not have
    assert failed().startswith("c.csv.gz|app.t|0|true|Columns in S3 file not found in table: nope") and "\n" not in failed()
    live.load({"gone": {"g.csv.gz": "id\n1\n"}}, ok=False)                         # the table does not exist
    assert "g.csv.gz|app.gone|0|true|Target table app.gone does not exist" in failed()
    psql(b, "ALTER TABLE app.t DROP CONSTRAINT t_pkey")
    live.load({"t": {"d.csv.gz": "id,code,n\n9,x,9\n"}}, ok=False)                 # the whole table is refused: it lost its key
    assert "d.csv.gz|app.t|0|true|app.t has a primary / unique key in Oracle that is missing" in failed()
    rows = ui.data_page({"ds": "attempts", "layer": "bronze", "f_status": "FAILED"})["rows"]
    assert {r["uri"].rsplit("/", 1)[-1] for r in rows} == {"c.csv.gz", "g.csv.gz", "d.csv.gz"} and all(r["message"] for r in rows)
    assert psql(b, "SELECT count(*) FROM app.t") == "2" and psql(b, "SELECT count(*) FROM sweep_ctl.oracle_load_log") == "1"


@pytest.mark.integration
def test_failed_promotes_and_files_have_a_time(live):
    b, s = live.dbs["bronze"], live.dbs["silver"]
    assert sc.copy_layer("bronze", "silver", 2) == 0
    no = ("CREATE FUNCTION app.no() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.3); RAISE EXCEPTION 'no'; END $$; CREATE TRIGGER no BEFORE INSERT ON app.t FOR EACH ROW EXECUTE FUNCTION app.no(); ALTER TABLE app.t ENABLE ALWAYS TRIGGER no")
    psql(s, no)
    live.load({"t": {"b.csv.gz": "id,code,n\n3,c,3\n"}})
    assert live.promote("bronze", "silver")[1] != 0
    for table in ("load_history WHERE status = 'FAILED'", "promote_log WHERE status = 'FAILED'"):
        assert float(psql(s, SEC + table)) >= 0.3, table
    psql(b, no)
    live.load({"t": {"c.csv.gz": "id,code,n\n4,d,4\n"}}, ok=False)
    assert psql(b, "SELECT count(*) FROM sweep_ctl.load_history WHERE status = 'FAILED' AND extract(epoch FROM finished_at - started_at) >= 0.3") == "1"


def test_the_demo_shows_a_copied_layer(monkeypatch):
    monkeypatch.setitem(ui.STATE, "demo", True)
    for i, layer in enumerate(LAYERS[1:]):
        d = ui.demo_data_page({"ds": "attempts", "layer": layer, "own": "1", "size": "500"})
        assert d["copy"]["from"] == LAYERS[i] == d["rows"][0]["source"] and all(r["finished_at"] > d["copy"]["at"] for r in d["rows"])
        t = ui.demo_loadtime({"layer": layer, "by": "table"})
        assert t["rows"] and t["copy"] == d["copy"] and t["totals"]["files"] == sum(r["status"] == "SUCCESS" for r in d["rows"])


def test_the_pages():
    js = ui.APP_JS
    assert "Only bronze loads files from S3." in js and "Day 1: the whole layer was copied from" in js and 'files ? "" : layerSel("ld-layer"' in js
    assert "${c.uri ? s3f(c.uri) : esc(c.label)}" in js
