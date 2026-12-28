"""Delta capture in bronze and the promote chain bronze -> silver -> gold -> diamond (needs PostgreSQL; four temp databases)."""
import subprocess
import sys
import time

import pytest

import engine.core.sweep_common as c
import engine.pipeline.sweep_layers as sl
import engine.pipeline.sweep_promote as sp
from chain_support import CUSTOMER, DELTA1, LAYERS, day1, psql, rows
from conftest import write_layers_file

pytestmark = pytest.mark.integration


def test_bronze_load_captures_only_the_applied_delta_and_registers_it(chain_env):
    env = chain_env
    day1(env)
    env.bronze_load(DELTA1)
    reg = psql(env.dbs["bronze"], "SELECT seq || '|' || rows_inserted || '|' || rows_updated || '|' || full_copy || '|' || columns || '|' || delta_table "
                                  "FROM sweep_ctl.delta_registry")
    assert reg == '1|1|1|false|id,name,qty|"sweep_delta"."app__customer"'
    ops = psql(env.dbs["bronze"], "SELECT string_agg(_op || id, ',' ORDER BY id) FROM sweep_delta.app__customer WHERE _seq = 1")
    assert ops == "U2,I4"                                                         # the unchanged row 1 is not in the delta
    assert psql(env.dbs["bronze"], "SELECT relpersistence FROM pg_class WHERE oid = 'sweep_delta.app__customer'::regclass") == "u"   # unlogged
    env.bronze_load("id,name,qty\n4,d,41\n")
    assert psql(env.dbs["bronze"], "SELECT string_agg(seq::text, ',' ORDER BY seq) FROM sweep_ctl.delta_registry") == "1,2"   # strictly increasing


def test_empty_table_load_registers_a_full_copy_without_capturing_rows(chain_env):
    env = chain_env
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.customer (id int PRIMARY KEY, name text, qty int, modifieddate timestamp);")
    env.bronze_load(DELTA1)
    assert psql(env.dbs["bronze"], "SELECT full_copy || '|' || coalesce(delta_table, 'none') || '|' || rows_inserted FROM sweep_ctl.delta_registry") == "true|none|3"
    assert psql(env.dbs["bronze"], "SELECT count(*) FROM sweep_delta.app__customer") == "0"          # no second copy of the data


def test_promote_chain_applies_the_delta_in_every_layer_and_is_idempotent(chain_env):
    env = chain_env
    day1(env)
    env.bronze_load(DELTA1)
    for a, b in zip(LAYERS, LAYERS[1:]):
        results, code = env.promote(a, b)
        assert code == 0 and [(r["status"], r["inserted"], r["updated"]) for r in results] == [("SUCCESS", 1, 1)]
        assert rows(env, b) == "1:a:10,2:b2:20,3:c:30,4:d:40"
    for l in LAYERS[1:]:
        assert psql(env.dbs[l], "SELECT seq || '|' || origin_layer FROM sweep_ctl.delta_registry") == "1|bronze"
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_delta.app__customer WHERE _seq = 1") == "2"        # silver recorded its own delta
    assert psql(env.dbs["diamond"], "SELECT delta_table IS NULL FROM sweep_ctl.delta_registry") == "t"               # app has no next hop
    assert psql(env.dbs["diamond"], "SELECT to_regclass('sweep_delta.app__customer') IS NULL") == "t"
    log = psql(env.dbs["silver"], "SELECT source_layer || '>' || target_layer || ' ' || inserted || '/' || updated || '/' || unchanged || ' ' || status "
                                  "FROM sweep_ctl.promote_log")
    assert log == "bronze>silver 1/1/0 SUCCESS"
    # a second run changes nothing and logs nothing new
    results, code = env.promote("bronze", "silver")
    assert code == 0 and results[0]["status"] == "UP_TO_DATE"
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.promote_log") == "1"


def test_deltas_are_applied_in_strict_sequence_order(chain_env):
    env = chain_env
    day1(env)
    env.bronze_load("id,name,qty\n2,first,20\n")
    env.bronze_load("id,name,qty\n2,second,20\n")
    results, code = env.promote("bronze", "silver")
    assert code == 0 and results[0]["deltas"] == 2 and rows(env, "silver") == "1:a:10,2:second:20,3:c:30"
    assert psql(env.dbs["silver"], "SELECT string_agg(seq::text, ',' ORDER BY delta_id) FROM sweep_ctl.delta_registry") == "1,2"
    assert psql(env.dbs["silver"], "SELECT string_agg(seq::text, ',' ORDER BY id) FROM sweep_ctl.promote_log") == "1,2"
    # a delta that skips a number cannot be applied (N+1 never before N)
    psql(env.dbs["bronze"], "INSERT INTO sweep_ctl.delta_registry (run_id, seq, target_schema, target_table, rows_inserted, columns, delta_table) "
                            "VALUES ('x', 4, 'app', 'customer', 1, 'id,name,qty', 'sweep_delta.app__customer')")
    results, code = env.promote("bronze", "silver")
    assert code == 1 and "sequence gap: expected delta 3" in results[0]["message"]


def test_a_failure_stops_that_tables_chain_and_app_is_only_reached_through_gold(chain_env):
    env = chain_env
    day1(env)
    psql(env.dbs["silver"], "ALTER TABLE app.customer DROP COLUMN qty")            # schema drift in silver
    env.bronze_load(DELTA1)
    results, code = env.promote("bronze", "silver")
    assert code == 1 and results[0]["status"] == "FAILED" and "schema drift: column(s) qty" in results[0]["message"]
    assert rows(env, "silver", cols="id, name") == "1:a,2:b,3:c"                    # nothing applied
    assert psql(env.dbs["silver"], "SELECT status FROM sweep_ctl.promote_log") == "FAILED"
    for a, b in (("silver", "gold"), ("gold", "diamond")):               # the chain stops: nothing to take
        results, code = env.promote(a, b)
        assert code == 0 and results[0]["status"] == "UP_TO_DATE"
    assert rows(env, "diamond") == "1:a:10,2:b:20,3:c:30"
    matrix, _ = sp.promote_status()
    assert matrix == [{"table": "app.customer", "seq": 1, "bronze": "SUCCESS", "silver": "FAILED", "gold": "BLOCKED", "diamond": "BLOCKED"}]
    # repair silver, re-run: resumes and the chain continues
    psql(env.dbs["silver"], "ALTER TABLE app.customer ADD COLUMN qty int; UPDATE app.customer SET qty = id * 10")
    assert env.promote("bronze", "silver")[1] == 0
    assert env.promote("silver", "gold")[1] == 0 and env.promote("gold", "diamond")[1] == 0
    assert rows(env, "diamond") == "1:a:10,2:b2:20,3:c:30,4:d:40"
    assert [r["silver"] for r in sp.promote_status()[0]] == ["SUCCESS"]


def test_promote_refuses_to_skip_a_layer(chain_env):
    env = chain_env
    day1(env)
    with pytest.raises(sl.LayerError, match="ONE hop"):
        sp.promote("bronze", "diamond")
    with pytest.raises(sl.LayerError, match="first layer"):
        sp.promote("silver", "bronze")


def test_dry_run_reports_counts_and_writes_nothing(chain_env):
    env = chain_env
    day1(env)
    env.bronze_load(DELTA1)
    results, code = env.promote("bronze", "silver", dry_run=True)
    assert code == 0 and (results[0]["status"], results[0]["inserted"], results[0]["updated"], results[0]["unchanged"]) == ("DRY_RUN", 1, 1, 0)
    assert rows(env, "silver") == "1:a:10,2:b:20,3:c:30"
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.delta_registry") == "0"
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.promote_log") == "0"


def test_keep_target_inserts_new_keys_only(chain_env):
    env = chain_env
    day1(env)
    env.manifest("silver", [{"schema": "app", "table": "customer", "conflict_policy": "keep_target"}])
    env.bronze_load(DELTA1)
    results, code = env.promote("bronze", "silver")
    assert code == 0 and (results[0]["inserted"], results[0]["updated"]) == (1, 0)
    assert rows(env, "silver") == "1:a:10,2:b:20,3:c:30,4:d:40"               # id 2 kept its target value
    assert psql(env.dbs["silver"], "SELECT rows_inserted || '/' || rows_updated FROM sweep_ctl.delta_registry") == "1/0"


def test_drift_check_missing_and_required_extra_columns_fail_that_table_only(chain_env):
    env = chain_env
    day1(env, "CREATE TABLE app.other (id int PRIMARY KEY, v text); INSERT INTO app.other VALUES (1,'x');")
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "customer"}, {"schema": "app", "table": "other"}])
    psql(env.dbs["silver"], "ALTER TABLE app.customer ADD COLUMN must_have text NOT NULL DEFAULT 'x'; ALTER TABLE app.customer ALTER COLUMN must_have DROP DEFAULT")
    env.bronze_load(DELTA1)
    env.bronze_load("id,v\n1,y\n", table="other")
    results, code = env.promote("bronze", "silver")
    by = {r["table"]: r for r in results}
    assert code == 1 and by["app.customer"]["status"] == "FAILED" and "must_have" in by["app.customer"]["message"]
    assert by["app.other"]["status"] == "SUCCESS" and psql(env.dbs["silver"], "SELECT v FROM app.other") == "y"      # other tables continue
    # an extra NOT NULL column WITH a default is fine
    psql(env.dbs["silver"], "ALTER TABLE app.customer ALTER COLUMN must_have SET DEFAULT 'x'")
    assert env.promote("bronze", "silver")[1] == 0 and rows(env, "silver") == "1:a:10,2:b2:20,3:c:30,4:d:40"


def test_sequences_advance_but_never_move_backwards(chain_env):
    env = chain_env
    ddl = ("CREATE SCHEMA app; CREATE TABLE app.ident (id int GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v text);"
           "INSERT INTO app.ident (v) VALUES ('seed');")
    env.everywhere(ddl)
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "ident"}])
    psql(env.dbs["diamond"], "SELECT setval(pg_get_serial_sequence('app.ident', 'id'), 500)")        # the application inserts a lot in app
    psql(env.dbs["silver"], "SELECT setval(pg_get_serial_sequence('app.ident', 'id'), 1, false)")
    env.bronze_load("id,v\n1,seed\n7,seven\n9,nine\n", table="ident")
    assert env.promote("bronze", "silver")[1] == 0
    assert psql(env.dbs["silver"], "SELECT last_value FROM app.ident_id_seq") == "9"                # advanced to max(id)
    assert env.promote("silver", "gold")[1] == 0 and env.promote("gold", "diamond")[1] == 0
    assert psql(env.dbs["diamond"], "SELECT last_value FROM app.ident_id_seq") == "500"                # never moved backwards
    assert psql(env.dbs["diamond"], "WITH x AS (INSERT INTO app.ident (v) VALUES ('app') RETURNING id) SELECT id FROM x") == "501"


def test_replace_works_in_every_layer(chain_env):
    env = chain_env
    ddl = "CREATE SCHEMA vs; CREATE TABLE vs.snap (a int, b text);"
    env.everywhere(ddl)
    psql(env.dbs["silver"], "INSERT INTO vs.snap VALUES (9, 'old'), (8, 'older')")
    psql(env.dbs["gold"], "INSERT INTO vs.snap VALUES (9, 'old')")
    for l in LAYERS:
        env.manifest(l, [{"track": "vsam", "schema": "vs", "table": "snap", "promote_mode": "replace"}])
    env.bronze_load("a,b\n1,x\n2,y\n", table="snap", schema="vs")                     # empty table -> registered as a full copy
    results, code = env.promote("bronze", "silver")
    assert code == 0 and psql(env.dbs["silver"], "SELECT string_agg(a || ':' || b, ',' ORDER BY a) FROM vs.snap") == "1:x,2:y"     # old rows gone, atomically
    results, code = env.promote("silver", "gold")
    assert code == 0 and psql(env.dbs["gold"], "SELECT string_agg(a || ':' || b, ',' ORDER BY a) FROM vs.snap") == "1:x,2:y"


def test_model_outputs_upsert_changed_rows_only_and_keyless_outputs_are_replaced(chain_env):
    env = chain_env
    ddl = ("CREATE SCHEMA models; CREATE TABLE models.summary (id int PRIMARY KEY, total int); CREATE TABLE models.keyless (a int, b int);")
    env.everywhere(ddl)
    for l in LAYERS[1:]:
        env.manifest(l, [{"track": "model_output", "schema": "models", "table": "summary"},
                         {"track": "model_output", "schema": "models", "table": "keyless"}])
    env.manifest("bronze", [])
    psql(env.dbs["silver"], "INSERT INTO models.summary VALUES (1, 100), (2, 200), (3, 300); INSERT INTO models.keyless VALUES (1, 1)")
    psql(env.dbs["gold"], "INSERT INTO models.summary VALUES (1, 100), (2, 999), (5, 500); INSERT INTO models.keyless VALUES (9, 9)")       # 5 exists only in the target; the keyless target has rows
    results, code = env.promote("silver", "gold")
    by = {r["table"]: r for r in results}
    assert code == 0 and by["models.summary"]["status"] == "SUCCESS" and by["models.keyless"]["status"] == "SUCCESS"      # row 5 only exists in the target: a warning (8.52)
    assert "1 more row(s) in gold (4) than in silver (3)" in by["models.summary"]["message"]
    assert psql(env.dbs["gold"], "SELECT string_agg(a || ':' || b, ',') FROM models.keyless") == "1:1"
    assert (by["models.summary"]["inserted"], by["models.summary"]["updated"], by["models.summary"]["unchanged"]) == (1, 1, 1)
    assert rows(env, "gold", "models.summary", "id, total") == "1:100,2:200,3:300,5:500"     # nothing deleted
    psql(env.dbs["diamond"], "INSERT INTO models.summary VALUES (1, 100), (2, 999), (3, 3), (5, 500)")  # app is in step; the application changed row 3
    results, code = env.promote("gold", "diamond")
    by = {r["table"]: r for r in results}
    assert code == 0 and by["models.summary"]["status"] == "SUCCESS"
    assert rows(env, "diamond", "models.summary", "id, total") == "1:100,2:200,3:300,5:500"             # only the changed rows were applied (via the delta)


def test_stream_transport_gives_the_same_result(chain_env):
    env = chain_env
    day1(env)
    env.bronze_load(DELTA1)
    results, code = env.promote("bronze", "silver", transport="stream")
    assert code == 0 and (results[0]["inserted"], results[0]["updated"]) == (1, 1)
    assert rows(env, "silver") == "1:a:10,2:b2:20,3:c:30,4:d:40"


def test_app_lock_timeout_is_retried_then_fails_cleanly(chain_env, monkeypatch):
    env = chain_env
    day1(env)
    env.bronze_load(DELTA1)
    assert env.promote("bronze", "silver")[1] == 0 and env.promote("silver", "gold")[1] == 0
    monkeypatch.setattr(sp, "LOCK_RETRIES", 2)
    holder = subprocess.Popen([c.PSQL_BIN, "-X", "-w", "-h", c.PGHOST, "-p", str(c.PGPORT), "-U", c.PGUSER, "-d", env.dbs["diamond"], "-c",
                               "BEGIN; LOCK TABLE app.customer IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(6); COMMIT;"],
                              env=c.psql_env(), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(1.5)
    t0 = time.time()
    results, code = env.promote("gold", "diamond")
    assert code == 1 and "lock timeout" in results[0]["message"].lower() and time.time() - t0 < 5.5     # short lock_timeout, not a hang
    assert rows(env, "diamond") == "1:a:10,2:b:20,3:c:30"                                                  # app untouched
    holder.wait()
    assert env.promote("gold", "diamond")[1] == 0 and rows(env, "diamond") == "1:a:10,2:b2:20,3:c:30,4:d:40"


def test_purge_removes_deltas_only_after_every_layer_applied_them(chain_env):
    env = chain_env
    day1(env)
    env.bronze_load(DELTA1)
    env.promote("bronze", "silver")
    assert sp.purge_deltas(retention_days=0) == []                                # gold / app have not applied it yet
    env.promote("silver", "gold")
    env.promote("gold", "diamond")
    for name in ("silver", "gold", "diamond"):                                        # 5 decimals: Python 3.9 cannot read them as they are
        psql(env.dbs[name], "UPDATE sweep_ctl.delta_registry SET applied_at = date_trunc('second', applied_at) - interval '0.05938 s'")
    assert psql(env.dbs["diamond"], "SELECT DISTINCT applied_at::text LIKE '%.94062%' FROM sweep_ctl.delta_registry") == "t"
    assert sp.purge_deltas(retention_days=14) == []                               # retention not over
    purged = sp.purge_deltas(retention_days=0)
    assert {p[0] for p in purged} == {"bronze", "silver", "gold"}
    assert psql(env.dbs["bronze"], "SELECT count(*) FROM sweep_delta.app__customer") == "0"
    assert psql(env.dbs["bronze"], "SELECT purged_at IS NOT NULL FROM sweep_ctl.delta_registry") == "t"
    assert rows(env, "diamond") == "1:a:10,2:b2:20,3:c:30,4:d:40"                    # data never touched by a purge


def test_the_chain_graph_counts_the_deltas_that_wait(chain_env, monkeypatch):
    import sweep_ui as ui
    env = chain_env
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setattr(ui, "_commands_running", lambda: {"j": "python3 sweep.py promote --from bronze --to silver --workers 4", "k": "python3 sweep.py layers check"})
    day1(env)
    env.bronze_load(DELTA1)
    env.bronze_load("id,name,qty\n5,e,50\n")
    d = ui.promote_flow()
    assert d["waiting"] == {"bronze>silver": 2, "silver>gold": 0, "gold>diamond": 0} and d["running"] == ["bronze>silver"]
    assert [x["name"] for x in d["layers"]] == LAYERS and all("error" not in x for x in d["layers"])
    assert env.promote("bronze", "silver")[1] == 0
    assert ui.promote_flow()["waiting"] == {"bronze>silver": 0, "silver>gold": 2, "gold>diamond": 0}
    psql(env.dbs["gold"], "DROP SCHEMA sweep_ctl CASCADE")
    d = ui.promote_flow()
    assert d["waiting"] == {"bronze>silver": 0} and next(x for x in d["layers"] if x["name"] == "gold")["error"] == ui.NOT_SET_UP


def test_purge_of_one_layer_and_the_numbers_of_the_ui(chain_env, monkeypatch):
    import sweep_ui as ui
    env = chain_env
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setattr(ui, "PURGE_CACHE", {})
    counts = lambda: {x["name"]: (x["saved"], x["tables"], x["ready"], x["needed"], x["new"]) for x in ui._purge_read()["layers"]}  # noqa: E731
    day1(env)
    env.bronze_load(DELTA1)
    assert counts() == {"bronze": (1, 1, 0, 1, 0), "silver": (0, 0, 0, 0, 0), "gold": (0, 0, 0, 0, 0)}
    for a, b in zip(LAYERS, LAYERS[1:]):
        assert env.promote(a, b)[1] == 0
    assert counts() == dict.fromkeys(LAYERS[:-1], (1, 1, 0, 0, 1))                 # everywhere, but for less than 14 days
    monkeypatch.setenv("SWEEP_DELTA_RETENTION_DAYS", "0")
    assert counts() == dict.fromkeys(LAYERS[:-1], (1, 1, 1, 0, 0))
    assert len(sp.purge_deltas(dry_run=True, retention_days=0)) == 3 and counts()["silver"][0] == 1
    assert sp.purge_deltas(retention_days=0, layer="silver") == [("silver", "app", "customer", 1)]
    assert counts() == {"bronze": (1, 1, 1, 0, 0), "silver": (0, 0, 0, 0, 0), "gold": (1, 1, 1, 0, 0)}
    assert psql(env.dbs["bronze"], "SELECT count(*) FROM sweep_delta.app__customer") == "2" and psql(env.dbs["silver"], "SELECT count(*) FROM sweep_delta.app__customer") == "0"
    assert all(rows(env, name) == "1:a:10,2:b2:20,3:c:30,4:d:40" for name in LAYERS)
    with pytest.raises(sl.LayerError, match="no deltas to purge"):
        sp.purge_deltas(layer="diamond")
    env.bronze_load("id,name,qty\n5,e,50\n")                                       # the next delta still goes through
    for a, b in zip(LAYERS, LAYERS[1:]):
        assert env.promote(a, b)[1] == 0
    assert rows(env, "diamond").endswith("5:e:50")


def test_wrong_database_for_a_layer_is_refused_by_promote(chain_env, tmp_path, monkeypatch):
    env = chain_env
    day1(env)
    f = write_layers_file(tmp_path / "bad.json", {**env.dbs, "silver": "no_such_db"})
    monkeypatch.setattr(sl, "LAYERS_FILE", f)
    with pytest.raises((SystemExit, RuntimeError, sl.LayerError)):
        sp.promote("bronze", "silver")


def test_promote_writes_load_history_rows_with_the_layer_and_a_failed_attempt(chain_env):
    env = chain_env
    day1(env)
    psql(env.dbs["silver"], "ALTER TABLE app.customer DROP COLUMN qty")
    env.bronze_load(DELTA1)
    assert env.promote("bronze", "silver")[1] == 1
    h = psql(env.dbs["silver"], "SELECT layer || ':' || source || ':' || status || ':' || rows_inserted FROM sweep_ctl.load_history")
    assert h == "silver:promote:FAILED:0"
    psql(env.dbs["silver"], "ALTER TABLE app.customer ADD COLUMN qty int; UPDATE app.customer SET qty = id * 10")
    assert env.promote("bronze", "silver")[1] == 0
    h = psql(env.dbs["silver"], "SELECT string_agg(layer || ':' || status || ':' || rows_inserted || '/' || rows_updated || ':' || coalesce(rows_before::text, '-'), ' ' ORDER BY id) "
                                "FROM sweep_ctl.load_history")
    assert h == "silver:FAILED:0/0:- silver:SUCCESS:1/1:3"                        # baseline = the 3 rows silver already held
    from engine.checks.sweep_validate import ledger_check
    assert [r["ledger_status"] for r in ledger_check(dbname=env.dbs["silver"])] == ["LEDGER_MATCH"]


def test_promote_counts_a_row_that_breaks_several_rules_once(chain_env):
    env = chain_env
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "strict"}])
    psql(env.dbs["bronze"], "CREATE SCHEMA app; CREATE TABLE app.strict (id int PRIMARY KEY, a text, b text)")
    for l in LAYERS[1:]:                                       # stricter than bronze: the delta carries rows the next layer rejects
        psql(env.dbs[l], "CREATE SCHEMA app; CREATE TABLE app.strict (id int PRIMARY KEY, a text NOT NULL, b text NOT NULL)")
    env.bronze_load("id,a,b\n1,x,y\n2,,\n3,x,\n", table="strict")        # row 2 breaks two NOT NULL rules, row 3 one
    results, code = env.promote("bronze", "silver")
    assert code != 0 and results[0]["status"] == "SUCCESS", results                                  # 7.0.0: the two rejected rows are a gap the post-promote verification reports
    assert "verification: rows 3 in bronze -> 1 in silver" in results[0]["message"]
    assert (results[0]["inserted"], results[0]["rejected"]) == (1, 2)                               # two rejected ROWS (three reasons)
    assert psql(env.dbs["silver"], "SELECT inserted || '/' || rejected FROM sweep_ctl.promote_log") == "1/2"
    assert psql(env.dbs["silver"], "SELECT count(*) || '/' || count(DISTINCT row_no) FROM sweep_ctl.load_rejects WHERE track = 'oracle'") == "3/2"
    assert psql(env.dbs["silver"], "SELECT rows_read || '/' || rows_inserted || '/' || rows_rejected FROM sweep_ctl.load_history") == "3/1/2"


# ================================================================ 7.0.0: a FULL copy into an EMPTY target is a plain INSERT
EMPTY_CUSTOMER = "CREATE SCHEMA app; CREATE TABLE app.customer (id int PRIMARY KEY, name text, qty int, modifieddate timestamp);"


def _debug_script(tmp_path, monkeypatch, layer, table="app.customer"):
    d = tmp_path / "dbg"
    monkeypatch.setenv("SWEEP_PROMOTE_DEBUG_DIR", str(d))
    return lambda: sorted(d.glob(f"{layer}_{table}_*.sql"))


def _branches(script):
    """(text before the apply block, plain branch, keyed branch) of the generated script: the LAST if / else / endif triple is the apply step."""
    i = script.rindex("\\if :tgt_empty\n")
    j = script.index("\\else\n", i)
    k = script.index("\\endif\n", j)
    return script[:i], script[i:j], script[j:k]


def test_first_promote_into_an_empty_target_is_a_plain_insert_with_exact_counts(chain_env, tmp_path, monkeypatch):
    env = chain_env
    env.everywhere(EMPTY_CUSTOMER)
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "customer"}])
    scripts = _debug_script(tmp_path, monkeypatch, "silver")
    env.bronze_load("id,name,qty\n1,a,10\n2,b,20\n3,c,30\n")
    results, code = env.promote("bronze", "silver")
    assert code == 0 and [(r["status"], r["inserted"], r["updated"], r["unchanged"]) for r in results] == [("SUCCESS", 3, 0, 0)]
    assert rows(env, "silver") == "1:a:10,2:b:20,3:c:30"
    assert psql(env.dbs["silver"], "SELECT inserted || '/' || updated || '/' || unchanged FROM sweep_ctl.promote_log") == "3/0/0"
    assert psql(env.dbs["silver"], "SELECT rows_inserted || '/' || rows_updated || '/' || rows_unchanged FROM sweep_ctl.load_history WHERE source = 'promote'") == "3/0/0"
    script = scripts()[0].read_text()
    before, plain, keyed = _branches(script)
    assert "LOCK TABLE" in before and "SHARE ROW EXCLUSIVE MODE" in before and "AS tgt_empty \\gset" in before and "count(*)" not in before.split("tgt_empty")[0].split("LOCK TABLE")[-1]
    assert "INSERT INTO" in plain and "ON CONFLICT" not in plain and "_existing" not in plain and "IS DISTINCT FROM" not in plain
    assert "ON CONFLICT" in keyed and "_existing" in keyed and "IS DISTINCT FROM" in keyed        # the non-empty variant is the unchanged keyed upsert
    wrapped = before[before.index("\\if :tgt_empty\n\\else\n"):before.index("\\endif\n")]
    assert "PARTITION BY" in wrapped and "DUP_IN_FILE" in wrapped                       # the per-key duplicate pass sits in the else branch


def test_the_stream_transport_runs_the_same_if_else_block(chain_env, tmp_path, monkeypatch):
    env = chain_env
    env.everywhere(EMPTY_CUSTOMER)
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "customer"}])
    scripts = _debug_script(tmp_path, monkeypatch, "silver")
    env.bronze_load("id,name,qty\n1,a,10\n2,b,20\n")
    results, code = env.promote("bronze", "silver", transport="stream")
    assert code == 0 and [(r["inserted"], r["updated"], r["unchanged"]) for r in results] == [(2, 0, 0)]
    assert rows(env, "silver") == "1:a:10,2:b:20"
    text = scripts()[0].read_text()
    assert "@@STREAM_DATA@@" in text and text.index("@@STREAM_DATA@@") < text.index("\\if :tgt_empty")     # the block follows the streamed data
    assert "FROM PROGRAM" not in text


def test_a_non_empty_target_keeps_the_keyed_upsert_and_a_delta_has_no_if_block(chain_env, tmp_path, monkeypatch):
    env = chain_env
    day1(env)                                                         # every layer already holds rows
    scripts = _debug_script(tmp_path, monkeypatch, "silver")
    env.bronze_load(DELTA1)
    results, code = env.promote("bronze", "silver")                   # a captured delta (not a full copy): never the if block
    assert code == 0 and [(r["inserted"], r["updated"]) for r in results] == [(1, 1)]
    assert "tgt_empty" not in scripts()[0].read_text()
    results, code = env.promote("bronze", "silver", full=True, force_full_without_delta=True)       # a FULL copy into a NON-empty target: keyed path, counts as before
    assert code == 0 and [(r["inserted"], r["updated"], r["unchanged"]) for r in results] == [(0, 0, 4)]
    assert rows(env, "silver") == "1:a:10,2:b2:20,3:c:30,4:d:40"


def test_a_duplicate_key_in_the_plain_insert_path_fails_and_rolls_back(chain_env):
    env = chain_env
    for l in LAYERS:
        psql(env.dbs[l], "CREATE SCHEMA app; CREATE TABLE app.dup (id int" + (" PRIMARY KEY" if l != "bronze" else "") + ", v text);")
        env.manifest(l, [{"schema": "app", "table": "dup"}])
    env.bronze_load("id,v\n1,a\n1,b\n2,c\n", table="dup")            # the keyless source holds the key 1 twice
    results, code = env.promote("bronze", "silver")
    assert code != 0 and results[0]["status"] == "FAILED" and "duplicate key" in results[0]["message"].lower()
    assert psql(env.dbs["silver"], "SELECT count(*) FROM app.dup") == "0"                     # nothing was written, the error is not hidden
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.delta_registry") == "0"
    assert "FAILED" in psql(env.dbs["silver"], "SELECT string_agg(status, ',') FROM sweep_ctl.load_history WHERE source = 'promote'")


def test_the_plain_insert_works_for_a_partitioned_parent(chain_env):
    env = chain_env
    ddl = ("CREATE SCHEMA app; CREATE TABLE app.part (id int, d int, v text, PRIMARY KEY (id, d)) PARTITION BY RANGE (d); "
           "CREATE TABLE app.part1 PARTITION OF app.part FOR VALUES FROM (0) TO (10); CREATE TABLE app.part2 PARTITION OF app.part FOR VALUES FROM (10) TO (20);")
    env.everywhere(ddl)
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "part"}])
    env.bronze_load("id,d,v\n1,5,a\n2,15,b\n3,6,c\n", table="part")
    results, code = env.promote("bronze", "silver")
    assert code == 0 and [(r["inserted"], r["updated"], r["unchanged"]) for r in results] == [(3, 0, 0)]
    assert psql(env.dbs["silver"], "SELECT (SELECT count(*) FROM app.part1) || '/' || (SELECT count(*) FROM app.part2)") == "2/1"      # routed to the children


def test_dry_run_reports_all_rows_as_inserted_for_an_empty_target(chain_env):
    env = chain_env
    env.everywhere(EMPTY_CUSTOMER)
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "customer"}])
    env.bronze_load("id,name,qty\n1,a,10\n2,b,20\n3,c,30\n")
    results, code = env.promote("bronze", "silver", dry_run=True)
    assert code == 0 and [(r["inserted"], r["updated"], r["unchanged"]) for r in results] == [(3, 0, 0)]
    assert psql(env.dbs["silver"], "SELECT count(*) FROM app.customer") == "0"


# ================================================================ 7.0.0: partition children in the manifest
PART_DDL = ("CREATE SCHEMA app; CREATE TABLE app.part (id int, d int, v text, PRIMARY KEY (id, d)) PARTITION BY RANGE (d); "
            "CREATE TABLE app.part1 PARTITION OF app.part FOR VALUES FROM (0) TO (10); CREATE TABLE app.part2 PARTITION OF app.part FOR VALUES FROM (10) TO (20);")


def _part_manifests(env, silver_children=("part1", "part2")):
    rows = [{"schema": "app", "table": "part", "kind": "partitioned"}]
    rows += [{"schema": "app", "table": ch, "kind": "partition", "parent": "app.part"} for ch in silver_children]
    for l in LAYERS:
        env.manifest(l, rows)


def test_partition_rows_are_never_promoted_alone_a_child_in_tables_resolves_to_its_parent(chain_env):
    env = chain_env
    env.everywhere(PART_DDL)
    _part_manifests(env)
    src, tgt = sl.get_layer("bronze"), sl.get_layer("silver")
    assert [(r["table"], r["kind"]) for r in sp.select_rows(src, tgt, None)] == [("part", "partitioned")]            # the children are not rows to move
    assert [r["table"] for r in sp.select_rows(src, tgt, ["app.part2"])] == ["part"]                                    # --tables <child> runs the parent
    assert [r["table"] for r in sp.select_rows(src, tgt, ["part1", "app.part2", "app.part"])] == ["part"]            # once, however it is asked for
    env.bronze_load("id,d,v\n1,5,a\n2,15,b\n3,6,c\n", table="part")
    results, code = env.promote("bronze", "silver", tables=["app.part1"])
    assert code == 0 and [(r["table"], r["inserted"]) for r in results] == [("app.part", 3)]                           # the data moved ONCE, through the parent
    assert psql(env.dbs["silver"], "SELECT (SELECT count(*) FROM app.part1) || '/' || (SELECT count(*) FROM app.part2)") == "2/1"


def test_a_manifest_child_missing_in_the_target_stops_the_promote_before_any_data_moves(chain_env):
    env = chain_env
    env.everywhere(PART_DDL)
    _part_manifests(env, silver_children=("part1", "part2", "part3"))                                                 # part3 is listed but does not exist
    env.bronze_load("id,d,v\n1,5,a\n2,15,b\n", table="part")
    results, code = env.promote("bronze", "silver")
    assert code != 0 and results[0]["status"] == "FAILED"
    assert "app.part3" in results[0]["message"] and "nothing was copied" in results[0]["message"]
    assert psql(env.dbs["silver"], "SELECT count(*) FROM app.part") == "0"                                              # no row moved
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.delta_registry") == "0"


def test_an_invalid_partition_row_is_refused_by_promote(chain_env):
    env = chain_env
    env.everywhere(PART_DDL)
    env.manifest("silver", [{"schema": "app", "table": "part", "kind": "partitioned"}, {"schema": "app", "table": "part1", "kind": "partition", "parent": "app.nope"}])
    env.manifest("bronze", [{"schema": "app", "table": "part", "kind": "partitioned"}])
    with pytest.raises(sl.LayerError, match="parent app.nope is not in the same manifest"):
        env.promote("bronze", "silver")


# ================================================================ 7.0.0: post-promote verification
def test_post_promote_verification_extra_rows_are_a_warning_and_missing_rows_an_error_without_rollback(chain_env):
    env = chain_env
    day1(env)
    psql(env.dbs["silver"], "INSERT INTO app.customer (id, name, qty) VALUES (99, 'only in silver', 1)")                 # silver holds a row bronze does not
    env.bronze_load(DELTA1)
    results, code = env.promote("bronze", "silver")
    assert code == 0 and results[0]["status"] == "SUCCESS" and "1 more row(s) in silver (5) than in bronze (4)" in results[0]["message"]
    assert rows(env, "silver") == "1:a:10,2:b2:20,3:c:30,4:d:40,99:only in silver:1"
    psql(env.dbs["silver"], "DELETE FROM app.customer WHERE id IN (1, 99)")                                               # now silver lacks a row
    env.bronze_load("id,name,qty\n3,c3,30\n")
    results, code = env.promote("bronze", "silver")
    assert code != 0 and results[0]["status"] == "SUCCESS" and "verification: rows 4 in bronze -> 3 in silver" in results[0]["message"]
    assert rows(env, "silver") == "2:b2:20,3:c3:30,4:d:40"                                                                  # the data is applied and stays


def test_post_promote_verification_passes_when_counts_match_and_is_informational_for_app_and_vsam(chain_env):
    env = chain_env
    day1(env)
    env.bronze_load(DELTA1)
    for a, b in zip(LAYERS, LAYERS[1:]):
        results, code = env.promote(a, b)
        assert code == 0 and results[0]["message"] == ""
    psql(env.dbs["diamond"], "INSERT INTO app.customer (id, name, qty) VALUES (500, 'application row', 1)")                  # the application adds a row in app
    env.bronze_load("id,name,qty\n4,d,41\n")
    for a, b in zip(LAYERS, LAYERS[1:]):
        results, code = env.promote(a, b)
        assert code == 0                                                                                                  # app is informational
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "customer", "track": "vsam"}])
    psql(env.dbs["silver"], "INSERT INTO app.customer (id, name, qty) VALUES (98, 'extra', 1)")
    env.bronze_load("id,name,qty\n4,d,42\n")
    results, code = env.promote("bronze", "silver")
    assert code == 0                                                                                                      # VSAM stays informational in the verification


def test_post_promote_verification_checks_the_partitions_and_their_indexes(chain_env):
    env = chain_env
    env.everywhere(PART_DDL)
    _part_manifests(env)
    psql(env.dbs["bronze"], "CREATE INDEX ix_part1_v ON app.part1 (v)")                                                   # silver's partition lacks this index
    env.bronze_load("id,d,v\n1,5,a\n2,15,b\n", table="part")
    results, code = env.promote("bronze", "silver")
    assert code == 0 and "INDEX_MISMATCH" in results[0]["message"] and "app.part1" in results[0]["message"]
    assert psql(env.dbs["silver"], "SELECT count(*) FROM app.part") == "2"                                                # the rows are there


def test_post_promote_verification_flags_rows_in_a_default_partition(chain_env):
    env = chain_env
    env.everywhere(PART_DDL + "CREATE TABLE app.part_def PARTITION OF app.part DEFAULT;")
    rows_ = [{"schema": "app", "table": "part", "kind": "partitioned"}] + [{"schema": "app", "table": ch, "kind": "partition", "parent": "app.part"}
                                                                         for ch in ("part1", "part2", "part_def")]
    for l in LAYERS:
        env.manifest(l, rows_)
    env.bronze_load("id,d,v\n1,5,a\n2,99,out of range\n", table="part")
    results, code = env.promote("bronze", "silver")
    assert code == 0 and "DEFAULT_PARTITION_ROWS" in results[0]["message"]                                               # a warning: no row is missing


# ---------------------------------------------------------------- 7.0.0: a full copy into an EMPTY keyless table is a plain insert (the keys come later, from Step 07)
def _keyless_silver(env):
    for l in LAYERS:
        psql(env.dbs[l], "CREATE SCHEMA app; CREATE TABLE app.kl (id int" + (" PRIMARY KEY" if l == "bronze" else "") + ", v text);")
        env.manifest(l, [{"schema": "app", "table": "kl"}])
    env.bronze_load("id,v\n1,a\n2,b\n3,c\n", table="kl")


def test_upsert_of_a_full_copy_into_an_empty_keyless_table_is_a_plain_insert(chain_env):
    env = chain_env
    _keyless_silver(env)
    results, code = env.promote("bronze", "silver")
    assert code == 0 and [(r["status"], r["inserted"], r["updated"]) for r in results] == [("SUCCESS", 3, 0)], results
    assert psql(env.dbs["silver"], "SELECT string_agg(id || v, ',' ORDER BY id) FROM app.kl") == "1a,2b,3c"
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.delta_registry") == "1"


def test_upsert_into_a_keyless_table_that_already_has_rows_still_fails_and_writes_nothing(chain_env):
    env = chain_env
    _keyless_silver(env)
    psql(env.dbs["silver"], "INSERT INTO app.kl VALUES (9, 'x')")
    results, code = env.promote("bronze", "silver", full=True, force_full_without_delta=True)
    assert code != 0 and results[0]["status"] == "FAILED" and "has no key in silver" in results[0]["message"] and "already has rows" in results[0]["message"]
    assert psql(env.dbs["silver"], "SELECT string_agg(id::text, ',' ORDER BY id) FROM app.kl") == "9"


# ================================================================ 7.1.0: cluster staging (UNLOGGED tables in sweep_stage) for big promotes
def _left(env, layer):
    return psql(env.dbs[layer], "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'sweep_stage' AND c.relkind IN ('r', 'p')")


def test_a_cluster_staged_promote_chain_gives_the_same_rows_and_leaves_nothing_in_sweep_stage(chain_env):
    env = chain_env
    day1(env)
    env.bronze_load(DELTA1)
    for a, b in zip(LAYERS, LAYERS[1:]):
        results, code = env.promote(a, b, staging="cluster")
        assert code == 0 and [(r["status"], r["inserted"], r["updated"]) for r in results] == [("SUCCESS", 1, 1)] and results[0]["cluster_staged"] == 1
        assert rows(env, b) == "1:a:10,2:b2:20,3:c:30,4:d:40"
        assert _left(env, b) == "0"
    results, code = env.promote("bronze", "silver", staging="cluster")
    assert code == 0 and [r["status"] for r in results] == ["UP_TO_DATE"]


def test_a_cluster_staged_full_copy_into_an_empty_target_is_a_plain_insert_and_a_dry_run_counts(chain_env):
    env = chain_env
    for l in LAYERS:
        psql(env.dbs[l], "CREATE SCHEMA app; CREATE TABLE app.t (id int PRIMARY KEY, v text);")
        env.manifest(l, [{"schema": "app", "table": "t"}])
    env.bronze_load("id,v\n1,a\n2,b\n3,c\n", table="t")
    results, code = env.promote("bronze", "silver", dry_run=True, staging="cluster")
    assert code == 0 and (results[0]["inserted"], results[0]["updated"]) == (3, 0) and _left(env, "silver") == "0"
    assert psql(env.dbs["silver"], "SELECT count(*) FROM app.t") == "0"
    results, code = env.promote("bronze", "silver", staging="cluster")
    assert code == 0 and results[0]["inserted"] == 3 and _left(env, "silver") == "0"


def test_a_cluster_staged_keyless_insert_only_full_copy_uses_the_novel_table_and_leaves_nothing(chain_env):
    env = chain_env
    for l in LAYERS:
        psql(env.dbs[l], "CREATE SCHEMA app; CREATE TABLE app.kl (a int, b text);")
        env.manifest(l, [{"schema": "app", "table": "kl", "promote_mode": "insert_only"}])
    env.bronze_load("a,b\n1,x\n1,x\n2,y\n", table="kl")
    results, code = env.promote("bronze", "silver", staging="cluster")
    assert code == 0 and results[0]["inserted"] == 3 and psql(env.dbs["silver"], "SELECT count(*) FROM app.kl") == "3" and _left(env, "silver") == "0"


def test_the_auto_decision_uses_the_size_of_the_source_delta_or_table(chain_env):
    env = chain_env
    day1(env)
    env.bronze_load(DELTA1)
    src = sl.get_layer("bronze")
    full = sp.staged_volume_mb(src, "app", "customer", {"full": True, "delta_table": None})
    assert full > 0
    reg = psql(env.dbs["bronze"], "SELECT delta_table FROM sweep_ctl.delta_registry LIMIT 1")
    assert sp.staged_volume_mb(src, "app", "customer", {"full": False, "delta_table": reg}) >= 0
    mb = full / 2
    with sl.use_layer("silver"):
        assert sp.pick_staging(src, "app", "customer", {"full": True, "delta_table": None}, {"staging": "auto", "staging_min_mb": mb})[0].cluster
        assert not sp.pick_staging(src, "app", "customer", {"full": True, "delta_table": None}, {"staging": "auto", "staging_min_mb": full * 10})[0].cluster
        assert not sp.pick_staging(src, "app", "customer", {"full": True, "delta_table": None}, {"staging": "temp", "staging_min_mb": 0})[0].cluster
    results, code = env.promote("bronze", "silver", staging="auto", staging_min_mb=full / 2)
    assert code == 0 and results[0]["cluster_staged"] == 1
    results, code = env.promote("silver", "gold", staging="auto", staging_min_mb=100000)
    assert code == 0 and results[0]["cluster_staged"] == 0


def test_cluster_staging_in_a_database_without_sweep_stage_fails_the_table_with_the_fix(chain_env):
    env = chain_env
    day1(env)
    env.bronze_load(DELTA1)
    psql(env.dbs["silver"], "DROP SCHEMA sweep_stage CASCADE")
    results, code = env.promote("bronze", "silver", staging="cluster")
    assert code != 0 and results[0]["status"] == "FAILED" and "sweep.py migrate" in results[0]["message"] and "--staging temp" in results[0]["message"]
    psql(env.dbs["silver"], "CREATE SCHEMA sweep_stage")
    results, code = env.promote("bronze", "silver", staging="temp")
    assert code == 0 and results[0]["status"] == "SUCCESS"


def test_chain_hands_the_staging_options_to_every_promote_hop(chain_env, monkeypatch):
    env = chain_env
    day1(env)
    seen = []
    real = sp.promote
    monkeypatch.setattr(sp, "promote", lambda *a, **kw: (seen.append((a[:2], kw.get("staging"), kw.get("staging_min_mb"))), real(*a, **kw))[1])
    code = sp.run_chain(until="gold", load_cmds=[], transport="program", staging="cluster", staging_min_mb=7, skip_models=True, skip_objects=True)
    assert code == 0 and seen and all(s[1] == "cluster" and s[2] == 7 for s in seen) and seen[0][0] == ("bronze", "silver"), seen


def test_layers_cleanup_stage_drops_leftovers_reports_and_layers_check_warns(chain_env, capsys):
    import engine.pipeline.sweep_layer_cmds as lc
    import engine.checks.sweep_reconcile as rc
    env = chain_env
    psql(env.dbs["silver"], "CREATE UNLOGGED TABLE sweep_stage._raw_dead0001 AS SELECT generate_series(1, 20000) AS a; CREATE UNLOGGED TABLE sweep_stage._stg_dead0001 (a int);")
    checks = {n: (st, d) for n, st, d in rc._check_layer(sl.get_layer("silver"))}
    assert checks["staging leftovers"][0] == "WARN" and "2 table(s)" in checks["staging leftovers"][1] and "cleanup-stage --layer silver" in checks["staging leftovers"][1]
    assert lc.cleanup_stage_cmd("silver", dry_run=True) == 0 and _left(env, "silver") == "2"
    assert "would free" in capsys.readouterr().out
    assert lc.cleanup_stage_cmd("silver") == 0 and _left(env, "silver") == "0"
    out = capsys.readouterr().out
    assert "DROPPED" in out and "_raw_dead0001" in out and "freed" in out
    assert {n: st for n, st, _ in rc._check_layer(sl.get_layer("silver"))}["staging leftovers"] == "OK"
    assert lc.cleanup_stage_cmd(all_layers=True) == 0 and "nothing in sweep_stage" in capsys.readouterr().out


def test_cleanup_stage_reports_a_table_it_cannot_lock_and_exits_nonzero(chain_env):
    import engine.pipeline.sweep_layer_cmds as lc
    env = chain_env
    psql(env.dbs["silver"], "CREATE UNLOGGED TABLE sweep_stage._raw_busy0001 (a int);")
    holder = subprocess.Popen([c.PSQL_BIN, "-X", "-w", "-h", c.PGHOST, "-p", str(c.PGPORT), "-U", c.PGUSER, "-d", env.dbs["silver"], "-c",
                               "BEGIN; LOCK TABLE sweep_stage._raw_busy0001 IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(8);"],
                              env=c.psql_env(), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(50):
            if psql(env.dbs["silver"], "SELECT count(*) FROM pg_locks WHERE mode = 'AccessExclusiveLock' AND relation = 'sweep_stage._raw_busy0001'::regclass") == "1":
                break
            time.sleep(0.1)
        rows_ = lc.cleanup_stage(sl.get_layer("silver"), lock_timeout="200ms")
        assert [r["status"] for r in rows_] == ["LOCKED"]
        assert lc.cleanup_stage_cmd("silver", lock_timeout="200ms") == 1
    finally:
        holder.kill()
        holder.wait()


def test_a_keyless_model_output_into_an_empty_target_is_a_plain_insert(chain_env):
    """7.4.2: a full copy into an EMPTY keyless target is a plain insert for model_output rows too (a keyless target with rows still fails: test above)."""
    env = chain_env
    env.everywhere("CREATE SCHEMA models; CREATE TABLE models.keyless (id int, total int);")
    for l in LAYERS[1:]:
        env.manifest(l, [{"track": "model_output", "schema": "models", "table": "keyless"}])
    env.manifest("bronze", [])
    psql(env.dbs["silver"], "INSERT INTO models.keyless VALUES (1, 1), (2, 2)")
    results, code = env.promote("silver", "gold")
    by = {r["table"]: r for r in results}
    assert by["models.keyless"]["status"] == "SUCCESS" and by["models.keyless"]["inserted"] == 2, by
    assert rows(env, "gold", "models.keyless", "id, total") == "1:1,2:2"


# ---------------------------------------------------------------- 8.02: --schemas on promote and chain
HR = ("CREATE SCHEMA IF NOT EXISTS hr; CREATE TABLE hr.staff (id int PRIMARY KEY, name text, qty int, modifieddate timestamp);"
      "INSERT INTO hr.staff VALUES (1,'a',10,'2020-01-01');")


def _two_schemas(env):
    env.everywhere(CUSTOMER + HR)
    for l in LAYERS:
        env.manifest(l, [{"schema": "app", "table": "customer"}, {"schema": "hr", "table": "staff"}])
    env.bronze_load(DELTA1)
    env.bronze_load("id,name,qty\n1,a2,11\n", table="staff", schema="hr")


def test_promote_schemas_moves_only_the_tables_of_that_schema(chain_env):
    env = chain_env
    _two_schemas(env)
    results, code = env.promote("bronze", "silver", schemas="hr")
    assert code == 0 and [(r["table"], r["status"]) for r in results] == [("hr.staff", "SUCCESS")]
    assert rows(env, "silver", "hr.staff") == "1:a2:11" and rows(env, "silver") == "1:a:10,2:b:20,3:c:30"       # app.customer was not touched
    results, code = env.promote("bronze", "silver", schemas=" APP ,")                                            # case-insensitive, a list
    assert code == 0 and [(r["table"], r["status"]) for r in results] == [("app.customer", "SUCCESS")]
    assert rows(env, "silver") == "1:a:10,2:b2:20,3:c:30,4:d:40"


def test_promote_schemas_combines_with_tables_and_an_unknown_schema_is_an_error(chain_env):
    env = chain_env
    _two_schemas(env)
    results, code = env.promote("bronze", "silver", schemas="app", tables=["customer"], dry_run=True)
    assert [r["table"] for r in results] == ["app.customer"]
    with pytest.raises(sl.LayerError) as e:
        env.promote("bronze", "silver", schemas="nope")
    assert "nope" in str(e.value)


def test_promote_status_and_the_cli_accept_schemas(chain_env):
    env = chain_env
    _two_schemas(env)
    rows_, _layers = sp.promote_status(schemas="hr")
    assert {r["table"] if isinstance(r, dict) and "table" in r else str(r) for r in rows_} and all("staff" in str(r) for r in rows_)
    out = subprocess.run([sys.executable, "sweep.py", "promote", "--help"], cwd=sp.c.BASE_DIR, capture_output=True, text=True).stdout
    assert "--schemas" in out
    out = subprocess.run([sys.executable, "sweep.py", "chain", "--help"], cwd=sp.c.BASE_DIR, capture_output=True, text=True).stdout
    assert "--schemas" in out


def test_chain_schemas_hands_the_schema_to_every_promote_hop(chain_env, monkeypatch):
    env = chain_env
    _two_schemas(env)
    seen = []
    real = sp.promote
    monkeypatch.setattr(sp, "promote", lambda *a, **kw: (seen.append((a[:2], kw.get("schemas"))), real(*a, **kw))[1])
    code = sp.run_chain(until="gold", load_cmds=[], transport="program", skip_models=True, skip_objects=True, schemas="hr")
    assert code == 0 and [s[1] for s in seen] == ["hr", "hr"] and seen[0][0] == ("bronze", "silver")
    for l in ("silver", "gold"):
        assert rows(env, l, "hr.staff") == "1:a2:11" and rows(env, l) == "1:a:10,2:b:20,3:c:30"
