"""8.64: none of the six audit columns is NOT NULL in the database. The loaders, the models and the trigger still fill them."""
import subprocess
import time

import pytest

import engine.core.sweep_audit as au
import engine.core.sweep_common as c
import engine.evolution.sweep_migrate as mig
from chain_support import LAYERS, chain_env, psql  # noqa: F401

pytestmark = pytest.mark.integration


def _q(sql):
    return c.run_psql(sql, tuples_only=True, unaligned=True)


def _not_null(table):
    return _q(f"SELECT coalesce(string_agg(attname, ',' ORDER BY attname), '') FROM pg_attribute WHERE attrelid = '{table}'::regclass AND attnum > 0 AND attnotnull AND NOT attisdropped")


OLD = ("createdby varchar(40) NOT NULL DEFAULT SESSION_USER, createddate timestamp NOT NULL DEFAULT now(), modifiedby varchar(40) NOT NULL DEFAULT SESSION_USER, "
       "modifieddate timestamp NOT NULL DEFAULT now(), createddate_m timestamp NOT NULL DEFAULT now(), createdby_m varchar(40) NOT NULL DEFAULT 'fe_migration'")


def test_a_new_table_has_six_nullable_columns_and_the_trigger_still_fills_them(pg_db):
    c.set_loader_tag("")
    c.run_psql("CREATE SCHEMA an; CREATE TABLE an.t (id int PRIMARY KEY,\n" + ",\n".join(au.create_table_lines()) + ");" + au.trigger_sql("an", "t"))
    assert _not_null("an.t") == "id"
    c.run_psql("INSERT INTO an.t (id, createdby, modifiedby, createddate, modifieddate) VALUES (1, NULL, NULL, NULL, NULL)")
    assert _q("SELECT createdby = SESSION_USER AND modifiedby = SESSION_USER AND createddate = modifieddate FROM an.t") == "t"


@pytest.mark.parametrize("normalize", [True, False])
def test_not_null_of_an_fe_file_is_taken_off_but_never_from_a_key(pg_db, normalize):
    """The post-step of FE files and models (normalize = silver, else gold and diamond)."""
    c.run_psql(f"CREATE SCHEMA an; CREATE TABLE an.t (id int, {OLD}, PRIMARY KEY (id, createddate)) PARTITION BY RANGE (createddate);"
               "CREATE TABLE an.t_1 PARTITION OF an.t DEFAULT; INSERT INTO an.t (id, createdby) VALUES (1, 'SRC')")
    c.run_psql(au.ensure_for_query_sql("SELECT 'an' AS s, 't' AS t", normalize=normalize))
    assert _not_null("an.t") == _not_null("an.t_1") == "createddate,id"                       # part of the primary key: it cannot be nullable
    assert _q("SELECT createdby FROM an.t") == "SRC"


def test_empty_values_are_filled_once_when_the_table_gets_its_trigger(pg_db):
    c.run_psql("CREATE SCHEMA an; CREATE TABLE an.t (id int, modifiedby varchar(40), modifieddate timestamp); INSERT INTO an.t VALUES (1, NULL, NULL)")
    step = au.ensure_for_query_sql("SELECT 'an' AS s, 't' AS t", normalize=True)
    c.run_psql(step)
    assert _q("SELECT modifiedby = SESSION_USER AND modifieddate IS NOT NULL FROM an.t") == "t"
    c.run_psql("ALTER TABLE an.t DISABLE TRIGGER USER; UPDATE an.t SET modifiedby = NULL; ALTER TABLE an.t ENABLE TRIGGER USER")
    c.run_psql(step)                                                                          # an empty value is allowed now: a big table is not read again
    assert _q("SELECT modifiedby IS NULL FROM an.t") == "t"


def test_migrate_changes_the_tables_that_exist_and_comes_back_for_a_busy_one(pg_db):
    c.run_psql(f"CREATE SCHEMA an; CREATE TABLE an.free (id int, {OLD}); CREATE TABLE an.busy (id int, {OLD}); CREATE TABLE an.other (createdby varchar(40) NOT NULL);"
               "INSERT INTO an.free (id) VALUES (1)")
    before = _q("SELECT t::text FROM an.free t")
    assert mig.nullable_audit_columns(dry_run=True) == (12, []) and _not_null("an.free") != ""
    holder = subprocess.Popen([c.PSQL_BIN, "-X", "-w", "-h", c.PGHOST, "-p", str(c.PGPORT), "-U", c.PGUSER, "-d", pg_db, "-c", "BEGIN; SELECT * FROM an.busy; SELECT pg_sleep(60)"],
                              env=c.psql_env(), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(100):
        if _q("SELECT count(*) FROM pg_locks WHERE relation = 'an.busy'::regclass") != "0":
            break
        time.sleep(0.1)
    try:
        assert mig.nullable_audit_columns(tries=1) == (6, ["an.busy"])
    finally:
        _q("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND query LIKE '%pg_sleep(60)%' AND pid <> pg_backend_pid()")
        holder.wait()
    assert mig.nullable_audit_columns() == (6, []) and mig.nullable_audit_columns() == (0, [])
    assert _not_null("an.free") == _not_null("an.busy") == "" and _q("SELECT t::text FROM an.free t") == before
    assert _not_null("an.other") == "createdby"                                                # not a table of SWEEP: the six columns are not there


def test_a_row_with_empty_audit_columns_is_not_rejected_by_promote(chain_env):  # noqa: F811
    """Before 8.64: rejected as NOT_NULL in silver."""
    c.set_loader_tag("")
    for l in LAYERS:
        chain_env.manifest(l, [{"schema": "app", "table": "t"}])
        psql(chain_env.dbs[l], "CREATE SCHEMA app; CREATE TABLE app.t (id int PRIMARY KEY, " + ", ".join(x.strip() for x in au.create_table_lines()) + ");" + au.trigger_sql("app", "t"))
    psql(chain_env.dbs["bronze"], "INSERT INTO app.t (id) VALUES (1), (2); ALTER TABLE app.t DISABLE TRIGGER USER; UPDATE app.t SET modifiedby = NULL, modifieddate = NULL WHERE id = 2;"
                                  "INSERT INTO sweep_ctl.delta_registry (run_id, seq, target_schema, target_table, origin_layer, full_copy, status) VALUES ('r', 1, 'app', 't', 'bronze', true, 'SUCCESS')")
    for a, b in zip(LAYERS, LAYERS[1:]):
        res, rc = chain_env.promote(a, b)
        assert rc == 0 and res[0]["rejected"] == 0
    assert {psql(chain_env.dbs[l], "SELECT count(*), count(modifiedby), count(modifieddate) FROM app.t") for l in LAYERS} == {"2|1|1"}
