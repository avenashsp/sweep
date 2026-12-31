"""8.67: createdby and createddate are NOT NULL in every table and always filled, the other four audit columns are nullable - whatever Oracle or an FE file says."""
import subprocess
import time

import pytest

import engine.core.sweep_audit as au
import engine.core.sweep_common as c
import engine.evolution.sweep_migrate as mig
from chain_support import LAYERS, chain_env, psql  # noqa: F401 - fixture

pytestmark = pytest.mark.integration


def _q(sql):
    return c.run_psql(sql, tuples_only=True, unaligned=True)


NOT_NULL = "SELECT coalesce(string_agg(attname, ',' ORDER BY attname), '') FROM pg_attribute WHERE attrelid = '{}'::regclass AND attnum > 0 AND attnotnull AND NOT attisdropped"
_not_null = lambda table: _q(NOT_NULL.format(table))      # noqa: E731
RULE = "createdby,createddate"


ALL_SET = ("createdby varchar(40) NOT NULL DEFAULT SESSION_USER, createddate timestamp NOT NULL DEFAULT now(), modifiedby varchar(40) NOT NULL DEFAULT SESSION_USER, "
           "modifieddate timestamp NOT NULL DEFAULT now(), createddate_m timestamp NOT NULL DEFAULT now(), createdby_m varchar(40) NOT NULL DEFAULT 'fe_migration'")
NONE_SET = ALL_SET.replace(" NOT NULL", "")


def test_a_new_table_follows_the_rule_and_an_empty_value_is_filled(pg_db):
    c.set_loader_tag("")
    c.run_psql("CREATE SCHEMA an; CREATE TABLE an.t (id int PRIMARY KEY,\n" + ",\n".join(au.create_table_lines()) + ");" + au.trigger_sql("an", "t"))
    assert _not_null("an.t") == RULE + ",id"
    c.run_psql("INSERT INTO an.t (id, createdby, modifiedby, createddate, modifieddate) VALUES (1, NULL, NULL, NULL, NULL)")
    assert _q("SELECT createdby = SESSION_USER AND modifiedby = SESSION_USER AND createddate = modifieddate AND createdby_m IS NULL FROM an.t") == "t"


@pytest.mark.parametrize("normalize", [True, False])
def test_the_rule_wins_over_an_fe_file_but_never_over_a_key(pg_db, normalize):
    """The post-step of FE files and models (normalize = silver, else gold and diamond). an.t: all six NOT NULL, modifieddate is in the key. an.n: all six nullable, with empty values."""
    c.run_psql(f"CREATE SCHEMA an; CREATE TABLE an.t (id int, {ALL_SET}, PRIMARY KEY (id, modifieddate)) PARTITION BY RANGE (modifieddate);"
               "CREATE TABLE an.t_1 PARTITION OF an.t DEFAULT; INSERT INTO an.t (id, createdby) VALUES (1, 'SRC');"
               f"CREATE TABLE an.n (id int, {NONE_SET}) PARTITION BY RANGE (id); CREATE TABLE an.n_1 PARTITION OF an.n DEFAULT;"
               "INSERT INTO an.n (id, createdby, createddate) VALUES (1, NULL, NULL), (2, 'SRC', '2020-01-02')")
    c.run_psql(au.ensure_for_query_sql("SELECT 'an' AS s, unnest(ARRAY['t', 'n']) AS t", normalize=normalize))
    assert _not_null("an.t") == _not_null("an.t_1") == RULE + ",id,modifieddate"             # part of the primary key: it cannot be nullable
    assert _not_null("an.n") == _not_null("an.n_1") == RULE
    assert _q("SELECT createdby FROM an.t") == "SRC"
    assert _q("SELECT string_agg(id || ':' || (createdby = SESSION_USER) || ':' || createdby || ':' || createddate::date, ' ' ORDER BY id) FROM an.n WHERE id = 2") == "2:false:SRC:2020-01-02"
    assert _q("SELECT createdby = SESSION_USER AND createddate IS NOT NULL FROM an.n WHERE id = 1") == "t"


def test_filling_changes_nothing_else_and_the_trigger_is_on_again(pg_db):
    """A table with the audit trigger (it would keep an empty createdby and change modifieddate). modifiedby may stay empty."""
    c.run_psql(f"CREATE SCHEMA an; CREATE TABLE an.t (id int, {NONE_SET}); INSERT INTO an.t (id, createdby, createddate, modifiedby, modifieddate) VALUES (1, NULL, NULL, NULL, '2020-01-02');"
               + au.trigger_sql("an", "t"))
    c.run_psql(au.not_null_sql("an", "t"))
    assert _not_null("an.t") == RULE
    assert _q("SELECT createdby = SESSION_USER AND createddate IS NOT NULL AND modifiedby IS NULL AND modifieddate = '2020-01-02' FROM an.t") == "t"
    assert _q("SELECT tgenabled FROM pg_trigger WHERE tgrelid = 'an.t'::regclass AND tgname = 'trg_sweep_audit'") == "O"


def test_migrate_brings_old_tables_to_the_rule_and_comes_back_for_a_busy_one(pg_db):
    """before64: as 8.63 and earlier made it. since64: as 8.64 - 8.66 made it, with an empty value."""
    c.run_psql(f"CREATE SCHEMA an; CREATE TABLE an.before64 (id int, {ALL_SET}); CREATE TABLE an.since64 (id int, {NONE_SET}); CREATE TABLE an.busy (id int, {ALL_SET});"
               "CREATE TABLE an.other (createdby varchar(40), modifiedby varchar(40) NOT NULL); INSERT INTO an.before64 (id) VALUES (1); INSERT INTO an.since64 (id, createdby) VALUES (1, NULL)")
    before = _q("SELECT t::text FROM an.before64 t")
    assert mig.audit_not_null_rule(dry_run=True) == (10, []) and _not_null("an.since64") == ""
    holder = subprocess.Popen([c.PSQL_BIN, "-X", "-w", "-h", c.PGHOST, "-p", str(c.PGPORT), "-U", c.PGUSER, "-d", pg_db, "-c", "BEGIN; SELECT * FROM an.busy; SELECT pg_sleep(60)"],
                              env=c.psql_env(), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(100):
        if _q("SELECT count(*) FROM pg_locks WHERE relation = 'an.busy'::regclass") != "0":
            break
        time.sleep(0.1)
    try:
        assert mig.audit_not_null_rule(tries=1) == (6, ["an.busy"])
    finally:
        _q("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND query LIKE '%pg_sleep(60)%' AND pid <> pg_backend_pid()")
        holder.wait()
    assert mig.audit_not_null_rule() == (4, []) and mig.audit_not_null_rule() == (0, [])
    assert _not_null("an.before64") == _not_null("an.since64") == _not_null("an.busy") == RULE and _q("SELECT t::text FROM an.before64 t") == before
    assert _q("SELECT createdby = SESSION_USER FROM an.since64") == "t"
    assert _not_null("an.other") == "modifiedby"                                               # not a table of SWEEP: the six columns are not there


@pytest.mark.parametrize("full", [True, False])
def test_promote_fills_an_empty_createdby_and_lets_an_empty_modifiedby_through(chain_env, full):  # noqa: F811
    """Before 8.64 both were rejected as NOT_NULL. Bronze is a table of 8.64 (nothing NOT NULL). full = the first copy of a table, else a delta into a table with rows."""
    c.set_loader_tag("")
    lines = ", ".join(x.strip() for x in au.create_table_lines())
    for l in LAYERS:
        chain_env.manifest(l, [{"schema": "app", "table": "t"}])
        psql(chain_env.dbs[l], f"CREATE SCHEMA app; CREATE TABLE app.t (id int PRIMARY KEY, {lines.replace(' NOT NULL DEFAULT', ' DEFAULT') if l == 'bronze' else lines});" + au.trigger_sql("app", "t"))
        psql(chain_env.dbs[l], f"ALTER DATABASE {chain_env.dbs[l]} SET timezone = 'America/Chicago'")        # 02:30 does not exist on that day: the value must stay as it is
        if not full:
            psql(chain_env.dbs[l], "INSERT INTO app.t (id) VALUES (9)")
    psql(chain_env.dbs["bronze"], "INSERT INTO app.t (id, createdby) VALUES (1, 'SRC'), (2, 'SRC'); ALTER TABLE app.t DISABLE TRIGGER USER;"
                                  "UPDATE app.t SET createdby = NULL, createddate = NULL, modifiedby = NULL, modifieddate = NULL WHERE id = 2; UPDATE app.t SET createddate = '2024-03-10 02:30:00' WHERE id = 1; ALTER TABLE app.t ENABLE TRIGGER USER;"
                                  "INSERT INTO sweep_ctl.delta_registry (run_id, seq, target_schema, target_table, origin_layer, full_copy, status) VALUES ('r', 1, 'app', 't', 'bronze', true, 'SUCCESS')")
    for a, b in zip(LAYERS, LAYERS[1:]):
        res, rc = chain_env.promote(a, b)
        assert rc == 0 and res[0]["rejected"] == 0
    want = "SELECT string_agg(id || ':' || createdby || ':' || CASE id WHEN 1 THEN createddate::text ELSE (createddate IS NOT NULL)::text END || ':' || coalesce(modifiedby, 'NULL'), ' ' ORDER BY id) FROM app.t WHERE id < 9"
    user = psql(chain_env.dbs["silver"], "SELECT SESSION_USER")
    for l in LAYERS[1:]:
        assert psql(chain_env.dbs[l], want) == f"1:SRC:2024-03-10 02:30:00:{user} 2:{user}:true:NULL"
        assert psql(chain_env.dbs[l], NOT_NULL.format("app.t")) == RULE + ",id"
