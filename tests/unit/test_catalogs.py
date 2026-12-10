"""Catalogs: objects[].catalog on a cross-catalog source (names, plan maps and sync state kept apart per catalog),
and a Snowflake destination's database (target.catalog) and schema rules."""

import pytest

from adbc_replicate_hardcharger.config import json_schema, parse_config
from adbc_replicate_hardcharger.engine import Replicator, same_source
from adbc_replicate_hardcharger.models import TABLE, VIEW, Column, SelectedColumn, SourceObject, TableTask
from adbc_replicate_hardcharger.planner import PlanError, build_plan
from adbc_replicate_hardcharger.scrub import config_secrets, scrub
from adbc_replicate_hardcharger.state import StateStore
from adbc_replicate_hardcharger.targets.snowflake import NO_DATABASE, SnowflakeTarget, staged_table

NO_SCHEMA = ("objects[{index}]: the Snowflake destination has no schema for this rule: set its destination schema "
             "(target_db_schema), or give the Connection a schema")


# ---- a source with two catalogs holding the same names ---------------------------------------------------------

class _TwoCatalogs:
    """Catalogs `main_db` (the connection's) and `other_db`, each with db_schema S holding table T and view V."""
    cross_catalog = True
    tracks_row_changes = False

    def current_catalog(self, conn):
        return "main_db"

    def check_catalog(self, conn, catalog):
        pass

    def list_db_schemas(self, conn, catalog):
        return ["S"]

    def list_objects(self, conn, catalog, db_schemas):
        columns = {"main_db": "A", "other_db": "B"}[catalog or "main_db"]
        return [SourceObject(catalog=catalog, db_schema="S", name="T", kind=TABLE,
                             columns=[Column(name=columns, data_type="INTEGER")]),
                SourceObject(catalog=catalog, db_schema="S", name="V", kind=VIEW,
                             columns=[Column(name=columns, data_type="INTEGER")])]

    def lossy_type(self, column):
        return None

    def view_definitions(self, conn, catalog, views):
        return {("S", v.name): f"SELECT {catalog or 'main_db'} FROM S.T" for v in views}


def _hardcharger_config(objects):
    return parse_config(data={"version": 1, "source": {"type": "hardcharger", "uri": "hardcharger://h.invalid"},
                              "target": {"type": "hardcharger", "uri": "hardcharger://t.invalid"},
                              "objects": objects})


def test_same_names_in_two_catalogs_collide_with_both_catalogs_named():
    config = _hardcharger_config(objects=[{"db_schemas": ["S"]}, {"catalog": "other_db", "db_schemas": ["S"]}])
    with pytest.raises(PlanError) as e:
        build_plan(config=config, source=_TwoCatalogs(), conn=None)
    assert str(e.value) == "S.T and other_db.S.T would both be copied to s.t"


def test_two_catalogs_to_two_target_schemas_keep_their_own_maps():
    config = _hardcharger_config(objects=[{"db_schemas": ["S"]},
                                          {"catalog": "other_db", "db_schemas": ["S"], "target_db_schema": "other_s"}])
    plan = build_plan(config=config, source=_TwoCatalogs(), conn=None)
    assert [(t.source.qualified_name, t.target_db_schema, t.target_table) for t in plan.tables] == \
        [("other_db.S.T", "other_s", "t"), ("S.T", "s", "t")]
    assert plan.view_maps(catalog=None)["name_map"] == {("S", "T"): ("s", "t"), ("S", "V"): ("s", "v")}
    assert plan.view_maps(catalog="other_db")["name_map"] == {("S", "T"): ("other_s", "t"),
                                                              ("S", "V"): ("other_s", "v")}
    assert plan.view_maps(catalog=None)["column_types"][("S", "T")] == {"A": "INTEGER"}
    assert plan.view_maps(catalog="other_db")["column_types"][("S", "T")] == {"B": "INTEGER"}
    assert plan.view_maps(catalog="unknown")["name_map"] == {}


def test_view_definitions_are_kept_per_catalog():
    config = _hardcharger_config(objects=[{"db_schemas": ["S"]},
                                          {"catalog": "other_db", "db_schemas": ["S"], "target_db_schema": "other_s"}])
    replicator = Replicator(config=config)
    replicator.source = _TwoCatalogs()
    plan = build_plan(config=config, source=replicator.source, conn=None)
    assert replicator.view_definitions(plan=plan, source_conn=None) == {
        (None, "S", "V"): "SELECT main_db FROM S.T", ("other_db", "S", "V"): "SELECT other_db FROM S.T"}


def test_qualified_name_names_the_catalog_only_when_a_rule_does():
    assert SourceObject(catalog=None, db_schema="S", name="T", kind=TABLE).qualified_name == "S.T"
    assert SourceObject(catalog="c", db_schema="S", name="T", kind=TABLE).qualified_name == "c.S.T"


def test_hardcharger_source_reads_other_catalogs():
    from adbc_replicate_hardcharger.sources import make_source

    source = make_source(config=_hardcharger_config(objects=[{"db_schemas": ["S"]}]).source)
    assert source.cross_catalog is True
    source.check_catalog(conn=None, catalog="other_db")      # no refusal: no query either
    assert source.table_ref(obj=SourceObject(catalog="other_db", db_schema="S", name="T", kind=TABLE)) == \
        '"other_db"."S"."T"'
    assert source.table_ref(obj=SourceObject(catalog=None, db_schema="S", name="T", kind=TABLE)) == '"S"."T"'


# ---- sync state belongs to one source object ---------------------------------------------------------------------

def _task(catalog=None, db_schema="S", name="T"):
    column = Column(name="A", data_type="INTEGER")
    return TableTask(source=SourceObject(catalog=catalog, db_schema=db_schema, name=name, kind=TABLE, columns=[column]),
                     target_db_schema="s", target_table="t", columns=[SelectedColumn(column=column, target_name="a")])


def _state(catalog=None, db_schema="S", name="T"):
    return {"source_catalog": catalog, "source_db_schema": db_schema, "source_table": name}


@pytest.mark.parametrize(argnames=("stored", "task", "expected"), argvalues=[
    (_state(), _task(), True),
    (_state(catalog="main_db"), _task(), True),                     # the default catalog, named or not
    (_state(), _task(catalog="MAIN_DB"), True),                     # ignoring case
    (_state(catalog="other_db"), _task(catalog="other_db"), True),
    (_state(), _task(catalog="other_db"), False),                   # same names, another catalog
    (_state(catalog="other_db"), _task(), False),
    (_state(db_schema="S2"), _task(), False),
    (_state(name="T2"), _task(), False),
    ({"source_catalog": None, "source_db_schema": None, "source_table": None}, _task(), True),
])
def test_same_source(stored, task, expected):
    assert same_source(previous=stored, task=task, default_catalog="main_db") is expected


def test_unknown_default_catalog_compares_named_catalogs_only():
    assert same_source(previous=_state(), task=_task(catalog="other_db"), default_catalog=None) is True
    assert same_source(previous=_state(catalog="a"), task=_task(catalog="b"), default_catalog=None) is False


def test_state_of_another_source_forces_a_whole_copy():
    replicator = Replicator(config=_hardcharger_config(objects=[{"db_schemas": ["S"]}]))

    class _Source:
        def change_marker(self, obj):
            return "marker"          # unchanged marker: with matching state the table would be skipped

        def change_token(self):
            return None

        def column_expr(self, column, mask):
            return column.name

        def error_hint(self, error):
            return None

        def fingerprint_sql(self, task):
            return None

    replicator.source = _Source()
    replicator._copy = lambda task, sconn, tconn, exists_as_view: 7
    task = _task(catalog="other_db")
    previous = {"column_signature": replicator.signature(task=task), "change_marker": "marker", "fingerprint": None,
                "row_count": 7, "change_token": None}
    changed = replicator.sync_table(task=task, previous={**previous, "same_source": False}, exists_as_table=True,
                                    exists_as_view=False, main_source=None, main_target=None)
    assert (changed.action, changed.reason, changed.error) == \
        ("copied", "the source changed (another catalog, db_schema or table)", None)
    # positive twin: the same source's state skips the unchanged table
    same = replicator.sync_table(task=task, previous={**previous, "same_source": True}, exists_as_table=True,
                                 exists_as_view=False, main_source=None, main_target=None)
    assert (same.action, same.reason) == ("skipped", "unchanged (change marker)")


# ---- Snowflake destination: database and schema ------------------------------------------------------------------

class _Cursor:
    def __init__(self, conn):
        self.conn = conn
        self.rows = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, operation, parameters=None):
        self.conn.statements.append(operation)
        self.rows = self.conn.answer(operation)

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0]

    def adbc_ingest(self, table_name, data, mode):
        self.conn.statements.append(f"INGEST {table_name} {mode}")


class _Snowflake:
    """A fake Snowflake connection: CURRENT_DATABASE()/CURRENT_SCHEMA() answer `database` and `schema`."""

    def __init__(self, database, schema, schemata=()):
        self.database, self.schema, self.schemata = database, schema, set(schemata)
        self.statements = []
        self.closed = False

    def cursor(self):
        return _Cursor(conn=self)

    def close(self):
        self.closed = True

    def answer(self, sql):
        if sql.startswith("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()"):
            return [(self.database, self.schema)]
        if sql.startswith("USE SCHEMA"):
            self.database, self.schema = "pinned", "pinned"
            return []
        if "SCHEMATA" in sql:
            return [(1,)] if self.schemata else []
        return []


def _snowflake(conn, **target):
    config = parse_config(data={"version": 1, "source": {"type": "duckdb"},
                                "target": {"type": "snowflake", **target},
                                "objects": [{"db_schemas": ["main"], "views": [], "target_db_schema": "OUT"}]})
    target = SnowflakeTarget(config=config.target)
    target.open = lambda: conn
    return target


def test_snowflake_without_a_database_fails_with_the_message():
    conn = _Snowflake(database=None, schema=None)
    with pytest.raises(ValueError) as e:
        _snowflake(conn=conn).connect()
    assert str(e.value) == ("The Snowflake destination has no database: choose one in the step's Database field or "
                            "set the Connection's Database.") == NO_DATABASE
    assert conn.closed


def test_snowflake_catalog_needs_no_connection_database():
    target = _snowflake(conn=_Snowflake(database=None, schema=None), catalog="ANALYTICS")
    target.connect()
    assert (target.catalog, target.default_db_schema) == ("ANALYTICS", None)


def test_snowflake_database_without_a_schema_connects():
    target = _snowflake(conn=_Snowflake(database="DB", schema=None))
    target.connect()
    assert (target.catalog, target.default_db_schema) == ("DB", None)


def test_snowflake_current_schema_is_the_default_only_in_its_database():
    target = _snowflake(conn=_Snowflake(database="DB", schema="PUBLIC"))
    target.connect()
    assert (target.catalog, target.default_db_schema) == ("DB", "PUBLIC")
    target = _snowflake(conn=_Snowflake(database="DB", schema="PUBLIC"), catalog="OTHER")
    target.connect()
    assert (target.catalog, target.default_db_schema) == ("OTHER", None)


def test_snowflake_names_carry_the_database():
    conn = _Snowflake(database="DB", schema=None)
    target = _snowflake(conn=conn, catalog="ANALYTICS")
    target.connect()
    assert target.qualified(db_schema="OUT", name="orders") == '"ANALYTICS"."OUT"."orders"'
    target.existing_objects(conn=conn)
    target.ensure_db_schema(conn=conn, db_schema="OUT")
    assert conn.statements[-3:] == [
        'SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM "ANALYTICS".INFORMATION_SCHEMA.TABLES',
        'SELECT 1 FROM "ANALYTICS".INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = ?',
        'CREATE SCHEMA IF NOT EXISTS "ANALYTICS"."OUT"']
    store = target.state_store(conn=conn, db_schema="STATE", replication="r")
    assert store.table_state.startswith('"ANALYTICS"."STATE".ADBC_REPLICATE_')
    assert target.session_db_schema == "STATE"


def test_state_store_without_a_catalog_is_unchanged():
    store = StateStore(target=None, conn=None, db_schema="_adbc_replicate_hardcharger")
    assert store.table_state == '"_adbc_replicate_hardcharger".table_state'


def _reader():
    import pyarrow as pa

    return pa.RecordBatchReader.from_batches(schema=pa.schema(fields=[("id", pa.int64())]), batches=[])


def test_staging_without_a_current_schema_points_the_session_at_the_namespace():
    conn = _Snowflake(database="DB", schema=None)
    with staged_table(conn=conn, reader=_reader(), namespace=("ANALYTICS", "STATE")) as name:
        assert name.startswith('"ANALYTICS"."STATE".ADBC_REPLICATE_')
    assert conn.statements[1] == 'USE SCHEMA "ANALYTICS"."STATE"'
    assert conn.statements[2].startswith('CREATE TEMPORARY TABLE "ANALYTICS"."STATE".ADBC_REPLICATE_')
    assert conn.statements[3].startswith("INGEST ADBC_REPLICATE_")
    assert conn.statements[-1].startswith('DROP TABLE IF EXISTS "ANALYTICS"."STATE".ADBC_REPLICATE_')


def test_staging_in_another_database_points_the_session_at_the_namespace():
    conn = _Snowflake(database="OTHER", schema="PUBLIC")
    with staged_table(conn=conn, reader=_reader(), namespace=("ANALYTICS", "STATE")):
        pass
    assert conn.statements[1] == 'USE SCHEMA "ANALYTICS"."STATE"'


def test_staging_keeps_a_usable_current_schema():
    # positive twin: a current schema in the destination database is used as it is, and named
    conn = _Snowflake(database="ANALYTICS", schema="PUBLIC")
    with staged_table(conn=conn, reader=_reader(), namespace=("ANALYTICS", "STATE")) as name:
        assert name.startswith('"ANALYTICS"."PUBLIC".ADBC_REPLICATE_')
    assert not any(s.startswith("USE ") for s in conn.statements)


class _OneSchema:
    cross_catalog = False
    tracks_row_changes = False

    def check_catalog(self, conn, catalog):
        pass

    def list_db_schemas(self, conn, catalog):
        return ["main"]

    def list_objects(self, conn, catalog, db_schemas):
        return [SourceObject(catalog=None, db_schema="main", name="orders", kind=TABLE,
                             columns=[Column(name="id", data_type="INTEGER")])]

    def lossy_type(self, column):
        return None


def _snowflake_plan(rule, options=None, default=None):
    config = parse_config(data={"version": 1, "source": {"type": "duckdb"},
                                "target": {"type": "snowflake", "options": options or {}},
                                "objects": [{"db_schemas": ["other"], "views": [], "target_db_schema": "X"},
                                            {"db_schemas": ["main"], "views": [], **rule}]})
    return build_plan(config=config, source=_OneSchema(), conn=None, target_default_db_schema=default)


def test_snowflake_rule_without_any_schema_is_refused_by_index():
    with pytest.raises(PlanError) as e:
        _snowflake_plan(rule={})
    assert str(e.value) == NO_SCHEMA.format(index=1)


@pytest.mark.parametrize(argnames=("rule", "options", "default", "expected"), argvalues=[
    ({"target_db_schema": "Raw"}, None, None, "Raw"),
    ({}, {"adbc.snowflake.sql.schema": "OPT"}, None, "OPT"),
    ({}, None, "CURRENT", "CURRENT"),
    ({"target_db_schema": "Raw"}, {"adbc.snowflake.sql.schema": "OPT"}, "CURRENT", "Raw"),
    ({}, {"adbc.snowflake.sql.schema": "OPT"}, "CURRENT", "OPT"),
])
def test_snowflake_rule_schema_order(rule, options, default, expected):
    plan = _snowflake_plan(rule=rule, options=options, default=default)
    assert [(t.target_db_schema, t.target_table) for t in plan.tables] == [(expected, "orders")]


def test_needs_target_schema_only_when_a_rule_relies_on_it():
    def replicator(rule, options=None):
        return Replicator(config=parse_config(data={
            "version": 1, "source": {"type": "duckdb"}, "target": {"type": "snowflake", "options": options or {}},
            "objects": [{"db_schemas": ["main"], "views": [], **rule}]}))

    assert replicator(rule={}).needs_target_schema() is True
    assert replicator(rule={"target_db_schema": "X"}).needs_target_schema() is False
    assert replicator(rule={}, options={"adbc.snowflake.sql.schema": "S"}).needs_target_schema() is False


def test_schema_documents_both_catalog_settings():
    definitions = json_schema()["$defs"]
    catalog = definitions["SnowflakeTarget"]["properties"]["catalog"]
    assert catalog["default"] is None and {"type": "string"} in catalog["anyOf"]
    assert "Hardcharger" in definitions["ObjectRule"]["properties"]["catalog"]["description"]


# ---- credential scrubbing ------------------------------------------------------------------------------------------

def test_scrub_removes_secrets_in_every_form():
    config = parse_config(data={
        "version": 1,
        "source": {"type": "postgresql", "uri": "postgresql://u:uri%2Fpass@db.invalid/x", "password": "p@ss w0rd"},
        "target": {"type": "snowflake", "options": {
            "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value": "PRIVATEKEYVALUE",
            "adbc.snowflake.sql.warehouse": "WAREHOUSE_1"}},
        "objects": [{"db_schemas": ["main"], "views": [], "target_db_schema": "X"}]})
    assert {"p@ss w0rd", "PRIVATEKEYVALUE", "uri%2Fpass", "uri/pass"} <= config_secrets(config=config)
    assert "WAREHOUSE_1" not in config_secrets(config=config)
    text = ("raw p@ss w0rd, url p%40ss%20w0rd, plus p%40ss+w0rd, key PRIVATEKEYVALUE, uri/pass, "
            "dsn postgresql://u:other@h/db, pair pwd=abc123;, pem -----BEGIN PRIVATE KEY-----\nMII\n"
            "-----END PRIVATE KEY----- warehouse WAREHOUSE_1")
    assert scrub(text=text, config=config) == (
        "raw ***, url ***, plus ***, key ***, ***, dsn postgresql://u:***@h/db, pair pwd=***;, pem *** "
        "warehouse WAREHOUSE_1")


def test_scrub_leaves_plain_text_and_short_values():
    assert scrub(text="table S.T not found", secrets={"ab"}) == "table S.T not found"
    assert scrub(text=None) is None


def test_plan_asks_the_snowflake_destination_for_its_schema_and_scrubs_a_failure(tmp_path, monkeypatch):
    import json

    from click.testing import CliRunner

    from adbc_replicate_hardcharger.cli import main

    secret = "pkcs8-secret-value"
    path = tmp_path / "replicate.json"
    path.write_text(data=json.dumps(obj={
        "version": 1, "source": {"type": "duckdb"},
        "target": {"type": "snowflake",
                   "options": {"adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value": secret}},
        "objects": [{"db_schemas": ["main"], "views": []}]}))

    def refuse(self):
        raise ConnectionError(f"login failed with key {secret}")

    monkeypatch.setattr(target=SnowflakeTarget, name="open", value=refuse)
    result = CliRunner().invoke(cli=main, args=["plan", "--config", str(path)])
    assert result.exit_code == 1
    assert result.stderr == ("❌ can't connect to the Snowflake destination to find its schema: ConnectionError: "
                             "login failed with key ***\n")
    # positive twin: a rule naming its schema needs no destination connection (the plan reaches the source)
    data = json.loads(s=path.read_text())
    data["objects"][0]["target_db_schema"] = "RAW"
    path.write_text(data=json.dumps(obj=data))
    result = CliRunner().invoke(cli=main, args=["plan", "--config", str(path), "--format", "json"])
    assert result.exit_code == 0, result.output
    assert json.loads(s=result.stdout)["tables"] == []
