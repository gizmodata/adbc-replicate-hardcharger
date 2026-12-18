"""Write only to the dedicated CI schema. Missing credentials or grants fail this gate."""
from decimal import Decimal

import pytest
from conftest import query, snowflake_test_options

from adbc_replicate_hardcharger.targets.snowflake import staged_table

pytestmark = pytest.mark.snowflake_target


@pytest.fixture(scope="module")
def destination():
    from adbc_driver_snowflake import dbapi as sf

    database = "GIZMODATA_REPLICATION_TEST"
    schema = "HARDCHARGER_OUT"
    role = "GIZMODATA_REPLICATION_CI_WRITER"
    options = snowflake_test_options(catalog=database, role=role)
    options["adbc.snowflake.sql.schema"] = schema
    with sf.connect(db_kwargs=options, autocommit=True) as conn, conn.cursor() as cursor:
        cursor.execute(operation="USE SECONDARY ROLES NONE")
        cursor.execute(operation="SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_SCHEMA()")
        assert cursor.fetchone() == ("ADBC_REPLICATE_CI", role, database, schema)
        yield conn


def test_hardcharger_stream_staged_by_ci_writer(hardcharger, destination):
    with hardcharger.cursor() as source:
        source.execute(operation='SELECT * FROM (VALUES (1, 12.34::DECIMAL(12,2)), (2, NULL)) AS t("Id", "Amount")')
        with staged_table(conn=destination, reader=source.fetch_record_batch()) as name:
            assert query(conn=destination, sql=f'SELECT COUNT(*), SUM("Amount") FROM {name}') == [(2, Decimal(value="12.34"))]
            assert query(conn=destination, sql=f'SELECT "Id", "Amount" FROM {name} ORDER BY "Id"') == [
                (1, Decimal(value="12.34")), (2, None)]


def test_scalar_values_and_nulls(destination):
    import datetime as dt

    import pyarrow as pa

    fields = [
        ("Integer", pa.int64(), -(2**63)),
        ("Unsigned", pa.uint64(), 2**64 - 1),
        ("Decimal", pa.decimal128(precision=38, scale=5), Decimal(value="123456789012345678901234567890123.45678")),
        ("Float", pa.float64(), -1.25),
        ("Bool", pa.bool_(), False),
        ("Text", pa.string(), "Mixed Case ✓"),
        ("Bytes", pa.binary(), b"\x00\xff"),
        ("Uuid", pa.uuid(), bytes(range(16))),
        ("Json", pa.json_(), '{"label":"mixed"}'),
        ("Date", pa.date32(), dt.date(year=1969, month=12, day=31)),
        ("Time", pa.time64(unit="us"), dt.time(hour=23, minute=59, second=59, microsecond=987654)),
        ("Wall", pa.timestamp(unit="us"), dt.datetime(year=1976, month=6, day=1, microsecond=123456)),
        ("Instant", pa.timestamp(unit="us", tz="UTC"), dt.datetime(year=1976, month=6, day=1, tzinfo=dt.UTC)),
    ]
    data = pa.table(data={name: pa.array(obj=[value, None], type=dtype) for name, dtype, value in fields})
    from adbc_replicate_hardcharger.targets.snowflake import SnowflakeTarget
    stream = SnowflakeTarget.prepare_reader(reader=data.to_reader(), names=data.schema.names)
    with staged_table(conn=destination, reader=stream) as table:
        rows = query(conn=destination, sql=f'SELECT * FROM {table} ORDER BY "Integer" NULLS LAST')
        assert rows == [tuple(value for _, _, value in fields), (None,) * len(fields)]


def test_full_copy_then_incremental_merge(hardcharger, destination):
    import hashlib
    import uuid

    from conftest import HARDCHARGER_PASSWORD, HARDCHARGER_URI, HARDCHARGER_USERNAME, execute

    from adbc_replicate_hardcharger.config import parse_config
    from adbc_replicate_hardcharger.engine import Replicator

    source_schema = "hc_" + uuid.uuid4().hex
    table = "HC_PROOF_" + uuid.uuid4().hex.upper()
    schema = "HARDCHARGER_OUT"
    options = snowflake_test_options(catalog="GIZMODATA_REPLICATION_TEST", role="GIZMODATA_REPLICATION_CI_WRITER")
    options["adbc.snowflake.sql.schema"] = schema
    config = parse_config(data={
        "version": 1, "name": table, "source": {"type": "hardcharger", "uri": HARDCHARGER_URI,
                                                "username": HARDCHARGER_USERNAME, "password": HARDCHARGER_PASSWORD},
        "target": {"type": "snowflake", "options": options},
        "objects": [{"db_schemas": [source_schema], "tables": [table], "views": [], "target_db_schema": schema}],
        "naming": {"case": "preserve"}, "state": {"db_schema": schema},
        "refresh": {"mode": "incremental", "keys": {f"{source_schema}.{table}": ["id"]},
                    "watermark_column": "stamp", "watermark_lookback_minutes": 0, "merge_max_fraction": 1.0,
                    "detect_deletes": True},
    })
    source = f'"{source_schema}"."{table}"'
    target = f'"{schema}"."{table}"'
    execute(conn=hardcharger, statements=[f'CREATE SCHEMA "{source_schema}"'])
    try:
        execute(conn=hardcharger, statements=[f"CREATE TABLE {source} (id INTEGER, amount INTEGER, stamp TIMESTAMP)",
                                              f"INSERT INTO {source} VALUES (1, 10, '2026-01-01'), (2, 20, '2026-01-01')"])
        first = Replicator(config=config).run()
        assert first.exit_code == 0 and first.stats["tables_copied"] == 1, first
        aggregate = 'SELECT COUNT(*), SUM("amount") FROM '
        assert query(conn=destination, sql=aggregate + target) == query(conn=hardcharger, sql=aggregate + source)
        execute(conn=hardcharger, statements=[f"DELETE FROM {source} WHERE id = 2",
                                              f"UPDATE {source} SET amount = 14, stamp = '2026-01-02' WHERE id = 1",
                                              f"INSERT INTO {source} VALUES (3, 28, '2026-01-02')"])
        second = Replicator(config=config).run()
        assert second.exit_code == 0 and second.stats["tables_merged"] == 1, second
        assert query(conn=destination, sql=aggregate + target) == query(conn=hardcharger, sql=aggregate + source)
        assert query(conn=destination, sql=f'SELECT "id", "amount" FROM {target} ORDER BY "id"') == [(1, 14), (3, 28)]
    finally:
        state_prefix = "ADBC_REPLICATE_" + hashlib.sha256(table.encode()).hexdigest()[:16].upper()
        state_tables = [f'"{schema}".{state_prefix}_{name}' for name in
                        ("TABLE_STATE", "VIEW_STATE", "RUN_LOG", "RUN_OBJECTS")]
        execute(conn=destination, statements=[f"DROP TABLE IF EXISTS {name}" for name in [target, *state_tables]])
        execute(conn=hardcharger, statements=[f'DROP SCHEMA "{source_schema}" CASCADE'])


def test_existing_table_is_replaced_only_when_allowed(hardcharger, destination):
    import hashlib
    import uuid

    from conftest import HARDCHARGER_PASSWORD, HARDCHARGER_URI, HARDCHARGER_USERNAME, execute

    from adbc_replicate_hardcharger.config import parse_config
    from adbc_replicate_hardcharger.engine import Replicator, unmanaged_table_message

    source_schema = "hc_" + uuid.uuid4().hex
    table = "HC_EXISTING_" + uuid.uuid4().hex.upper()
    schema = "HARDCHARGER_OUT"
    options = snowflake_test_options(catalog="GIZMODATA_REPLICATION_TEST", role="GIZMODATA_REPLICATION_CI_WRITER")
    options["adbc.snowflake.sql.schema"] = schema

    def config(**target):
        return parse_config(data={
            "version": 1, "name": table, "source": {"type": "hardcharger", "uri": HARDCHARGER_URI,
                                                    "username": HARDCHARGER_USERNAME, "password": HARDCHARGER_PASSWORD},
            "target": {"type": "snowflake", "options": options, **target},
            "objects": [{"db_schemas": [source_schema], "tables": [table], "views": [], "target_db_schema": schema}],
            "naming": {"case": "preserve"}, "state": {"db_schema": schema},
        })

    source = f'"{source_schema}"."{table}"'
    target = f'"{schema}"."{table}"'
    execute(conn=hardcharger, statements=[f'CREATE SCHEMA "{source_schema}"'])
    try:
        execute(conn=hardcharger, statements=[f"CREATE TABLE {source} (id INTEGER)",
                                              f"INSERT INTO {source} VALUES (1), (2)"])
        # a customer's table of the same name, which this replication didn't create
        execute(conn=destination, statements=[f'CREATE TABLE {target} ("theirs" VARCHAR)',
                                              f"INSERT INTO {target} VALUES ('keep me')"])
        refused = Replicator(config=config()).run()
        assert refused.exit_code == 1 and refused.stats["tables_failed"] == 1, refused
        assert refused.table_failures == {
            f"{source_schema}.{table}": "ExistingTableError: " + unmanaged_table_message(db_schema=schema, table=table)}
        assert query(conn=destination, sql=f'SELECT "theirs" FROM {target}') == [("keep me",)]

        allowed = Replicator(config=config(replace_existing_tables=True)).run()
        assert allowed.exit_code == 0 and allowed.stats["tables_copied"] == 1, allowed
        assert query(conn=destination, sql=f'SELECT "id" FROM {target} ORDER BY "id"') == [(1,), (2,)]

        # now the replication's own table: replaced without the setting
        execute(conn=hardcharger, statements=[f"INSERT INTO {source} VALUES (3)"])
        managed = Replicator(config=config()).run()
        assert managed.exit_code == 0 and managed.stats["tables_copied"] == 1, managed
        assert query(conn=destination, sql=f'SELECT "id" FROM {target} ORDER BY "id"') == [(1,), (2,), (3,)]
    finally:
        state_prefix = "ADBC_REPLICATE_" + hashlib.sha256(table.encode()).hexdigest()[:16].upper()
        state_tables = [f'"{schema}".{state_prefix}_{name}' for name in
                        ("TABLE_STATE", "VIEW_STATE", "RUN_LOG", "RUN_OBJECTS")]
        execute(conn=destination, statements=[f"DROP TABLE IF EXISTS {name}" for name in [target, *state_tables]])
        execute(conn=hardcharger, statements=[f'DROP SCHEMA "{source_schema}" CASCADE'])


def test_target_catalog_without_a_connection_database_or_schema(hardcharger, destination, tmp_path):
    """target.catalog names the database; the Connection names neither a database nor a schema, so every table, the
    staging table and the sync state are written by name (the session is pointed at the state schema for the
    driver's upload stage)."""
    import hashlib
    import json
    import uuid

    from adbc_driver_snowflake import dbapi as sf
    from click.testing import CliRunner
    from conftest import HARDCHARGER_PASSWORD, HARDCHARGER_URI, HARDCHARGER_USERNAME, execute

    from adbc_replicate_hardcharger.cli import main
    from adbc_replicate_hardcharger.config import parse_config
    from adbc_replicate_hardcharger.engine import Replicator
    from adbc_replicate_hardcharger.targets.snowflake import NO_DATABASE

    database = "GIZMODATA_REPLICATION_TEST"
    schema = "HARDCHARGER_OUT"
    source_schema = "hc_" + uuid.uuid4().hex
    table = "HC_CATALOG_" + uuid.uuid4().hex.upper()
    options = snowflake_test_options(catalog=database, role="GIZMODATA_REPLICATION_CI_WRITER")
    del options["adbc.snowflake.sql.db"]
    with sf.connect(db_kwargs=options) as probe, probe.cursor() as cursor:
        cursor.execute(operation="SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")
        landing_database, _ = cursor.fetchone()

    def config(**target):
        return {"version": 1, "name": table,
                "source": {"type": "hardcharger", "uri": HARDCHARGER_URI, "username": HARDCHARGER_USERNAME,
                           "password": HARDCHARGER_PASSWORD},
                "target": {"type": "snowflake", "options": options, **target},
                "objects": [{"db_schemas": [source_schema], "tables": [table], "views": [],
                             "target_db_schema": schema}],
                "naming": {"case": "preserve"}, "state": {"db_schema": schema}}

    # without target.catalog, the Connection's database decides: none at all is refused with the message
    if landing_database is None:
        with pytest.raises(ValueError) as refused:
            Replicator(config=parse_config(data=config())).run()
        assert str(refused.value) == NO_DATABASE

    source = f'"{source_schema}"."{table}"'
    target = f'"{database}"."{schema}"."{table}"'
    execute(conn=hardcharger, statements=[f'CREATE SCHEMA "{source_schema}"'])
    try:
        execute(conn=hardcharger, statements=[f"CREATE TABLE {source} (id INTEGER)",
                                              f"INSERT INTO {source} VALUES (1), (2)"])
        summary = Replicator(config=parse_config(data=config(catalog=database))).run()
        assert summary.exit_code == 0 and summary.stats["tables_copied"] == 1, summary
        assert query(conn=destination, sql=f'SELECT "id" FROM {target} ORDER BY "id"') == [(1,), (2,)]
        again = Replicator(config=parse_config(data=config(catalog=database))).run()
        assert again.exit_code == 0 and again.stats["tables_skipped"] == 1, again

        # browse lists the destination database's schemas (and no INFORMATION_SCHEMA)
        path = tmp_path / "replicate.json"
        path.write_text(data=json.dumps(obj=config(catalog=database)))
        result = CliRunner().invoke(cli=main, args=["browse", "--config", str(path), "--format", "json"])
        assert result.exit_code == 0, result.output
        side = json.loads(s=result.stdout)["target"]
        assert (side["ok"], side["type"], side["error"]) == (True, "snowflake", None), side
        assert side["current_catalog"] == landing_database
        [listed] = [c for c in side["catalogs"] if c["name"] == database]
        assert schema in listed["db_schemas"] and "INFORMATION_SCHEMA" not in listed["db_schemas"]
    finally:
        state_prefix = "ADBC_REPLICATE_" + hashlib.sha256(table.encode()).hexdigest()[:16].upper()
        state_tables = [f'"{database}"."{schema}".{state_prefix}_{name}' for name in
                        ("TABLE_STATE", "VIEW_STATE", "RUN_LOG", "RUN_OBJECTS")]
        execute(conn=destination, statements=[f"DROP TABLE IF EXISTS {name}" for name in [target, *state_tables]])
        execute(conn=hardcharger, statements=[f'DROP SCHEMA "{source_schema}" CASCADE'])


def test_view_copied_as_a_renamed_table_and_skipped_while_unchanged(hardcharger, destination):
    """A Hardcharger view lands in Snowflake as a table (its rows), under the name rename_tables gives it; an
    unchanged view is skipped by its fingerprint, and a change to the table under it is copied again."""
    import hashlib
    import uuid

    from conftest import HARDCHARGER_PASSWORD, HARDCHARGER_URI, HARDCHARGER_USERNAME, execute

    from adbc_replicate_hardcharger.config import parse_config
    from adbc_replicate_hardcharger.engine import Replicator

    suffix = uuid.uuid4().hex.upper()
    source_schema = "hc_" + suffix.lower()
    renamed = "HC_VIEW_COPY_" + suffix
    schema = "HARDCHARGER_OUT"
    options = snowflake_test_options(catalog="GIZMODATA_REPLICATION_TEST", role="GIZMODATA_REPLICATION_CI_WRITER")
    options["adbc.snowflake.sql.schema"] = schema
    config = parse_config(data={
        "version": 1, "name": renamed, "source": {"type": "hardcharger", "uri": HARDCHARGER_URI,
                                                  "username": HARDCHARGER_USERNAME, "password": HARDCHARGER_PASSWORD},
        "target": {"type": "snowflake", "options": options},
        "objects": [{"db_schemas": [source_schema], "tables": [], "views": ["v_totals"], "target_db_schema": schema,
                     "rename_tables": {"v_totals": renamed}}],
        "naming": {"case": "upper"}, "state": {"db_schema": schema},
    })
    target = f'"{schema}"."{renamed}"'
    execute(conn=hardcharger, statements=[f'CREATE SCHEMA "{source_schema}"'])
    try:
        execute(conn=hardcharger, statements=[
            f'CREATE TABLE "{source_schema}".orders (id INTEGER, amount INTEGER)',
            f"INSERT INTO \"{source_schema}\".orders VALUES (1, 10), (2, 20)",
            f'CREATE VIEW "{source_schema}".v_totals AS SELECT id, amount * 2 AS doubled FROM "{source_schema}".orders'])
        first = Replicator(config=config).run()
        assert first.exit_code == 0 and first.stats["tables_copied"] == 1, first
        assert query(conn=destination, sql=f'SELECT "ID", "DOUBLED" FROM {target} ORDER BY "ID"') == [(1, 20), (2, 40)]
        second = Replicator(config=config).run()
        assert second.exit_code == 0 and second.stats["tables_copied"] == 0 and second.stats["tables_skipped"] == 1
        execute(conn=hardcharger, statements=[f"UPDATE \"{source_schema}\".orders SET amount = 15 WHERE id = 1"])
        third = Replicator(config=config).run()
        assert third.exit_code == 0 and third.stats["tables_copied"] == 1, third
        assert query(conn=destination, sql=f'SELECT "ID", "DOUBLED" FROM {target} ORDER BY "ID"') == [(1, 30), (2, 40)]
    finally:
        state_prefix = "ADBC_REPLICATE_" + hashlib.sha256(renamed.encode()).hexdigest()[:16].upper()
        state_tables = [f'"{schema}".{state_prefix}_{name}' for name in
                        ("TABLE_STATE", "VIEW_STATE", "RUN_LOG", "RUN_OBJECTS")]
        execute(conn=destination, statements=[f"DROP TABLE IF EXISTS {name}" for name in [target, *state_tables]])
        execute(conn=hardcharger, statements=[f'DROP SCHEMA "{source_schema}" CASCADE'])



def test_replication_id_keeps_state_across_a_rename(hardcharger, destination):
    """The 2026-12-18 incident on Snowflake itself: without an id a renamed replication's state tables are new
    (named after the name) and its own table is refused; with state.replication_id the first run copies the
    named tables once and a rename keeps the state."""
    import hashlib
    import uuid

    from conftest import HARDCHARGER_PASSWORD, HARDCHARGER_URI, HARDCHARGER_USERNAME, execute

    from adbc_replicate_hardcharger.config import parse_config
    from adbc_replicate_hardcharger.engine import Replicator

    source_schema = "hc_" + uuid.uuid4().hex
    table = "HC_RENAME_" + uuid.uuid4().hex.upper()
    schema = "HARDCHARGER_OUT"
    step = "step-" + uuid.uuid4().hex
    options = snowflake_test_options(catalog="GIZMODATA_REPLICATION_TEST", role="GIZMODATA_REPLICATION_CI_WRITER")
    options["adbc.snowflake.sql.schema"] = schema

    def config(name, replication_id=None):
        state = {"db_schema": schema}
        if replication_id:
            state["replication_id"] = replication_id
        return parse_config(data={
            "version": 1, "name": name, "source": {"type": "hardcharger", "uri": HARDCHARGER_URI,
                                                   "username": HARDCHARGER_USERNAME, "password": HARDCHARGER_PASSWORD},
            "target": {"type": "snowflake", "options": options},
            "objects": [{"db_schemas": [source_schema], "tables": [table], "views": [], "target_db_schema": schema}],
            "naming": {"case": "preserve"}, "state": state,
        })

    names = [table + " old", table + " new"]
    source = f'"{source_schema}"."{table}"'
    target = f'"{schema}"."{table}"'
    execute(conn=hardcharger, statements=[f'CREATE SCHEMA "{source_schema}"'])
    try:
        execute(conn=hardcharger, statements=[f"CREATE TABLE {source} (id INTEGER)",
                                              f"INSERT INTO {source} VALUES (1), (2)"])
        found = query(conn=destination, sql="SELECT TABLE_NAME, TABLE_OWNER, CREATED, LAST_ALTERED FROM "
                                            "GIZMODATA_REPLICATION_TEST.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA "
                                            f"= '{schema}' AND TABLE_NAME IN ('ADBC_REPLICATE_TABLE_STATE', "
                                            "'ADBC_REPLICATE_VIEW_STATE', 'ADBC_REPLICATE_RUN_LOG', "
                                            "'ADBC_REPLICATE_RUN_OBJECTS')")
        print("shared state tables before the test:", found)
        for name, *_ in found:
            print(name, query(conn=destination, sql="SELECT COLUMN_NAME FROM GIZMODATA_REPLICATION_TEST."
                                                    f"INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '{schema}' "
                                                    f"AND TABLE_NAME = '{name}' ORDER BY ORDINAL_POSITION"))
        before = Replicator(config=config(name=names[0])).run()          # a version without replication_id
        assert before.exit_code == 0 and before.stats["tables_copied"] == 1, before
        lost = Replicator(config=config(name=names[1])).run()            # renamed, no id: the incident
        assert lost.exit_code == 1 and lost.stats["tables_failed"] == 1, lost

        adopted = Replicator(config=config(name=names[0], replication_id=step)).run()
        assert adopted.exit_code == 0 and adopted.stats["tables_skipped"] == 1, adopted
        renamed = Replicator(config=config(name=names[1], replication_id=step)).run()
        assert renamed.exit_code == 0 and renamed.stats["tables_skipped"] == 1, renamed
        assert query(conn=destination, sql=f'SELECT "id" FROM {target} ORDER BY "id"') == [(1,), (2,)]
    finally:
        prefixes = ["ADBC_REPLICATE_" + hashlib.sha256(n.encode()).hexdigest()[:16].upper() + "_" for n in names]
        named = [f'"{schema}".{prefix}{kind}' for prefix in prefixes
                 for kind in ("TABLE_STATE", "VIEW_STATE", "RUN_LOG", "RUN_OBJECTS")]
        execute(conn=destination, statements=[f"DROP TABLE IF EXISTS {name}" for name in [target, *named]])
        # the shared tables stay (other runs may use them): remove this test's rows
        execute(conn=destination, statements=[
            f"DELETE FROM \"{schema}\".ADBC_REPLICATE_{kind} WHERE replication_id = '{step}'"
            for kind in ("TABLE_STATE", "VIEW_STATE", "RUN_LOG", "RUN_OBJECTS")])
        execute(conn=hardcharger, statements=[f'DROP SCHEMA "{source_schema}" CASCADE'])
