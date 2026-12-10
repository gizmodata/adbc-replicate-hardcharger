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
