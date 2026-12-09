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
        ("Date", pa.date32(), dt.date(year=1969, month=12, day=31)),
        ("Time", pa.time64(unit="us"), dt.time(hour=23, minute=59, second=59, microsecond=987654)),
        ("Wall", pa.timestamp(unit="us"), dt.datetime(year=1976, month=6, day=1, microsecond=123456)),
        ("Instant", pa.timestamp(unit="us", tz="UTC"), dt.datetime(year=1976, month=6, day=1, tzinfo=dt.UTC)),
    ]
    data = pa.table(data={name: pa.array(obj=[value, None], type=dtype) for name, dtype, value in fields})
    with staged_table(conn=destination, reader=data.to_reader()) as table:
        rows = query(conn=destination, sql=f'SELECT * FROM {table} ORDER BY "Integer" NULLS LAST')
        assert rows == [tuple(value for _, _, value in fields), (None,) * len(fields)]
