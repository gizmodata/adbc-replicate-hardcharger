"""Stage an Arrow stream in Snowflake using the connection's current database and schema."""

from __future__ import annotations

import uuid
from contextlib import contextmanager, nullcontext

import pyarrow as pa

from ..sources.base import quote_ident


def _column_type(field: pa.Field) -> str:
    dtype = field.type
    types = pa.types
    if types.is_integer(t=dtype):
        return "NUMBER(38,0)"
    if types.is_decimal(t=dtype) and dtype.precision <= 38 and 0 <= dtype.scale <= min(37, dtype.precision):
        return f"NUMBER({dtype.precision},{dtype.scale})"
    if types.is_float32(t=dtype) or types.is_float64(t=dtype):
        return "FLOAT"
    if types.is_boolean(t=dtype):
        return "BOOLEAN"
    if types.is_string(t=dtype) or types.is_large_string(t=dtype):
        return "VARCHAR"
    if types.is_binary(t=dtype) or types.is_large_binary(t=dtype) or types.is_fixed_size_binary(t=dtype):
        return "BINARY"
    if types.is_date(t=dtype):
        return "DATE"
    if types.is_time(t=dtype):
        return "TIME(9)"
    if types.is_timestamp(t=dtype):
        return "TIMESTAMP_TZ(9)" if dtype.tz else "TIMESTAMP_NTZ(9)"
    raise ValueError(f"Cannot stage column {field.name!r} of Arrow type {dtype} in Snowflake.")


@contextmanager
def staged_table(*, conn, reader: pa.RecordBatchReader, track=None):
    """Yield a session-local table after COPY has finished. Callers see all rows or an exception."""
    # Quote column names exactly. Snowflake bulk COPY matches names without case distinctions.
    if len({name.casefold() for name in reader.schema.names}) != len(reader.schema):
        raise ValueError("Snowflake bulk ingestion needs column names that are unique ignoring case.")
    columns = ", ".join(f"{quote_ident(name=field.name)} {_column_type(field=field)}" for field in reader.schema)
    name = f"ADBC_REPLICATE_{uuid.uuid4().hex.upper()}"
    with conn.cursor() as ddl:
        ddl.execute(operation=f"CREATE TEMPORARY TABLE {name} ({columns})")
        try:
            with conn.cursor() as cur, (track(cursor=cur) if track else nullcontext()):
                cur.adbc_ingest(table_name=name, data=reader, mode="append")
            yield name
        finally:
            ddl.execute(operation=f"DROP TABLE IF EXISTS {name}")
