"""Stage an Arrow stream in Snowflake using the connection's current database and schema."""

from __future__ import annotations

import datetime
import hashlib
import uuid
from contextlib import contextmanager, nullcontext
from decimal import Decimal

import pyarrow as pa

from ..arrowutil import transform
from ..sources.base import quote_ident
from ..state import StateStore
from .base import DuplicateKeyError
from .hardcharger import is_transient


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


class SnowflakeTarget:
    """Bulk load in a temporary table before publishing the completed copy."""

    def __init__(self, config):
        self.config = config
        self.catalog = None
        # The destination is the customer's warehouse: never replace a table this replication didn't create.
        self.replace_existing_tables = config.replace_existing_tables

    def connect(self):
        from adbc_driver_snowflake import dbapi

        conn = dbapi.connect(uri=self.config.uri, db_kwargs=self.config.options, autocommit=False)
        try:
            self.catalog, schema = self.query(conn=conn, sql="SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")[0]
            if not self.catalog or not schema:
                raise ValueError("The Snowflake destination needs a current database and schema.")
            return conn
        except BaseException:
            conn.close()
            raise

    def worker_connection(self, conn):
        return self.connect()

    def state_store(self, conn, db_schema: str, replication: str | None = None):
        namespace = hashlib.sha256((replication or '').encode()).hexdigest()[:16].upper()
        return StateStore(target=self, conn=conn, db_schema=db_schema,
                          table_prefix=f"ADBC_REPLICATE_{namespace}_", timestamp_type="TIMESTAMP_TZ")

    @staticmethod
    def prepare_reader(reader, names, casts=None):
        for field in reader.schema:
            if (isinstance(field.type, pa.BaseExtensionType)
                    and field.type.extension_name not in ("arrow.uuid", "arrow.json")):
                raise ValueError(f"Unsupported Snowflake column {field.name!r} with Arrow type {field.type}.")
        return transform(reader=reader, names=names, casts=casts)
    is_transient = staticmethod(is_transient)

    @staticmethod
    def _parameters(values):
        # The Snowflake ADBC driver binds text but rejects Arrow timestamp parameters.
        if not values:
            return None
        columns = {}
        for index, value in enumerate(values):
            if isinstance(value, datetime.datetime):
                value = value.isoformat()
            if isinstance(value, Decimal):
                value = str(value)
            columns[str(index)] = pa.array(obj=[value], type=pa.string() if value is None else None)
        return pa.record_batch(data=columns)

    @staticmethod
    def execute(conn, sql: str, parameters: list | None = None):
        with conn.cursor() as cur:
            cur.execute(operation=sql, parameters=SnowflakeTarget._parameters(values=parameters))

    @staticmethod
    def query(conn, sql: str, parameters: list | None = None):
        with conn.cursor() as cur:
            cur.execute(operation=sql, parameters=SnowflakeTarget._parameters(values=parameters))
            return cur.fetchall()

    @staticmethod
    def qualified(db_schema: str, name: str) -> str:
        return f"{quote_ident(name=db_schema)}.{quote_ident(name=name)}"

    def existing_objects(self, conn):
        rows = self.query(conn=conn, sql="SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES")
        return ({(schema, name) for schema, name, kind in rows if kind == "BASE TABLE"},
                {(schema, name) for schema, name, kind in rows if kind != "BASE TABLE"})

    def ensure_db_schema(self, conn, db_schema: str):
        # A schema-scoped writer can use a pre-provisioned schema without CREATE SCHEMA on its database.
        if not self.query(conn=conn, sql="SELECT 1 FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = ?",
                          parameters=[db_schema]):
            self.execute(conn=conn, sql=f"CREATE SCHEMA IF NOT EXISTS {quote_ident(name=db_schema)}")

    def drop(self, conn, db_schema: str, name: str, kind: str):
        raise ValueError(f"Snowflake destination {db_schema}.{name} is a {kind}. Choose a table destination.")

    def ingest(self, conn, db_schema: str, table: str, reader: pa.RecordBatchReader, track=None):
        if table.upper().startswith("ADBC_REPLICATE_"):
            raise ValueError("Snowflake reserves destination names starting with ADBC_REPLICATE_ for sync state.")
        target = self.qualified(db_schema=db_schema, name=table)
        with staged_table(conn=conn, reader=reader, track=track) as stage:
            self.execute(conn=conn, sql=f"CREATE OR REPLACE TABLE {target} COPY GRANTS AS SELECT * FROM {stage}")

    def stage(self, conn, db_schema: str, table: str, reader: pa.RecordBatchReader, track=None):
        # Stage all input before MERGE. Snowflake DDL commits pending DML, so cleanup must precede MERGE
        # or happen at session close. Session-local tables are never visible to concurrent runs.
        target = self.qualified(db_schema=db_schema, name=table)
        with staged_table(conn=conn, reader=reader, track=track) as stage:
            self.execute(conn=conn, sql=f"CREATE OR REPLACE TEMPORARY TABLE {target} AS SELECT * FROM {stage}")

    def merge(self, conn, db_schema: str, table: str, key: list[str], staging_db_schema: str, changes: str,
              keys: str | None):
        target = self.qualified(db_schema=db_schema, name=table)
        staged = self.qualified(db_schema=staging_db_schema, name=changes)
        columns = ", ".join(quote_ident(name=k) for k in key)
        if self.query(conn=conn, sql=f"SELECT 1 FROM {staged} GROUP BY {columns} HAVING COUNT(*) > 1 LIMIT 1"):
            raise DuplicateKeyError(f"Values of ({columns}) occur more than once among the changed rows.")
        match = " AND ".join(f"EQUAL_NULL(t.{quote_ident(name=k)}, s.{quote_ident(name=k)})" for k in key)
        changed = self.query(conn=conn, sql=f"MERGE INTO {target} t USING {staged} s ON {match} "
                                            "WHEN MATCHED THEN UPDATE ALL BY NAME "
                                            "WHEN NOT MATCHED THEN INSERT ALL BY NAME")
        deleted = 0
        if keys is not None:
            current = self.qualified(db_schema=staging_db_schema, name=keys)
            deleted = self.query(conn=conn, sql=f"DELETE FROM {target} t WHERE NOT EXISTS "
                                                f"(SELECT 1 FROM {current} s WHERE {match})")[0][0]
        return sum(changed[0]), deleted

    def append(self, conn, db_schema: str, table: str, staging_db_schema: str, changes: str):
        target = self.qualified(db_schema=db_schema, name=table)
        staged = self.qualified(db_schema=staging_db_schema, name=changes)
        with conn.cursor() as cursor:
            cursor.execute(operation=f"SELECT * FROM {staged} LIMIT 0")
            columns = ", ".join(quote_ident(name=field[0]) for field in cursor.description)
        return self.query(conn=conn, sql=f"INSERT INTO {target} ({columns}) SELECT {columns} FROM {staged}")[0][0]

    def checkpoint(self, conn):
        return None
