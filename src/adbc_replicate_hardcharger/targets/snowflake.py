"""A Snowflake destination: every table, staging table and the sync state are named with the destination
database (target.catalog, default: the connection's current database) and their own schema, never the session's
current schema, which a Connection may not have.

The Snowflake ADBC driver's bulk ingest puts the data in a temporary stage of the session's current schema (it
names the stage without a schema), so a session without one, or in another database, is first pointed at the
sync-state schema of the destination database (USE SCHEMA)."""

from __future__ import annotations

import datetime
import hashlib
import uuid
from contextlib import contextmanager, nullcontext
from decimal import Decimal

import pyarrow as pa

from ..arrowutil import transform
from ..sources.base import quote_ident
from ..state import SharedStateStore, StateStore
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


def legacy_namespace(*, replication: str | None) -> str:
    """The hash that names a replication's state tables when it has no state.replication_id."""
    return hashlib.sha256((replication or '').encode()).hexdigest()[:16].upper()


NO_DATABASE = ("The Snowflake destination has no database: choose one in the step's Database field or set the "
               "Connection's Database.")


def session_namespace(*, conn, namespace: tuple[str, str]) -> tuple[str, str]:
    """The (database, schema) the session's unqualified names resolve in, after pointing a session that has no
    current schema, or one in another database, at `namespace` (the destination database and its sync-state
    schema). The driver's bulk ingest needs one for its temporary stage."""
    with conn.cursor() as cur:
        cur.execute(operation="SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")
        database, schema = cur.fetchone()
        if schema and database == namespace[0]:
            return database, schema
        cur.execute(operation=f"USE SCHEMA {quote_ident(name=namespace[0])}.{quote_ident(name=namespace[1])}")
    return namespace


@contextmanager
def staged_table(*, conn, reader: pa.RecordBatchReader, track=None, namespace: tuple[str, str] | None = None):
    """Yield a session-local table after COPY has finished. Callers see all rows or an exception.

    With `namespace` (database, schema), the table is named with the session's database and schema (see
    session_namespace) instead of relying on the session having a current schema."""
    # Quote column names exactly. Snowflake bulk COPY matches names without case distinctions.
    if len({name.casefold() for name in reader.schema.names}) != len(reader.schema):
        raise ValueError("Snowflake bulk ingestion needs column names that are unique ignoring case.")
    columns = ", ".join(f"{quote_ident(name=field.name)} {_column_type(field=field)}" for field in reader.schema)
    name = f"ADBC_REPLICATE_{uuid.uuid4().hex.upper()}"
    qualified = name
    if namespace is not None:
        database, schema = session_namespace(conn=conn, namespace=namespace)
        qualified = f"{quote_ident(name=database)}.{quote_ident(name=schema)}.{name}"
    with conn.cursor() as ddl:
        ddl.execute(operation=f"CREATE TEMPORARY TABLE {qualified} ({columns})")
        try:
            with conn.cursor() as cur, (track(cursor=cur) if track else nullcontext()):
                cur.adbc_ingest(table_name=name, data=reader, mode="append")
            yield qualified
        finally:
            ddl.execute(operation=f"DROP TABLE IF EXISTS {qualified}")


class SnowflakeTarget:
    """Bulk load in a temporary table before publishing the completed copy."""

    def __init__(self, config):
        self.config = config
        self.catalog: str | None = config.catalog
        # The connection's current schema when it is in the destination database (None otherwise): where rules
        # that name no schema write (set by connect()).
        self.default_db_schema: str | None = None
        # The sync-state schema: a session without a usable current schema is pointed at it for bulk ingest.
        self.session_db_schema: str = "_adbc_replicate_hardcharger"
        # The destination is the customer's warehouse: never replace a table this replication didn't create.
        self.replace_existing_tables = config.replace_existing_tables

    def open(self):
        """A connection as the config opens it, before anything is checked (browse)."""
        from adbc_driver_snowflake import dbapi

        return dbapi.connect(uri=self.config.uri, db_kwargs=self.config.options, autocommit=False)

    def connect(self):
        conn = self.open()
        try:
            database, schema = self.query(conn=conn, sql="SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")[0]
            self.catalog = self.config.catalog or database
            if not self.catalog:
                raise ValueError(NO_DATABASE)
            self.default_db_schema = schema if schema and database == self.catalog else None
            return conn
        except BaseException:
            conn.close()
            raise

    def worker_connection(self, conn):
        return self.connect()

    def keep_alive(self, conn, on_failure=None):
        return nullcontext()    # Snowflake ends a session after hours without a statement, not minutes

    def state_store(self, conn, db_schema: str, replication: str | None = None,
                    replication_id: str | None = None):
        """With a state.replication_id: the shared state tables (ADBC_REPLICATE_TABLE_STATE, ...), whose rows carry
        the id, so renaming the replication keeps its state (SharedStateStore). Without one, as before: tables of
        its own named after a hash of its name (a Snowflake database is shared ground)."""
        by_name = f"ADBC_REPLICATE_{legacy_namespace(replication=replication)}_"
        self.session_db_schema = db_schema
        if replication_id is None:
            return StateStore(target=self, conn=conn, db_schema=db_schema, catalog=self.catalog,
                              table_prefix=by_name, timestamp_type="TIMESTAMP_TZ")
        return SharedStateStore(target=self, conn=conn, db_schema=db_schema, catalog=self.catalog,
                                replication_id=replication_id, adopt_prefix=by_name)

    def state_tables(self, conn, catalog: str | None, db_schema: str) -> set[str]:
        """The upper-cased names of the tables in the state db_schema (none when it doesn't exist yet)."""
        database = quote_ident(name=catalog or self.catalog)
        rows = self.query(conn=conn, sql=f"SELECT TABLE_NAME FROM {database}.INFORMATION_SCHEMA.TABLES "
                                         "WHERE TABLE_SCHEMA = ?", parameters=[db_schema])
        return {str(r[0]).upper() for r in rows}

    def _namespace(self) -> tuple[str, str]:
        return self.catalog, self.session_db_schema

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

    def qualified(self, db_schema: str, name: str) -> str:
        return f"{quote_ident(name=self.catalog)}.{quote_ident(name=db_schema)}.{quote_ident(name=name)}"

    def _information_schema(self) -> str:
        return f"{quote_ident(name=self.catalog)}.INFORMATION_SCHEMA"

    def existing_objects(self, conn):
        rows = self.query(conn=conn, sql="SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM "
                                         f"{self._information_schema()}.TABLES")
        return ({(schema, name) for schema, name, kind in rows if kind == "BASE TABLE"},
                {(schema, name) for schema, name, kind in rows if kind != "BASE TABLE"})

    def ensure_db_schema(self, conn, db_schema: str):
        # A schema-scoped writer can use a pre-provisioned schema without CREATE SCHEMA on its database.
        if not self.query(conn=conn, sql=f"SELECT 1 FROM {self._information_schema()}.SCHEMATA WHERE SCHEMA_NAME = ?",
                          parameters=[db_schema]):
            self.execute(conn=conn, sql=f"CREATE SCHEMA IF NOT EXISTS {quote_ident(name=self.catalog)}."
                                        f"{quote_ident(name=db_schema)}")

    def drop(self, conn, db_schema: str, name: str, kind: str):
        raise ValueError(f"Snowflake destination {db_schema}.{name} is a {kind}. Choose a table destination.")

    def ingest(self, conn, db_schema: str, table: str, reader: pa.RecordBatchReader, track=None):
        if table.upper().startswith("ADBC_REPLICATE_"):
            raise ValueError("Snowflake reserves destination names starting with ADBC_REPLICATE_ for sync state.")
        target = self.qualified(db_schema=db_schema, name=table)
        with staged_table(conn=conn, reader=reader, track=track, namespace=self._namespace()) as stage:
            self.execute(conn=conn, sql=f"CREATE OR REPLACE TABLE {target} COPY GRANTS AS SELECT * FROM {stage}")

    def stage(self, conn, db_schema: str, table: str, reader: pa.RecordBatchReader, track=None):
        # Stage all input before MERGE. Snowflake DDL commits pending DML, so cleanup must precede MERGE
        # or happen at session close. Session-local tables are never visible to concurrent runs.
        target = self.qualified(db_schema=db_schema, name=table)
        with staged_table(conn=conn, reader=reader, track=track, namespace=self._namespace()) as stage:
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
