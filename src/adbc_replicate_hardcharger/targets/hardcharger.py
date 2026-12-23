"""The target: a Hardcharger server (DuckDB 2.0 over the Chargewire protocol).

It speaks DuckDB SQL, so catalog introspection, view DDL and sync-state tables are written in it. Loads use
ADBC bulk ingest (`adbc_ingest`, mode "replace", sent as `ingest_parts` parts at once) inside a transaction,
so readers keep seeing the previous copy of a table until the new one commits; a rollback undoes a load,
parts and all (checked by the integration tests).
"""

from __future__ import annotations

import threading
import time
from contextlib import nullcontext, suppress

import pyarrow as pa

from ..arrowutil import transform
from ..config import HardchargerTarget as HardchargerConfig
from ..sources.base import quote_ident
from ..state import StateStore
from .base import DuplicateKeyError

# Network failures while a result streams in from the source (the source driver's message is
# wrapped in the target's ingest error). Snowflake hands results over as chunk downloads from
# cloud storage, and one read timing out fails the whole load: "[Snowflake] arrow/ipc: could not
# read message body: read tcp ...: read: operation timed out".
_NETWORK_ERRORS = ("read: operation timed out", "i/o timeout", "connection reset by peer", "broken pipe",
                   "could not read message body", "unexpected EOF")


def is_transient(error: BaseException | str) -> bool:
    """A connection-level failure worth retrying: the server refusing new statements while it shuts
    down (server_draining), or a network read failing mid-stream, as opposed to an error in the request."""
    text = str(error)
    return "(server_draining," in text or any(marker in text for marker in _NETWORK_ERRORS)


def _failed_before_running(error: BaseException) -> bool:
    """True when a statement was refused before it ran, so it can be resent: a Chargewire server that is
    shutting down refuses new statements with 503 server_draining (spec §11.1)."""
    return "(server_draining," in str(error)


STATEMENT_RETRIES = 3

# What a ROLLBACK is answered when the server rolled the transaction back before it.
_ALREADY_ROLLED_BACK = ("no transaction is active", "the server no longer has session")

# How often a load that is waiting for its source reads its session. Well under any sensible session_idle_timeout.
KEEP_ALIVE_SECONDS = 15.0
SESSION_ID_OPTION = "hardcharger.session.id"
SESSION_TRANSACTION_OPTION = "hardcharger.session.transaction"     # reading it is one small request

# Every name adbc-driver-hardcharger takes for an option this target sets by default: the ADBC style-guide
# name (2.7.0 on) first, then the older ones, which still work with a deprecation warning. A user who sets
# any of them in target.options replaces the default, which is then not sent at all: given one option
# under two names, the driver uses the style-guide name, so a default sent beside an old name would win
# over the user's value.
INGEST_PARTS_OPTION = ("hardcharger.ingest.parts", "chargewire.ingest.parts", "adbc.hardcharger.ingest.parts",
                       "adbc.chargewire.ingest.parts", "adbc.warp.ingest.parts")
# The setting may also be named with its server-side prefix (hardcharger.query_timeout), which the driver
# accepts after the option prefix.
QUERY_TIMEOUT_OPTION = ("hardcharger.setting.query_timeout", "adbc.hardcharger.setting.query_timeout",
                        "hardcharger.setting.hardcharger.query_timeout",
                        "adbc.hardcharger.setting.hardcharger.query_timeout")


class TargetCatalogError(Exception):
    """The configured target catalog doesn't exist on the server."""


class TransactionLostError(Exception):
    """The server ended the session a transaction was open in, so the transaction was rolled back."""


class LazyTransactionConnection:
    """The driver's connection with a transaction open only while there is work in it.

    With autocommit off, a Chargewire session holds a transaction open for as long as it exists: a commit ends one
    and starts the next (spec §5.2). The server ends a session that sends nothing for `session_idle_timeout`, and
    the driver then rightly refuses to carry on, since a transaction was lost. The run's main connection sends
    nothing while a table copies, so one long copy failed the run when it came to record the table.

    Here the driver's connection stays in autocommit. The first cursor after a commit or rollback sends BEGIN, and
    commit() and rollback() end it, so between units of work nothing is open and nothing can be lost: when the
    server ended the session in between, the driver opens another with the same catalog and settings and sends the
    BEGIN there. A session lost inside a transaction stays an error, and never lets the rest of that transaction
    run on its own in the session that replaces it."""

    def __init__(self, connection) -> None:
        self._connection = connection
        self._transaction_session: str | None = None    # the session a transaction is open in

    def __getattr__(self, name: str):
        return getattr(self._connection, name)

    @property
    def adbc_current_catalog(self) -> str:
        return self._connection.adbc_current_catalog

    @adbc_current_catalog.setter
    def adbc_current_catalog(self, catalog: str) -> None:
        self._connection.adbc_current_catalog = catalog

    def adbc_clone(self) -> LazyTransactionConnection:
        clone = self._connection.adbc_clone()
        try:
            clone.adbc_connection.set_autocommit(True)   # a clone starts with autocommit off
        except BaseException:
            clone.close()  # an open clone keeps its database (shared with this connection) from closing
            raise
        return LazyTransactionConnection(connection=clone)

    def _send(self, sql: str) -> None:
        with self._connection.cursor() as cur:
            cur.execute(operation=sql)

    def _session_id(self) -> str:
        """The driver's current session. It knows the id, so reading it sends nothing."""
        return self._connection.adbc_connection.get_option(key=SESSION_ID_OPTION)

    def _check_session(self) -> None:
        """Refuse to go on when the driver has replaced the session the transaction was in."""
        if self._session_id() != self._transaction_session:
            raise TransactionLostError("the server ended the session this transaction was open in, and rolled it back")

    def begin(self) -> str:
        """Open a transaction unless one is open. Returns the id of the session it is in."""
        if self._transaction_session is None:
            try:
                self._send(sql="BEGIN")
            except BaseException:
                with suppress(Exception):
                    self._send(sql="ROLLBACK")      # in case it did run and only its answer was lost
                raise
            self._transaction_session = self._session_id()
        return self._transaction_session

    def cursor(self, **kwargs):
        self.begin()
        self._check_session()
        return self._connection.cursor(**kwargs)

    def commit(self) -> None:
        if self._transaction_session is not None:
            self._check_session()
            self._send(sql="COMMIT")
            # Not reached when COMMIT fails: the rollback that follows must still reach the server.
            self._transaction_session = None

    def rollback(self) -> None:
        if self._transaction_session is None:
            return
        self._transaction_session = None
        try:
            # Sent after a lost session too: it tells the driver that no transaction is open in the new one.
            self._send(sql="ROLLBACK")
        except Exception as e:
            if not any(text in str(e) for text in _ALREADY_ROLLED_BACK):
                raise

    def close(self) -> None:
        self._connection.close()    # ends the session, which rolls back what is open


class SessionKeeper:
    """Keeps a load's session from counting as idle while its transaction waits for the source.

    A load can go long without sending anything: before a query's first rows, while rows too few to fill a request
    trickle in, or between a merge's two reads. The transaction is real work there, so a lost session can't be
    replaced; it has to stay. This thread reads the session every KEEP_ALIVE_SECONDS until the load is over, and
    stops with the process, so the session of a run that died still ends after the timeout.

    It does so over a connection of its own, attached to the session. The driver never replaces an attached session,
    while a read on the load's own connection could be the request that finds the session gone and gets it replaced
    unnoticed by the load. The connection opens at the first read, so a quick load never signs in twice."""

    def __init__(self, attach) -> None:
        self._attach = attach       # opens the attached connection
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="keep-session", daemon=True)

    def __enter__(self) -> SessionKeeper:
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        # Bounded: a read that hangs must not hold up the load (the thread is a daemon and closes after itself).
        self._thread.join(timeout=5)

    def _run(self) -> None:
        conn = None
        try:
            while not self._stop.wait(timeout=KEEP_ALIVE_SECONDS):
                # A failure is the load's to report, if it is one: when the session is gone, its next request says so.
                with suppress(Exception):
                    conn = conn or self._attach()
                    conn.adbc_connection.get_option(key=SESSION_TRANSACTION_OPTION)
        finally:
            if conn is not None:
                with suppress(Exception):
                    conn.close()        # leaves the session it was attached to


class HardchargerTarget:
    dialect = "duckdb"
    # The destination is the replication's own server, which it may overwrite (unchanged since 1.0).
    replace_existing_tables = True
    prepare_reader = staticmethod(transform)
    is_transient = staticmethod(is_transient)

    def state_store(self, conn, db_schema: str, replication: str | None = None,
                    replication_id: str | None = None) -> StateStore:
        # State here is keyed by the destination table alone, never by name: a rename keeps it, with or without
        # a replication_id, so the id changes nothing on a Hardcharger destination.
        return StateStore(target=self, conn=conn, db_schema=db_schema)

    def __init__(self, config: HardchargerConfig) -> None:
        self.config = config
        self.catalog: str | None = config.catalog

    # ---- connections ----------------------------------------------------------------------

    def _open(self):
        from ..sources.hardcharger import hardcharger_connect

        options = self.config.options
        db_kwargs = {}
        if not any(name in options for name in INGEST_PARTS_OPTION):
            db_kwargs[INGEST_PARTS_OPTION[0]] = str(self.config.ingest_parts)
        if self.config.statement_timeout_seconds and not any(name in options for name in QUERY_TIMEOUT_OPTION):
            # hardcharger.query_timeout on every session this database opens (clones included)
            db_kwargs[QUERY_TIMEOUT_OPTION[0]] = str(self.config.statement_timeout_seconds)
        return LazyTransactionConnection(
            connection=hardcharger_connect(config=self.config, autocommit=True, db_kwargs=db_kwargs))

    @staticmethod
    def _use_catalog(conn, catalog: str) -> None:
        """Make catalog the connection's current catalog through the driver (a Chargewire session option), not
        SQL USE: the driver sets it again in every session that replaces a lost one, where a USE would be gone
        and every "db_schema"."table" name would resolve against the server's default catalog."""
        conn.adbc_current_catalog = catalog

    def connect(self):
        conn = self._open()
        try:
            if self.catalog:
                # Checked first, for an error that says what to do about it.
                found = self.query(conn=conn, sql="SELECT count(*) FROM duckdb_databases() "
                                                  "WHERE lower(database_name) = lower(?)", parameters=[self.catalog])
                conn.commit()
                if not found[0][0]:
                    raise TargetCatalogError(f"the target catalog {self.catalog!r} doesn't exist on the server: "
                                             "attach it there, or leave target.catalog out to use the server's "
                                             "default catalog")
                self._use_catalog(conn=conn, catalog=self.catalog)
            else:
                self.catalog = self.query(conn=conn, sql="SELECT current_database()")[0][0]
                conn.commit()
        except BaseException:
            conn.close()
            raise
        return conn

    def worker_connection(self, conn):
        clone = conn.adbc_clone()
        try:
            self._use_catalog(conn=clone, catalog=self.catalog)
        except BaseException:
            clone.close()  # an open clone keeps its database (shared with conn) from closing
            raise
        return clone

    def keep_alive(self, conn) -> SessionKeeper:
        """Open conn's transaction and keep its session in use until the `with` block ends (see SessionKeeper)."""
        from ..sources.hardcharger import hardcharger_connect

        session_id = conn.begin()
        # Attaching applies session options (settings, tags) to the session again: leave out every option that isn't
        # about reaching the server or signing in.
        about_the_session = (".setting.", ".global_setting.", "_tag", ".ingest.", ".query.")
        options = {name: value for name, value in self.config.options.items()
                   if not any(part in name for part in about_the_session)}
        config = self.config.model_copy(update={"options": options})
        return SessionKeeper(attach=lambda: hardcharger_connect(config=config, autocommit=True, session_id=session_id))

    # ---- SQL helpers ----------------------------------------------------------------------

    @staticmethod
    def _run(conn, sql: str, parameters: list | None, fetch: bool):
        for attempt in range(STATEMENT_RETRIES + 1):
            try:
                with conn.cursor() as cur:
                    if parameters is None:
                        cur.execute(operation=sql)
                    else:
                        cur.execute(operation=sql, parameters=parameters)
                    return cur.fetchall() if fetch else None
            except Exception as e:
                # Only a statement that never ran is resent; anything later may have executed.
                if attempt == STATEMENT_RETRIES or not _failed_before_running(error=e):
                    raise
                time.sleep(2 ** attempt)

    @staticmethod
    def execute(conn, sql: str, parameters: list | None = None) -> None:
        HardchargerTarget._run(conn=conn, sql=sql, parameters=parameters, fetch=False)

    @staticmethod
    def query(conn, sql: str, parameters: list | None = None) -> list[tuple]:
        return HardchargerTarget._run(conn=conn, sql=sql, parameters=parameters, fetch=True)

    def qualified(self, db_schema: str, name: str) -> str:
        parts = [db_schema, name]
        if self.catalog and db_schema.lower() == self.catalog.lower():
            parts.insert(0, self.catalog)   # "shop"."orders" is ambiguous when the catalog is also shop
        return ".".join(quote_ident(name=p) for p in parts)

    # ---- catalog --------------------------------------------------------------------------

    def existing_objects(self, conn) -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
        """All (db_schema, name) tables and views in the target catalog, in one query each rather than a
        query per object."""
        tables = {(s, n) for s, n in self.query(
            conn=conn, sql="SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = ?",
            parameters=[self.catalog])}
        views = {(s, n) for s, n in self.query(
            conn=conn, sql="SELECT schema_name, view_name FROM duckdb_views() WHERE database_name = ? AND NOT internal",
            parameters=[self.catalog])}
        conn.commit()
        return tables, views

    def ensure_db_schema(self, conn, db_schema: str) -> None:
        self.execute(conn=conn, sql=f"CREATE SCHEMA IF NOT EXISTS {quote_ident(name=self.catalog)}."
                                    f"{quote_ident(name=db_schema)}")
        conn.commit()

    def drop(self, conn, db_schema: str, name: str, kind: str) -> None:
        self.execute(conn=conn, sql=f"DROP {kind} IF EXISTS {self.qualified(db_schema=db_schema, name=name)}")

    def ingest(self, conn, db_schema: str, table: str, reader: pa.RecordBatchReader, track=None) -> int:
        """Bulk-load `reader` into a new copy of the table. `track(cursor)` (a context manager) lets the
        caller cancel the load from another thread."""
        with conn.cursor() as cur, (track(cursor=cur) if track else nullcontext()):
            rows = cur.adbc_ingest(table_name=table, data=reader, mode="replace",
                                   catalog_name=self.catalog, db_schema_name=db_schema)
        return rows

    stage = ingest

    def merge(self, conn, db_schema: str, table: str, key: list[str], staging_db_schema: str, changes: str,
              keys: str | None) -> tuple[int, int]:
        """MERGE the staged changed rows into the table on `key` (update matches, insert the rest, both
        by column name), and when `keys` (a staged list of every source key) is given, MERGE away the
        target rows whose key is gone. Runs in the caller's transaction; drops the staging tables.
        DuckDB's MERGE accepts several source rows with one key and applies an arbitrary one, so
        staged changes with a repeated key raise DuplicateKeyError instead (the key isn't unique;
        the caller copies the table whole). Returns (rows merged, rows deleted)."""
        target = self.qualified(db_schema=db_schema, name=table)
        staged = self.qualified(db_schema=staging_db_schema, name=changes)
        columns = ", ".join(quote_ident(name=k) for k in key)
        repeated = self.query(conn=conn, sql=f"SELECT count(*) FROM (SELECT {columns} FROM {staged} "
                                             f"GROUP BY ALL HAVING count(*) > 1)")[0][0]
        if repeated:
            raise DuplicateKeyError(f"{repeated} key value(s) of ({', '.join(key)}) occur more than once among "
                                    "the changed rows, so the key isn't unique")
        match = " AND ".join(f"t.{quote_ident(name=k)} = s.{quote_ident(name=k)}" for k in key)
        merged = self.update(conn=conn, sql=f"MERGE INTO {target} AS t USING {staged} AS s ON ({match}) "
                                            "WHEN MATCHED THEN UPDATE BY NAME WHEN NOT MATCHED THEN INSERT BY NAME")
        deleted = 0
        if keys is not None:
            current = self.qualified(db_schema=staging_db_schema, name=keys)
            deleted = self.update(conn=conn, sql=f"MERGE INTO {target} AS t USING {current} AS s ON ({match}) "
                                                 "WHEN NOT MATCHED BY SOURCE THEN DELETE")
            self.execute(conn=conn, sql=f"DROP TABLE {current}")
        self.execute(conn=conn, sql=f"DROP TABLE {staged}")
        return merged, deleted

    def append(self, conn, db_schema: str, table: str, staging_db_schema: str, changes: str) -> int:
        """INSERT the staged rows into the table by column name (refresh.append); drops the staging table."""
        target = self.qualified(db_schema=db_schema, name=table)
        staged = self.qualified(db_schema=staging_db_schema, name=changes)
        inserted = self.update(conn=conn, sql=f"INSERT INTO {target} BY NAME SELECT * FROM {staged}")
        self.execute(conn=conn, sql=f"DROP TABLE {staged}")
        return inserted

    @staticmethod
    def update(conn, sql: str) -> int:
        """Run a DML statement and return the number of rows it affected."""
        with conn.cursor() as cur:
            cur.execute(operation=sql)
            return max(cur.rowcount, 0)

    def checkpoint(self, conn) -> str | None:
        """Fold the WAL into the database file. Returns an error message instead of raising."""
        try:
            self.execute(conn=conn, sql="CHECKPOINT")
            conn.commit()
            return None
        except Exception as e:
            try:
                conn.rollback()
            except Exception:
                pass
            return str(e)


def make_target(config: HardchargerConfig) -> HardchargerTarget:
    return HardchargerTarget(config=config)
