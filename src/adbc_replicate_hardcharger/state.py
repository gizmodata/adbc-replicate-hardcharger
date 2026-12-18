"""Sync state kept in the target itself: per-table fingerprints, per-view definition hashes, a
run log and per-object results. Keeping it next to the data means a fresh container (or a
different machine) picks up where the last run left off, and a UI can read run history with
plain SQL."""

from __future__ import annotations

import contextlib
import datetime
import json

from .sources.base import quote_ident

RUN_STATUSES = ("running", "completed", "completed_with_view_errors", "failed", "abandoned")
# A SharedStateStore's record that it took over the state kept under the replication's name (not a run).
ADOPTED = "adopted"


class StateTableError(RuntimeError):
    """A state table of the expected name exists but isn't one this tool made."""


def utc_now() -> datetime.datetime:
    return datetime.datetime.now(tz=datetime.UTC)


def to_utc(ts: datetime.datetime | None) -> datetime.datetime | None:
    if ts is None:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=datetime.UTC)
    return ts.astimezone(datetime.UTC)


class StateStore:
    def __init__(self, target, conn, db_schema: str, table_prefix: str = "",
                 timestamp_type: str = "TIMESTAMPTZ", catalog: str | None = None) -> None:
        """`catalog`: qualify the state tables with it too (a Snowflake destination's database), instead of
        relying on the session's current one."""
        self.target = target
        self.conn = conn
        self.s = quote_ident(name=db_schema)
        if catalog:
            self.s = f"{quote_ident(name=catalog)}.{self.s}"
        self.timestamp_type = timestamp_type
        self.table_state = f"{self.s}.{table_prefix}table_state"
        self.view_state = f"{self.s}.{table_prefix}view_state"
        self.run_log = f"{self.s}.{table_prefix}run_log"
        self.run_objects = f"{self.s}.{table_prefix}run_objects"
        self.db_schema = db_schema

    def _exec(self, sql: str, parameters: list | None = None) -> None:
        self.target.execute(conn=self.conn, sql=sql, parameters=parameters)

    def _query(self, sql: str, parameters: list | None = None) -> list[tuple]:
        return self.target.query(conn=self.conn, sql=sql, parameters=parameters)

    def ensure(self) -> None:
        self.target.ensure_db_schema(conn=self.conn, db_schema=self.db_schema)
        self._exec(f"""
            CREATE TABLE IF NOT EXISTS {self.table_state} (
                db_schema_name    VARCHAR NOT NULL,
                table_name        VARCHAR NOT NULL,
                source_catalog    VARCHAR,
                source_db_schema  VARCHAR NOT NULL,
                source_table      VARCHAR NOT NULL,
                source_kind       VARCHAR NOT NULL,
                change_marker     {self.timestamp_type},
                fingerprint       VARCHAR,
                row_count         BIGINT,
                column_signature  VARCHAR,
                last_copied_at    {self.timestamp_type},
                last_checked_at   {self.timestamp_type},
                last_run_id       VARCHAR,
                change_token      VARCHAR
            )""")
        # added in 0.3 (incremental loads): state tables from older versions get the column
        self._exec(f"ALTER TABLE {self.table_state} ADD COLUMN IF NOT EXISTS change_token VARCHAR")
        self._exec(f"""
            CREATE TABLE IF NOT EXISTS {self.view_state} (
                db_schema_name    VARCHAR NOT NULL,
                view_name         VARCHAR NOT NULL,
                definition_hash   VARCHAR NOT NULL,
                last_created_at   {self.timestamp_type},
                last_run_id       VARCHAR
            )""")
        self._exec(f"""
            CREATE TABLE IF NOT EXISTS {self.run_log} (
                run_id            VARCHAR NOT NULL,
                replication       VARCHAR,
                tool_version      VARCHAR,
                started_at        {self.timestamp_type} NOT NULL,
                finished_at       {self.timestamp_type},
                status            VARCHAR NOT NULL,
                refresh_mode      VARCHAR,
                row_limit         BIGINT,
                snapshot          VARCHAR,
                tables_total      INTEGER,
                tables_copied     INTEGER,
                tables_skipped    INTEGER,
                tables_failed     INTEGER,
                rows_copied       BIGINT,
                views_total       INTEGER,
                views_created     INTEGER,
                views_skipped     INTEGER,
                views_failed      INTEGER,
                error             VARCHAR
            )""")
        self._exec(f"""
            CREATE TABLE IF NOT EXISTS {self.run_objects} (
                run_id            VARCHAR NOT NULL,
                object_kind       VARCHAR NOT NULL,
                source_name       VARCHAR NOT NULL,
                db_schema_name    VARCHAR NOT NULL,
                object_name       VARCHAR NOT NULL,
                action            VARCHAR NOT NULL,
                reason            VARCHAR,
                rows_copied       BIGINT,
                seconds           DOUBLE,
                error             VARCHAR,
                finished_at       {self.timestamp_type}
            )""")
        self.conn.commit()

    def adopt(self, table_keys: set[tuple[str, str]], view_keys: set[tuple[str, str]], run_id: str) -> int:
        """Nothing to take over: state here isn't kept under a replication's name (see SharedStateStore)."""
        return 0

    # ---- tables ---------------------------------------------------------------------------

    def load_tables(self) -> dict[tuple[str, str], dict]:
        rows = self._query(f"SELECT db_schema_name, table_name, change_marker, fingerprint, row_count, "
                           f"column_signature, change_token, source_catalog, source_db_schema, source_table "
                           f"FROM {self.table_state}")
        self.conn.commit()
        return {(r[0], r[1]): {"change_marker": to_utc(ts=r[2]), "fingerprint": r[3], "row_count": r[4],
                               "column_signature": r[5], "change_token": r[6], "source_catalog": r[7],
                               "source_db_schema": r[8], "source_table": r[9]} for r in rows}

    def save_table(self, task, change_marker, fingerprint: str | None, row_count: int | None,
                   column_signature: str, copied: bool, run_id: str, change_token: str | None = None) -> None:
        """Upsert one table's state (DELETE + INSERT: no key index needed on the state table)."""
        db_schema, table = task.target_key
        now = utc_now()
        previous = self._query(f"SELECT last_copied_at FROM {self.table_state} "
                               f"WHERE db_schema_name = ? AND table_name = ?", [db_schema, table])
        last_copied_at = now if copied else (to_utc(ts=previous[0][0]) if previous else None)
        self._exec(f"DELETE FROM {self.table_state} WHERE db_schema_name = ? AND table_name = ?",
                   [db_schema, table])
        self._exec(f"INSERT INTO {self.table_state} (db_schema_name, table_name, source_catalog, "
                   "source_db_schema, source_table, source_kind, change_marker, fingerprint, row_count, "
                   "column_signature, last_copied_at, last_checked_at, last_run_id, change_token) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                   [db_schema, table, task.source.catalog, task.source.db_schema, task.source.name,
                    task.source.kind, to_utc(ts=change_marker), fingerprint, row_count, column_signature,
                    last_copied_at, now, run_id, change_token])
        self.conn.commit()

    def forget_table(self, db_schema: str, table: str) -> None:
        """Drop a table's state, so the next run copies it in full (after a --row-limit sample)."""
        self._exec(f"DELETE FROM {self.table_state} WHERE db_schema_name = ? AND table_name = ?",
                   [db_schema, table])
        self.conn.commit()

    # ---- views ----------------------------------------------------------------------------

    def load_views(self) -> dict[tuple[str, str], str]:
        rows = self._query(f"SELECT db_schema_name, view_name, definition_hash FROM {self.view_state}")
        self.conn.commit()
        return {(r[0], r[1]): r[2] for r in rows}

    def forget_view(self, db_schema: str, view: str) -> None:
        self._exec(f"DELETE FROM {self.view_state} WHERE db_schema_name = ? AND view_name = ?", [db_schema, view])
        self.conn.commit()

    def save_view(self, db_schema: str, view: str, definition_hash: str, run_id: str) -> None:
        self._exec(f"DELETE FROM {self.view_state} WHERE db_schema_name = ? AND view_name = ?", [db_schema, view])
        self._exec(f"INSERT INTO {self.view_state} VALUES (?, ?, ?, ?, ?)",
                   [db_schema, view, definition_hash, utc_now(), run_id])
        self.conn.commit()

    # ---- runs -----------------------------------------------------------------------------

    def start_run(self, run_id: str, replication: str | None, tool_version: str, refresh_mode: str,
                  row_limit: int | None) -> None:
        # Runs on one target must not overlap (schedule them with concurrencyPolicy: Forbid), so
        # a row still 'running' belongs to a process that died before recording its result.
        self._exec(f"UPDATE {self.run_log} SET status = 'abandoned', finished_at = ?, "
                   f"error = 'no result recorded; the process was probably killed' WHERE status = 'running'",
                   [utc_now()])
        self._exec(f"INSERT INTO {self.run_log} (run_id, replication, tool_version, started_at, status, "
                   f"refresh_mode, row_limit) VALUES (?, ?, ?, ?, 'running', ?, ?)",
                   [run_id, replication, tool_version, utc_now(), refresh_mode, row_limit])
        self.conn.commit()

    def finish_run(self, run_id: str, status: str, stats: dict, snapshot: str | None, error: str | None) -> None:
        self._exec(f"""
            UPDATE {self.run_log}
            SET finished_at = ?, status = ?, snapshot = ?, tables_total = ?, tables_copied = ?,
                tables_skipped = ?, tables_failed = ?, rows_copied = ?, views_total = ?, views_created = ?,
                views_skipped = ?, views_failed = ?, error = ?
            WHERE run_id = ?""",
                   [utc_now(), status, snapshot, stats.get("tables_total"), stats.get("tables_copied"),
                    stats.get("tables_skipped"), stats.get("tables_failed"), stats.get("rows_copied"),
                    stats.get("views_total"), stats.get("views_created"), stats.get("views_skipped"),
                    stats.get("views_failed"), _clip(text=error), run_id])
        self.conn.commit()

    def record_object(self, run_id: str, kind: str, source_name: str, db_schema: str, name: str, action: str,
                      reason: str | None = None, rows: int | None = None, seconds: float | None = None,
                      error: str | None = None) -> None:
        self._exec(f"INSERT INTO {self.run_objects} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                   [run_id, kind, source_name, db_schema, name, action, reason, rows, seconds,
                    _clip(text=error), utc_now()])
        self.conn.commit()


def _clip(text: str | None, limit: int = 4000) -> str | None:
    """Shorten an error for storage keeping its head AND tail: the cause is usually at the end."""
    if text is None or len(text) <= limit:
        return text
    half = (limit - 20) // 2
    return f"{text[:half]}\n... [clipped] ...\n{text[-half:]}"


def column_signature(entries: list) -> str:
    import hashlib
    return hashlib.sha256(json.dumps(entries, sort_keys=True, default=str).encode()).hexdigest()[:32]


TABLE_STATE_COLUMNS = ("db_schema_name", "table_name", "source_catalog", "source_db_schema", "source_table",
                       "source_kind", "change_marker", "fingerprint", "row_count", "column_signature",
                       "last_copied_at", "last_checked_at", "last_run_id", "change_token")
VIEW_STATE_COLUMNS = ("db_schema_name", "view_name", "definition_hash", "last_created_at", "last_run_id")
SHARED_PREFIX = "ADBC_REPLICATE_"


class SharedStateStore(StateStore):
    """Sync state for replications that have a state.replication_id, on a Snowflake destination: one set of four
    tables per state db_schema (ADBC_REPLICATE_TABLE_STATE, _VIEW_STATE, _RUN_LOG, _RUN_OBJECTS) whose rows
    carry the id, so renaming a replication keeps its state. A run reads and forgets only its own rows, and marks
    only its own unfinished runs as abandoned; a table it copies becomes its own (other ids' rows for it go).

    These are new tables, created with the column: the tables a replication without an id uses
    (ADBC_REPLICATE_<hash of name>_*) are never altered, so an older version of the tool keeps working next to
    this one. A replication copies its rows for the objects it selects from the tables named after its current
    name while no id holds state for them (adopt())."""

    def __init__(self, target, conn, db_schema: str, replication_id: str, adopt_prefix: str,
                 timestamp_type: str = "TIMESTAMP_TZ", catalog: str | None = None) -> None:
        super().__init__(target=target, conn=conn, db_schema=db_schema, table_prefix=SHARED_PREFIX,
                         timestamp_type=timestamp_type, catalog=catalog)
        self.replication_id = replication_id
        self.catalog = catalog
        self.old_table_state = f"{self.s}.{adopt_prefix}table_state"
        self.old_view_state = f"{self.s}.{adopt_prefix}view_state"
        self.old_names = {f"{adopt_prefix}table_state".upper(), f"{adopt_prefix}view_state".upper()}

    def ensure(self) -> None:
        self.target.ensure_db_schema(conn=self.conn, db_schema=self.db_schema)
        ts = self.timestamp_type
        self._exec(f"""
            CREATE TABLE IF NOT EXISTS {self.table_state} (
                replication_id VARCHAR NOT NULL, db_schema_name VARCHAR NOT NULL, table_name VARCHAR NOT NULL,
                source_catalog VARCHAR, source_db_schema VARCHAR NOT NULL, source_table VARCHAR NOT NULL,
                source_kind VARCHAR NOT NULL, change_marker {ts}, fingerprint VARCHAR, row_count BIGINT,
                column_signature VARCHAR, last_copied_at {ts}, last_checked_at {ts}, last_run_id VARCHAR,
                change_token VARCHAR)""")
        self._exec(f"""
            CREATE TABLE IF NOT EXISTS {self.view_state} (
                replication_id VARCHAR NOT NULL, db_schema_name VARCHAR NOT NULL, view_name VARCHAR NOT NULL,
                definition_hash VARCHAR NOT NULL, last_created_at {ts}, last_run_id VARCHAR)""")
        self._exec(f"""
            CREATE TABLE IF NOT EXISTS {self.run_log} (
                replication_id VARCHAR NOT NULL, run_id VARCHAR NOT NULL, replication VARCHAR, tool_version VARCHAR,
                started_at {ts} NOT NULL, finished_at {ts}, status VARCHAR NOT NULL, refresh_mode VARCHAR,
                row_limit BIGINT, snapshot VARCHAR, tables_total INTEGER, tables_copied INTEGER,
                tables_skipped INTEGER, tables_failed INTEGER, rows_copied BIGINT, views_total INTEGER,
                views_created INTEGER, views_skipped INTEGER, views_failed INTEGER, error VARCHAR)""")
        self._exec(f"""
            CREATE TABLE IF NOT EXISTS {self.run_objects} (
                replication_id VARCHAR NOT NULL, run_id VARCHAR NOT NULL, object_kind VARCHAR NOT NULL,
                source_name VARCHAR NOT NULL, db_schema_name VARCHAR NOT NULL, object_name VARCHAR NOT NULL,
                action VARCHAR NOT NULL, reason VARCHAR, rows_copied BIGINT, seconds DOUBLE, error VARCHAR,
                finished_at {ts})""")
        self.conn.commit()
        # CREATE TABLE IF NOT EXISTS keeps a table of that name that something else made: refuse one without the
        # replication_id column rather than fail later on a statement that names it.
        for table in (self.table_state, self.view_state, self.run_log, self.run_objects):
            try:
                self._query(f"SELECT replication_id FROM {table} WHERE 1 = 0")
            except Exception as error:
                with contextlib.suppress(Exception):
                    self.conn.rollback()
                raise StateTableError(
                    f"{table} exists in the state db_schema but isn't one of this tool's shared state tables (it "
                    "has no replication_id column). Rename or drop it, or set state.db_schema to another "
                    f"schema. ({type(error).__name__})") from error
        self.conn.commit()

    # ---- taking over the state kept under the replication's name ---------------------------

    def adopt(self, table_keys: set[tuple[str, str]], view_keys: set[tuple[str, str]], run_id: str) -> int:
        """Copy this replication's rows for the tables and views it selects from the state tables named after its
        current name, for each object no replication_id holds state for yet (in the shared tables). Only selected
        objects: a name's tables can hold another replication's rows (the same name elsewhere). Once some id holds
        an object's state, the name's rows for it are never taken again, by that id or another, so a new
        replication reusing an old name can't take over a table that is another's now. Each takeover is recorded
        as a run-log row with status 'adopted'. Returns the number of rows copied."""
        existing = self.target.state_tables(conn=self.conn, catalog=self.catalog, db_schema=self.db_schema)
        copied = 0
        for old, new, columns, name_column, keys in (
                (self.old_table_state, self.table_state, TABLE_STATE_COLUMNS, "table_name", table_keys),
                (self.old_view_state, self.view_state, VIEW_STATE_COLUMNS, "view_name", view_keys)):
            if old.rsplit(".", 1)[1].upper() not in existing:
                continue
            column_list = ", ".join(columns)
            for db_schema, name in sorted(keys):
                held = self._query(f"SELECT COUNT(*) FROM {new} WHERE db_schema_name = ? AND {name_column} = ?",
                                   [db_schema, name])
                if held[0][0]:
                    continue
                rows = self._query(f"SELECT COUNT(*) FROM {old} WHERE db_schema_name = ? AND {name_column} = ?",
                                   [db_schema, name])
                if rows[0][0]:
                    self._exec(f"INSERT INTO {new} (replication_id, {column_list}) SELECT ?, {column_list} "
                               f"FROM {old} WHERE db_schema_name = ? AND {name_column} = ?",
                               [self.replication_id, db_schema, name])
                    copied += rows[0][0]
        if copied:
            self._exec(f"INSERT INTO {self.run_log} (replication_id, run_id, started_at, finished_at, status, "
                       "error) VALUES (?, ?, ?, ?, 'adopted', ?)",
                       [self.replication_id, f"{run_id}:adopted", utc_now(), utc_now(),
                        f"took over {copied} sync-state row(s) from {self.old_table_state.rsplit('.', 1)[1].upper()}"])
        self.conn.commit()
        return copied

    # ---- tables ---------------------------------------------------------------------------

    def load_tables(self) -> dict[tuple[str, str], dict]:
        rows = self._query(f"SELECT db_schema_name, table_name, change_marker, fingerprint, row_count, "
                           f"column_signature, change_token, source_catalog, source_db_schema, source_table "
                           f"FROM {self.table_state} WHERE replication_id = ?", [self.replication_id])
        self.conn.commit()
        return {(r[0], r[1]): {"change_marker": to_utc(ts=r[2]), "fingerprint": r[3], "row_count": r[4],
                               "column_signature": r[5], "change_token": r[6], "source_catalog": r[7],
                               "source_db_schema": r[8], "source_table": r[9]} for r in rows}

    def save_table(self, task, change_marker, fingerprint: str | None, row_count: int | None,
                   column_signature: str, copied: bool, run_id: str, change_token: str | None = None) -> None:
        db_schema, table = task.target_key
        now = utc_now()
        previous = self._query(f"SELECT last_copied_at FROM {self.table_state} WHERE replication_id = ? "
                               f"AND db_schema_name = ? AND table_name = ?", [self.replication_id, db_schema, table])
        last_copied_at = now if copied else (to_utc(ts=previous[0][0]) if previous else None)
        if copied:
            # This replication has just written the table, so it is its own now, whoever held its state (writing
            # over a table it doesn't keep in sync is refused earlier, unless replace_existing_tables).
            self._exec(f"DELETE FROM {self.table_state} WHERE db_schema_name = ? AND table_name = ?",
                       [db_schema, table])
        else:
            self._exec(f"DELETE FROM {self.table_state} WHERE replication_id = ? AND db_schema_name = ? "
                       f"AND table_name = ?", [self.replication_id, db_schema, table])
        self._exec(f"INSERT INTO {self.table_state} (replication_id, {', '.join(TABLE_STATE_COLUMNS)}) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                   [self.replication_id, db_schema, table, task.source.catalog, task.source.db_schema,
                    task.source.name, task.source.kind, to_utc(ts=change_marker), fingerprint, row_count,
                    column_signature, last_copied_at, now, run_id, change_token])
        self.conn.commit()

    def forget_table(self, db_schema: str, table: str) -> None:
        self._exec(f"DELETE FROM {self.table_state} WHERE replication_id = ? AND db_schema_name = ? "
                   f"AND table_name = ?", [self.replication_id, db_schema, table])
        self.conn.commit()

    # ---- views ----------------------------------------------------------------------------

    def load_views(self) -> dict[tuple[str, str], str]:
        rows = self._query(f"SELECT db_schema_name, view_name, definition_hash FROM {self.view_state} "
                           f"WHERE replication_id = ?", [self.replication_id])
        self.conn.commit()
        return {(r[0], r[1]): r[2] for r in rows}

    def forget_view(self, db_schema: str, view: str) -> None:
        self._exec(f"DELETE FROM {self.view_state} WHERE replication_id = ? AND db_schema_name = ? "
                   f"AND view_name = ?", [self.replication_id, db_schema, view])
        self.conn.commit()

    def save_view(self, db_schema: str, view: str, definition_hash: str, run_id: str) -> None:
        self._exec(f"DELETE FROM {self.view_state} WHERE db_schema_name = ? AND view_name = ?", [db_schema, view])
        self._exec(f"INSERT INTO {self.view_state} (replication_id, {', '.join(VIEW_STATE_COLUMNS)}) "
                   "VALUES (?, ?, ?, ?, ?, ?)",
                   [self.replication_id, db_schema, view, definition_hash, utc_now(), run_id])
        self.conn.commit()

    # ---- runs -----------------------------------------------------------------------------

    def start_run(self, run_id: str, replication: str | None, tool_version: str, refresh_mode: str,
                  row_limit: int | None) -> None:
        # Only this replication's unfinished runs: another replication's may be running right now.
        self._exec(f"UPDATE {self.run_log} SET status = 'abandoned', finished_at = ?, "
                   f"error = 'no result recorded; the process was probably killed' "
                   f"WHERE replication_id = ? AND status = 'running'", [utc_now(), self.replication_id])
        self._exec(f"INSERT INTO {self.run_log} (replication_id, run_id, replication, tool_version, started_at, "
                   f"status, refresh_mode, row_limit) VALUES (?, ?, ?, ?, ?, 'running', ?, ?)",
                   [self.replication_id, run_id, replication, tool_version, utc_now(), refresh_mode, row_limit])
        self.conn.commit()

    def record_object(self, run_id: str, kind: str, source_name: str, db_schema: str, name: str, action: str,
                      reason: str | None = None, rows: int | None = None, seconds: float | None = None,
                      error: str | None = None) -> None:
        self._exec(f"INSERT INTO {self.run_objects} (replication_id, run_id, object_kind, source_name, "
                   "db_schema_name, object_name, action, reason, rows_copied, seconds, error, finished_at) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                   [self.replication_id, run_id, kind, source_name, db_schema, name, action, reason, rows, seconds,
                    _clip(text=error), utc_now()])
        self.conn.commit()
