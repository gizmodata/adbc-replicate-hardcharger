"""A server that ends idle sessions (`session_idle_timeout`) while a run is going on.

While one table copies for longer than the timeout, the run's main connection (sync state, run log, views) sends
nothing. The server ends its session, and the run must carry on in a new one: nothing uncommitted was in the old
one. The session that copies has a transaction open while it waits for the source, so that one must be kept.
These tests use a second server whose timeout is 5 s; it checks for idle sessions every 5 s.
"""

from __future__ import annotations

import time

import pytest
from conftest import (
    execute,
    hardcharger_source,
    hardcharger_target,
    idle_connect,
    idle_target,
    make_config,
    postgres_source,
    query,
    run,
)

from adbc_replicate_hardcharger import keepalive
from adbc_replicate_hardcharger.engine import EXIT_OK, Replicator
from adbc_replicate_hardcharger.sources.duckdb import DuckDBSource, duckdb_connect
from adbc_replicate_hardcharger.state import StateStore
from adbc_replicate_hardcharger.targets import hardcharger as target_module
from adbc_replicate_hardcharger.targets import make_target

pytestmark = pytest.mark.integration

IDLE_SECONDS = 13      # past the timeout and the server's next check for idle sessions
SLOW_ROWS = 30         # half a second each: the copy outlasts IDLE_SECONDS
SLOW = {"strategy": "expression", "sql": "{column} || left(pg_sleep(0.5)::text, 0)"}
PLAIN = {"strategy": "expression", "sql": "{column}"}


@pytest.fixture(autouse=True)
def keep_alive_within_the_timeout(monkeypatch):
    """The default (15 s) suits real timeouts, which are minutes."""
    monkeypatch.setattr(keepalive, "KEEP_ALIVE_SECONDS", 2.0)


@pytest.fixture
def slow_source(postgres):
    """schema slow: `quick` (done at once) and `slow` (one row every half second), and a view on both."""
    execute(conn=postgres, statements=[
        "DROP SCHEMA IF EXISTS slow CASCADE", "CREATE SCHEMA slow",
        "CREATE TABLE slow.quick (id int PRIMARY KEY, name text)", "INSERT INTO slow.quick VALUES (1, 'q')",
        "CREATE TABLE slow.slow (id int PRIMARY KEY, name text)",
        f"INSERT INTO slow.slow SELECT i, 'row ' || i FROM generate_series(1, {SLOW_ROWS}) i",
        "CREATE VIEW slow.v_both AS SELECT s.id, s.name, q.name AS q FROM slow.slow s CROSS JOIN slow.quick q"])
    yield
    execute(conn=postgres, statements=["DROP SCHEMA slow CASCADE"])


@pytest.fixture
def main_sessions(monkeypatch):
    """The main connection's server session when the run was recorded as started, and as finished."""
    seen = {}
    for name in ("start_run", "finish_run"):
        original = getattr(StateStore, name)

        def recording(self, *args, _name=name, _original=original, **kwargs):
            _original(self, *args, **kwargs)
            seen[_name] = self.conn.session_id
        monkeypatch.setattr(StateStore, name, recording)
    return seen


def slow_config(prefix: str, mask: dict | str = SLOW):
    return make_config(prefix=prefix, source=postgres_source(), target=idle_target(), parallelism=2,
                       refresh={"mode": "full"},
                       objects=[{"db_schemas": ["slow"], "target_db_schema": prefix}],
                       columns=[{"tables": ["slow.slow"], "mask": {"name": mask}}])


@pytest.mark.parametrize("busy", ["source", "target"])
def test_a_table_that_copies_longer_than_the_idle_timeout_is_recorded(slow_source, prefix, main_sessions, monkeypatch,
                                                                      busy):
    """busy source: its rows take long to come. busy target: the copying session is never idle, only the main one is."""
    if busy == "target":
        ingest = target_module.HardchargerTarget.ingest

        def long_ingest(self, conn, db_schema, table, reader, track=None):
            rows = ingest(self, conn=conn, db_schema=db_schema, table=table, reader=reader, track=track)
            for _ in range(IDLE_SECONDS + 2 if table == "slow" else 0):
                self.query(conn=conn, sql="SELECT 1")
                time.sleep(1)
            return rows
        monkeypatch.setattr(target_module.HardchargerTarget, "ingest", long_ingest)
    started = time.monotonic()
    # the same values either way: only `source` takes half a second for each
    summary, log = run(config=slow_config(prefix=prefix, mask=SLOW if busy == "source" else PLAIN))
    assert time.monotonic() - started > IDLE_SECONDS
    assert summary.exit_code == EXIT_OK, log
    # The server did end the main connection's session on the way: without that this test proves nothing.
    assert main_sessions["start_run"] != main_sessions["finish_run"]
    conn = idle_connect()
    try:
        assert query(conn=conn, sql=f'SELECT count(*), min(name) FROM "{prefix}".v_both') == [(SLOW_ROWS, "row 1")]
        assert query(conn=conn, sql=f'SELECT table_name FROM "{prefix}_state".table_state ORDER BY 1') == \
            [("quick",), ("slow",)]
        assert query(conn=conn, sql=f'SELECT status, tables_copied, views_created FROM "{prefix}_state".run_log') == \
            [("completed", 2, 1)]
        assert query(conn=conn, sql=f'SELECT object_name, action FROM "{prefix}_state".run_objects ORDER BY 1') == \
            [("quick", "copied"), ("slow", "copied"), ("v_both", "created")]
    finally:
        conn.close()


def test_a_slow_table_replaces_a_view_of_the_same_name(slow_source, prefix, main_sessions):
    """The load's transaction has already dropped the view when it waits for the source."""
    conn = idle_connect()
    try:
        execute(conn=conn, statements=[f'CREATE SCHEMA "{prefix}"', f'CREATE VIEW "{prefix}".slow AS SELECT 1 AS id'])
        summary, log = run(config=slow_config(prefix=prefix))
        assert summary.exit_code == EXIT_OK, log
        assert query(conn=conn, sql=f'SELECT count(*) FROM "{prefix}".slow') == [(SLOW_ROWS,)]
    finally:
        conn.close()


def test_a_merge_waits_for_a_slow_source(tmp_path, monkeypatch, prefix):
    """The changed rows and then the keys are read from the source inside the merge's one transaction."""
    path = str(tmp_path / "source.duckdb")
    source = duckdb_connect(path=path)
    execute(conn=source, statements=[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name VARCHAR, updated TIMESTAMP)",
        "INSERT INTO t SELECT i, 'old', TIMESTAMP '2026-01-01' FROM range(3) r(i)"])
    source.commit()
    source.close()
    config = make_config(prefix=prefix, source={"type": "duckdb", "path": path}, target=idle_target(), parallelism=1,
                         refresh={"mode": "incremental", "merge_max_fraction": 1.0, "watermark_column": "updated"},
                         objects=[{"db_schemas": ["main"], "target_db_schema": prefix}])
    summary, log = run(config=config)
    assert summary.exit_code == EXIT_OK, log
    source = duckdb_connect(path=path)
    execute(conn=source, statements=["UPDATE t SET name = 'new', updated = '2026-02-01' WHERE id = 1",
                                     "DELETE FROM t WHERE id = 2"])
    source.commit()
    source.close()
    waits = []
    monkeypatch.setattr(DuckDBSource, "prepare_cursor",
                        lambda self, cursor: waits.append(time.sleep(IDLE_SECONDS)))     # a query that takes long
    summary, log = run(config=config)
    assert summary.exit_code == EXIT_OK, log
    # 2: the changed row, and one inside watermark_lookback_minutes
    assert len(waits) == 2 and "2 changed rows merged, 1 deleted" in log, log
    conn = idle_connect()
    try:
        assert query(conn=conn, sql=f'SELECT id, name FROM "{prefix}".t ORDER BY id') == [(0, "old"), (1, "new")]
    finally:
        conn.close()


@pytest.fixture
def duckdb_file(tmp_path):
    """A source file: `one` and `two` (3 rows each), and a view on a schema that isn't copied."""
    path = str(tmp_path / "source.duckdb")
    source = duckdb_connect(path=path)
    execute(conn=source, statements=[
        "CREATE TABLE one AS SELECT range::INTEGER AS id FROM range(3)", "CREATE TABLE two AS SELECT * FROM one",
        "CREATE SCHEMA staging", "CREATE TABLE staging.raw AS SELECT * FROM one",
        "CREATE VIEW v_raw AS SELECT * FROM staging.raw"])
    source.commit()
    source.close()
    return path


def file_config(prefix: str, path: str, tables: list, view_names: list | None = None, **extra):
    return make_config(prefix=prefix, source={"type": "duckdb", "path": path}, target=idle_target(),
                       objects=[{"db_schemas": ["main"], "tables": tables, "views": view_names or [],
                                 "target_db_schema": prefix}], **extra)


def test_parallel_workers_that_wait_before_their_first_statement(duckdb_file, prefix, monkeypatch):
    """The default refresh mode reads a fingerprint of each table before it sends the target anything: the worker's
    session, just opened, is idle until then."""
    original, waits = Replicator._fingerprint, []

    def slow_fingerprint(self, *args, **kwargs):
        waits.append(time.sleep(IDLE_SECONDS))
        return original(self, *args, **kwargs)
    monkeypatch.setattr(Replicator, "_fingerprint", slow_fingerprint)
    config = file_config(prefix=prefix, path=duckdb_file, tables=["one", "two"], parallelism=2)
    assert config.refresh.mode == "changed"
    summary, log = run(config=config)
    assert summary.exit_code == EXIT_OK and len(waits) == 2, log
    conn = idle_connect()
    try:
        assert query(conn=conn, sql=f'SELECT (SELECT count(*) FROM "{prefix}".one), (SELECT count(*) FROM "{prefix}".two)') \
            == [(3, 3)]
    finally:
        conn.close()


def test_a_view_that_is_materialized_waits_for_a_slow_source(duckdb_file, prefix, monkeypatch):
    """Its rows are copied on the main connection, after the workers have gone."""
    waits = []
    monkeypatch.setattr(DuckDBSource, "prepare_cursor",
                        lambda self, cursor: waits.append(time.sleep(IDLE_SECONDS)))
    summary, log = run(config=file_config(prefix=prefix, path=duckdb_file, tables=[], view_names=["v_raw"],
                                          views={"on_failure": "materialize"}, refresh={"mode": "full"}))
    assert summary.exit_code == EXIT_OK and len(waits) == 1, log
    conn = idle_connect()
    try:
        assert query(conn=conn, sql=f'SELECT count(*) FROM "{prefix}".v_raw') == [(3,)]
    finally:
        conn.close()


def test_a_retry_after_a_rollback_that_never_reached_the_server(duckdb_file, prefix, monkeypatch):
    """The network fails during a load and takes the rollback with it: the server still has the transaction."""
    reset, load, failed = "read: connection reset by peer", Replicator._load, []
    send, lost = target_module.LazyTransactionConnection._send, []

    def failing_load(self, *args, **kwargs):
        rows = load(self, *args, **kwargs)
        if not failed:
            failed.append(rows)
            raise RuntimeError(reset)
        return rows

    def lossy_send(self, sql):
        if sql == "ROLLBACK" and failed and not lost:
            lost.append(sql)
            raise RuntimeError(reset)
        send(self, sql=sql)
    monkeypatch.setattr(Replicator, "_load", failing_load)
    monkeypatch.setattr(target_module.LazyTransactionConnection, "_send", lossy_send)
    summary, log = run(config=file_config(prefix=prefix, path=duckdb_file, tables=["one"], refresh={"mode": "full"},
                                          ingest={"retry_wait_seconds": 0}))
    assert summary.exit_code == EXIT_OK and failed == [3] and lost, log
    conn = idle_connect()
    try:
        assert query(conn=conn, sql=f'SELECT count(*) FROM "{prefix}".one') == [(3,)]
    finally:
        conn.close()


def test_a_source_read_in_one_transaction_waits_for_a_busy_target(prefix, monkeypatch):
    """consistency: serializable on a server that ends idle sessions. Nothing is read while the target works, and the
    second table must still come from the first one's snapshot."""
    source = idle_connect()
    ingest = target_module.HardchargerTarget.ingest

    def busy_ingest(self, conn, db_schema, table, reader, track=None):
        rows = ingest(self, conn=conn, db_schema=db_schema, table=table, reader=reader, track=track)
        if table == "one":
            execute(conn=source, statements=[f'INSERT INTO "{prefix}".two VALUES (99)'])    # after the snapshot
            for _ in range(IDLE_SECONDS):
                self.query(conn=conn, sql="SELECT 1")
                time.sleep(1)
        return rows
    monkeypatch.setattr(target_module.HardchargerTarget, "ingest", busy_ingest)
    try:
        execute(conn=source, statements=[f'CREATE SCHEMA "{prefix}"'] + [
            f'CREATE TABLE "{prefix}".{name} AS SELECT range::INTEGER AS id FROM range(3)' for name in ("one", "two")])
        summary, log = run(config=make_config(
            prefix=prefix, target=hardcharger_target(), refresh={"mode": "full"}, parallelism=1,
            source={**hardcharger_source(), "uri": idle_target()["uri"], "consistency": "serializable"},
            objects=[{"db_schemas": [prefix], "target_db_schema": f"{prefix}_copy"}]))
        assert summary.exit_code == EXIT_OK and "2 copied (6 rows)" in log, log
        assert query(conn=source, sql=f'SELECT count(*) FROM "{prefix}".two') == [(4,)]
    finally:
        source.close()


def test_work_lost_with_its_session_is_an_error_and_never_committed(prefix):
    """Only a session with nothing uncommitted is replaced. Here a row was inserted and not committed: the commit
    fails, the row is gone, and the connection works again after the rollback every caller does."""
    target = make_target(config=make_config(prefix=prefix, source=postgres_source(), target=idle_target(),
                                            objects=[{"db_schemas": ["hr"]}]).target)
    conn = target.connect()
    try:
        target.ensure_db_schema(conn=conn, db_schema=prefix)
        target.execute(conn=conn, sql=f'CREATE TABLE "{prefix}".t (i INTEGER)')
        conn.commit()
        target.execute(conn=conn, sql=f'INSERT INTO "{prefix}".t VALUES (1)')
        time.sleep(IDLE_SECONDS)
        with pytest.raises(Exception, match=r"session_ended|session_not_found"):
            target.execute(conn=conn, sql=f'INSERT INTO "{prefix}".t VALUES (2)')
        with pytest.raises(target_module.TransactionLostError):     # not on its own, in the new session
            target.execute(conn=conn, sql=f'INSERT INTO "{prefix}".t VALUES (3)')
        with pytest.raises(target_module.TransactionLostError):
            conn.commit()
        conn.rollback()
        assert target.query(conn=conn, sql=f'SELECT count(*) FROM "{prefix}".t') == [(0,)]
        conn.commit()
        time.sleep(IDLE_SECONDS)    # and the next idle spell, with nothing open, goes unnoticed
        assert target.query(conn=conn, sql=f'SELECT count(*) FROM "{prefix}".t') == [(0,)]
    finally:
        conn.close()
