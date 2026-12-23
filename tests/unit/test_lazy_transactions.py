"""The target connection's transactions and the keep-alive of a load, against a stand-in driver connection. The live
tests are tests/integration/test_idle_session.py."""

import threading
import types

import pytest

from adbc_replicate_hardcharger import keepalive
from adbc_replicate_hardcharger.config import parse_config
from adbc_replicate_hardcharger.keepalive import SESSION_ID_OPTION
from adbc_replicate_hardcharger.sources import hardcharger as source_module
from adbc_replicate_hardcharger.sources import make_source
from adbc_replicate_hardcharger.targets import make_target
from adbc_replicate_hardcharger.targets.hardcharger import (
    LazyTransactionConnection,
    TransactionLostError,
)


class Driver:
    """The driver's connection: records statements; `errors` maps a statement to what it raises."""

    def __init__(self):
        self.session_id, self.sent, self.errors, self.autocommit = "s1", [], {}, []
        self.errors_once = {}       # statement -> errors, one per time it is sent
        self.adbc_current_catalog, self.closed = "main", False
        self.adbc_connection = types.SimpleNamespace(set_autocommit=self.autocommit.append,
                                                     get_option=lambda key: {SESSION_ID_OPTION: self.session_id}[key])

    def cursor(self):
        driver = self

        class Cursor:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                pass

            def execute(self, operation):
                driver.sent.append(operation)
                if driver.errors_once.get(operation):
                    raise RuntimeError(driver.errors_once[operation].pop(0))
                if operation in driver.errors:
                    raise RuntimeError(driver.errors[operation])

            def adbc_ingest(self, table_name):
                driver.sent.append(f"INGEST {table_name}")
        return Cursor()

    def adbc_clone(self):
        self.clone = Driver()
        return self.clone

    def close(self):
        self.closed = True


@pytest.fixture
def driver():
    return Driver()


@pytest.fixture
def conn(driver):
    return LazyTransactionConnection(connection=driver)


def execute(conn, sql):
    with conn.cursor() as cur:
        cur.execute(operation=sql)


def test_a_transaction_is_open_only_from_the_first_statement_to_the_commit(driver, conn):
    conn.commit()
    conn.rollback()
    assert driver.sent == []        # nothing to end, so nothing is sent
    execute(conn=conn, sql="A")
    execute(conn=conn, sql="B")
    conn.commit()
    conn.commit()
    execute(conn=conn, sql="C")
    conn.rollback()
    assert driver.sent == ["BEGIN", "A", "B", "COMMIT", "BEGIN", "C", "ROLLBACK"]


def test_a_session_replaced_between_transactions_is_fine(driver, conn):
    execute(conn=conn, sql="A")
    conn.commit()
    driver.session_id = "s2"
    execute(conn=conn, sql="B")
    conn.commit()
    assert driver.sent == ["BEGIN", "A", "COMMIT", "BEGIN", "B", "COMMIT"]


def test_a_session_replaced_inside_a_transaction_stops_it_until_the_rollback(driver, conn):
    execute(conn=conn, sql="A")
    driver.session_id = "s2"
    with pytest.raises(TransactionLostError):
        execute(conn=conn, sql="B")
    with pytest.raises(TransactionLostError):
        conn.commit()
    assert driver.sent == ["BEGIN", "A"]
    driver.errors["ROLLBACK"] = "cannot rollback - no transaction is active"
    conn.rollback()
    execute(conn=conn, sql="C")
    conn.commit()
    assert driver.sent == ["BEGIN", "A", "ROLLBACK", "BEGIN", "C", "COMMIT"]


def test_a_failed_commit_is_still_rolled_back(driver, conn):
    execute(conn=conn, sql="A")
    driver.errors["COMMIT"] = "conflict"
    with pytest.raises(RuntimeError, match="conflict"):
        conn.commit()
    conn.rollback()
    assert driver.sent == ["BEGIN", "A", "COMMIT", "ROLLBACK"]


def test_a_failed_begin_runs_nothing_and_leaves_nothing_open(driver, conn):
    driver.errors["BEGIN"] = "unreachable"
    with pytest.raises(RuntimeError, match="unreachable"):
        execute(conn=conn, sql="A")
    driver.errors.clear()
    execute(conn=conn, sql="A")
    assert driver.sent == ["BEGIN", "ROLLBACK", "BEGIN", "A"]


@pytest.mark.parametrize("why", ["the server no longer has session s1 (session_not_found)",
                                 "TransactionContext Error: cannot start a transaction within a transaction"])
def test_a_begin_refused_with_nothing_of_ours_open_is_sent_once_more(driver, conn, why):
    driver.errors_once["BEGIN"] = [why]
    execute(conn=conn, sql="A")
    conn.commit()
    assert driver.sent == ["BEGIN", "ROLLBACK", "BEGIN", "A", "COMMIT"]
    driver.sent.clear()
    driver.errors_once["BEGIN"] = [why, why]
    with pytest.raises(RuntimeError, match=why[:20]):
        execute(conn=conn, sql="B")
    assert driver.sent == ["BEGIN", "ROLLBACK", "BEGIN"]    # not forever


def test_a_rollback_that_never_reached_the_server_does_not_fail_the_retry(driver, conn):
    execute(conn=conn, sql="A")
    driver.errors_once["ROLLBACK"] = ["read: connection reset by peer"]
    with pytest.raises(RuntimeError, match="reset by peer"):
        conn.rollback()
    driver.errors_once["BEGIN"] = ["cannot start a transaction within a transaction"]
    execute(conn=conn, sql="A")
    conn.commit()
    assert driver.sent == ["BEGIN", "A", "ROLLBACK", "BEGIN", "ROLLBACK", "BEGIN", "A", "COMMIT"]


def test_a_cursor_that_is_used_again_after_the_loss_is_refused_too(driver, conn):
    with conn.cursor() as cur:
        cur.execute(operation="A")
        driver.session_id = "s2"
        with pytest.raises(TransactionLostError):
            cur.execute(operation="B")
        with pytest.raises(TransactionLostError):
            cur.adbc_ingest(table_name="t")
    assert driver.sent == ["BEGIN", "A"]


def test_a_cursor_that_is_used_again_after_the_commit_opens_the_next_transaction(driver, conn):
    with conn.cursor() as cur:
        cur.execute(operation="A")
        conn.commit()
        cur.adbc_ingest(table_name="t")
    conn.commit()
    assert driver.sent == ["BEGIN", "A", "COMMIT", "BEGIN", "INGEST t", "COMMIT"]


def test_a_rollback_that_fails_for_another_reason_is_an_error(driver, conn):
    execute(conn=conn, sql="A")
    driver.errors["ROLLBACK"] = "unreachable"
    with pytest.raises(RuntimeError, match="unreachable"):
        conn.rollback()


def test_a_clone_is_lazy_too_and_the_catalog_reaches_the_driver(driver, conn):
    clone = conn.adbc_clone()
    assert isinstance(clone, LazyTransactionConnection) and driver.clone.autocommit == [True]
    clone.adbc_current_catalog = "shop"
    assert driver.clone.adbc_current_catalog == "shop" == clone.adbc_current_catalog
    assert driver.adbc_current_catalog == "main"


# ---- keeping a load's session ------------------------------------------------------------------------------------

@pytest.fixture
def attached(monkeypatch):
    """Record the connections a keep-alive attaches; `.read` is set at each read of the session."""
    seen = types.SimpleNamespace(calls=[], reads=[], closed=threading.Event(), read=threading.Event(), error=None)

    def connect(config, autocommit, db_kwargs=None, **kwargs):
        seen.calls.append({"options": config.options, "autocommit": autocommit, **kwargs})

        def get_option(key):
            seen.reads.append(key)
            if len(seen.reads) >= 3:
                seen.read.set()
            if seen.error:
                raise seen.error
        return types.SimpleNamespace(adbc_connection=types.SimpleNamespace(get_option=get_option),
                                     close=seen.closed.set)
    monkeypatch.setattr(source_module, "hardcharger_connect", connect)
    return seen


def target(options=None):
    return make_target(config=parse_config(data={
        "version": 1, "source": {"type": "duckdb", "path": "/tmp/x.duckdb"},
        "target": {"type": "hardcharger", "uri": "hardcharger://h", "options": options or {}},
        "objects": [{"db_schemas": ["main"]}]}).target)


@pytest.mark.parametrize("error", [None, RuntimeError("timed out")])
def test_a_long_load_reads_its_session_through_an_attached_connection(monkeypatch, conn, driver, attached, error):
    monkeypatch.setattr(keepalive, "KEEP_ALIVE_SECONDS", 0.01)
    failures = []
    attached.error = error      # a failed read doesn't end the keep-alive, and isn't the load's error
    options = {"hardcharger.setting.query_timeout": "5", "hardcharger.query_tag": "{}", "hardcharger.tls.server_name": "x"}
    with target(options=options).keep_alive(conn=conn, on_failure=lambda error: failures.append(error)):
        assert attached.read.wait(timeout=10)
    assert attached.closed.wait(timeout=10)
    # one connection, to the load's session, without the options that would change that session
    assert attached.calls == [{"options": {"hardcharger.tls.server_name": "x"}, "autocommit": True, "session_id": "s1"}]
    assert set(attached.reads) == {"hardcharger.session.transaction"}
    assert driver.sent == ["BEGIN"]     # the load's own connection wasn't used
    assert failures == ([error] if error else [])       # reported once, however often it fails


def test_a_quick_load_attaches_nothing(conn, attached):
    with pytest.raises(ValueError, match="the load's"), target().keep_alive(conn=conn):
        raise ValueError("the load's own error")
    assert attached.calls == []


@pytest.mark.parametrize("consistency", [None, "serializable"])
def test_a_source_read_in_one_transaction_is_kept(monkeypatch, driver, attached, consistency):
    """Without one, nothing is open between two reads and the driver replaces the session."""
    monkeypatch.setattr(keepalive, "KEEP_ALIVE_SECONDS", 0.01)
    source = make_source(config=parse_config(data={
        "version": 1, "source": {"type": "hardcharger", "uri": "hardcharger://h", "consistency": consistency or "none"},
        "target": {"type": "hardcharger", "uri": "hardcharger://t"},
        "objects": [{"db_schemas": ["main"]}]}).source)
    with source.keep_alive(conn=driver):
        assert attached.read.wait(timeout=10 if consistency else 0.2) == bool(consistency)
    assert [call["session_id"] for call in attached.calls] == (["s1"] if consistency else [])
    assert driver.sent == []
