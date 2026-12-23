"""Keeping a Hardcharger session in use while its transaction waits (the server ends idle sessions)."""

from __future__ import annotations

import threading
from contextlib import suppress

# How often a waiting session is read. Well under any sensible session_idle_timeout.
KEEP_ALIVE_SECONDS = 15.0
SESSION_ID_OPTION = "hardcharger.session.id"
SESSION_TRANSACTION_OPTION = "hardcharger.session.transaction"     # reading it is one small request


def keep_session(config, session_id: str, on_failure=None) -> SessionKeeper:
    """Keep the session of a connection made with `config` in use until the `with` block ends."""
    from .sources.hardcharger import hardcharger_connect

    # Attaching applies session options (settings, tags) to the session again: leave out every option that isn't
    # about reaching the server or signing in.
    about_the_session = (".setting.", ".global_setting.", "_tag", ".ingest.", ".query.")
    options = {name: value for name, value in config.options.items()
               if not any(part in name for part in about_the_session)}
    config = config.model_copy(update={"options": options})
    # autocommit=True is the driver's default, so it sends nothing: the session's own mode and transaction stay.
    return SessionKeeper(attach=lambda: hardcharger_connect(config=config, autocommit=True, session_id=session_id),
                         on_failure=on_failure)


class SessionKeeper:
    """Keeps a session with an open transaction from counting as idle while the run is busy elsewhere.

    On the target, that is a load whose transaction waits for the source: before a query's first rows, while rows too
    few to fill a request trickle in, or between a merge's two reads. On a source read in one transaction
    (consistency: serializable), it is the whole run: nothing is read while the target is busy. The transaction is
    real work there, so a lost session can't be replaced; it has to stay. This thread reads the session every
    KEEP_ALIVE_SECONDS until the `with` block ends, and stops with the process, so the session of a run that died
    still ends after the timeout.

    It does so over a connection of its own, attached to the session. The driver never replaces an attached session,
    while a read on the load's own connection could be the request that finds the session gone and gets it replaced
    unnoticed by the load. The connection opens at the first read, so a quick load never signs in twice."""

    def __init__(self, attach, on_failure=None) -> None:
        self._attach = attach           # opens the attached connection
        self._on_failure = on_failure   # called with the first error, once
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
                # It is reported once all the same: a keep-alive that never works (a second sign-in that isn't
                # possible, a load balancer that sends it to another server) explains a load that fails later.
                try:
                    conn = conn or self._attach()
                    conn.adbc_connection.get_option(key=SESSION_TRANSACTION_OPTION)
                except Exception as e:
                    if self._on_failure is not None and not self._stop.is_set():
                        self._on_failure(error=e)
                        self._on_failure = None
        finally:
            if conn is not None:
                with suppress(Exception):
                    conn.close()        # leaves the session it was attached to
