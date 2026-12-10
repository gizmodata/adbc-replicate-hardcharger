"""`browse`: the catalogs (databases) and db_schemas the source and the target each offer, for a UI's pickers.

Each side signs in on its own (at the same time, each with a deadline), so one failing or hanging never hides
the other: a side that fails comes back with `ok: false` and its error, scrubbed of credentials. Listing uses
ADBC GetObjects (depth db_schemas) where it is generic; Snowflake uses SHOW ... IN ACCOUNT (one round trip for
every database), and sources that read only their connection's own catalog (Oracle, PostgreSQL) list that
catalog's db_schemas the way planning does.
"""

from __future__ import annotations

import threading
import time
from contextlib import suppress

from .config import ReplicationConfig
from .scrub import scrub
from .state import _clip

MAX_CATALOGS = 500
MAX_DB_SCHEMAS = 5000
DEFAULT_TIMEOUT_SECONDS = 60.0

# System catalogs and db_schemas, left out of every listing (compared ignoring case).
HIDDEN_CATALOGS = frozenset({"system", "temp"})
HIDDEN_DB_SCHEMAS = frozenset({"information_schema", "pg_catalog", "_adbc_replicate_hardcharger"})


def empty_side(side_type: str) -> dict:
    return {"ok": False, "type": side_type, "current_catalog": None, "current_db_schema": None, "catalogs": [],
            "truncated": False, "error": None}


def _hidden_catalog(name: str, internal: set[str]) -> bool:
    folded = name.casefold()
    return (folded in HIDDEN_CATALOGS or folded.startswith("_hardcharger")
            or (folded.startswith("_") and name in internal))


def shape(listing: dict[str, list[str]], internal_catalogs: set[str] | None = None,
          hidden_db_schemas: set[str] | None = None, max_catalogs: int = MAX_CATALOGS,
          max_db_schemas: int = MAX_DB_SCHEMAS) -> tuple[list[dict], bool]:
    """{catalog: [db_schema, ...]} -> (sorted catalogs without system ones, truncated). At most `max_catalogs`
    catalogs and `max_db_schemas` db_schemas in all; a catalog whose db_schemas don't fit is kept with those
    that do, so every listed catalog can still be picked."""
    internal = internal_catalogs or set()
    hidden = {s.casefold() for s in HIDDEN_DB_SCHEMAS | (hidden_db_schemas or set())}
    names = sorted((c for c in listing if c and not _hidden_catalog(name=c, internal=internal)),
                   key=lambda c: (c.casefold(), c))
    truncated = len(names) > max_catalogs
    budget = max_db_schemas
    catalogs = []
    for name in names[:max_catalogs]:
        db_schemas = sorted({s for s in listing[name] or [] if s and s.casefold() not in hidden},
                            key=lambda s: (s.casefold(), s))
        if len(db_schemas) > budget:
            db_schemas, truncated = db_schemas[:budget], True
        budget -= len(db_schemas)
        catalogs.append({"name": name, "db_schemas": db_schemas})
    return catalogs, truncated


def get_objects_listing(conn) -> dict[str, list[str]]:
    """{catalog: [db_schema, ...]} from ADBC GetObjects (depth db_schemas)."""
    listing: dict[str, list[str]] = {}
    for catalog in conn.adbc_get_objects(depth="db_schemas").read_all().to_pylist():
        name = catalog.get("catalog_name")
        if name is None:
            continue
        listing.setdefault(name, []).extend(s["db_schema_name"] for s in catalog.get("catalog_db_schemas") or []
                                            if s.get("db_schema_name"))
    return listing


def duckdb_internal_catalogs(conn) -> set[str]:
    """Catalogs a DuckDB-family server marks internal (system, temp); empty when it won't say."""
    try:
        with conn.cursor() as cur:
            cur.execute(operation="SELECT database_name FROM duckdb_databases() WHERE internal")
            return {r[0] for r in cur.fetchall()}
    except Exception:
        with suppress(Exception):
            conn.rollback()
        return set()


def _show(conn, sql: str, columns: tuple[str, ...]) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(operation=sql)
        names = [d[0].lower() for d in cur.description]
        index = [names.index(c) for c in columns]
        return [tuple(row[i] for i in index) for row in cur.fetchall()]


def snowflake_listing(conn) -> dict[str, list[str]]:
    """{database: [schema, ...]} for the whole account in two round trips (GetObjects asks per database)."""
    listing: dict[str, list[str]] = {name: [] for (name,) in _show(conn=conn, sql="SHOW TERSE DATABASES",
                                                                   columns=("name",))}
    for name, database in _show(conn=conn, sql="SHOW TERSE SCHEMAS IN ACCOUNT", columns=("name", "database_name")):
        listing.setdefault(database, []).append(name)
    return listing


def _current(conn) -> tuple[str | None, str | None]:
    values = []
    for attribute in ("adbc_current_catalog", "adbc_current_db_schema"):
        try:
            values.append(getattr(conn, attribute) or None)
        except Exception:
            values.append(None)
    return values[0], values[1]


def _snowflake_current(conn) -> tuple[str | None, str | None]:
    with conn.cursor() as cur:
        cur.execute(operation="SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")
        database, schema = cur.fetchone()
    return database or None, schema or None


def browse_source(config: ReplicationConfig) -> dict:
    from .sources import make_source

    source = make_source(config=config.source)
    conn = source.connect()
    try:
        if config.source.type == "snowflake":
            current_catalog, current_db_schema = _snowflake_current(conn=conn)
            return _side(side_type=config.source.type, current_catalog=current_catalog,
                         current_db_schema=current_db_schema, listing=snowflake_listing(conn=conn))
        current_catalog, current_db_schema = _current(conn=conn)
        if not source.cross_catalog:
            # The plan reads only the connection's own catalog (and compares objects[].catalog with this name).
            current_catalog = source.current_catalog(conn=conn) or current_catalog
            return _side(side_type=config.source.type, current_catalog=current_catalog,
                         current_db_schema=current_db_schema,
                         listing={current_catalog: source.browse_db_schemas(conn=conn)} if current_catalog else {})
        return _side(side_type=config.source.type, current_catalog=current_catalog,
                     current_db_schema=current_db_schema, listing=get_objects_listing(conn=conn),
                     internal_catalogs=duckdb_internal_catalogs(conn=conn))
    finally:
        with suppress(Exception):
            conn.rollback()
        with suppress(Exception):
            conn.close()


def browse_target(config: ReplicationConfig) -> dict:
    from .targets import make_target

    target = make_target(config=config.target)
    if config.target.type == "snowflake":
        conn = target.open()
        try:
            current_catalog, current_db_schema = _snowflake_current(conn=conn)
            return _side(side_type="snowflake", current_catalog=current_catalog, current_db_schema=current_db_schema,
                         listing=snowflake_listing(conn=conn))
        finally:
            with suppress(Exception):
                conn.close()
    # Hardcharger: the session as the server opens it (target.catalog isn't applied), so the current catalog is
    # the server's default; the replication's own state schema is no destination.
    conn = target._open()
    try:
        current_catalog, current_db_schema = _current(conn=conn)
        return _side(side_type="hardcharger", current_catalog=current_catalog, current_db_schema=current_db_schema,
                     listing=get_objects_listing(conn=conn), internal_catalogs=duckdb_internal_catalogs(conn=conn),
                     hidden_db_schemas={config.state.db_schema})
    finally:
        with suppress(Exception):
            conn.rollback()
        with suppress(Exception):
            conn.close()


def _side(side_type: str, current_catalog: str | None, current_db_schema: str | None, listing: dict,
          internal_catalogs: set[str] | None = None, hidden_db_schemas: set[str] | None = None) -> dict:
    catalogs, truncated = shape(listing=listing, internal_catalogs=internal_catalogs,
                                hidden_db_schemas=hidden_db_schemas)
    return {"ok": True, "type": side_type, "current_catalog": current_catalog,
            "current_db_schema": current_db_schema, "catalogs": catalogs, "truncated": truncated, "error": None}


def error_text(error: BaseException, config: ReplicationConfig) -> str:
    """`Type: message`, credentials removed, clipped (head and tail) for a UI."""
    return _clip(text=scrub(text=f"{type(error).__name__}: {error}", config=config), limit=2000)


def browse(config: ReplicationConfig, timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
           source_side=None, target_side=None) -> tuple[dict, bool]:
    """({"source": side, "target": side}, finished): both sides at once, within `timeout_seconds` in all.
    finished is False when a side was still running at the deadline (its thread is left behind).
    `source_side` / `target_side` replace browse_source / browse_target (tests)."""
    sides = {"source": (config.source.type, source_side or browse_source),
             "target": (config.target.type, target_side or browse_target)}
    results: dict[str, dict] = {}

    def work(name: str) -> None:
        side_type, function = sides[name]
        try:
            results[name] = function(config=config)
        except BaseException as e:   # the document still has to be printed
            side = empty_side(side_type=side_type)
            side["error"] = error_text(error=e, config=config)
            results[name] = side

    threads = {name: threading.Thread(target=work, kwargs={"name": name}, name=f"browse-{name}", daemon=True)
               for name in sides}
    deadline = time.monotonic() + timeout_seconds
    for thread in threads.values():
        thread.start()
    finished = True
    for name, thread in threads.items():
        thread.join(timeout=max(0.0, deadline - time.monotonic()))
        if thread.is_alive():
            finished = False
            side = empty_side(side_type=sides[name][0])
            side["error"] = f"no answer within {timeout_seconds:g} s"
            results[name] = side
    return {"source": results["source"], "target": results["target"]}, finished
