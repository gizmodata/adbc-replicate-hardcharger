"""`browse` against the real servers, and a Hardcharger source reading a second catalog whose objects have the same
names as the default catalog's."""

from __future__ import annotations

import json
import uuid

import pytest
from click.testing import CliRunner
from conftest import (
    ORACLE_USERNAME,
    attached_catalog,
    detach,
    execute,
    hardcharger_source,
    hardcharger_target,
    make_config,
    oracle_source,
    postgres_source,
    query,
    run,
)

from adbc_replicate_hardcharger.cli import main
from adbc_replicate_hardcharger.engine import EXIT_OK

pytestmark = pytest.mark.integration

SIDE_KEYS = ["ok", "type", "current_catalog", "current_db_schema", "catalogs", "truncated", "error"]


def _browse(tmp_path, config: dict) -> dict:
    path = tmp_path / "replicate.json"
    path.write_text(data=json.dumps(obj=config))
    result = CliRunner().invoke(cli=main, args=["browse", "--config", str(path), "--format", "json"])
    assert result.exit_code == 0, result.output
    document = json.loads(s=result.stdout)
    assert list(document) == ["source", "target"]
    for side in document.values():
        assert list(side) == SIDE_KEYS
    return document


def _config(source: dict, target: dict | None = None, **extra) -> dict:
    return {"version": 1, "source": source, "target": target or hardcharger_target(),
            "objects": [{"db_schemas": ["*"]}], **extra}


def _catalog(side: dict, name: str) -> dict:
    found = [c for c in side["catalogs"] if c["name"] == name]
    assert len(found) == 1, (name, side)
    return found[0]


@pytest.fixture
def second_catalog(hardcharger):
    name = "browse_" + uuid.uuid4().hex[:10]
    conn = attached_catalog(hardcharger=hardcharger, name=name)
    yield name, conn
    detach(hardcharger=hardcharger, conn=conn, name=name)


def test_browse_hardcharger_both_sides(hardcharger, second_catalog, prefix, tmp_path):
    name, conn = second_catalog
    execute(conn=conn, statements=[f"CREATE SCHEMA {name}.sales", f"CREATE SCHEMA {name}.hr"])
    state = f"{prefix}_state"
    execute(conn=hardcharger, statements=[f"CREATE SCHEMA {state}", f"CREATE SCHEMA {prefix}_visible"])
    try:
        document = _browse(tmp_path=tmp_path, config=_config(source=hardcharger_source(), state={"db_schema": state}))
        default = query(conn=hardcharger, sql="SELECT current_database()")[0][0]
        for label in ("source", "target"):
            side = document[label]
            assert (side["ok"], side["type"], side["error"], side["truncated"]) == (True, "hardcharger", None, False)
            assert (side["current_catalog"], side["current_db_schema"]) == (default, "main")
            names = [c["name"] for c in side["catalogs"]]
            assert names == sorted(names, key=lambda c: (c.casefold(), c))
            assert not {"system", "temp"} & set(names)
            assert not [n for n in names if n.startswith("_hardcharger")]
            assert _catalog(side=side, name=name) == {"name": name, "db_schemas": ["hr", "main", "sales"]}
            schemas = _catalog(side=side, name=default)["db_schemas"]
            assert f"{prefix}_visible" in schemas and "main" in schemas
            assert not {"information_schema", "pg_catalog", "_adbc_replicate_hardcharger"} & set(schemas)
        # the target leaves the replication's own state schema out; the source (another replication's view of
        # the same server) lists it
        assert state not in _catalog(side=document["target"], name=default)["db_schemas"]
        assert state in _catalog(side=document["source"], name=default)["db_schemas"]
    finally:
        execute(conn=hardcharger, statements=[f"DROP SCHEMA {state}", f"DROP SCHEMA {prefix}_visible"])


def test_browse_target_fails_source_still_listed(hardcharger, tmp_path):
    wrong = "not-the-password-" + uuid.uuid4().hex[:8]
    document = _browse(tmp_path=tmp_path, config=_config(source=hardcharger_source(),
                                                         target=hardcharger_target(password=wrong)))
    assert document["source"]["ok"] is True and document["source"]["catalogs"]
    target = document["target"]
    assert {k: target[k] for k in SIDE_KEYS if k != "error"} == {
        "ok": False, "type": "hardcharger", "current_catalog": None, "current_db_schema": None, "catalogs": [],
        "truncated": False}
    assert "the user name or password is not correct" in target["error"], target["error"]
    # the driver's message doesn't quote the password; were it to, the scrubbing would remove it
    assert wrong not in json.dumps(obj=document)


def test_browse_source_fails_target_still_listed(hardcharger, tmp_path):
    # a port nothing listens on (below 32768, see the test README notes): the source side fails on its own
    document = _browse(tmp_path=tmp_path, config=_config(
        source=hardcharger_source(uri="hardcharger://127.0.0.1:1?tls=false")))
    assert document["source"]["ok"] is False and document["source"]["error"]
    assert document["target"]["ok"] is True and document["target"]["catalogs"]


def test_browse_postgresql_source(postgres, tmp_path):
    document = _browse(tmp_path=tmp_path, config=_config(source=postgres_source()))
    source = document["source"]
    assert (source["ok"], source["type"], source["current_catalog"], source["current_db_schema"]) == \
        (True, "postgresql", "source", "public")
    # PostgreSQL reads only the connection's own database: the only catalog offered
    assert [c["name"] for c in source["catalogs"]] == ["source"]
    assert {"hr", "public", "sales"} <= set(source["catalogs"][0]["db_schemas"])
    assert not {"information_schema", "pg_catalog", "pg_toast"} & set(source["catalogs"][0]["db_schemas"])


def test_browse_oracle_source(oracle, tmp_path):
    document = _browse(tmp_path=tmp_path, config=_config(source=oracle_source()))
    source = document["source"]
    assert (source["ok"], source["type"]) == (True, "oracle"), source
    container = query(conn=oracle, sql="SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM dual")[0][0]
    assert source["current_catalog"] == container
    assert source["current_db_schema"] == ORACLE_USERNAME.upper()
    assert [c["name"] for c in source["catalogs"]] == [container]
    schemas = source["catalogs"][0]["db_schemas"]
    assert {ORACLE_USERNAME.upper(), "SALES"} <= set(schemas)
    assert not {"SYS", "SYSTEM", "XDB"} & set(schemas)


# ---- a Hardcharger source reading two catalogs with the same names ------------------------------------------------

def test_hardcharger_source_reads_a_second_catalog(hardcharger, second_catalog, prefix):
    other, other_conn = second_catalog
    schema = f"{prefix}_src"
    for conn, catalog, rows in ((hardcharger, None, "(1, 'default')"), (other_conn, other, "(2, 'other'), (3, 'other')")):
        qualified = f"{catalog}.{schema}" if catalog else schema
        execute(conn=conn, statements=[f"CREATE SCHEMA {qualified}",
                                       f"CREATE TABLE {qualified}.t (id INTEGER, origin VARCHAR)",
                                       f"INSERT INTO {qualified}.t VALUES {rows}",
                                       f"CREATE VIEW {qualified}.v AS SELECT origin, count(*) AS n FROM {schema}.t "
                                       "GROUP BY origin"])

    def objects(first: str | None, second: str | None) -> list:
        return [{**({"catalog": first} if first else {}), "db_schemas": [schema], "target_db_schema": f"{prefix}_a"},
                {**({"catalog": second} if second else {}), "db_schemas": [schema],
                 "target_db_schema": f"{prefix}_b"}]

    config = make_config(prefix=prefix, source=hardcharger_source(), objects=objects(first=None, second=other))
    try:
        summary, out = run(config=config)
        assert summary.exit_code == EXIT_OK and summary.stats["tables_copied"] == 2, out
        assert query(conn=hardcharger, sql=f"SELECT id, origin FROM {prefix}_a.t ORDER BY id") == [(1, "default")]
        assert query(conn=hardcharger, sql=f"SELECT id, origin FROM {prefix}_b.t ORDER BY id") == \
            [(2, "other"), (3, "other")]
        # each view was translated with its own catalog's names: it reads the copy of its own catalog's table
        assert query(conn=hardcharger, sql=f"SELECT origin, n FROM {prefix}_a.v") == [("default", 1)]
        assert query(conn=hardcharger, sql=f"SELECT origin, n FROM {prefix}_b.v") == [("other", 2)]
        assert f"{other}.{schema}.t → {prefix}_b.t" in out, out

        # nothing changed: both skipped, each by its own sync state
        summary, out = run(config=config)
        assert summary.exit_code == EXIT_OK and summary.stats["tables_skipped"] == 2, out

        # a change in the second catalog copies only its table
        execute(conn=other_conn, statements=[f"INSERT INTO {other}.{schema}.t VALUES (4, 'other')"])
        summary, out = run(config=config)
        assert (summary.stats["tables_copied"], summary.stats["tables_skipped"]) == (1, 1), out
        assert query(conn=hardcharger, sql=f"SELECT count(*) FROM {prefix}_b.t") == [(3,)]

        # the rules swap catalogs: each target table's state belongs to another source now, so both are copied
        swapped = make_config(prefix=prefix, source=hardcharger_source(), objects=objects(first=other, second=None))
        summary, out = run(config=swapped)
        assert summary.exit_code == EXIT_OK and summary.stats["tables_copied"] == 2, out
        assert out.count("the source changed (another catalog, db_schema or table)") == 2, out
        assert query(conn=hardcharger, sql=f"SELECT count(*) FROM {prefix}_a.t") == [(3,)]
        assert query(conn=hardcharger, sql=f"SELECT count(*) FROM {prefix}_b.t") == [(1,)]
    finally:
        execute(conn=hardcharger, statements=[f"DROP SCHEMA IF EXISTS {s} CASCADE" for s in
                                              (schema, f"{prefix}_a", f"{prefix}_b", f"{prefix}_state")])


def test_same_names_from_two_catalogs_into_one_target_are_refused(hardcharger, second_catalog, prefix):
    other, other_conn = second_catalog
    schema = f"{prefix}_dup"
    execute(conn=hardcharger, statements=[f"CREATE SCHEMA {schema}", f"CREATE TABLE {schema}.t (id INTEGER)"])
    execute(conn=other_conn, statements=[f"CREATE SCHEMA {other}.{schema}", f"CREATE TABLE {other}.{schema}.t (id INTEGER)"])
    try:
        from adbc_replicate_hardcharger.planner import PlanError

        config = make_config(prefix=prefix, source=hardcharger_source(), objects=[
            {"db_schemas": [schema], "views": [], "target_db_schema": f"{prefix}_one"},
            {"catalog": other, "db_schemas": [schema], "views": [], "target_db_schema": f"{prefix}_one"}])
        with pytest.raises(PlanError) as e:
            run(config=config)
        assert str(e.value) == f"{schema}.t and {other}.{schema}.t would both be copied to {prefix}_one.t"
    finally:
        execute(conn=hardcharger, statements=[f"DROP SCHEMA IF EXISTS {s} CASCADE" for s in
                                              (schema, f"{prefix}_one", f"{prefix}_state")])
