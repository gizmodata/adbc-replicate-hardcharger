"""`browse`: listing shape (exclusions, order, limits), sides that fail or hang independently, scrubbed errors,
and the command's output and exit codes."""

import json
import threading

import pytest
from click.testing import CliRunner

from adbc_replicate_hardcharger import browse as browse_module
from adbc_replicate_hardcharger.browse import MAX_CATALOGS, MAX_DB_SCHEMAS, browse, error_text, shape
from adbc_replicate_hardcharger.cli import main
from adbc_replicate_hardcharger.config import parse_config

SOURCE_PASSWORD = "s3cret-Source:pw@1"
TARGET_PASSWORD = "t4rget/pw;x"


def _config(**target):
    return parse_config(data={
        "version": 1,
        "source": {"type": "hardcharger", "uri": "hardcharger://source.example.invalid", "username": "reader",
                   "password": SOURCE_PASSWORD},
        "target": {"type": "hardcharger", "uri": "hardcharger://target.example.invalid", "username": "writer",
                   "password": TARGET_PASSWORD, **target},
        "objects": [{"db_schemas": ["main"]}],
    })


def _side(name="warehouse", schemas=("main",)):
    return {"ok": True, "type": "hardcharger", "current_catalog": name, "current_db_schema": "main",
            "catalogs": [{"name": name, "db_schemas": list(schemas)}], "truncated": False, "error": None}


# ---- shape: exclusions, order, limits ------------------------------------------------------------------------

def test_system_catalogs_and_schemas_are_left_out():
    listing = {
        "warehouse": ["main", "billing", "information_schema", "pg_catalog", "_adbc_replicate_hardcharger"],
        "system": ["main", "information_schema", "pg_catalog"],
        "temp": ["main"],
        "_hardcharger_system": ["hardcharger_information_schema", "main"],
        "_internal_only": ["main"],
        "_user_attached": ["main"],
        "SNOWDB": ["PUBLIC", "INFORMATION_SCHEMA"],
    }
    catalogs, truncated = shape(listing=listing, internal_catalogs={"system", "temp", "_internal_only"})
    assert catalogs == [{"name": "_user_attached", "db_schemas": ["main"]},
                        {"name": "SNOWDB", "db_schemas": ["PUBLIC"]},
                        {"name": "warehouse", "db_schemas": ["billing", "main"]}]
    assert truncated is False


def test_internal_flag_hides_only_underscore_catalogs():
    # a catalog the server marks internal but whose name doesn't start with "_" stays (only system/temp by name)
    catalogs, _ = shape(listing={"_x": ["main"], "y": ["main"]}, internal_catalogs={"_x", "y"})
    assert [c["name"] for c in catalogs] == ["y"]
    # its positive twin: not marked internal, kept
    catalogs, _ = shape(listing={"_x": ["main"], "y": ["main"]}, internal_catalogs=set())
    assert [c["name"] for c in catalogs] == ["_x", "y"]


def test_hidden_db_schemas_compare_ignoring_case():
    catalogs, _ = shape(listing={"db": ["MY_STATE", "Information_Schema", "keep"]}, hidden_db_schemas={"my_state"})
    assert catalogs == [{"name": "db", "db_schemas": ["keep"]}]


def test_sorted_by_name_ignoring_case_then_exactly():
    catalogs, _ = shape(listing={"b": ["Z", "a", "B"], "A": ["x"], "a": ["y"]})
    assert [c["name"] for c in catalogs] == ["A", "a", "b"]
    assert catalogs[2]["db_schemas"] == ["a", "B", "Z"]


def test_catalog_limit_truncates():
    listing = {f"c{i:04d}": ["main"] for i in range(MAX_CATALOGS + 1)}
    catalogs, truncated = shape(listing=listing)
    assert truncated is True and len(catalogs) == MAX_CATALOGS
    assert catalogs[-1]["name"] == f"c{MAX_CATALOGS - 1:04d}"
    # exactly at the limit: nothing cut
    catalogs, truncated = shape(listing={f"c{i:04d}": ["main"] for i in range(MAX_CATALOGS)})
    assert truncated is False and len(catalogs) == MAX_CATALOGS


def test_db_schema_limit_truncates_but_keeps_every_catalog():
    listing = {"a": [f"s{i:05d}" for i in range(MAX_DB_SCHEMAS - 2)], "b": ["s1", "s2", "s3"], "c": ["s1"]}
    catalogs, truncated = shape(listing=listing)
    assert truncated is True
    assert [c["name"] for c in catalogs] == ["a", "b", "c"]
    assert [len(c["db_schemas"]) for c in catalogs] == [MAX_DB_SCHEMAS - 2, 2, 0]
    assert sum(len(c["db_schemas"]) for c in catalogs) == MAX_DB_SCHEMAS
    # exactly at the limit: nothing cut
    listing = {"a": [f"s{i:05d}" for i in range(MAX_DB_SCHEMAS - 1)], "b": ["s1"]}
    assert shape(listing=listing)[1] is False


# ---- both sides, independently --------------------------------------------------------------------------------

def test_source_fails_target_still_listed():
    def failing(config):
        raise RuntimeError(f"cannot sign in to hardcharger://reader:{SOURCE_PASSWORD}@source.example.invalid "
                           f"with password {SOURCE_PASSWORD}")

    document, finished = browse(config=_config(), source_side=failing, target_side=lambda config: _side())
    assert finished is True
    assert document["target"] == _side()
    assert document["source"] == {
        "ok": False, "type": "hardcharger", "current_catalog": None, "current_db_schema": None, "catalogs": [],
        "truncated": False,
        "error": "RuntimeError: cannot sign in to hardcharger://reader:***@source.example.invalid with password ***"}


def test_target_fails_source_still_listed():
    def failing(config):
        raise ValueError("The Snowflake destination has no database: choose one in the step's Database field or "
                         "set the Connection's Database.")

    document, finished = browse(config=_config(), source_side=lambda config: _side(name="src"), target_side=failing)
    assert finished is True
    assert document["source"] == _side(name="src")
    assert document["target"]["ok"] is False
    assert document["target"]["error"] == ("ValueError: The Snowflake destination has no database: choose one in "
                                           "the step's Database field or set the Connection's Database.")


def test_both_sides_succeed():
    document, finished = browse(config=_config(), source_side=lambda config: _side(name="src"),
                                target_side=lambda config: _side(name="dst"))
    assert finished is True
    assert document == {"source": _side(name="src"), "target": _side(name="dst")}


def test_a_hanging_side_times_out_and_the_other_is_listed():
    release = threading.Event()

    def hanging(config):
        release.wait(timeout=30)
        return _side(name="late")

    try:
        document, finished = browse(config=_config(), timeout_seconds=0.3, source_side=lambda config: _side(),
                                    target_side=hanging)
    finally:
        release.set()
    assert finished is False
    assert document["source"] == _side()
    assert (document["target"]["ok"], document["target"]["error"]) == (False, "no answer within 0.3 s")


def test_error_text_scrubs_every_config_secret_and_clips():
    config = _config(options={"hardcharger.token": "tok-abcdef"})
    error = RuntimeError(f"a={TARGET_PASSWORD} b={SOURCE_PASSWORD} c=tok-abcdef d=t4rget%2Fpw%3Bx " + "x" * 5000)
    text = error_text(error=error, config=config)
    assert TARGET_PASSWORD not in text and SOURCE_PASSWORD not in text and "tok-abcdef" not in text
    assert "t4rget%2Fpw%3Bx" not in text
    assert text.startswith("RuntimeError: a=*** b=*** c=*** d=*** ")
    assert len(text) <= 2000 and "[clipped]" in text
    # positive twin: nothing secret, nothing changed
    assert error_text(error=RuntimeError("catalog warehouse not found"), config=config) == \
        "RuntimeError: catalog warehouse not found"


# ---- the command -----------------------------------------------------------------------------------------------

def _write_config(tmp_path, data=None):
    path = tmp_path / "replicate.json"
    path.write_text(data=json.dumps(obj=data or _config().model_dump(mode="json", exclude_defaults=True)))
    return str(path)


def test_cli_prints_one_json_document_and_exits_0_with_a_failed_side(tmp_path, monkeypatch):
    def failing(config):
        raise ConnectionError("connection refused")

    monkeypatch.setattr(target=browse_module, name="browse_source", value=lambda config: _side(name="src"))
    monkeypatch.setattr(target=browse_module, name="browse_target", value=failing)
    result = CliRunner().invoke(cli=main, args=["browse", "--config", _write_config(tmp_path=tmp_path), "--format", "json"])
    assert result.exit_code == 0, result.output
    document = json.loads(s=result.stdout)
    assert list(document) == ["source", "target"]
    assert document["source"] == _side(name="src")
    assert list(document["target"]) == ["ok", "type", "current_catalog", "current_db_schema", "catalogs",
                                        "truncated", "error"]
    assert document["target"]["error"] == "ConnectionError: connection refused"


def test_cli_text_format(tmp_path, monkeypatch):
    monkeypatch.setattr(target=browse_module, name="browse_source", value=lambda config: _side(name="src", schemas=("a", "b")))
    monkeypatch.setattr(target=browse_module, name="browse_target", value=lambda config: _side(name="dst"))
    result = CliRunner().invoke(cli=main, args=["browse", "--config", _write_config(tmp_path=tmp_path)])
    assert result.exit_code == 0, result.output
    assert "✅ Source (hardcharger): current catalog src, db_schema main" in result.output
    assert "  • src: a, b" in result.output


def test_cli_bad_config_exits_2_without_a_document(tmp_path):
    path = tmp_path / "bad.yaml"
    path.write_text(data="version: 1\nsource: {type: nosuch}\n")
    result = CliRunner().invoke(cli=main, args=["browse", "--config", str(path), "--format", "json"])
    assert result.exit_code == 2
    assert result.stdout == ""
    assert "❌" in result.stderr and "source" in result.stderr


@pytest.mark.parametrize(argnames="side", argvalues=["source", "target"])
def test_browse_document_matches_the_contract_shape(side):
    document, _ = browse(config=_config(), source_side=lambda config: _side(), target_side=lambda config: _side())
    assert set(document[side]) == {"ok", "type", "current_catalog", "current_db_schema", "catalogs", "truncated",
                                   "error"}


# ---- the Snowflake listing (SHOW ... IN ACCOUNT), with no current schema ------------------------------------------

_SHOW_ANSWERS = {
    "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()": (["CURRENT_DATABASE()", "CURRENT_SCHEMA()"], [("ANALYTICS", None)]),
    "SHOW TERSE DATABASES": (["created_on", "name", "kind"], [(None, "ANALYTICS", "STANDARD"),
                                                             (None, "EMPTY_DB", "STANDARD")]),
    "SHOW TERSE SCHEMAS IN ACCOUNT": (["created_on", "name", "kind", "database_name"], [
        (None, "RAW", None, "ANALYTICS"), (None, "INFORMATION_SCHEMA", None, "ANALYTICS"),
        (None, "PUBLIC", None, "ANALYTICS"), (None, "INFORMATION_SCHEMA", None, "EMPTY_DB")]),
}


class _ShowCursor:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, operation, parameters=None):
        names, self.rows = _SHOW_ANSWERS[operation]
        self.description = [(name, None) for name in names]

    def fetchone(self):
        return self.rows[0]

    def fetchall(self):
        return self.rows


class _ShowConnection:
    def cursor(self):
        return _ShowCursor()

    def close(self):
        pass


def test_snowflake_target_listing_without_a_current_schema(monkeypatch):
    from adbc_replicate_hardcharger.targets.snowflake import SnowflakeTarget

    config = parse_config(data={"version": 1, "source": {"type": "duckdb"}, "target": {"type": "snowflake"},
                                "objects": [{"db_schemas": ["main"], "views": [], "target_db_schema": "RAW"}]})
    monkeypatch.setattr(target=SnowflakeTarget, name="open", value=lambda self: _ShowConnection())
    assert browse_module.browse_target(config=config) == {
        "ok": True, "type": "snowflake", "current_catalog": "ANALYTICS", "current_db_schema": None,
        "catalogs": [{"name": "ANALYTICS", "db_schemas": ["PUBLIC", "RAW"]}, {"name": "EMPTY_DB", "db_schemas": []}],
        "truncated": False, "error": None}
