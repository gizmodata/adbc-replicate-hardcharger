"""A Snowflake destination copies selected views as tables (it can't take a recreated view), and rename_tables
names a table or view in the target."""

import pytest

from adbc_replicate_hardcharger.config import ConfigError, json_schema, parse_config
from adbc_replicate_hardcharger.models import TABLE, VIEW, Column, SourceObject
from adbc_replicate_hardcharger.planner import PlanError, build_plan


class _TwoCatalogs:
    """Catalogs `main_db` (the connection's) and `other_db`, each with db_schema S holding table T and view V."""
    cross_catalog = True
    tracks_row_changes = False

    def current_catalog(self, conn):
        return "main_db"

    def check_catalog(self, conn, catalog):
        pass

    def list_db_schemas(self, conn, catalog):
        return ["S"]

    def list_objects(self, conn, catalog, db_schemas):
        return [SourceObject(catalog=catalog, db_schema="S", name=name, kind=kind,
                             columns=[Column(name="A", data_type="INTEGER")]) for name, kind in (("T", TABLE),
                                                                                              ("V", VIEW))]

    def lossy_type(self, column):
        return None


def _config(target_type: str, objects: list[dict], **extra) -> object:
    target = ({"type": "snowflake", "uri": "snowflake://u@a.invalid/DB"} if target_type == "snowflake"
              else {"type": "hardcharger", "uri": "hardcharger://t.invalid"})
    return parse_config(data={"version": 1, "source": {"type": "hardcharger", "uri": "hardcharger://h.invalid"},
                              "target": target, "objects": objects, **extra})


def _plan(config):
    return build_plan(config=config, source=_TwoCatalogs(), conn=None)


def test_snowflake_destination_copies_selected_views_as_tables():
    plan = _plan(config=_config(target_type="snowflake", objects=[{"db_schemas": ["S"], "views": ["*"]}]))
    assert plan.views == []
    assert sorted((t.source.name, t.target_table, t.note) for t in plan.tables) == [
        ("T", "t", None), ("V", "v", "view materialized as a table")]


def test_snowflake_destination_with_no_views_copies_tables_only():
    plan = _plan(config=_config(target_type="snowflake", objects=[{"db_schemas": ["S"], "views": []}]))
    assert [t.source.name for t in plan.tables] == ["T"]
    assert plan.views == []


def test_snowflake_destination_needs_views_listed_on_each_rule():
    with pytest.raises(ConfigError) as e:
        _config(target_type="snowflake", objects=[{"db_schemas": ["S"]}])
    assert "list the views to copy on each object rule (views: [] for none)" in str(e.value)


def test_json_schema_allows_views_on_snowflake_but_requires_the_key():
    then = json_schema()["allOf"][0]["then"]
    assert then == {"properties": {"objects": {"items": {"required": ["views"]}}}}


def test_hardcharger_destination_still_recreates_views():
    plan = _plan(config=_config(target_type="hardcharger", objects=[{"db_schemas": ["S"]}]))
    assert [v.target_view for v in plan.views] == ["v"]
    assert [t.target_table for t in plan.tables] == ["t"]


def test_rename_tables_names_the_target_as_written():
    plan = _plan(config=_config(target_type="snowflake", objects=[
        {"db_schemas": ["S"], "views": ["V"], "rename_tables": {"t": "Orders_Raw", "S.V": "ORDER_SUMMARY"}}]))
    assert sorted((t.source.name, t.target_table) for t in plan.tables) == [("T", "Orders_Raw"),
                                                                           ("V", "ORDER_SUMMARY")]
    assert plan.name_map[("S", "T")] == ("s", "Orders_Raw")


def test_rename_tables_renames_a_recreated_view_and_repoints_its_name():
    plan = _plan(config=_config(target_type="hardcharger", objects=[
        {"db_schemas": ["S"], "rename_tables": {"V": "v_renamed"}}]))
    assert [v.target_view for v in plan.views] == ["v_renamed"]
    assert plan.name_map[("S", "V")] == ("s", "v_renamed")


def test_rename_tables_entry_that_matches_nothing_fails_the_plan():
    config = _config(target_type="snowflake", objects=[
        {"db_schemas": ["S"], "views": [], "rename_tables": {"T": "a", "TYPO": "b", "V": "c"}}])
    with pytest.raises(PlanError) as e:
        _plan(config=config)
    # V isn't selected (views: []), so its entry is as wrong as a typo.
    assert str(e.value) == ("rename_tables entries that match no selected table or view (check the name and the "
                            "rule's db_schemas/tables/views):\n  - objects[0].rename_tables['TYPO']\n"
                            "  - objects[0].rename_tables['V']")


def test_rename_tables_onto_another_table_collides():
    config = _config(target_type="hardcharger", objects=[{"db_schemas": ["S"], "views": [],
                                                          "materialize_views": [], "rename_tables": {"T": "t2"}},
                                                         {"catalog": "other_db", "db_schemas": ["S"], "views": [],
                                                          "rename_tables": {"T": "t2"}}])
    with pytest.raises(PlanError) as e:
        _plan(config=config)
    assert str(e.value) == "S.T and other_db.S.T would both be copied to s.t2"


@pytest.mark.parametrize(argnames=("renames", "message"), argvalues=[
    ({"T": "s.t"}, "give a table name, without a db_schema"),
    ({"T": " "}, "give a table name, without a db_schema"),
    ({"A.B.C": "x"}, "give a NAME or DB_SCHEMA.NAME"),
    ({"t": "x", "T": "y"}, "names 'T' twice"),
])
def test_rename_tables_refuses_bad_entries(renames, message):
    with pytest.raises(ConfigError) as e:
        _config(target_type="hardcharger", objects=[{"db_schemas": ["S"], "rename_tables": renames}])
    assert message in str(e.value)
