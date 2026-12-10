"""Type refusal happens before a staging table is created."""
import pyarrow as pa
import pytest

from adbc_replicate_hardcharger.targets.snowflake import staged_table


@pytest.mark.parametrize(argnames="dtype", argvalues=[
    pa.decimal256(precision=39, scale=0),
    pa.decimal128(precision=38, scale=38),
    pa.month_day_nano_interval(),
    pa.list_(value_type=pa.int32()),
    pa.struct(fields=[("value", pa.string())]),
    pa.map_(key_type=pa.string(), item_type=pa.int32()),
])
def test_unrepresentable_column_fails_before_ddl(dtype):
    reader = pa.RecordBatchReader.from_batches(schema=pa.schema(fields=[("bad", dtype)]), batches=[])
    with pytest.raises(expected_exception=ValueError, match="Cannot stage column 'bad'"):
        with staged_table(conn=None, reader=reader):
            pytest.fail(reason="the target accepted an unsupported type")


def test_case_collision_fails_before_ddl():
    schema = pa.schema(fields=[("Id", pa.int64()), ("ID", pa.int64())])
    reader = pa.RecordBatchReader.from_batches(schema=schema, batches=[])
    with pytest.raises(expected_exception=ValueError, match="unique ignoring case"):
        with staged_table(conn=None, reader=reader):
            pytest.fail(reason="the target accepted ambiguous columns")


# ---- existing destination tables this replication didn't create ------------------------------------------

UNMANAGED_MESSAGE = (
    "ExistingTableError: OUT.orders already exists in the destination and this replication didn't create it "
    "(it has no sync state), so it was left unchanged. Write to another schema (target_db_schema), drop or "
    "rename the existing table, or set target.replace_existing_tables: true to let this replication replace it.")


class _Source:
    """Just enough of a source for sync_table: no change marker, no fingerprint."""

    def change_marker(self, obj):
        return None

    def change_token(self):
        return None

    def column_expr(self, column, mask):
        return column.name

    def fingerprint_sql(self, task):
        return None

    def error_hint(self, error):
        return None


class _Store:
    def __init__(self):
        self.calls = []

    def save_table(self, **kwargs):
        self.calls.append(("save_table", kwargs))

    def forget_table(self, **kwargs):
        self.calls.append(("forget_table", kwargs))

    def record_object(self, **kwargs):
        self.calls.append(("record_object", kwargs))


def _replicator(*, replace_existing_tables=None, on_table_error="abort", row_limit=None):
    from adbc_replicate_hardcharger.config import parse_config
    from adbc_replicate_hardcharger.engine import Replicator, RunOptions

    target = {"type": "snowflake", "options": {"adbc.snowflake.sql.schema": "OUT"}}
    if replace_existing_tables is not None:
        target["replace_existing_tables"] = replace_existing_tables
    config = parse_config(data={"version": 1, "source": {"type": "duckdb"}, "target": target,
                                "objects": [{"db_schemas": ["main"], "views": []}],
                                "on_table_error": on_table_error})
    replicator = Replicator(config=config, options=RunOptions(row_limit=row_limit))
    replicator.source = _Source()
    replicator.copies = []

    def copy(task, sconn, tconn, exists_as_view):
        replicator.copies.append(task.target_table)
        return 3
    replicator._copy = copy
    return replicator


def _task(*, name="orders"):
    from adbc_replicate_hardcharger.models import Column, SelectedColumn, SourceObject, TableTask

    column = Column(name="ID", data_type="INTEGER")
    return TableTask(source=SourceObject(catalog=None, db_schema="main", name=name.upper(), kind="TABLE",
                                         columns=[column]),
                     target_db_schema="OUT", target_table=name,
                     columns=[SelectedColumn(column=column, target_name="ID")])


def _sync(*, replicator, previous=None, exists_as_table=True):
    return replicator.sync_table(task=_task(), previous=previous, exists_as_table=exists_as_table,
                                 exists_as_view=False, main_source=None, main_target=None)


def test_replace_existing_tables_defaults_off():
    from adbc_replicate_hardcharger.config import json_schema

    replicator = _replicator()
    assert replicator.config.target.replace_existing_tables is False
    assert replicator.target.replace_existing_tables is False
    snowflake = json_schema()["$defs"]["SnowflakeTarget"]["properties"]["replace_existing_tables"]
    assert snowflake["type"] == "boolean" and snowflake["default"] is False


def test_existing_unmanaged_table_is_refused():
    replicator = _replicator()
    result = _sync(replicator=replicator)
    assert (result.action, result.refused, result.error) == ("failed", True, UNMANAGED_MESSAGE)
    assert replicator.copies == []


def test_existing_unmanaged_table_is_replaced_when_allowed():
    replicator = _replicator(replace_existing_tables=True)
    result = _sync(replicator=replicator)
    assert (result.action, result.reason, result.rows) == ("copied", "no sync state", 3)
    assert replicator.copies == ["orders"]


def test_managed_table_is_still_replaced():
    replicator = _replicator()
    previous = {"column_signature": "an older column selection", "change_marker": None, "fingerprint": None,
                "row_count": 2, "change_token": None}
    result = _sync(replicator=replicator, previous=previous)
    assert (result.action, result.reason) == ("copied", "column selection changed")
    assert replicator.copies == ["orders"]


def test_missing_table_is_created_even_with_stale_state():
    replicator = _replicator()
    assert _sync(replicator=replicator, exists_as_table=False).action == "copied"
    # a managed table the customer dropped is recreated
    previous = {"column_signature": "x", "change_marker": None, "fingerprint": None, "row_count": 2,
                "change_token": None}
    result = _sync(replicator=replicator, previous=previous, exists_as_table=False)
    assert (result.action, result.reason) == ("copied", "missing in target")
    assert replicator.copies == ["orders", "orders"]


def test_refused_table_does_not_abort_the_others():
    from adbc_replicate_hardcharger.models import Plan

    replicator = _replicator(on_table_error="abort")
    plan = Plan(tables=[_task(name="orders"), _task(name="customers")], views=[])
    results = replicator.copy_tables(plan=plan, store=_Store(), run_id="r", table_state={},
                                     existing_tables={("OUT", "orders")}, existing_views=set(),
                                     main_source=None, main_target=None)
    assert [(r.task.target_table, r.action) for r in results] == [("orders", "failed"), ("customers", "copied")]
    assert results[0].error == UNMANAGED_MESSAGE


def test_sample_keeps_the_table_managed():
    from adbc_replicate_hardcharger.models import Plan

    replicator = _replicator(row_limit=10)
    store = _Store()
    plan = Plan(tables=[_task()], views=[])
    [result] = replicator.copy_tables(plan=plan, store=store, run_id="r", table_state={}, existing_tables=set(),
                                      existing_views=set(), main_source=None, main_target=None)
    assert result.action == "copied"
    [(call, saved)] = [c for c in store.calls if c[0] != "record_object"]
    assert call == "save_table"
    assert (saved["fingerprint"], saved["row_count"], saved["change_marker"], saved["change_token"]) == \
        (None, None, None, None)
    # the next run sees sync state, so it copies the sampled table whole instead of refusing it
    previous = {"column_signature": saved["column_signature"], "change_marker": None, "fingerprint": None,
                "row_count": None, "change_token": None}
    replicator = _replicator()
    result = _sync(replicator=replicator, previous=previous)
    assert (result.action, result.reason) == ("copied", "no fingerprint for this table")
