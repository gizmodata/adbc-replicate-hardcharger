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
