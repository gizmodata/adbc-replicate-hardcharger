"""Type refusal happens before a staging table is created."""
import pyarrow as pa
import pytest

from adbc_replicate_hardcharger.targets.snowflake import staged_table


@pytest.mark.parametrize("dtype", [
    pa.decimal256(precision=39, scale=0),
    pa.decimal128(precision=38, scale=38),
    pa.month_day_nano_interval(),
    pa.list_(pa.int32()),
    pa.struct([("value", pa.string())]),
    pa.map_(pa.string(), pa.int32()),
])
def test_unrepresentable_column_fails_before_ddl(dtype):
    reader = pa.RecordBatchReader.from_batches(schema=pa.schema([("bad", dtype)]), batches=[])
    with pytest.raises(ValueError, match="Cannot stage column 'bad'"):
        with staged_table(conn=None, reader=reader):
            pytest.fail("the target accepted an unsupported type")


def test_case_collision_fails_before_ddl():
    schema = pa.schema([("Id", pa.int64()), ("ID", pa.int64())])
    reader = pa.RecordBatchReader.from_batches(schema=schema, batches=[])
    with pytest.raises(ValueError, match="unique ignoring case"):
        with staged_table(conn=None, reader=reader):
            pytest.fail("the target accepted ambiguous columns")
