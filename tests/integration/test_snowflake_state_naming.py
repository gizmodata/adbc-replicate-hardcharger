"""state.replication_id with a Snowflake destination's state tables, run by the real engine against a live
Hardcharger server: the target below is the Hardcharger target with SnowflakeTarget's own state_store (the real
method) and its refusal of tables it doesn't keep in sync. Only the SQL dialect differs from Snowflake;
tests/integration/test_snowflake_target.py runs the rename story on Snowflake itself (CI).

The 2026-12-18 incident: a GizmoData Cloud job was renamed, its state tables were named after its name, so the
next run found none and refused its own table."""

import pytest
import test_duckdb_source
from conftest import execute
from test_duckdb_source import make_config, run, target_query

from adbc_replicate_hardcharger import engine as engine_module
from adbc_replicate_hardcharger.targets.hardcharger import HardchargerTarget
from adbc_replicate_hardcharger.targets.snowflake import SnowflakeTarget, legacy_namespace

pytestmark = pytest.mark.integration

STATE = "_adbc_replicate_hardcharger"
SHARED = {kind: f"{STATE}.ADBC_REPLICATE_{kind}" for kind in ("table_state", "view_state", "run_log", "run_objects")}
paths = test_duckdb_source.paths            # the fixture: a DuckDB source file and a target catalog of the test's own


class SnowflakeStateTables(HardchargerTarget):
    replace_existing_tables = False         # as on Snowflake: never replace a table this replication doesn't own

    def state_store(self, conn, db_schema, replication=None, replication_id=None):
        store = SnowflakeTarget.state_store(self, conn=conn, db_schema=db_schema, replication=replication,
                                            replication_id=replication_id)
        store.timestamp_type = "TIMESTAMPTZ"            # the dialect: Snowflake's TIMESTAMP_TZ
        return store

    def state_tables(self, conn, catalog, db_schema):
        rows = self.query(conn=conn, sql="SELECT table_name FROM duckdb_tables() WHERE database_name = ? "
                                         "AND schema_name = ?", parameters=[catalog or self.catalog, db_schema])
        conn.commit()
        return {str(r[0]).upper() for r in rows}


@pytest.fixture(autouse=True)
def snowflake_state_tables(monkeypatch):
    monkeypatch.setattr(engine_module, "make_target", lambda config: SnowflakeStateTables(config=config))


def config(paths, name, replication_id=None, tables=("dept",)):
    state = {"replication_id": replication_id} if replication_id else {}
    return make_config(paths=paths, name=name, state=state, columns=[],
                       objects=[{"db_schemas": ["hr"], "tables": list(tables), "views": []}])


def by_name(name, kind):
    return f"{STATE}.ADBC_REPLICATE_{legacy_namespace(replication=name)}_{kind}"


def test_without_an_id_a_rename_loses_the_state_as_before(paths):
    first, out = run(config=config(paths=paths, name="job/step"))
    assert first.stats["tables_copied"] == 1, out
    renamed, out = run(config=config(paths=paths, name="renamed job/step"))
    assert renamed.stats["tables_failed"] == 1 and "it has no sync state" in out, out   # the incident


def test_first_run_with_an_id_takes_over_its_named_state_and_a_rename_keeps_it(paths):
    before, _ = run(config=config(paths=paths, name="job/step"))                 # an older version, no id
    assert before.stats["tables_copied"] == 1

    adopted, out = run(config=config(paths=paths, name="job/step", replication_id="job-1:step"))
    assert adopted.exit_code == 0 and adopted.stats["tables_skipped"] == 1, out
    assert "Took over 1 sync-state row(s)" in out, out
    owned = target_query(paths=paths, sql=f"SELECT replication_id, db_schema_name, table_name "
                                          f"FROM {SHARED['table_state']}")
    assert owned == [("job-1:step", "hr", "dept")]

    renamed, out = run(config=config(paths=paths, name="renamed job/step", replication_id="job-1:step"))
    assert renamed.exit_code == 0 and renamed.stats["tables_skipped"] == 1, out
    assert "Took over" not in out
    log = target_query(paths=paths, sql=f"SELECT replication, status FROM {SHARED['run_log']}")
    assert ("job/step", "completed") in log and ("renamed job/step", "completed") in log
    assert [row[1] for row in log].count("adopted") == 1


def test_an_older_runner_keeps_working_beside_it(paths):
    """The named tables are never altered: a run without an id (an older version) still works after one with."""
    run(config=config(paths=paths, name="job/step"))
    run(config=config(paths=paths, name="job/step", replication_id="job-1:step"))
    for kind in ("table_state", "view_state", "run_log", "run_objects"):
        columns = [r[0] for r in target_query(paths=paths, sql=f"DESCRIBE {by_name('job/step', kind)}")]
        assert "replication_id" not in columns, kind
    older, out = run(config=config(paths=paths, name="job/step"))
    assert older.exit_code == 0 and older.stats["tables_skipped"] == 1, out


def test_takeover_copies_only_the_selected_objects(paths):
    # the name's tables also hold a table this replication doesn't select (e.g. another job of that name)
    run(config=config(paths=paths, name="job/step", tables=("dept", "employees")))
    _, out = run(config=config(paths=paths, name="job/step", replication_id="job-1:step"))
    assert "Took over 1 sync-state row(s)" in out, out
    assert target_query(paths=paths, sql=f"SELECT table_name FROM {SHARED['table_state']}") == [("dept",)]
    # a table selected later is taken over then
    _, out = run(config=config(paths=paths, name="job/step", replication_id="job-1:step",
                               tables=("dept", "employees")))
    assert "Took over 1 sync-state row(s)" in out, out


def test_renamed_before_the_upgrade_takes_over_after_renaming_back(paths):
    """The remedy for a job renamed on an older version: a run under the new name finds nothing to take over
    (and records nothing), a run under the old name takes the state over, and the new name keeps it."""
    run(config=config(paths=paths, name="old/step"))
    nothing, out = run(config=config(paths=paths, name="new/step", replication_id="job-1:step"))
    assert nothing.stats["tables_failed"] == 1 and "Took over" not in out, out
    back, out = run(config=config(paths=paths, name="old/step", replication_id="job-1:step"))
    assert back.exit_code == 0 and "Took over 1 sync-state row(s)" in out, out
    again, out = run(config=config(paths=paths, name="new/step", replication_id="job-1:step"))
    assert again.exit_code == 0 and again.stats["tables_skipped"] == 1, out


def test_a_new_replication_reusing_an_old_name_cannot_take_over_anothers_table(paths):
    run(config=config(paths=paths, name="J/step"))                                      # job-1, older version
    run(config=config(paths=paths, name="J/step", replication_id="job-1:step"))         # upgraded: takes it over
    run(config=config(paths=paths, name="J2/step", replication_id="job-1:step"))        # renamed J -> J2
    newcomer, out = run(config=config(paths=paths, name="J/step", replication_id="job-2:step"))
    assert newcomer.stats["tables_failed"] == 1 and "Took over" not in out, out
    owner, out = run(config=config(paths=paths, name="J2/step", replication_id="job-1:step"))
    assert owner.exit_code == 0 and owner.stats["tables_skipped"] == 1, out


def test_a_skip_never_removes_another_replications_row(paths):
    run(config=config(paths=paths, name="a", replication_id="job-1:a"))
    execute(conn=paths["target"], statements=[
        f"INSERT INTO {SHARED['table_state']} SELECT 'job-2:b', * EXCLUDE (replication_id) "
        f"FROM {SHARED['table_state']} WHERE replication_id = 'job-1:a'"])
    skipped, out = run(config=config(paths=paths, name="a", replication_id="job-1:a"))
    assert skipped.stats["tables_skipped"] == 1, out
    owners = target_query(paths=paths, sql=f"SELECT replication_id FROM {SHARED['table_state']} ORDER BY 1")
    assert owners == [("job-1:a",), ("job-2:b",)]


def test_replications_sharing_the_tables_leave_each_other_alone(paths):
    run(config=config(paths=paths, name="a", replication_id="job-1:a"))
    # another replication sees none of a's state: a's table is refused as not its own
    other, out = run(config=config(paths=paths, name="b", replication_id="job-2:b"))
    assert other.stats["tables_failed"] == 1 and "it has no sync state" in out, out
    # a's next start marks a's own unfinished run abandoned, never b's live one
    execute(conn=paths["target"], statements=[
        f"INSERT INTO {SHARED['run_log']} (replication_id, run_id, started_at, status) "
        "VALUES ('job-2:b', 'b-live', now(), 'running'), ('job-1:a', 'a-killed', now(), 'running')"])
    run(config=config(paths=paths, name="a", replication_id="job-1:a"))
    statuses = dict(target_query(paths=paths, sql=f"SELECT run_id, status FROM {SHARED['run_log']} "
                                                  "WHERE run_id IN ('b-live', 'a-killed')"))
    assert statuses == {"b-live": "running", "a-killed": "abandoned"}


def test_blank_replication_id_is_refused(paths):
    from adbc_replicate_hardcharger.config import ConfigError

    with pytest.raises(ConfigError, match=r"state\.replication_id: give a non-empty id"):
        config(paths=paths, name="job/step", replication_id="  ")


def test_a_same_named_table_without_the_column_is_refused_clearly(paths):
    execute(conn=paths["target"], statements=[f"CREATE SCHEMA IF NOT EXISTS {STATE}",
                                              f"CREATE TABLE {SHARED['run_log']} (run_id VARCHAR, status VARCHAR)"])
    from adbc_replicate_hardcharger.state import StateTableError

    with pytest.raises(StateTableError, match=r"ADBC_REPLICATE_run_log exists in the state db_schema but isn't one "
                                              r"of this tool's shared state tables \(it has no replication_id"):
        run(config=config(paths=paths, name="job/step", replication_id="job-1:step"))
