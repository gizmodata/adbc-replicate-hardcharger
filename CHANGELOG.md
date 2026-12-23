# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- A run no longer fails when the Hardcharger server ends idle sessions (`session_idle_timeout`) while a table copies.
  The main connection, which records each table and creates the views, had autocommit off, which the server counts as
  an open transaction even right after a commit: once a copy outlasted the timeout with no other table finishing, the
  run failed when it came to record the table, although its data was committed. The target connections now have a
  transaction open only while there is work in it, so a session lost in between is replaced without losing anything.
  One lost inside a transaction is still an error, and nothing of that transaction is committed.
- A load that waits for its source for longer than that timeout (a query slow to return its first rows, a merge
  between its two reads) keeps its session: once a load has run for 15 seconds, a second connection to the same
  session reads its state every 15 seconds until the load ends.
  The same goes for a view that is copied as a table (`views.on_failure: materialize`), and for a Hardcharger source
  read with `consistency: serializable`, whose one transaction has to stay open while the run is busy on the target. If
  that second connection can't be made, the run says so once, as a warning.
- With `parallelism` above 1, a table whose fingerprint, row count or watermark took the source longer than that timeout
  failed: the worker's target session had ended before its first statement.
- A load that failed on a network error is retried also when the rollback before the retry didn't reach the server.

## [2.7.0] - 2026-12-18

### Added

- `state.replication_id`: a stable id for a replication. On a Snowflake destination its state and run log then go
  to four shared tables, `ADBC_REPLICATE_TABLE_STATE`, `_VIEW_STATE`, `_RUN_LOG` and `_RUN_OBJECTS`, in rows
  carrying the id, instead of tables named after a hash of `name`. A run reads and forgets only its own rows and
  marks only its own unfinished runs as abandoned. Its first run with an id copies its rows for the objects it
  selects from the tables named after its current name, for each object no id holds state for yet (recorded as an
  `adopted` run-log row); those tables
  are never altered, so older versions of the tool keep working beside it. On a Hardcharger destination the id
  changes nothing. Unset, state works exactly as before.

### Fixed

- Renaming a replication that writes to Snowflake no longer loses its sync state, once it has a
  `state.replication_id`. Without one, the state tables are named after a hash of `name`, so a GizmoData Cloud job
  renamed on 2026-12-18 started from empty state and its own table was refused as "already exists ... (it has no
  sync state)". A replication renamed before it had an id takes over the state of whatever name it runs under:
  rename it back for one run (then rename it again), or set `target.replace_existing_tables: true` for one run.

## [2.6.0] - 2026-12-18

### Added

- `objects[].rename_tables`: gives a selected table or view another name in the target (`{SOURCE_NAME: target_name}`,
  a key may be `DB_SCHEMA.NAME`), used as written. Views that read it are re-pointed; an entry that matches no
  selected object fails the run.
- Snowflake destinations copy views: each view an object rule selects is copied as a table (its rows), skipped by
  fingerprint while unchanged. Each rule must still list its `views` (`[]` for none).

### Changed

- The JSON Schema no longer caps a Snowflake destination's `views` and `materialize_views` at zero items; it still
  requires `views` on each object rule.

## [2.5.1] - 2026-12-10

### Added

- `adbc-replicate-hardcharger browse --config <path> --format json`: signs in to the source and to the target,
  each on its own and at the same time (`--timeout`, default 60 s each), and prints one JSON document with each
  side's current catalog and db_schema and its catalogs with their db_schemas, so a UI can offer them instead
  of having users type names. A side that fails (or doesn't answer in time) is `"ok": false` with its error,
  credentials removed, and the other side is still listed; the command exits 0 whenever it printed the
  document, 2 for a config that doesn't load. System catalogs (`system`, `temp`, `_hardcharger*`, internal
  `_*`), `information_schema`, `pg_catalog` and the replication's state schema are left out; at most 500
  catalogs and 5,000 db_schemas (`"truncated": true` when cut).
- Snowflake destinations take `target.catalog`: the Snowflake database to write into (default: the
  connection's current database, as before). Every table, staging table and the sync-state tables are named
  with it and their own schema.
- A Hardcharger source accepts `objects[].catalog` (it reads other attached catalogs as `catalog.schema.table`).

### Changed

- A Snowflake destination no longer needs a current schema: only a database (`target.catalog` or the
  connection's). Without one it fails with "The Snowflake destination has no database: choose one in the
  step's Database field or set the Connection's Database." Destination schemas are chosen as before: a rule's
  `target_db_schema`, else the `adbc.snowflake.sql.schema` option, else the source db_schema's name. A session
  without a current schema is pointed at the sync-state schema (`USE SCHEMA`) before a bulk load, because the
  Snowflake driver puts its upload stage in the current schema.
- Objects read from a named catalog (`objects[].catalog`) are reported as `catalog.db_schema.name` in plans,
  events, the run log and failures, so two catalogs' objects of the same name are told apart.

### Fixed

- Two catalogs holding views or tables of the same db_schema and name no longer mix: each view is translated
  with its own catalog's definition and names, and a table's sync state is used only when it was recorded for
  the same source catalog, db_schema and table (otherwise the table is copied whole, "the source changed"),
  so another object's change marker, fingerprint or incremental position is never taken for its own.

## [2.5.0] - 2026-12-10

### Added

- Copy tables to Snowflake with a full refresh, keyed incremental merge or append. The runner stages Arrow data before replacing a table and records sync state in Snowflake.
- A Snowflake destination table that exists but has no sync state from the replication (one it didn't create) is refused instead of replaced: that table fails with `ExistingTableError` naming it, and the other tables are still copied. Set `target.replace_existing_tables: true` to allow replacing it.

## [2.4.0] - 2026-11-20

### Changed

- **Driver option names follow the [ADBC driver style guide](https://adbc-drivers.org/building-drivers/style-guide.html)**:
  requires `adbc-driver-hardcharger` 2.7.0 (was 2.4.0), whose options are `hardcharger.*` (the `adbc.` prefix
  is the ADBC specification's own). The target sends its defaults as `hardcharger.ingest.parts` and
  `hardcharger.setting.query_timeout` (were `adbc.hardcharger.*`), and the README and the config schema's
  `target.options` description name the new keys (`hardcharger.retry.resume_timeout_seconds` for
  `adbc.hardcharger.resume_timeout`). **Configs keep working**: the old names in `options`
  (`adbc.hardcharger.*`, `adbc.chargewire.*`) still set their options, and the driver prints
  `[hardcharger] option "<old>" is deprecated; use "<new>"` to stderr once per run; rename them to silence
  it (the driver's 2.7.0 CHANGELOG has the full table).
- An option in `target.options` replaces the target's default for it under any of its names: a default is no
  longer sent beside the same option under another name. Given one option twice, the driver keeps the
  style-guide name, so `adbc.hardcharger.ingest.parts` in a config would otherwise have lost to the
  default sent as `hardcharger.ingest.parts`.
- The Oracle extra requires `adbc-driver-oracle` 1.1.0 (was 1.0.1), whose options follow the same guide:
  the README's examples use `oracle.nne` (was `adbc.oracle.nne`) and `oracle.*` for the driver's options.
  The old `adbc.oracle.*` names in a source's `options` still work, with a deprecation line on stderr.

### Fixed

- A `target.options` query timeout written with the setting's server-side name
  (`hardcharger.setting.hardcharger.query_timeout`) now replaces the default timeout instead of losing to it.
- **Oracle `TRUNC(date, 'DAY')` (and `'D'`, `'DY'`) in a view is refused** instead of translated as a
  truncation to the day: in Oracle it truncates to the first day of the week, which depends on the source
  session's NLS_TERRITORY. With sqlglot 30.23 to 30.31 the unit `'DAY'` passed through as DuckDB's `day`;
  sqlglot 30.32 reads it as a week starting on Sunday, which the translator now refuses too. `'IW'` (the
  ISO week, starting on Monday) is still translated to DuckDB's `week`. Requires `sqlglot` 30.33.0 (was
  30.23.0), where Oracle's week units arrive as week starts.

## [2.3.1] - 2026-11-05

### Fixed

- **The target's catalog is kept when the driver replaces a lost session.** The target set its catalog
  with SQL `USE`, which a session the driver opens to replace a lost one (an idle eviction, an expired
  token, a server restart) doesn't have: after the statement that found the session gone failed, every
  later `"db_schema"."table"` name resolved against the server's default catalog, on the main connection
  and on parallel workers. The catalog is now the connection's current catalog, set through the driver
  (a Chargewire session option), which the driver sets again in every replacement session.
- A `target.catalog` the server doesn't have now fails with an error that names it (it doesn't exist on
  the server: attach it, or leave `target.catalog` out), checked before the catalog is set.
- Requires `adbc-driver-hardcharger` 2.4.0 (was 2.3.0), so the container image and the Helm chart's
  default image carry its fixes for lost sessions: no statement runs again on its own after a
  transaction was lost when Hardcharger servers through 2.7.0 answer `BEGIN` before their session
  document shows it, and none runs again without the lost session's `USE` and `SET`. It also defaults
  `hardcharger://` URIs to GizmoData Cloud hosts without a port to 443.

## [2.3.0] - 2026-11-05

### Fixed

- `target.statement_timeout_seconds` now holds for a whole run. When the server lost a target session (an
  idle eviction, an expired token) and the driver replaced it, the new session had no
  `hardcharger.query_timeout`, so the rest of the run's statements on that connection ran without a limit.
  adbc-driver-hardcharger 2.3.0 sets the connection's settings up in every replacement session
  (`test_statement_timeout_survives_a_replaced_session`).

### Changed

- Requires `adbc-driver-hardcharger` 2.3.0 (was 2.1.0). Besides the fix above, it brings 2.2.0's: a statement
  that finds its transaction lost with a replaced session fails instead of running again in autocommit in the
  new session. It also waits for a GizmoData Cloud cluster that stopped itself and is starting again because
  the run connected (`server_resuming`), for up to 600 s by default; set `adbc.hardcharger.resume_timeout`
  (seconds, `0` fails at once) in the target's (or a Hardcharger source's) `options` to change it
  (`test_target_passes_resume_timeout_to_the_driver`). CI builds that release
  (hardcharger-adbc `d9ca42e`, was 2.1.0's `460fcc1`).

## [2.2.0] - 2026-11-04

### Added

- `refresh.merge_max_fraction` (default 0.25): an incremental table's change set is counted in the source
  before it is staged, and above this share of the table's rows the table is copied whole instead of
  merged. A customer (2026-11-03): a dbt `--full-refresh` restamped every row of three models, the watermark
  filter selected 100% of them, and the resulting `MERGE ... UPDATE` of 6.25M rows ran for hours on a
  2-vCPU server where a whole copy takes minutes.
- `target.statement_timeout_seconds` (default 3600): every target session sets `hardcharger.query_timeout`,
  so a SQL statement of the loader's cannot run longer than this on the server. The same incident's
  pods were killed at the Job's deadline while their merges kept running on the server for up to 9 hours,
  holding uncommitted staging tables that made every later run fail with "Catalog write-write conflict".
  Uploads are not statements and are unaffected; 0 turns the limit off.

## [2.1.1] - 2026-11-02

### Fixed

- A run checks that an unchanged view still binds with `DESCRIBE SELECT * FROM <view>` instead of
  `SELECT * FROM <view> LIMIT 0`. The `LIMIT 0` query was planned in full, and DuckDB 2.0's optimizer took
  up to ~30 s on views with correlated subqueries: an hourly run of 291 Oracle views spent over 40 minutes
  in these checks (TCM, 2026-11-02). For a non-administrator, Hardcharger's plan check also refused such
  plans ("CUSTOM_OP" for dependent join), so every one of those views counted as broken and was recreated
  on every run. DESCRIBE only binds, so a missing table or column still fails it.

## [2.1.0] - 2026-10-29

### Changed

- adbc-replicate-hardcharger now uses the Chargewire protocol and drivers, the new name of the protocol
  `adbc-driver-hardcharger` speaks; the driver options a config can pass are `adbc.hardcharger.*` and
  `adbc.chargewire.*`. Existing configs keep working, and so do Hardcharger servers released before the rename.
- Requires `adbc-driver-hardcharger` 2.1.0, the first driver that reads the `adbc.chargewire.*` options. CI
  builds that release (hardcharger-adbc `460fcc1`, was 2.0.0's `5c5d999`).

## [2.0.1] - 2026-10-22

### Documentation

- Fix the README banner on PyPI with absolute image URLs, and make repository file links absolute.
- Retain the total PyPI downloads badge in both the README and package description.

## [2.0.0] - 2026-10-21

### Changed
- Require the released Hardcharger ADBC 2.0.0 driver and test the final driver implementation.

The first release. Its version follows the Hardcharger server's (2.0.0); 0.1.0 below was built but
never published.

### Changed

- The container ships the installed dependencies' license texts in
  `/opt/adbc-replicate-hardcharger/THIRD_PARTY_NOTICES.txt`, with its own LICENSE and NOTICE.
- The repository's public files: NOTICE (naming adbc-replicate as the origin), CONTRIBUTING.md
  with the Developer Certificate of Origin sign-off, SECURITY.md and CODE_OF_CONDUCT.md.

- CI builds the driver from hardcharger-adbc `13f4eb4` (Chargewire protocol 1.0.0, on chargewire-adbc
  `a81c326`; was `9a087be`), tested against `hardcharger-server` 2.0.0-rc.1. The 1.0.0 driver commits
  a partitioned ingest with its `part_count`, which the server now requires: with the old driver every
  partitioned load into the `:main` server failed at commit ("'part_count' must be the number of
  parts"), the Snowflake CI job among them.
- Tests: Hardcharger 2.0.0 guards paths where the engine opens them and refuses no string literal,
  so the Oracle view-function tests expect no refusal (and compare every case with Oracle); the
  ingest-parts test accepts fewer parts than asked for, since the driver hands 16,384-row slices to
  whichever part is ready.

### Documentation

- The README banner is the new Hardcharger™ logo, the bull mascot lockup in a light and a dark
  version that follows the reader's color scheme, in place of the GizmoData banner card.

## [0.1.0] - 2026-10-19

The first release of adbc-replicate-hardcharger: config-driven ADBC-to-ADBC replication into
Hardcharger™. It is derived from [adbc-replicate](https://github.com/gizmodata/adbc-replicate) 0.6.0 and
carries its history (view translation from Oracle, PostgreSQL, Snowflake and DuckDB, column masking,
change detection, incremental and watermark loads, notifications, the Helm chart); see adbc-replicate's
CHANGELOG for what came before.

### Added

- Hardcharger as the target, and the only target type (`target.type: hardcharger`, the default), through
  adbc-driver-hardcharger, a regular dependency. `hardcharger://` URIs are HTTPS on port 31337 unless
  `?tls=false`; `tls_root_certs` trusts a private CA. Loads are sent as `ingest_parts` (default 8) parts at
  once and stay in the target transaction, so readers see the old copy until commit and a failed load
  rolls back whole. A `server_draining` refusal is retried.
- Hardcharger as a source: `consistency` none or serializable (not snapshot), split results, views and
  fingerprints as for DuckDB, and a hint for `HUGEINT` values of 39 digits or more, which Hardcharger
  refuses to send as `DECIMAL(38,0)`.
- Sources: Oracle, PostgreSQL, Snowflake, DuckDB and Hardcharger, as in adbc-replicate.
- Tests against a real Hardcharger server (`ghcr.io/gizmodata/hardcharger:main`), which fail, never skip,
  when it's missing: every Arrow type and every DuckDB type compared value by value with DuckDB's own
  ingest, partitioned ingest and its transaction, MERGE, and every README config example run for real.

### Changed (from adbc-replicate)

- The package, import package, command, image and chart are `adbc-replicate-hardcharger`
  (`adbc_replicate_hardcharger`); environment variables start `ADBC_REPLICATE_HARDCHARGER_`
  (`..._CONFIG`, tests `..._TEST_*`); the sync state lives in `_adbc_replicate_hardcharger`.
- Hardcharger is the only target: the other target types, their extra and their options (`target.max_msg_size`) are gone.

### Fixed

- DuckDB source: tables in a DuckDB file's `main` schema were never listed (DuckDB flags `main` as
  internal), so `db_schemas: [main]` copied nothing, with only a warning.
