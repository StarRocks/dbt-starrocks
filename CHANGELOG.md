# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed
- `view` models honour `config(catalog=...)` and `config(database=...)`. They used to be
  created in `default_catalog` whatever the config said. An unchanged external view is
  recognised and skipped, and a table at the view's name in an external catalog is dropped
  in place, since renaming it is not supported everywhere. Such a view cannot read
  relations in `default_catalog` yet: StarRocks drops `default_catalog` from the stored view
  text, so those names resolve inside the external catalog (#127).
- `ref()` to a `table`, `incremental` or `view` model in an external catalog renders
  `catalog`.`database`.`name`. It used to drop the catalog and the `database` config, so it
  resolved only when the session was already in that catalog and the model had no
  `database` config. These models now carry their catalog and database from parse time, so
  `this`, the relation cache and `dbt docs generate` use them too. Only models whose
  `catalog` differs from the profile's are affected; seeds, snapshots, materialized views and
  other materializations ignore `catalog` and keep addressing the session's catalog. A
  project that overrides `generate_schema_name` has to apply the `database` config itself
  for `ref()` to see it.
  The databases these models target must already exist (create them with the location and
  properties the catalog needs): dbt does not create databases in a catalog other than the
  profile's, and a model targeting a missing one fails.

## [1.12.3] - 2026-11-30

### Added
- Model contract enforcement: with `contract.enforced: true`, table, incremental and view builds fail when the model's columns or data types differ from the YAML definition
- dbt's warnings for unsupported and unenforced constraints on contracted tables
- `primary_key` constraints (column- or model-level) on contracted models automatically derive a `PRIMARY KEY` table type and key columns
- `table_type` config is now case-insensitive (`'duplicate'`, `'primary'`, `'unique'` are all accepted)
- `on_table_exists='swap'` option for table materialization: the new table is built as `<name>__dbt_tmp`
  and exchanged with `ALTER TABLE ... SWAP WITH`, so a failing build leaves the existing table in place (#49)
- `append` and `merge` incremental strategies. `append` is the explicit name for a plain
  `INSERT INTO` into a DUPLICATE KEY table. `merge` upserts into a PRIMARY KEY table, built
  from `unique_key`, from `table_type='PRIMARY'` with `keys`, or from a contract
  `primary_key` constraint; an existing UNIQUE KEY table is accepted too. Neither is
  supported in a configuration where the name would be misleading: `append` fails on a
  PRIMARY or UNIQUE KEY table, where the insert would upsert, and `merge` fails on any other
  table type and in external catalogs. `merge` raises on `merge_update_columns`,
  `merge_exclude_columns` and `incremental_predicates`, which need a `MERGE` statement.
- `append` and `merge` check the existing table's key type on each incremental run, so a
  table built before its key config changed fails with a pointer to `--full-refresh`
  instead of silently appending or upserting.

### Changed
- `incremental_strategy='default'`, which is also used when `incremental_strategy` is not
  set, will be deprecated in a future release. It is still fully supported; each run now
  logs an info-level notice. Its effect depends on the table type (it upserts into PRIMARY
  KEY tables and appends to DUPLICATE KEY tables), so prefer `merge` or `append`, which
  run the same SQL.
- Version-gated configs now fail at compile time on StarRocks versions that don't support
  them, as intended: `dynamic_overwrite` before 3.4, a table or materialized view without
  `distributed_by` before 3.1, and `distributed_by` without `buckets` before 2.5.7.
  Previously these checks never fired (see below), so such models reached StarRocks and
  failed there with a database error.

### Fixed
- Relations in an external catalog with a dotted (nested Iceberg) namespace, such as
  `bronze.nz_stats.census`, render the namespace as one quoted name:
  `` `iceberg_catalog`.`bronze.nz_stats.census`.`my_table` ``. The namespace was split on `.`
  and everything after its second part was dropped, so `source()` and the table
  materialization's create and drop statements addressed the wrong database. Without a
  catalog, a dotted schema is still read as `catalog.database`, now split on the first `.`
  only (#142).
- `drop_schema` on a relation in an external catalog no longer fails with `TypeError`.
- StarRocks version detection with mysql-connector-python 9.3.0 and later, where
  `server_version` is a read-only property. `is_before_version` and `current_version` read
  the version from `select current_version()`, stored on the connection as
  `starrocks_version`, instead of `handle.server_version`, which held the MySQL protocol
  version (8.0.33), so every version check returned false. Setting `version` in
  `profiles.yml` no longer raises `AttributeError` when the connection opens.
- `is_before_version` and `current_version` open the connection before reading the version,
  so version checks also work on a thread whose connection hasn't run any SQL yet.
- `_parse_version` now parses multi-digit version parts correctly (e.g. `3.5.14`, `4.0.10`) instead of reading single characters
- `incremental` models in an external catalog build in the model's resolved schema, as `table`
  models do. With no `database` config they used the profile's schema, so a custom schema
  (`+schema` or `generate_schema_name`) was ignored while dbt reported the resolved one, and
  anything that refs the model looked in the wrong schema (#132).
- With `is_async: true`, a submitted task whose run briefly disappears from
  `information_schema.task_runs` (seen on 3.5 between `PENDING` and `RUNNING`) no longer
  counts as finished. The poller retries a missing run and fails the model if it stays
  missing. Before, dbt moved on while the task was still running, so a table model could
  end up empty.

## [1.12.2] - 2026-09-15

### Fixed
- Relations in external catalogs are now discoverable, so `incremental` and `table` models
  targeting an Iceberg/Hive catalog no longer fail on every run after the first with
  `Table '<name>' already exists`. `starrocks__list_relations_without_caching` and
  `starrocks__get_columns_in_relation` qualify `information_schema` with the catalog and
  report it back as the relation's `database`, and `get_relation` keeps that component
  instead of dropping it.
- `incremental` models in an external catalog look their target up by catalog rather than
  through `this`, which always addresses `default_catalog`.
- `--full-refresh` on an external-catalog `incremental` model drops and recreates the table
  instead of using `ALTER TABLE ... SWAP WITH`, which external catalogs do not support.

## [1.12.1] - 2026-08-07

### Added
- Python 3.14 support: raise the `python_requires` cap to `<3.15`, add 3.14 to the CI matrix, and require `dbt-core>=1.12` on Python 3.14 (older dbt-core pins `mashumaro<3.15`, which fails at import time on 3.14)

### Changed
- Bump pinned `dbt-core` in `dev_requirements.txt` to 1.12.0

## [1.12.0] - 2026-06-10

### Added
- Configurable poll backoff for async task polling (`poll_interval`, `poll_max_delay`, `poll_factor`) (#112)
- Task graceful shutdown (#98)
- `on_view_exists='replace'` option for view materialization (#95)
- View materialization skips recreating a view when its SQL is unchanged, keeping dependent materialized views active (#109)

### Changed
- Remove repication_num=1 by default (#100)

### Fixed
- `get_catalog` macro (#89)
- Multiple indexes issue (#97)
- View rename to `__dbt_backup` fails during `--full-refresh` when upstream view columns changed
- Implement StarRocks DBAPI type-code conversion for dbt query schema inference
- `dbt seed` fails on CSV columns with decimal values because the inherited `convert_number_type` returns the Postgres-flavoured `float8` type

## [1.11.0] - 2025-10-16

### Added
- CI Pipeline (#84)
- Apache License 2.0 (#85)
- Support for external materializations (#79)

### Changed
- Updated dbt support version (#82)

### Fixed
- Columns description (#83)

## [1.10.1] - 2025-09-11

### Fixed
- `add_begin_query` method issue in connections.py for StarRocks 3.5.0+ (#74)

## [1.10.0] - 2025-06-04

### Added
- `auth_plugin` parameter to dbt-starrocks (#69)
- Support for table as a possible table type option (#77)

### Changed
- Adjusted SQL hint position for incremental materialization (#67)

## [1.9.0] - 2025-03-20

### Added
- Support for `microbatch` incremental strategy on dbt-core 1.9.0 (#62)
- Submittable ETL task (#63)
- `incremental_strategy` configuration with support for dynamic overwrites (#59)

### Fixed
- Python 3.9.x compatibility problem (#66)

## [1.7.0] - 2024-10-14

### Added
- Support for Python 3.12
- Allow `unique_id` to take a list (#55)

### Fixed
- Parameter issues when executing the `dbt docs generate` command (#54)

## [1.6.3] - 2024-07-26

### Added
- Automatic bucketing when no buckets are specified (#50)

### Changed
- Updated to dbt-core 1.8.4 (#51)

### Fixed
- Other connection exceptions (#52)

## [1.6.2] - 2024-04-14

### Added
- Enable C extensions (#46)
- Support for complex types when adding columns (#43)

### Fixed
- JSONDecodeError import (#40)

## [1.6.1] - 2024-04-02

### Added
- Support for different ssl_mode options (#36)
- Basic unit tests

### Changed
- Upgraded to dbt-core 1.6.10
- Updated GitHub repository location

### Fixed
- Issue with parsing version number when version not defined in profiles.yml
- Cast from str to int issue
- MySQL connector errors (Unread result found)
- Server version detection issue
- CTE relation type handling
- Better defaults for testing
