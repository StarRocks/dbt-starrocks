from decimal import Decimal

import pytest
from dbt.adapters.starrocks.impl import StarRocksAdapter
from dbt.tests.adapter.basic.test_base import BaseSimpleMaterializations
from dbt.tests.util import (
    check_relation_types,
    relation_from_name,
    run_dbt,
)

seed_base_csv = """
id,name,some_date
1,Alice,2023-01-01
2,Bob,2023-01-02
3,Charlie,2023-01-03
4,David,2023-01-04
5,Eve,2023-01-05
6,Frank,2023-01-06
7,Grace,2023-01-07
8,Henry,2023-01-08
9,Iris,2023-01-09
10,Jack,2023-01-10
""".lstrip()

external_catalog_table_sql = """
{{
    config(
        materialized = 'table',
        catalog = 'iceberg_catalog',
        database = 'dbt_test_db',
        partition_by = ['some_date'],
    )
}}
select * from {{ ref('base') }}
""".lstrip()

class TestExternalCatalogTable:
    """Test basic table materialization in external catalog"""

    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "base.csv": seed_base_csv,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "external_table.sql": external_catalog_table_sql,
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup_external_catalog(self, project):
        """Create external database with location"""
        project.run_sql("""
            CREATE DATABASE IF NOT EXISTS iceberg_catalog.dbt_test_db
            PROPERTIES ("location" = "s3://warehouse/dbt_test_db")
        """)
        yield

        project.run_sql("DROP TABLE IF EXISTS iceberg_catalog.dbt_test_db.external_table")
        project.run_sql("DROP DATABASE IF EXISTS iceberg_catalog.dbt_test_db FORCE")

    def test_external_catalog_table(self, project):
        results = run_dbt(["seed"])
        assert len(results) == 1

        results = run_dbt()
        assert len(results) == 1

        relation = relation_from_name(project.adapter, "external_table")
        result = project.run_sql(
            f"select count(*) as num_rows from iceberg_catalog.dbt_test_db.{relation.identifier}",
            fetch="one"
        )
        assert result[0] == 10

        # Verify it's actually a table
        expected = {
            "base": "table",
            "external_table": "table",
        }
        check_relation_types(project.adapter, expected)


seed_partition_1_csv = """
id,partition_key
1,1
2,1
3,1
4,1
5,1
""".lstrip()

seed_partition_1_replaced_plus_2_csv = """
id,partition_key
6,1
7,1
8,1
9,1
10,1
11,2
12,2
13,2
14,2
15,2
""".lstrip()

external_catalog_incremental_sql = """
{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'dynamic_overwrite',
        catalog = 'iceberg_catalog',
        database = 'dbt_test_db',
        partition_by = ['partition_key'],
    )
}}
select id, partition_key from {{ ref(var('seed_name')) }}
""".lstrip()


class TestExternalCatalogIncremental:
    """Test incremental materialization in an external catalog.

    A second run has to find the table it created on the first one. Relations in
    an external catalog were invisible to the relation cache, so every run after
    the first re-emitted CREATE TABLE and failed with "table already exists".
    """

    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "partition_1.csv": seed_partition_1_csv,
            "partition_1_replaced_plus_2.csv": seed_partition_1_replaced_plus_2_csv,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "incremental_external.sql": external_catalog_incremental_sql,
        }

    @pytest.fixture(scope="class")
    def project_config_update(self):
        # A default so the model parses before the first --vars override.
        return {"vars": {"seed_name": "partition_1"}}

    @pytest.fixture(scope="class", autouse=True)
    def setup_external_catalog(self, project):
        project.run_sql("""
            CREATE DATABASE IF NOT EXISTS iceberg_catalog.dbt_test_db
            PROPERTIES ("location" = "s3://warehouse/dbt_test_db")
        """)
        yield

        project.run_sql("DROP TABLE IF EXISTS iceberg_catalog.dbt_test_db.incremental_external")
        project.run_sql("DROP DATABASE IF EXISTS iceberg_catalog.dbt_test_db FORCE")

    @staticmethod
    def _ids_by_partition(project):
        rows = project.run_sql(
            "select partition_key, id"
            " from iceberg_catalog.dbt_test_db.incremental_external"
            " order by partition_key, id",
            fetch="all",
        )
        ids_by_partition = {}
        for partition_key, id_ in rows:
            ids_by_partition.setdefault(partition_key, []).append(id_)
        return ids_by_partition

    def test_incremental_dynamic_overwrite(self, project):
        assert len(run_dbt(["seed"])) == 2

        # First run creates the Iceberg table.
        assert len(run_dbt(["run", "--vars", "seed_name: partition_1"])) == 1
        assert self._ids_by_partition(project) == {1: [1, 2, 3, 4, 5]}

        # Second run must reach the insert instead of re-creating the table.
        assert len(run_dbt(["run", "--vars", "seed_name: partition_1_replaced_plus_2"])) == 1

        # Partition 1 is replaced in place rather than appended to, and the
        # partition the query newly produced is created.
        assert self._ids_by_partition(project) == {
            1: [6, 7, 8, 9, 10],
            2: [11, 12, 13, 14, 15],
        }

        # Dynamic overwrite leaves a partition the query no longer produces alone.
        assert len(run_dbt(["run", "--vars", "seed_name: partition_1"])) == 1
        assert self._ids_by_partition(project) == {
            1: [1, 2, 3, 4, 5],
            2: [11, 12, 13, 14, 15],
        }

        # External catalogs have no ALTER TABLE ... SWAP WITH, so --full-refresh
        # drops and recreates: only what the query produces survives.
        assert len(run_dbt(["run", "--full-refresh", "--vars", "seed_name: partition_1"])) == 1
        assert self._ids_by_partition(project) == {1: [1, 2, 3, 4, 5]}


external_catalog_incremental_custom_schema_sql = """
{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'insert_overwrite',
        catalog = 'iceberg_catalog',
        schema = 'custom',
    )
}}
select 1 as id
""".lstrip()


class TestExternalCatalogIncrementalCustomSchema:
    """An incremental model in an external catalog builds in its resolved schema.

    With no `database` config, the model has to land in the schema dbt resolved for
    it (`<target schema>_custom` here), as a table model does. It used to land in
    the profile's schema while dbt reported the resolved one.
    """

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "incremental_custom_schema.sql": external_catalog_incremental_custom_schema_sql,
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup_external_catalog(self, project):
        # Both schemas exist, so building in the wrong one succeeds rather than
        # failing on a missing database.
        schemas = [project.test_schema, f"{project.test_schema}_custom"]
        for schema in schemas:
            project.run_sql(f"""
                CREATE DATABASE IF NOT EXISTS iceberg_catalog.{schema}
                PROPERTIES ("location" = "s3://warehouse/{schema}")
            """)
        yield

        for schema in schemas:
            project.run_sql(
                f"DROP TABLE IF EXISTS iceberg_catalog.{schema}.incremental_custom_schema"
            )
            project.run_sql(f"DROP DATABASE IF EXISTS iceberg_catalog.{schema} FORCE")

    @staticmethod
    def _tables(project, schema):
        rows = project.run_sql(f"SHOW TABLES FROM iceberg_catalog.{schema}", fetch="all")
        return [row[0] for row in rows]

    def test_incremental_builds_in_resolved_schema(self, project):
        # The second run takes the incremental path against the table the first created.
        for _ in range(2):
            assert len(run_dbt(["run"])) == 1

        assert self._tables(project, f"{project.test_schema}_custom") == [
            "incremental_custom_schema"
        ]
        assert self._tables(project, project.test_schema) == []


class TestIcebergIncrementalSchemaChange:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "iceberg_schema_change.sql": """
                {{
                    config(
                        materialized='incremental',
                        incremental_strategy='dynamic_overwrite',
                        catalog='iceberg_catalog',
                        database=target.schema,
                        partition_by=['id'],
                        on_schema_change=var('schema_change', 'append_new_columns'),
                    )
                }}
                select
                {# Keep a higher field ID when dropping columns. The CI REST
                   server rejects a single DROP that would lower the last ID. #}
                {% if var('keep_old', false) %}
                    cast(2 as int) as old_a, cast(3 as int) as old_b,
                {% endif %}
                    cast(1 as int) as id
                {% if var('add_columns', false) %}
                    , cast('hello' as varchar) as MixedCase
                    , cast('world' as varchar) as another_string
                    , cast(12.345 as decimal(12,3)) as amount
                {% endif %}
            """,
        }

    @pytest.fixture
    def relation(self, project):
        schema = project.test_schema
        relation = f"iceberg_catalog.{schema}.iceberg_schema_change"
        project.run_sql(f"CREATE DATABASE IF NOT EXISTS iceberg_catalog.{schema}")
        yield relation
        project.run_sql(f"DROP TABLE IF EXISTS {relation}__dbt_tmp")
        project.run_sql(f"DROP TABLE IF EXISTS {relation}")
        project.run_sql(f"DROP DATABASE IF EXISTS iceberg_catalog.{schema} FORCE")

    @staticmethod
    def run_model(strategy, keep_old, add_columns=False, expect_pass=True):
        alter_statements = []

        def track_alter(event):
            if event.info.name == "SQLQuery":
                sql = " ".join(event.data.sql.rsplit("*/", 1)[-1].lower().split())
                if sql.startswith("alter table ") and "`iceberg_schema_change`" in sql:
                    alter_statements.append(sql.split("`iceberg_schema_change` ", 1)[1])

        variables = (
            f"{{schema_change: {strategy}, keep_old: {str(keep_old).lower()}, "
            f"add_columns: {str(add_columns).lower()}}}"
        )
        results = run_dbt(
            ["run", "--vars", variables], expect_pass=expect_pass, callbacks=[track_alter]
        )
        assert len(results) == 1
        return alter_statements

    @staticmethod
    def assert_rows(project, relation, columns, rows):
        actual = project.run_sql(f"DESC {relation}", fetch="all")
        assert [row[0].lower() for row in actual] == columns
        assert project.run_sql(f"SELECT * FROM {relation}", fetch="all") == rows

    @pytest.mark.parametrize(
        ("strategy", "add", "drop"),
        [
            ("append_new_columns", True, False),
            ("sync_all_columns", True, False),
            ("sync_all_columns", True, True),
            ("sync_all_columns", False, True),
        ],
    )
    def test_schema_change(self, project, relation, strategy, add, drop):
        assert self.run_model(strategy, keep_old=drop) == []
        expected = []
        columns = ["id"]
        values = (1,)
        if add:
            expected.extend([
                "add column `mixedcase` string",
                "add column `another_string` string",
                "add column `amount` decimal(12,3)",
            ])
            columns.extend(["mixedcase", "another_string", "amount"])
            values += ("hello", "world", Decimal("12.345"))
        if drop:
            expected.extend(["drop column `old_a`", "drop column `old_b`"])

        assert self.run_model(strategy, keep_old=False, add_columns=add) == expected
        self.assert_rows(project, relation, columns, [values])

        assert self.run_model(strategy, keep_old=False, add_columns=add) == []
        self.assert_rows(project, relation, columns, [values])

    def test_retry_after_second_alter_fails(self, project, relation, monkeypatch):
        strategy = "sync_all_columns"
        assert self.run_model(strategy, keep_old=True) == []
        execute = StarRocksAdapter.execute

        def fail_second_alter(self, sql, *args, **kwargs):
            if "add column `another_string` STRING" in sql:
                sql = sql.replace("`another_string` STRING", "`another_string` varchar(1073741824)")
            return execute(self, sql, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(StarRocksAdapter, "execute", fail_second_alter)
            assert self.run_model(strategy, keep_old=False, add_columns=True, expect_pass=False) == [
                "add column `mixedcase` string",
                "add column `another_string` varchar(1073741824)",
            ]
        self.assert_rows(project, relation, ["old_a", "old_b", "id", "mixedcase"], [(2, 3, 1, None)])

        assert self.run_model(strategy, keep_old=False, add_columns=True) == [
            "add column `another_string` string",
            "add column `amount` decimal(12,3)",
            "drop column `old_a`",
            "drop column `old_b`",
        ]
        expected_columns = ["id", "mixedcase", "another_string", "amount"]
        rows = [(1, "hello", "world", Decimal("12.345"))]
        self.assert_rows(project, relation, expected_columns, rows)
        assert self.run_model(strategy, keep_old=False, add_columns=True) == []
        self.assert_rows(project, relation, expected_columns, rows)
