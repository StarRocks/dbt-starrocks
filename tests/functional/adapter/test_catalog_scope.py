"""Which nodes the `catalog` config places in an external catalog.

Only models materialized as `table`, `incremental` or `view` are built in the
catalog they are configured for, so only they may carry it in their relation.
Every other node must keep addressing the session's catalog, or `ref()` to it
points somewhere it was never built.
"""
import pytest
from dbt.tests.util import run_dbt

# A saved query with an export. dbt names exports with generate_database_name
# and generate_schema_name too, passing an object whose config has no `.get`.
semantic_base_sql = """
{{ config(materialized='table') }}
select 1 as id, cast('2026-01-01' as date) as created_at
""".lstrip()

time_spine_sql = """
{{ config(materialized='table') }}
select cast('2026-01-01' as date) as date_day
""".lstrip()

semantic_yml = """
models:
  - name: metricflow_time_spine
    time_spine:
      standard_granularity_column: date_day
    columns:
      - name: date_day
        granularity: day

semantic_models:
  - name: orders
    model: ref('semantic_base')
    defaults:
      agg_time_dimension: created_at
    entities:
      - name: order
        type: primary
        expr: id
    dimensions:
      - name: created_at
        type: time
        type_params:
          time_granularity: day
    measures:
      - name: order_count
        agg: count
        expr: id

metrics:
  - name: order_count
    label: Order count
    type: simple
    type_params:
      measure: order_count

saved_queries:
  - name: orders_by_day
    query_params:
      metrics:
        - order_count
      group_by:
        - TimeDimension('order__created_at', 'day')
    exports:
      - name: orders_by_day_export
        config:
          export_as: table
"""


class TestSavedQueryExportParses:
    """A project with a saved-query export parses."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "semantic_base.sql": semantic_base_sql,
            "metricflow_time_spine.sql": time_spine_sql,
            "semantic.yml": semantic_yml,
        }

    def test_parse(self, project):
        run_dbt(["parse"])


# Seeds and materialized views ignore `catalog`: they are always
# built in the session's catalog. A folder-level `+catalog` covering them, as a
# project would set for a folder of mostly external models, must not change
# where `ref()` looks for them.
scope_base_sql = """
{{ config(materialized='table') }}
select 1 as id
""".lstrip()

scope_seed_csv = """
id
1
""".lstrip()

scope_mv_sql = """
{{ config(
    materialized='materialized_view',
    distributed_by=['id'],
    refresh_method='manual',
) }}
select id from {{ ref('scope_base') }}
""".lstrip()

scope_downstream_sql = """
{{ config(materialized='table') }}
select id from {{ ref('scope_seed') }}
union all
select id from {{ ref('scope_mv') }}
""".lstrip()


class TestCatalogConfigOnUnsupportedMaterializations:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "models": {"test": {"external": {"+catalog": "iceberg_catalog"}}},
            "seeds": {"+catalog": "iceberg_catalog"},
        }

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"scope_seed.csv": scope_seed_csv}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "scope_base.sql": scope_base_sql,
            "scope_downstream.sql": scope_downstream_sql,
            "external": {"scope_mv.sql": scope_mv_sql},
        }

    def test_refs_resolve_in_session_catalog(self, project):
        run_dbt(["seed"])
        run_dbt(["run", "--select", "scope_base"])
        run_dbt(["run", "--select", "scope_mv"])
        project.run_sql(f"refresh materialized view {project.test_schema}.scope_mv with sync mode")
        run_dbt(["run", "--select", "scope_downstream"])

        rows = project.run_sql(
            f"select id from {project.test_schema}.scope_downstream", fetch="all"
        )
        assert [row[0] for row in rows] == [1, 1]
