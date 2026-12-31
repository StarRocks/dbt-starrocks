from pathlib import Path
from types import SimpleNamespace

import pytest
from dbt_common.exceptions.macros import MacroReturn
from jinja2 import Environment

from dbt.adapters.starrocks.column import StarRocksColumn
from dbt.adapters.starrocks.relation import StarRocksRelation
from dbt.include import global_project, starrocks


@pytest.fixture
def render_alter():
    env = Environment(extensions=["jinja2.ext.do"])

    def read_macro(package, path):
        return (Path(package.__file__).parent / "macros" / path).read_text()

    source = (
        read_macro(global_project, "adapters/columns.sql")
        + read_macro(starrocks, "adapters/columns.sql")
    )

    def return_value(value):
        raise MacroReturn(value)

    # dbt's return() exits the current macro and hands its value back to Jinja.
    def preserve_return(macro):
        def call(*args):
            try:
                return macro(*args)
            except MacroReturn as result:
                return result.value

        return call

    def render(database, catalog_rows, add=None, remove=None):
        queries = []

        def run_query(sql):
            queries.append(" ".join(sql.split()))
            if sql == "show catalogs":
                return SimpleNamespace(rows=catalog_rows)

        catalog_module = env.from_string(read_macro(starrocks, "utils/catalog.sql")).make_module(
            {"return": return_value}
        )
        module = env.from_string(source).make_module({
            "run_query": run_query,
            "return": return_value,
            "starrocks__external_catalog": preserve_return(catalog_module.starrocks__external_catalog),
        })
        relation = StarRocksRelation.create(
            database=database, schema="analytics", identifier="target", type="table"
        )
        preserve_return(module.starrocks__alter_relation_add_remove_columns)(relation, add, remove)
        return queries, f"alter table {relation.render()}"

    return render


@pytest.mark.parametrize(
    ("database", "catalog_type", "expected_type", "lookup"),
    [
        (None, None, "varchar(1073741824)", False),
        ("default_catalog", "Internal", "varchar(1073741824)", False),
        ("iceberg_catalog", "Hive", "varchar(1073741824)", True),
        ("iceberg_catalog", None, "varchar(1073741824)", True),
        ("Other_Name", "iCeBeRg", "STRING", True),
    ],
)
def test_catalog_type_controls_rendering(render_alter, database, catalog_type, expected_type, lookup):
    rows = [("unrelated_catalog", "Iceberg")]
    if catalog_type:
        rows.append((database, catalog_type))
    queries, alter = render_alter(
        database, rows, [StarRocksColumn("added", "varchar", 1073741824)]
    )
    assert queries == ["show catalogs"] * lookup + [f"{alter} add column `added` {expected_type}"]


def test_combined_add_drop_preserves_other_types(render_alter):
    columns = [
        StarRocksColumn("MixedCase", "VaRcHaR", 1073741824),
        StarRocksColumn("boundary", "varchar", 1048576),
        StarRocksColumn("below_sentinel", "varchar", 1073741823),
        StarRocksColumn("above_sentinel", "varchar", 1073741825),
        StarRocksColumn("bounded", "varchar", 32),
        StarRocksColumn("unknown", "varchar"),
        StarRocksColumn("amount", "decimal", 1073741824, 12, 3),
        StarRocksColumn("items", "array<int>"),
    ]
    queries, alter = render_alter(
        "other_name", [("other_name", "Iceberg")], columns,
        [StarRocksColumn("old", "int"), StarRocksColumn("legacy", "int")],
    )
    assert queries == [
        "show catalogs",
        f"{alter} add column `MixedCase` STRING",
        f"{alter} add column `boundary` varchar(1048576)",
        f"{alter} add column `below_sentinel` varchar(1073741823)",
        f"{alter} add column `above_sentinel` varchar(1073741825)",
        f"{alter} add column `bounded` varchar(32)",
        f"{alter} add column `unknown` varchar(256)",
        f"{alter} add column `amount` decimal(12,3)",
        f"{alter} add column `items` array<int>",
        f"{alter} drop column `old`",
        f"{alter} drop column `legacy`",
    ]


def test_drop_only_does_not_query_catalogs(render_alter):
    queries, alter = render_alter("other_name", [], remove=[StarRocksColumn("old", "int")])
    assert queries == [f"{alter} drop column `old`"]


def test_bounded_add_does_not_query_catalogs(render_alter):
    queries, alter = render_alter(
        "other_name", [], add=[StarRocksColumn("bounded", "varchar", 32)]
    )
    assert queries == [f"{alter} add column `bounded` varchar(32)"]



@pytest.mark.parametrize(
    ("database", "catalog_type", "lookup"),
    [
        (None, None, False),
        ("default_catalog", "Internal", False),
        ("iceberg_catalog", "Hive", True),
        ("ICEBERG_CATALOG", None, True),
    ],
)
def test_non_iceberg_keeps_combined_alter(render_alter, database, catalog_type, lookup):
    rows = [("iceberg_catalog", "Iceberg")] if not catalog_type else [(database, catalog_type)]
    queries, alter = render_alter(
        database, rows, [StarRocksColumn("amount", "decimal", None, 12, 3)],
        [StarRocksColumn("old", "int")],
    )
    assert queries == ["show catalogs"] * lookup + [
        f"{alter} add column `amount` decimal(12,3) , drop column `old`"
    ]
