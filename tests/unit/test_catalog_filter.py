"""Rows from the docs catalog query are kept only for schemas dbt built in.

The database is the catalog: rows read from an external catalog carry its
name, and must match nodes built there but not same-named schemas elsewhere.
"""
import agate

from dbt.adapters.starrocks.impl import _catalog_filter_schemas

COLUMNS = ["table_database", "table_schema", "table_name"]


def _rows(*rows):
    return agate.Table(rows, COLUMNS, [agate.Text()] * len(COLUMNS)).rows


def test_internal_schema_matches_rows_without_database():
    keep = _catalog_filter_schemas(frozenset({(None, "Analytics")}))
    internal, external = _rows((None, "analytics", "t"), ("iceberg_catalog", "analytics", "t"))
    assert keep(internal)
    assert not keep(external)


def test_external_schema_matches_rows_from_its_catalog():
    keep = _catalog_filter_schemas(frozenset({("iceberg_catalog", "lake")}))
    external, other, internal = _rows(
        ("iceberg_catalog", "lake", "t"),
        ("hive_catalog", "lake", "t"),
        (None, "lake", "t"),
    )
    assert keep(external)
    assert not keep(other)
    assert not keep(internal)


def test_default_catalog_is_the_internal_catalog():
    keep = _catalog_filter_schemas(frozenset({("default_catalog", "analytics")}))
    (row,) = _rows((None, "analytics", "t"))
    assert keep(row)
