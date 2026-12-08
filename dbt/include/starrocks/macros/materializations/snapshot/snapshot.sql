/*
 * Copyright 2021-present StarRocks, Inc. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https:*www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

{#--
    The check strategy hashes the run's time into dbt_scd_id, and current_timestamp() has
    second precision, so a change snapshotted within a second of the last run would get the
    current version's dbt_scd_id and not be written. The precision argument is tested on 3.5 and
    later only.
--#}
{% macro starrocks__snapshot_get_time() -%}
    {%- if adapter.is_before_version('3.5.0') -%}
        current_timestamp()
    {%- else -%}
        current_timestamp(6)
    {%- endif -%}
{%- endmacro %}

{% macro starrocks__snapshot_string_as_time(timestamp) -%}
    {%- set result = "str_to_date('" ~ timestamp ~ "', '%Y-%m-%d %T')" -%}
    {{ return(result) }}
{%- endmacro %}

{#--
    dbt-core's snapshot materialization, with the target placed in StarRocks' terms first.

    A snapshot in default_catalog is a PRIMARY KEY table keyed on dbt_scd_id (see
    starrocks__olap_table_type_and_keys), so starrocks__snapshot_merge_sql can close a version
    and insert new ones with one upserting INSERT. A snapshot in an external catalog has no
    keys, so it closes versions with an INSERT and a DELETE, which needs Iceberg row-level
    deletes (StarRocks >= 4.1).
--#}
{% materialization snapshot, adapter='starrocks' %}
    {%- set catalog = config.get('catalog', target.catalog) -%}
    {%- set is_external = catalog is not none and catalog != 'default_catalog' -%}

    {%- if is_external -%}
        {%- if adapter.is_before_version('4.1.0') -%}
            {%- set msg -%}
                Snapshots in an external catalog need StarRocks >= 4.1, which writes Iceberg
                row-level deletes; current version is {{ adapter.current_version() }}.
            {%- endset -%}
            {%- do exceptions.raise_compiler_error(msg) -%}
        {%- endif -%}
        {%- do starrocks__validate_external_valid_to_current() -%}
        {#-- dbt-core builds the target relation from the node's database and schema. --#}
        {%- do model.update({
            'database': catalog,
            'schema': config.get('database') or model.schema,
        }) -%}
    {%- else -%}
        {#-- StarRocks requires a PRIMARY KEY table's partition and distribution columns to be
             in the key. --#}
        {%- for key in ['table_type', 'keys', 'partition_by', 'distributed_by'] -%}
            {%- if config.get(key) is not none -%}
                {%- set msg -%}
                    '{{ key }}' cannot be set on a snapshot in default_catalog (check the
                    snapshots: block of dbt_project.yml): it is always a PRIMARY KEY table keyed
                    and distributed on its dbt_scd_id column alone.
                {%- endset -%}
                {%- do exceptions.raise_compiler_error(msg) -%}
            {%- endif -%}
        {%- endfor -%}
        {#-- Internal-catalog relations carry no database (starrocks__generate_database_name). --#}
        {%- do model.update({'database': none}) -%}
    {%- endif -%}

    {%- set target_relation = adapter.get_relation(
        database=model.database,
        schema=model.schema,
        identifier=model.get('alias', model.get('name')),
    ) -%}
    {%- if target_relation is not none -%}
        {#-- A staging table left behind by an interrupted run would make the CTAS fail. --#}
        {%- do starrocks__post_snapshot(make_temp_relation(target_relation)) -%}
        {%- if is_external -%}
            {%- do starrocks__snapshot_repair_interrupted_merge(target_relation) -%}
        {%- else -%}
            {%- do starrocks__validate_snapshot_table(target_relation) -%}
        {%- endif -%}
    {%- endif -%}

    {{ return(materialization_snapshot_default()) }}
{% endmaterialization %}

{#--
    Earlier versions of this adapter built snapshots as DUPLICATE KEY tables. An upserting
    INSERT into one appends the closed copy and leaves the current row, so refuse it.
--#}
{% macro starrocks__validate_snapshot_table(relation) -%}
    {%- set columns = config.get('snapshot_table_column_names') or get_snapshot_table_column_names() -%}
    {%- set expected_key = adapter.quote(columns.dbt_scd_id) -%}
    {%- call statement('get_snapshot_table_key', fetch_result=True) -%}
        select TABLE_MODEL, PRIMARY_KEY
        from default_catalog.information_schema.tables_config
        where TABLE_SCHEMA = '{{ relation.schema }}'
          and TABLE_NAME = '{{ relation.identifier }}'
    {%- endcall -%}
    {%- set rows = load_result('get_snapshot_table_key').table.rows -%}
    {%- if rows | length > 0 and (rows[0][0] != 'PRIMARY_KEYS' or rows[0][1] != expected_key) -%}
        {%- set msg -%}
            Snapshot {{ relation }} is a {{ rows[0][0] }} table{% if rows[0][1] %} keyed on {{ rows[0][1] }}{% endif %}.
            Snapshots in default_catalog must be PRIMARY KEY tables keyed on {{ expected_key }}
            alone, with it as the first column; earlier versions of dbt-starrocks built them
            as DUPLICATE KEY tables. Rebuild it, e.g.
            `create table {{ relation.schema }}.<new_name> primary key ({{ expected_key }}) as select {{ expected_key }}, <the other columns> from {{ relation }}`,
            then swap it in with `alter table {{ relation }} swap with <new_name>`. The rebuilt
            table keeps one row per {{ expected_key }}.
        {%- endset -%}
        {%- do exceptions.raise_compiler_error(msg) -%}
    {%- endif -%}
{%- endmacro %}

{#--
    Up to StarRocks 4.1.9 and 4.2.0, a filter that compares an Iceberg timestamp column with a
    value after 2262-04-11 23:47:16 (the largest int64 count of nanoseconds) skips files that hold
    matching rows: the constant overflows on its way into Iceberg's file pruning, so =, < and in
    find nothing, though the same comparison in a select list, or with <=>, does. dbt-core finds
    current rows with = on dbt_valid_to, so with a dbt_valid_to_current such as '9999-12-31' no
    version would ever close. StarRocks/starrocks#82671 (4.2) and #85471 (4.1.10) fix the
    conversion; this check can go once no supported release lacks them.
--#}
{% macro starrocks__validate_external_valid_to_current() -%}
    {%- set valid_to_current = config.get('dbt_valid_to_current') -%}
    {%- if valid_to_current -%}
        {#-- NULL when the value doesn't read as a datetime, which is refused too. --#}
        {%- set too_late = run_query(
            "select coalesce((" ~ valid_to_current ~ ") > cast('2262-04-11 23:47:16' as datetime), true)"
        ).columns[0].values()[0] -%}
        {%- if too_late -%}
            {%- set msg -%}
                dbt_valid_to_current {{ valid_to_current }} is not a datetime no later than
                2262-04-11 23:47:16.
                StarRocks finds no Iceberg rows that equal such a timestamp, so this snapshot's
                versions would never be closed. Use an earlier date, e.g. '2099-12-31'.
            {%- endset -%}
            {%- do exceptions.raise_compiler_error(msg) -%}
        {%- endif -%}
    {%- endif -%}
{%- endmacro %}

{% macro starrocks__post_snapshot(staging_relation) %}
    {%- do drop_relation_if_exists(staging_relation) -%}
{% endmacro %}
