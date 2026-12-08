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
    dbt-core's snapshot table, with dbt_scd_id first in default_catalog: StarRocks requires a
    PRIMARY KEY table's key columns to lead the schema.
--#}
{% macro starrocks__build_snapshot_table(strategy, sql) -%}
    {%- if model.database is not none -%}
        {{ return(default__build_snapshot_table(strategy, sql)) }}
    {%- endif -%}
    {%- set columns = config.get('snapshot_table_column_names') or get_snapshot_table_column_names() -%}

    select
        {{ strategy.scd_id }} as {{ columns.dbt_scd_id }},
        sbq.*,
        {{ strategy.updated_at }} as {{ columns.dbt_updated_at }},
        {{ strategy.updated_at }} as {{ columns.dbt_valid_from }},
        {{ get_dbt_valid_to_current(strategy, columns) }}
      {%- if strategy.hard_deletes == 'new_record' -%}
        , 'False' as {{ columns.dbt_is_deleted }}
      {% endif -%}
    from (
        {{ sql }}
    ) sbq
{%- endmacro %}

{#--
    The condition that a target row is a current version, as dbt-core's MERGE matches it.
--#}
{% macro starrocks__snapshot_is_current(alias, columns) -%}
    {%- set valid_to = alias ~ "." ~ columns.dbt_valid_to -%}
    {%- if config.get('dbt_valid_to_current') -%}
        ({{ equals(valid_to, config.get('dbt_valid_to_current') | trim) }} or {{ valid_to }} is null)
    {%- else -%}
        {{ valid_to }} is null
    {%- endif -%}
{%- endmacro %}

{#--
    dbt-core's MERGE, which StarRocks does not have, as one INSERT of every version the run
    closes (a copy of its current row with dbt_valid_to set) and of the run's new versions.

    In default_catalog the snapshot is a PRIMARY KEY table keyed on dbt_scd_id, so the closed
    copy replaces the current row and the INSERT is the whole merge. An external table has no
    key, so the INSERT is followed by a DELETE of the current rows that now have a closed copy
    (starrocks__snapshot_delete_closed_sql).

    As in the MERGE, an 'insert' row whose dbt_scd_id is already in the target is not written.
--#}
{% macro starrocks__snapshot_merge_sql(target, source, insert_cols) -%}
    {%- set columns = config.get('snapshot_table_column_names') or get_snapshot_table_column_names() -%}
    {%- set is_external = target.database is not none -%}
    {%- set target_columns = adapter.get_columns_in_relation(target) | map(attribute='name') | list -%}
    {%- set source_columns = adapter.get_columns_in_relation(source) | map(attribute='name') | map('lower') | list -%}
    {%- set quoted_target_columns = [] -%}
    {%- for column in target_columns -%}
        {%- do quoted_target_columns.append(adapter.quote(column)) -%}
    {%- endfor -%}

    {%- set insert_sql -%}
        insert into {{ target }} ({{ quoted_target_columns | join(', ') }})
        select
        {%- for column in target_columns %}
            {% if column | lower == columns.dbt_valid_to | lower -%}
                dbt_internal_source.{{ adapter.quote(column) }}
            {%- else -%}
                dbt_internal_dest.{{ adapter.quote(column) }}
            {%- endif -%}
            {{ "," if not loop.last }}
        {%- endfor %}
        from {{ target }} as dbt_internal_dest
        inner join {{ source }} as dbt_internal_source
            on dbt_internal_source.{{ columns.dbt_scd_id }} = dbt_internal_dest.{{ columns.dbt_scd_id }}
        where {{ starrocks__snapshot_is_current('dbt_internal_dest', columns) }}
            and dbt_internal_source.dbt_change_type in ('update', 'delete')
        union all
        select
        {%- for column in target_columns %}
            {% if column | lower in source_columns -%}
                dbt_internal_source.{{ adapter.quote(column) }}
            {%- else -%}
                null
            {%- endif -%}
            {{ "," if not loop.last }}
        {%- endfor %}
        from {{ source }} as dbt_internal_source
        where dbt_internal_source.dbt_change_type = 'insert'
            and not exists (
                select 1
                from {{ target }} as dbt_internal_existing
                where dbt_internal_existing.{{ columns.dbt_scd_id }} = dbt_internal_source.{{ columns.dbt_scd_id }}
            )
    {%- endset -%}

    {%- if not is_external -%}
        {{ return(insert_sql) }}
    {%- endif -%}

    {#-- Each statement on an Iceberg table commits a snapshot, even when it writes no rows. --#}
    {%- set counts = run_query(
        "select"
        ~ " count(case when dbt_change_type in ('update', 'delete') then 1 end),"
        ~ " count(case when dbt_change_type = 'insert' then 1 end)"
        ~ " from " ~ source
    ).rows[0] -%}
    {%- if counts[0] == 0 and counts[1] == 0 -%}
        {{ return('select 0') }}
    {%- endif -%}

    {%- call statement('snapshot_insert_versions') -%}
        {{ insert_sql }}
    {%- endcall -%}

    {%- if counts[0] == 0 -%}
        {{ return('select 0') }}
    {%- endif -%}
    {{ return(starrocks__snapshot_delete_closed_sql(target, columns)) }}
{%- endmacro %}

{#--
    Delete the current row of every version that also has a closed row: the second statement
    of an external-catalog merge.
--#}
{% macro starrocks__snapshot_delete_closed_sql(target, columns) -%}
    {#-- DELETE takes no table alias, so the subquery correlates through the table's name. --#}
    {%- set target_name = adapter.quote(target.identifier) -%}
    delete from {{ target }}
    where {{ starrocks__snapshot_is_current(target_name, columns) }}
        and exists (
            select 1
            from {{ target }} as dbt_internal_closed
            where dbt_internal_closed.{{ columns.dbt_scd_id }} = {{ target_name }}.{{ columns.dbt_scd_id }}
                and not {{ starrocks__snapshot_is_current('dbt_internal_closed', columns) }}
        )
{%- endmacro %}

{#--
    A run interrupted between an external-catalog merge's INSERT and DELETE leaves a version
    both current and closed. Finish that DELETE before dbt-core reads the target's current rows,
    which would otherwise close the version a second time. The check scans the whole snapshot
    on every run; that is the cost of not leaving a run's state anywhere but the table.
--#}
{% macro starrocks__snapshot_repair_interrupted_merge(target) -%}
    {%- set columns = config.get('snapshot_table_column_names') or get_snapshot_table_column_names() -%}
    {%- set stale = run_query(
        "select count(*) from " ~ target ~ " as dbt_internal_current"
        ~ " where " ~ starrocks__snapshot_is_current('dbt_internal_current', columns)
        ~ " and exists (select 1 from " ~ target ~ " as dbt_internal_closed"
        ~ " where dbt_internal_closed." ~ columns.dbt_scd_id ~ " = dbt_internal_current." ~ columns.dbt_scd_id
        ~ " and not " ~ starrocks__snapshot_is_current('dbt_internal_closed', columns) ~ ")"
    ).columns[0].values()[0] -%}
    {%- if stale > 0 -%}
        {%- do log(target ~ ": deleting " ~ stale ~ " current row(s) left by an interrupted run", info=true) -%}
        {%- call statement('snapshot_repair_interrupted_merge') -%}
            {{ starrocks__snapshot_delete_closed_sql(target, columns) }}
        {%- endcall -%}
    {%- endif -%}
{%- endmacro %}
