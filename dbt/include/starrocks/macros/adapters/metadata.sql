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

{% macro starrocks__list_relations_without_caching(schema_relation) -%}
  {#-- An unqualified `information_schema` resolves in the session's current catalog, so an
       external catalog has to be named explicitly or its relations are invisible here. The
       catalog is carried back out as "database" so the relation cache can match on it. --#}
  {%- set catalog = starrocks__external_catalog(schema_relation.database) -%}
  {% call statement('list_relations_without_caching', fetch_result=True) %}
    {%- if catalog is not none %}
    select
      '{{ catalog }}' as "database",
      tbl.table_name as name,
      tbl.table_schema as "schema",
      case when tbl.table_type = 'BASE TABLE' or tbl.table_type = 'TABLE' then 'table'
           when tbl.table_type = 'VIEW' then 'view'
           else 'unknown' end as table_type
    from `{{ catalog }}`.information_schema.tables tbl
    where tbl.table_schema = '{{ schema_relation.schema }}'
    {%- else %}
    select
      null as "database",
      tbl.table_name as name,
      tbl.table_schema as "schema",
      case when tbl.table_type = 'BASE TABLE' or tbl.table_type = 'TABLE' then 'table'
           when tbl.table_type = 'VIEW' and mv.table_name is null then 'view'
           when tbl.table_type = 'VIEW' and mv.table_name is not null then 'materialized_view'
           when tbl.table_type = 'SYSTEM VIEW' then 'system_view'
           else 'unknown' end as table_type
    from information_schema.tables tbl
    left join default_catalog.information_schema.materialized_views mv
    on tbl.TABLE_SCHEMA = mv.TABLE_SCHEMA
    and tbl.TABLE_NAME = mv.TABLE_NAME
    where tbl.table_schema = '{{ schema_relation.schema }}'
    {%- endif %}
  {% endcall %}
  {{ return(load_result('list_relations_without_caching').table) }}
{%- endmacro %}

{#-- An external catalog is read from its own information_schema, and reported as each row's
     database so the rows match the nodes built there. --#}
{% macro starrocks__get_catalog(information_schema, schemas) -%}
  {%- set catalog = starrocks__external_catalog(information_schema.database) -%}
  {%- set source = '`' ~ catalog ~ '`.information_schema' if catalog is not none else information_schema -%}
  {%- set table_database = "'" ~ catalog ~ "'" if catalog is not none else 'null' -%}
  {%- call statement('catalog', fetch_result=True) -%}
    with tables as (
      select
          {{ table_database }} as "table_database",
          table_schema,
          table_name,
          case when table_type = 'BASE TABLE' or table_type = 'TABLE' then 'table'
               when table_type = 'VIEW' then 'view'
               else table_type
          end as table_type,
          null as table_owner
      from {{ source }}.tables
    ),
    columns as (
      select
          {{ table_database }} as "table_database",
          table_schema as "table_schema",
          table_name as "table_name",
          null as "table_comment",
          column_name as "column_name",
          ordinal_position as "column_index",
          data_type as "column_type",
          null as "column_comment"
      from {{ source }}.columns
    )
    select
        columns.table_database,
        columns.table_schema,
        columns.table_name,
        tables.table_type,
        columns.table_comment,
        tables.table_owner,
        columns.column_name,
        columns.column_index,
        columns.column_type,
        columns.column_comment
    from tables
    join columns on tables.table_schema = columns.table_schema and tables.table_name = columns.table_name
    where tables.table_schema not in ('information_schema', '__statistics__')
    and (
    {%- for schema in schemas -%}
      tables.table_schema = '{{ schema }}'{%- if not loop.last %} or {% endif -%}
    {%- endfor -%}
    )
    order by column_index
  {%- endcall -%}

  {{ return(load_result('catalog').table) }}

{%- endmacro %}

{% macro starrocks__check_schema_exists(database, schema) -%}
    {# no-op #}
    {# see starrocksAdapter.check_schema_exists() #}
{% endmacro %}

{#-- The key model of an OLAP table in default_catalog (DUP_KEYS, AGG_KEYS, UNIQUE_KEYS or
     PRIMARY_KEYS), or none when information_schema.tables_config has no row for it. --#}
{% macro starrocks__get_table_model(relation) -%}
    {% call statement('get_table_model', fetch_result=True) %}
        select TABLE_MODEL
        from information_schema.tables_config
        where TABLE_SCHEMA = '{{ relation.schema }}'
          and TABLE_NAME = '{{ relation.identifier }}'
    {% endcall %}
    {%- set rows = load_result('get_table_model').table.rows -%}
    {%- do return(rows[0][0] if rows | length > 0 else none) -%}
{%- endmacro %}

{#-- `database` is the catalog, which dbt passes already quoted. An unqualified information_schema
     resolves in the session's current catalog, so an external catalog is listed with
     SHOW DATABASES FROM instead. --#}
{% macro starrocks__list_schemas(database) -%}
    {%- set catalog = starrocks__external_catalog(database | replace('`', '') if database else none) -%}
    {% call statement('list_schemas', fetch_result=True, auto_begin=False) -%}
      {%- if catalog is not none %}
      show databases from `{{ catalog }}`
      {%- else %}
      select distinct schema_name from information_schema.schemata
      {%- endif %}
    {%- endcall %}
    {{ return(load_result('list_schemas').table) }}
{%- endmacro %}
