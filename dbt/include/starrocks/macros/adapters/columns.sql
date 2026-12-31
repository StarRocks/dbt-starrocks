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

{% macro starrocks__get_columns_in_relation(relation) -%}
  {#-- An unqualified `information_schema` resolves in the session's current catalog, so a
       relation in an external catalog needs it named explicitly or no columns come back. --#}
  {%- set catalog = starrocks__external_catalog(relation.database) -%}
  {%- set information_schema = ('`' ~ catalog ~ '`.information_schema') if catalog is not none else 'INFORMATION_SCHEMA' -%}
  {% call statement('get_columns_in_relation', fetch_result=True) %}
    select
        column_name,
        data_type,
        character_maximum_length,
        numeric_precision,
        numeric_scale

    from {{ information_schema }}.columns
    where table_name = '{{ relation.identifier }}'
      {% if relation.schema %}
      and table_schema = '{{ relation.schema }}'
      {% endif %}
    order by ordinal_position
  {% endcall %}

  {% set table = load_result('get_columns_in_relation').table %}
  
  {% if table.rows %}
    {% call statement('desc_columns_in_relation', fetch_result=True) %}
      desc {{ relation }}
    {% endcall %}
    {% set desc_table = load_result('desc_columns_in_relation').table %}
    {{ return(starrocks__sql_convert_columns_in_relation(relation, table, desc_table)) }}
  {% else %}
    {{ return([]) }}
  {% endif %}
{% endmacro %}

{% macro starrocks__sql_convert_columns_in_relation(relation, table, desc_table) -%}
  {% do relation.init_type_map(desc_table) %}
  {% set columns = [] %}
  {% for row in table %}
    -- rows[1] means type from information_schema
    {% if row[1] in ['array', 'struct', 'map'] %}
        {% set fixed_row = relation.get_type_by_desc(row) %}
        {% do columns.append(api.Column(*fixed_row)) %}
    {%- else -%}
        {% do columns.append(api.Column(*row)) %}
    {% endif %}
  {% endfor %}
  {{ return(columns) }}
{% endmacro %}

{% macro starrocks__alter_relation_add_remove_columns(relation, add_columns, remove_columns) %}
  {% set add_columns = add_columns or [] %}
  {% set remove_columns = remove_columns or [] %}
  {% set catalog = starrocks__external_catalog(relation.database) %}
  {% set iceberg_strings = [] %}

  {# Iceberg STRING is reported as VARCHAR(1073741824), above the DDL limit. #}
  {% if catalog is not none %}
    {% for column in add_columns if column.is_string() and column.char_size == 1073741824 %}
      {% do iceberg_strings.append(column) %}
    {% endfor %}
  {% endif %}

  {% if iceberg_strings %}
    {% set catalogs = run_query('show catalogs') %}
    {% for row in catalogs.rows if row[0] == catalog and row[1] | lower == 'iceberg' %}
      {% set clauses = [] %}
      {% for column in add_columns %}
        {% set data_type = 'STRING' if column in iceberg_strings else column.expanded_data_type %}
        {% do clauses.append('add column ' ~ column.quoted ~ ' ' ~ data_type) %}
      {% endfor %}
      {% for column in remove_columns %}
        {% do clauses.append('drop column ' ~ column.quoted) %}
      {% endfor %}
      {% do run_query('alter ' ~ relation.type ~ ' ' ~ relation.render() ~ ' ' ~ clauses | join(', ')) %}
      {{ return(none) }}
    {% endfor %}
  {% endif %}

  {{ return(default__alter_relation_add_remove_columns(relation, add_columns, remove_columns)) }}
{% endmacro %}
