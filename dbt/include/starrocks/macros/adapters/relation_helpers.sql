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
    The table type ('DUPLICATE', 'PRIMARY' or 'UNIQUE') and key columns the model's config
    builds, as {'table_type': ..., 'keys': ...}. starrocks__olap_table builds from this, and
    the incremental strategies validate against it, so the two cannot disagree.

    A snapshot's table is a PRIMARY KEY table keyed on dbt_scd_id, which
    starrocks__snapshot_merge_sql upserts into. Its staging table (temporary) keeps the default.
--#}
{% macro starrocks__olap_table_type_and_keys(temporary=false) -%}
  {%- if model.resource_type == 'snapshot' and not temporary -%}
    {%- set columns = config.get('snapshot_table_column_names') or get_snapshot_table_column_names() -%}
    {%- do return({'table_type': 'PRIMARY', 'keys': [columns.dbt_scd_id]}) -%}
  {%- endif -%}
  {%- set table_type = config.get('table_type', 'DUPLICATE') | upper -%}
  {%- set keys = config.get('keys') -%}
  {%- set materialized = config.get('materialized', none) -%}
  {%- set unique_key = config.get('unique_key', none) -%}

  {%- if materialized == 'incremental' and unique_key is not none -%}
    {%- set table_type = 'PRIMARY' -%}
    {%- set keys = unique_key if unique_key is sequence and unique_key is not mapping and unique_key is not string else [unique_key] -%}
  {%- endif -%}

  {# Derive keys from model contract constraints when no explicit keys are configured and
     table_type is either unset or explicitly PRIMARY (any other explicit table_type wins) #}
  {%- set contract_config = config.get('contract') -%}
  {%- set explicit_table_type = config.get('table_type') -%}
  {%- set table_type_allows_pk = explicit_table_type is none or (explicit_table_type | upper) == 'PRIMARY' -%}
  {%- if contract_config and contract_config.enforced and keys is none and table_type_allows_pk -%}
    {%- set ns = namespace(table_type=table_type, keys=none) -%}

    {# Model-level constraints take priority #}
    {%- for constraint in model.get('constraints', []) -%}
      {%- if constraint.type == 'primary_key' and constraint.columns and ns.keys is none -%}
        {%- set ns.table_type = 'PRIMARY' -%}
        {%- set ns.keys = constraint.columns -%}
      {%- endif -%}
    {%- endfor -%}

    {# Fallback: column-level constraints #}
    {%- if ns.keys is none -%}
      {%- set pk_cols = [] -%}
      {%- for col_name, col_info in model.get('columns', {}).items() -%}
        {%- for con in col_info.get('constraints', []) -%}
          {%- if con.type == 'primary_key' -%}{%- do pk_cols.append(col_name) -%}{%- endif -%}
        {%- endfor -%}
      {%- endfor -%}
      {%- if pk_cols -%}
        {%- set ns.table_type = 'PRIMARY' -%}
        {%- set ns.keys = pk_cols -%}
      {%- endif -%}
    {%- endif -%}

    {%- set table_type = ns.table_type -%}
    {%- set keys = ns.keys -%}
  {%- endif -%}

  {%- do return({'table_type': table_type, 'keys': keys}) -%}
{%- endmacro %}

{% macro starrocks__olap_table(is_create_table_as, temporary=false) -%}

  {%- set is_create_table = is_create_table_as is none or not is_create_table_as -%}

  {%- set type_and_keys = starrocks__olap_table_type_and_keys(temporary) -%}
  {%- set table_type = type_and_keys['table_type'] -%}
  {%- set keys = type_and_keys['keys'] -%}
  {%- set partition_by = config.get('partition_by') -%}
  {%- set partition_by_init = config.get('partition_by_init') -%}
  {%- set order_by = config.get('order_by') -%}
  {%- set partition_type = config.get('partition_type', 'RANGE') -%}
  {%- set buckets = config.get('buckets') -%}
  {%- set distributed_by = config.get('distributed_by') -%}
  {%- if model.resource_type == 'snapshot' and not temporary -%}
    {#- A PRIMARY KEY table's distribution columns must be in its key, and before 3.1 a table
        has to name them. -#}
    {%- set distributed_by = keys -%}
  {%- endif -%}
  {%- set properties = config.get('properties') -%}

  {# 1. SET ENGINE #}
  {%- if is_create_table %} ENGINE = OLAP {% endif -%}

  {# 2. SET KEYS #}
  {%- if keys is not none -%}
    {%- if table_type == "DUPLICATE" %}
      DUPLICATE KEY (
        {%- for item in keys -%}
          {{ item }} {%- if not loop.last -%}, {%- endif -%}
        {%- endfor -%}
      )
    {%- elif table_type == "PRIMARY" %}
      PRIMARY KEY (
        {%- for item in keys -%}
          {{ item }} {%- if not loop.last -%}, {%- endif -%}
        {%- endfor -%}
      )
    {%- elif table_type == "UNIQUE" %}
      UNIQUE KEY (
        {%- for item in keys -%}
          {{ item }} {%- if not loop.last -%}, {%- endif -%}
        {%- endfor -%}
      )
    {%- else -%}
      {%- set msg -%}
        "{{ table_type }}" is not support
      {%- endset -%}
      {{ exceptions.raise_compiler_error(msg) }}
    {%- endif -%}
  {%- else -%}
    {%- if table_type != "DUPLICATE" -%}
      {%- set msg -%}
        "{{ table_type }}" is must set "keys"
      {%- endset -%}
      {{ exceptions.raise_compiler_error(msg) }}
    {%- endif -%}
  {% endif -%}

  {# 3. SET PARTITION #}
  {% if partition_by is not none -%}
    {{ starrocks__partition_by(partition_type, partition_by, partition_by_init) }}
  {%- endif %}

  {# 4. SET DISTRIBUTED #}
  {%- if distributed_by is not none %}
    DISTRIBUTED BY HASH (
      {%- for item in distributed_by -%}
        {{ item }} {%- if not loop.last -%}, {%- endif -%}
      {%- endfor -%}
    )
    {%- if buckets is not none -%}
      BUCKETS {{ buckets }}
    {%- elif adapter.is_before_version("2.5.7") -%}
      {%- set msg -%}
        [buckets] must set before version 2.5.7, current version is {{ adapter.current_version() }}
      {%- endset -%}
      {{ exceptions.raise_compiler_error(msg) }}
    {%- endif -%}
  {%- elif adapter.is_before_version("3.1.0") -%}
    {%- set msg -%}
      [distributed_by] must set before version 3.1, current version is {{ adapter.current_version() }}
    {%- endset -%}
    {{ exceptions.raise_compiler_error(msg) }}
  {% endif -%}

  {# 5. SET ORDER BY #}
  {% if order_by is not none %}
    ORDER BY (
      {%- for item in order_by -%}
        {{ item }} {%- if not loop.last -%}, {%- endif -%}
      {%- endfor -%}
    )
  {% endif %}

  {# 6. SET PROPERTIES #}
  {% if properties %}
    PROPERTIES (
      {% for key, value in properties.items() -%}
        "{{ key }}" = "{{ value }}"
        {%- if not loop.last -%},
        {% endif -%}
      {%- endfor %}
    )
  {% endif %}
{%- endmacro %}

{% macro starrocks__other_table() -%}
  {% set engine = config.get('engine') %}
  {% set properties = config.get('properties') %}

  ENGINE = {{ engine }}
  {% if properties %}
    PROPERTIES (
      {% for key, value in properties.items() %}
        "{{ key }}" = "{{ value }}"{% if not loop.last %},{% endif %}
      {% endfor %}
    )
  {% endif %}
{%- endmacro %}

{%- macro starrocks__partition_by(p_type, cols, init) -%}

  {%- if p_type == 'Expr' %}
    {%- if cols | length != 1 -%}
        {%- set msg -%}
          The number of partition_by parameters for expression partition should be 1
        {%- endset -%}
    {{ exceptions.raise_compiler_error(msg) }}
    {%- endif -%}
    PARTITION BY {{ cols[0] }}
  {%- else -%}
      {%- if cols is not none %}
        PARTITION BY {{ p_type }} (
          {%- for col in cols -%}
            {{ col }} {%- if not loop.last -%}, {%- endif -%}
          {%- endfor -%}
        )(
          {%- if init is not none -%}
            {%- for row in init -%}
              {{ row }} {%- if not loop.last -%}, {%- endif -%}
            {%- endfor -%}
          {%- endif -%}
        )
      {% endif -%}
  {% endif -%}
{%- endmacro -%}

{% macro starrocks__external_table() -%}
  {% set properties = config.get('properties') %}
  {% set partition_by = config.get('partition_by') %}
  {%- set partition_type = config.get('partition_type', 'Expr') -%}
  {%- set partition_by_init = config.get('partition_by_init') -%}

  {% if partition_by is not none %}
    {{ starrocks__partition_by(partition_type, partition_by, partition_by_init) }}
  {% endif %}

  {% if properties %}
    PROPERTIES (
      {% for key, value in properties.items() %}
        "{{ key }}" = "{{ value }}"{% if not loop.last %},{% endif %}
      {% endfor %}
    )
  {% endif %}
{%- endmacro %}
