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

{% macro starrocks__create_table_as(temporary, relation, sql, is_external=false) -%}
  {%- set sql_header = config.get('sql_header', none) -%}
  {%- set engine = config.get('engine', 'OLAP') -%}
  {%- set indexs = config.get('indexs') -%}
  {%- set properties = config.get('properties') -%}

  {{ sql_header if sql_header is not none }}

  {#- Fails the build if the query's columns or types differ from an enforced contract -#}
  {%- set contract_config = config.get('contract') -%}
  {%- if contract_config and contract_config.enforced -%}
    {{ get_assert_columns_equivalent(sql) }}
    {#- CTAS cannot carry column definitions, so the rendered constraints are discarded;
        rendering them emits dbt's warnings for unsupported and unenforced constraints -#}
    {%- do adapter.render_raw_columns_constraints(raw_columns=model['columns']) -%}
    {%- do adapter.render_raw_model_constraints(raw_constraints=model['constraints']) -%}
  {%- endif -%}

  create table {{ relation.include(database=False) }}
  {%- if indexs is not none %} (
    {%- for index in indexs %}
      {%- set columns = index.get('columns') %}
    INDEX idx_{{ columns | replace(" ", "") | replace(",", "_") }} ({{ columns }}) USING BITMAP{{ "," if not loop.last }}
    {%- endfor %}
  )
  {%- endif -%}

  {#- dbt-core's own materializations (snapshot) call this without is_external. A relation
      in default_catalog carries no database, so a database names an external catalog. -#}
  {%- if is_external or (relation.database is not none and relation.database != 'default_catalog') -%}
    {{ starrocks__external_table() }}
  {%- elif engine == 'OLAP' -%}
    {{ starrocks__olap_table(True, temporary) }}
  {%- else -%}
    {%- set msg -%}
      "ENGINE = {{ engine }}" does not support, currently only supports 'OLAP'
    {%- endset %}
    {{ exceptions.raise_compiler_error(msg) }}
  {%- endif -%}

  as {{ sql }}

{%- endmacro %}
