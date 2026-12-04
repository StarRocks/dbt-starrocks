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

{# The external catalog a node's materialization builds it in, or none.
   Only models materialized as `table`, `incremental` or `view` honour the
   `catalog` config, so every other node (seeds, snapshots, materialized
   views, tests, saved-query exports, ...) gets none and keeps addressing
   the session's catalog, as it always has. The profile's own catalog is the
   session's catalog, so a model in it needs no catalog either. #}
{% macro starrocks__node_external_catalog(node) -%}
  {%- if not starrocks__node_honours_catalog(node) -%}
    {{ return(none) }}
  {%- endif -%}
  {%- set catalog = node.config.get('catalog') -%}
  {%- if not catalog or catalog == target.catalog -%}
    {{ return(none) }}
  {%- endif -%}
  {{ return(starrocks__external_catalog(catalog)) }}
{%- endmacro %}

{# True for a model whose materialization reads the `catalog` and `database`
   configs. `node` may be any object dbt names, such as a saved-query export,
   so check what it is before touching its config. #}
{% macro starrocks__node_honours_catalog(node) -%}
  {{ return(
      node is not none
      and node.resource_type == 'model'
      and node.config.materialized in ('table', 'incremental', 'view')
  ) }}
{%- endmacro %}

{# dbt's `database` component carries the StarRocks catalog. It is set only
   for a model configured into an external catalog other than the profile's,
   so `ref()` and `this` render as `catalog`.`database`.`identifier`.
   Everything else gets none and renders as `schema`.`identifier`.

   `custom_database_name` is ignored: a model's `database` config names the
   StarRocks database, which is dbt's schema (see `starrocks__generate_schema_name`). #}
{% macro starrocks__generate_database_name(custom_database_name=none, node=none) -%}
  {{ return(starrocks__node_external_catalog(node)) }}
{%- endmacro %}
