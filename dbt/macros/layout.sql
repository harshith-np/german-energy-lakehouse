{# Use plain schema names (silver, gold) instead of dbt's default main_silver, main_gold. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}

{# Silver and gold are Parquet files at <lakehouse>/<layer>/<model>.parquet. #}
{% macro external_location(relation, config) -%}
    {{- env_var('LAKEHOUSE_DIR', 'data') }}/{{ relation.schema }}/{{ relation.identifier }}.parquet
{%- endmacro %}
