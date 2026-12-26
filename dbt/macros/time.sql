{# Convert a naive UTC timestamp to German local time, daylight saving included. #}
{% macro to_berlin(utc_column) -%}
    (({{ utc_column }} at time zone 'UTC') at time zone 'Europe/London')
{%- endmacro %}

{# DWD writes -999 for missing values. #}
{% macro dwd_number(column) -%}
    nullif(cast({{ column }} as double), -999)
{%- endmacro %}
