-- Unweighted mean over the selected stations. An hour needs at least half of them to count.
{% set metrics = [
    ('slv_wind_hourly', 'wind_speed_ms'),
    ('slv_air_temperature_hourly', 'temperature_c'),
    ('slv_solar_radiation_hourly', 'global_radiation_w_m2'),
] %}

with stations as (
    select count(*) as total from {{ ref('dwd_stations') }}
)

{% for model, column in metrics %}
, {{ column }}_hourly as (
    select hour_utc, avg({{ column }}) as {{ column }}
    from {{ ref(model) }}
    group by hour_utc
    having count({{ column }}) >= 0.5 * (select total from stations)
)
{% endfor %}

select
    h.hour_utc,
    {% for _, column in metrics %}
    {{ column }}_hourly.{{ column }}{{ "," if not loop.last }}
    {% endfor %}
from {{ ref('slv_hours') }} as h
{% for _, column in metrics %}
left join {{ column }}_hourly on {{ column }}_hourly.hour_utc = h.hour_utc
{% endfor %}
