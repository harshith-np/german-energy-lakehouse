-- One row per hour: power, price and weather. Totals are null unless every technology reported,
-- so a late series can never pass for a low renewable share.
with generation as (
    select
        hour_utc,
        count(generation_mwh) = count(*) as is_complete,
        sum(generation_mwh) as total_mwh,
        sum(generation_mwh) filter (where is_renewable) as renewable_mwh,
        {% for t in ['solar', 'wind_onshore', 'wind_offshore'] %}
        max(generation_mwh) filter (where technology = '{{ t }}') as {{ t }}_mwh{{ "," if not loop.last }}
        {% endfor %}
    from {{ ref('slv_generation_hourly') }}
    group by hour_utc
),

load as (
    select
        start_utc as hour_utc,
        max(value) filter (where series = 'load') as load_mwh,
        max(value) filter (where series = 'residual_load') as residual_load_mwh
    from {{ ref('slv_smard_observations') }}
    where category = 'load'
    group by start_utc
)

select
    h.*,
    l.load_mwh,
    l.residual_load_mwh,
    case when g.is_complete then g.total_mwh end as generation_mwh,
    case when g.is_complete then g.renewable_mwh end as renewable_mwh,
    g.solar_mwh,
    g.wind_onshore_mwh,
    g.wind_offshore_mwh,
    case when g.is_complete then g.renewable_mwh / nullif(g.total_mwh, 0) end
        as renewable_share_of_generation,
    case when g.is_complete then g.renewable_mwh / nullif(l.load_mwh, 0) end
        as renewable_share_of_load,
    p.price_eur_mwh,
    p.is_negative_price,
    p.negative_quarters,
    w.wind_speed_ms,
    w.temperature_c,
    w.global_radiation_w_m2
from {{ ref('slv_hours') }} as h
left join generation as g using (hour_utc)
left join load as l using (hour_utc)
left join {{ ref('slv_day_ahead_prices_hourly') }} as p using (hour_utc)
left join {{ ref('slv_weather_national_hourly') }} as w using (hour_utc)
