select
    month_local,
    {{ power_aggregates() }},
    -- False for the running month, or when SMARD has a gap.
    count(generation_mwh) = count(*)
        and count(price_eur_mwh) = count(*)
        and max(date_local) = last_day(month_local) as is_complete
from {{ ref('fct_power_hourly') }}
group by month_local
