-- Month by hour of day in local time.
select
    month_local,
    hour_of_day_local,
    count(price_eur_mwh) as price_hours,
    count(*) filter (where is_negative_price) as negative_price_hours
from {{ ref('fct_power_hourly') }}
where price_eur_mwh is not null
group by all
