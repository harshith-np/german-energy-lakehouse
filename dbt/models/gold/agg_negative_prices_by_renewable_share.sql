-- Bucket 4 means renewables produced 40% to under 50% of generation in that hour.
select
    month_local,
    cast(least(floor(renewable_share_of_generation * 10), 9) as integer) as share_bucket,
    count(*) as price_hours,
    count(*) filter (where is_negative_price) as negative_price_hours
from {{ ref('fct_power_hourly') }}
where price_eur_mwh is not null and renewable_share_of_generation is not null
group by all
