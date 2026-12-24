-- Links DWD weather to SMARD prices: national wind speed against national radiation.
select
    month_local,
    case
        when wind_speed_ms < 2.5 then 0
        when wind_speed_ms < 3.5 then 1
        when wind_speed_ms < 5 then 2
        else 3
    end as wind_bin,
    case
        when global_radiation_w_m2 < 10 then 0
        when global_radiation_w_m2 < 200 then 1
        when global_radiation_w_m2 < 400 then 2
        when global_radiation_w_m2 < 600 then 3
        else 4
    end as radiation_bin,
    count(*) as price_hours,
    count(*) filter (where is_negative_price) as negative_price_hours,
    sum(renewable_mwh) as renewable_mwh,
    sum(generation_mwh) as generation_mwh
from {{ ref('fct_power_hourly') }}
where price_eur_mwh is not null
    and wind_speed_ms is not null
    and global_radiation_w_m2 is not null
group by all
